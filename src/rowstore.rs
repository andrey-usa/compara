//! The in-memory half of a comparison.
//!
//! [`RowStore`] owns the parts that must not drift between engines —
//! first-occurrence-wins de-duplication, the duplicate-key report, the full
//! outer join and the sparse cell diffs — so an engine only has to supply
//! normalised rows. [`Packed`] is how rows are held while they wait.
//!

use std::borrow::Cow;
use std::cmp::Ordering;
use std::ops::Range;

use crate::columns::{compare_keys, differs};
use crate::contract::{Cell, CellDiff, ColumnStat, Counts, Section, Val};
use crate::error::{Error, Result};
use crate::options::Options;

/// Rows of text cells, laid end to end in one buffer.
///
/// Ten million rows of twenty columns is two hundred million cells. Held as an
/// `Option<String>` each, every cell is an allocation with its own header and
/// its own free, and the engines that held rows that way spent most of their
/// time in the allocator and most of their memory on its bookkeeping: `native`
/// took 27 s and 2.9 GB for a pair of a million rows. Here a row costs its
/// text and four bytes a cell.
#[derive(Debug, Default)]
pub struct Packed {
    width: usize,
    text: String,
    /// Per cell, where it ends within its row's text, with [`ABSENT`] set on a
    /// cell that has no value.
    ends: Vec<u32>,
    /// Per row, where its text starts.
    starts: Vec<usize>,
}

const ABSENT: u32 = 1 << 31;

impl Packed {
    pub fn new(width: usize) -> Self {
        Packed {
            width,
            ..Packed::default()
        }
    }

    pub fn len(&self) -> usize {
        self.starts.len()
    }

    pub fn width(&self) -> usize {
        self.width
    }

    pub fn is_empty(&self) -> bool {
        self.starts.is_empty()
    }

    /// Makes room for `rows` rows of about `bytes` of text each, as far as
    /// the allocator will: it is a hint, and growing as rows arrive is the
    /// fallback.
    pub fn reserve(&mut self, rows: usize, bytes: usize) {
        let more = rows.saturating_sub(self.len());
        let _ = self.text.try_reserve(more.saturating_mul(bytes));
        let _ = self.ends.try_reserve(more.saturating_mul(self.width));
        let _ = self.starts.try_reserve(more);
    }

    /// Room for `bytes` of text, so a store filled to a byte budget never
    /// reallocates its text as it grows. A growing `Vec`'s realloc copies to a
    /// new block or extends in place depending on the heap layout, which
    /// depends on how the threads interleaved, so a batch grown to its budget
    /// by doubling made the threaded instruction count wobble by a few tenths
    /// of a percent; sized once, the count is the same on every run. The
    /// row-indexed buffers grow with the rows, and their copies are small
    /// beside the text.
    pub fn reserve_text(&mut self, bytes: usize) {
        let _ = self.text.try_reserve(bytes.saturating_sub(self.text.len()));
    }

    /// Room for one more row of up to `text` bytes, if the allocator has it:
    /// `false` when it has not, with nothing taken. Amortised as pushing is,
    /// so a row that fits what is already there costs three comparisons.
    #[inline]
    pub fn try_room(&mut self, text: usize) -> bool {
        (self.text.capacity() - self.text.len() >= text || self.text.try_reserve(text).is_ok())
            && (self.ends.capacity() - self.ends.len() >= self.width
                || self.ends.try_reserve(self.width).is_ok())
            && (self.starts.len() < self.starts.capacity() || self.starts.try_reserve(1).is_ok())
    }

    /// The text a row holds on average, so far.
    pub fn bytes_per_row(&self) -> usize {
        self.text.len() / self.len().max(1)
    }

    /// The bytes held, for a caller that keeps to a budget.
    pub fn bytes(&self) -> usize {
        self.text.len() + self.ends.len() * 4 + self.starts.len() * 8
    }

    /// Appends one row: a cell per column, `None` where there is no value.
    pub fn push<'a>(&mut self, cells: impl IntoIterator<Item = Option<&'a str>>) -> Result<()> {
        let start = self.text.len();
        self.starts.push(start);
        for cell in cells {
            if let Some(s) = cell {
                self.text.push_str(s);
            }
            let end = self.text.len() - start;
            if end >= ABSENT as usize {
                return Err(Error::new("a row holds more than 2 GB of text"));
            }
            self.ends
                .push(end as u32 | if cell.is_none() { ABSENT } else { 0 });
        }
        Ok(())
    }

    /// Appends one row of raw cells as [`crate::columns::normalise`] leaves
    /// them -- empty is absent, then `--trim` (what it empties is absent too)
    /// and `--ignore-case` -- without a `String` per cell where none is needed.
    pub fn push_normalised<'a>(
        &mut self,
        cells: impl IntoIterator<Item = Option<&'a str>>,
        opt: &Options,
    ) -> Result<()> {
        if !opt.trim && !opt.ignore_case {
            return self.push(cells.into_iter().map(|c| c.filter(|s| !s.is_empty())));
        }
        let normalised: Vec<Option<Cow<'_, str>>> = cells
            .into_iter()
            .map(|cell| {
                let s = cell.filter(|s| !s.is_empty())?;
                let s = if opt.trim { s.trim() } else { s };
                let s = if opt.ignore_case {
                    Cow::Owned(s.to_lowercase())
                } else {
                    Cow::Borrowed(s)
                };
                (!s.is_empty()).then_some(s)
            })
            .collect();
        self.push(normalised.iter().map(|c| c.as_deref()))
    }

    /// Appends a copy of another store's row, or refuses it as out of memory.
    pub fn push_row_of(&mut self, other: &Packed, row: usize) -> Result<()> {
        if self.try_push_row_of(other, row) {
            return Ok(());
        }
        Err(crate::alloc::refuse(
            "a block of sorted rows",
            self.room_for_row_of(other, row),
        ))
    }

    /// What this store would hold with another store's row appended, in
    /// bytes: the size a refusal of [`Packed::push_row_of`] names.
    pub fn room_for_row_of(&self, other: &Packed, row: usize) -> usize {
        let (ends, text) = other.row_raw(row);
        self.bytes() + text.len() + ends.len() * 4 + 8
    }

    /// Appends a copy of another store's row of the same width, if the
    /// allocator has room for it: `false`, with nothing appended, when it
    /// has not. A row's text and its cell ends are already laid out as this
    /// store keeps them (the ends count from the row's start), so the copy is
    /// two slices, not a walk of its cells.
    ///
    /// No refusal is built here: a caller that can wait for room -- the
    /// merge's read-ahead, while its reader frees blocks -- would otherwise
    /// spend the reserve kept for the message of one that cannot
    /// (see [`crate::alloc`]).
    #[inline]
    pub fn try_push_row_of(&mut self, other: &Packed, row: usize) -> bool {
        debug_assert_eq!(self.width, other.width);
        let from = other.starts[row];
        let to = other
            .starts
            .get(row + 1)
            .copied()
            .unwrap_or(other.text.len());
        let text = &other.text[from..to];
        let ends = &other.ends[row * other.width..(row + 1) * other.width];
        if !self.try_room(text.len()) {
            return false;
        }
        self.starts.push(self.text.len());
        self.text.push_str(text);
        self.ends.extend_from_slice(ends);
        true
    }

    /// Appends the first `n` cells of another store's row, `n` being this
    /// store's width, if the allocator has room for them: `false`, with
    /// nothing appended, when it has not. A row's cell ends count from its
    /// start, so a prefix of them, and of the text, is the prefix row.
    pub fn try_push_prefix_of(&mut self, other: &Packed, row: usize, n: usize) -> bool {
        debug_assert!(n == self.width && n <= other.width);
        let from = other.starts[row];
        let ends = &other.ends[row * other.width..row * other.width + n];
        let len = ends.last().map_or(0, |e| (e & !ABSENT) as usize);
        let text = &other.text[from..from + len];
        if !self.try_room(text.len()) {
            return false;
        }
        self.starts.push(self.text.len());
        self.text.push_str(text);
        self.ends.extend_from_slice(ends);
        true
    }

    /// The first `n` rows, as a store of the same width. Done in place, so it
    /// asks for no memory: the rows are already laid end to end.
    pub fn prefix(&self, n: usize) -> Packed {
        let mut out = Packed::new(self.width);
        let end = self.starts.get(n).copied().unwrap_or(self.text.len());
        out.text.push_str(&self.text[..end]);
        out.ends.extend_from_slice(&self.ends[..n * self.width]);
        out.starts.extend_from_slice(&self.starts[..n]);
        out
    }

    /// Keeps only the rows `keep` names, in ascending order, which become
    /// rows `0..` in that order. Done in place, so it asks for no memory.
    pub fn keep_rows(&mut self, keep: impl IntoIterator<Item = usize>) {
        let w = self.width;
        let mut text = std::mem::take(&mut self.text).into_bytes();
        let (mut at, mut kept) = (0, 0);
        for r in keep {
            debug_assert!(r >= kept && r < self.starts.len());
            // Row `r + 1` is not written before this reads it: writes go to
            // rows `0..=kept`, and `kept <= r`.
            let from = self.starts[r];
            let to = self.starts.get(r + 1).copied().unwrap_or(text.len());
            text.copy_within(from..to, at);
            self.starts[kept] = at;
            self.ends.copy_within(r * w..(r + 1) * w, kept * w);
            at += to - from;
            kept += 1;
        }
        text.truncate(at);
        self.starts.truncate(kept);
        self.ends.truncate(kept * w);
        // Whole rows of UTF-8 laid end to end are UTF-8.
        self.text = String::from_utf8(text).expect("whole rows of UTF-8 text are UTF-8");
    }

    /// A row as it is spilled: its per-cell ends (with [`ABSENT`] flags) and
    /// its text.
    #[inline]
    pub fn row_raw(&self, row: usize) -> (&[u32], &[u8]) {
        let from = self.starts[row];
        let to = self.starts.get(row + 1).copied().unwrap_or(self.text.len());
        (
            &self.ends[row * self.width..(row + 1) * self.width],
            &self.text.as_bytes()[from..to],
        )
    }

    /// The flag a spilled cell end carries when the cell has no value.
    pub const ABSENT_FLAG: u32 = ABSENT;

    /// Appends one row from its spilled form: `ends` as [`Packed::row_raw`]
    /// gives them and `text` the row's bytes. Checks what `push` would have
    /// guaranteed: the text is UTF-8, the ends do not decrease, and each one
    /// falls on a character boundary and within the text. `false`, with
    /// nothing taken, when the allocator has no room for the row (see
    /// [`Packed::try_room`]).
    pub fn push_raw(&mut self, ends: &[u32], text: &[u8]) -> Result<bool> {
        let text = std::str::from_utf8(text)
            .map_err(|e| Error::new(format!("spilled run holds invalid UTF-8: {e}")))?;
        let mut prev = 0usize;
        for &e in ends {
            let at = (e & !ABSENT) as usize;
            if at < prev || at > text.len() || !text.is_char_boundary(at) {
                return Err(Error::new("spilled run holds invalid UTF-8"));
            }
            prev = at;
        }
        if prev != text.len() {
            return Err(Error::new("spilled run holds invalid UTF-8"));
        }
        if !self.try_room(text.len()) {
            return Ok(false);
        }
        self.starts.push(self.text.len());
        self.text.push_str(text);
        self.ends.extend_from_slice(ends);
        Ok(true)
    }

    pub fn clear(&mut self) {
        self.text.clear();
        self.ends.clear();
        self.starts.clear();
    }

    /// Drops the last row.
    pub fn pop(&mut self) {
        if let Some(start) = self.starts.pop() {
            self.text.truncate(start);
            self.ends.truncate(self.starts.len() * self.width);
        }
    }

    #[inline]
    pub fn cell(&self, row: usize, i: usize) -> Option<&str> {
        let (from, to) = self.span(row, i)?;
        Some(&self.text[from..to])
    }

    /// A cell's bytes. Two cells compare as their bytes do as their text --
    /// UTF-8 orders as the code points it encodes -- without the check that
    /// slicing a `str` makes at both ends.
    #[inline]
    pub fn cell_bytes(&self, row: usize, i: usize) -> Option<&[u8]> {
        let (from, to) = self.span(row, i)?;
        Some(&self.text.as_bytes()[from..to])
    }

    #[inline]
    fn span(&self, row: usize, i: usize) -> Option<(usize, usize)> {
        let at = row * self.width + i;
        let end = self.ends[at];
        if end & ABSENT != 0 {
            return None;
        }
        let from = if i == 0 {
            0
        } else {
            self.ends[at - 1] & !ABSENT
        };
        let start = self.starts[row];
        Some((start + from as usize, start + end as usize))
    }

    /// One row as values, for the report.
    pub fn row(&self, row: usize) -> Vec<Val> {
        (0..self.width)
            .map(|i| self.cell(row, i).map(str::to_string))
            .collect()
    }

    /// [`compare_keys`] on two packed rows.
    pub fn key_order(
        &self,
        row: usize,
        other: &Packed,
        other_row: usize,
        key_size: usize,
    ) -> Ordering {
        for i in 0..key_size {
            match (self.cell_bytes(row, i), other.cell_bytes(other_row, i)) {
                (None, None) => continue,
                (None, Some(_)) => return Ordering::Greater,
                (Some(_), None) => return Ordering::Less,
                (Some(a), Some(b)) => match a.cmp(b) {
                    Ordering::Equal => continue,
                    other => return other,
                },
            }
        }
        Ordering::Equal
    }

    /// A hash of the row's key cells, with an absent cell distinct from any
    /// value, the empty one included.
    pub fn key_hash(&self, row: usize, key_size: usize) -> u64 {
        // Keyed per process (see `keyhash`): keys built to share a hash
        // would otherwise put every row in one chain.
        let k = crate::keyhash::keys();
        let mut h = k.start;
        for i in 0..key_size {
            match self.cell_bytes(row, i) {
                None => h = crate::keyhash::word(h, crate::keyhash::ABSENT, k.mul),
                Some(v) => {
                    let (words, tail) = v.as_chunks::<8>();
                    for w in words {
                        h = crate::keyhash::word(h, u64::from_le_bytes(*w), k.mul);
                    }
                    if !tail.is_empty() {
                        h = crate::keyhash::word(
                            h,
                            crate::keyhash::tail_word(v, tail.len()),
                            k.mul,
                        );
                    }
                    h = crate::keyhash::word(h, v.len() as u64, k.mul);
                }
            }
        }
        // The index takes its slot from the low bits and its tag from the
        // high ones; this spreads every input bit into both.
        h ^= h >> 33;
        h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
        h ^ (h >> 33)
    }

    /// Whether two rows carry the same key.
    pub fn key_eq(&self, row: usize, other: &Packed, other_row: usize, key_size: usize) -> bool {
        (0..key_size).all(|i| self.cell_bytes(row, i) == other.cell_bytes(other_row, i))
    }
}

/// Each distinct key's row in a [`Packed`] store: open addressing over row
/// numbers, keyed by the rows' own cells, so no key is copied out of the store.
///
/// A slot is the top half of the key's hash beside the row plus one, zero
/// for empty, so a probe that meets another key is settled by the word it
/// already loaded. Every row's hash is kept, so growing the table never reads
/// a key again. A map of copied keys -- an allocation each, dereferenced by
/// every probe and every resize -- took four times as long per row at four
/// million rows as at one.
#[derive(Default)]
struct KeyIndex {
    slots: Vec<u64>,
    hashes: Vec<u64>,
}

impl KeyIndex {
    fn slot(hash: u64, row: usize) -> u64 {
        (hash & 0xFFFF_FFFF_0000_0000) | (row as u64 + 1)
    }

    /// The row holding the key `hash` belongs to, as `same` judges a
    /// candidate row, if one does.
    fn find(&self, hash: u64, same: impl Fn(usize) -> bool) -> Option<usize> {
        if self.slots.is_empty() {
            return None;
        }
        let mask = self.slots.len() - 1;
        let mut at = hash as usize & mask;
        loop {
            let slot = self.slots[at];
            if slot == 0 {
                return None;
            }
            if slot >> 32 == hash >> 32 {
                let row = (slot & 0xFFFF_FFFF) as usize - 1;
                if same(row) {
                    return Some(row);
                }
            }
            at = (at + 1) & mask;
        }
    }

    /// Makes room for `keys` keys, so a table that would have doubled its way
    /// there -- a pass over every key at each step -- is sized once.
    fn reserve(&mut self, keys: usize) {
        let size = (keys * 2 + 1).next_power_of_two().max(1024);
        let mut slots = Vec::new();
        if size <= self.slots.len() || slots.try_reserve_exact(size).is_err() {
            return;
        }
        slots.resize(size, 0);
        self.slots = slots;
        for (r, &h) in self.hashes.iter().enumerate() {
            Self::place(&mut self.slots, h, r);
        }
        let _ = self
            .hashes
            .try_reserve(keys.saturating_sub(self.hashes.len()));
    }

    /// Records `row` as the first holder of a key `find` did not find.
    fn insert(&mut self, hash: u64, row: usize) {
        self.hashes.push(hash);
        if self.hashes.len() * 2 > self.slots.len() {
            let size = (self.slots.len() * 2).max(1024);
            self.slots = vec![0; size];
            for (r, &h) in self.hashes.iter().enumerate() {
                Self::place(&mut self.slots, h, r);
            }
        } else {
            Self::place(&mut self.slots, hash, row);
        }
    }

    fn place(slots: &mut [u64], hash: u64, row: usize) {
        let mask = slots.len() - 1;
        let mut at = hash as usize & mask;
        while slots[at] != 0 {
            at = (at + 1) & mask;
        }
        slots[at] = Self::slot(hash, row);
    }
}

/// Rows shaped as key columns followed by compared columns.
pub struct RowStore {
    key: Vec<String>,
    compared: Vec<String>,
    key_size: usize,
    max_rows: usize,

    /// The first row carrying each key, in order of first appearance, which
    /// is the order the join walks, so a run is reproducible.
    rows: Packed,
    /// Per row of `rows`, how many rows of the file carry its key.
    counts: Vec<u32>,
    /// Each key's row in `rows`.
    index: KeyIndex,
    total: i64,
}

impl RowStore {
    pub fn new(opt: &Options, compared: &[String]) -> Self {
        RowStore {
            key: opt.key.clone(),
            compared: compared.to_vec(),
            key_size: opt.key.len(),
            max_rows: opt.max_rows,
            rows: Packed::new(opt.key.len() + compared.len()),
            counts: Vec::new(),
            index: KeyIndex::default(),
            total: 0,
        }
    }

    /// Makes room for about `rows` rows, which a caller that can estimate them
    /// -- from the file's size -- saves the store growing its way to.
    pub fn expect(&mut self, rows: usize) {
        self.index.reserve(rows);
        self.rows.reserve(rows, self.rows.bytes_per_row());
        let _ = self
            .counts
            .try_reserve(rows.saturating_sub(self.counts.len()));
    }

    /// Records one row of raw cells, normalised here.
    pub fn add<'a>(
        &mut self,
        cells: impl IntoIterator<Item = Option<&'a str>>,
        opt: &Options,
    ) -> Result<()> {
        self.total += 1;
        self.rows.push_normalised(cells, opt)?;
        let last = self.rows.len() - 1;
        let (rows, ks) = (&self.rows, self.key_size);
        let hash = rows.key_hash(last, ks);
        if let Some(first) = self.index.find(hash, |r| rows.key_eq(r, rows, last, ks)) {
            self.counts[first] += 1;
            self.rows.pop();
        } else {
            self.index.insert(hash, last);
            self.counts.push(1);
        }
        Ok(())
    }

    /// The number of rows read, duplicates included.
    pub fn rows(&self) -> i64 {
        self.total
    }

    /// The number of distinct composite keys.
    pub fn unique_keys(&self) -> i64 {
        self.rows.len() as i64
    }

    /// How many keys appear more than once.
    pub fn duplicate_keys(&self) -> i64 {
        self.counts.iter().filter(|&&c| c > 1).count() as i64
    }

    /// How many rows carry a duplicated key.
    pub fn duplicate_rows(&self) -> i64 {
        self.counts
            .iter()
            .filter(|&&c| c > 1)
            .map(|&c| i64::from(c))
            .sum()
    }

    /// The duplicate-key list: most duplicated first, then by key.
    pub fn duplicate_section(&self) -> Result<Section> {
        let mut entries: Vec<(Vec<Val>, u32)> = self
            .counts
            .iter()
            .enumerate()
            .filter(|(_, c)| **c > 1)
            .map(|(row, &count)| {
                let key = (0..self.key_size)
                    .map(|i| self.rows.cell(row, i).map(str::to_string))
                    .collect();
                (key, count)
            })
            .collect();
        crate::alloc::sort_stable(
            &mut entries,
            "the duplicate keys' order",
            |(x, xn), (y, yn)| yn.cmp(xn).then_with(|| compare_keys(x, y, self.key_size)),
        )?;

        let truncated = entries.len() > self.max_rows;
        entries.truncate(self.max_rows);
        let rows = entries
            .into_iter()
            .map(|(key, count)| {
                let mut out: Vec<Cell> = key.into_iter().map(Cell::Value).collect();
                out.push(Cell::Count(i64::from(count)));
                out
            })
            .collect();

        let mut cols = self.key.clone();
        cols.push("count".to_string());
        Ok(Section {
            cols,
            rows,
            truncated,
        })
    }

    /// The compared column names this store was built for.
    pub fn compared(&self) -> &[String] {
        &self.compared
    }
}

/// Everything the full outer join produces, before the sections are capped.
pub struct Joined {
    pub counts: Counts,
    pub columns: Vec<ColumnStat>,
    pub changed: Vec<Vec<Cell>>,
    pub added: Vec<Vec<Cell>>,
    pub removed: Vec<Vec<Cell>>,
    /// A-side rows aligned with `changed`, for `--export-dir`.
    pub changed_a: Vec<Vec<Val>>,
    pub changed_b: Vec<Vec<Val>>,
    /// The engine has already written `changed.csv` itself, a block at a time.
    pub changed_written: bool,
}

/// The full outer join of two stores on the composite key.
pub fn join(a: &RowStore, b: &RowStore, opt: &Options) -> Result<Joined> {
    let key_size = opt.key.len();
    let nc = a.compared.len();

    // Each A row's match is looked up in B's index and its cells compared on
    // their own, so contiguous ranges of rows are joined at once and their
    // parts put together in order. Nearly all of the time is waiting on
    // memory -- B's rows are visited in A's order -- which is what threads
    // overlap. The sections are sorted by key below, so the order the parts
    // arrive in cannot show.
    let ways = if a.rows.len().max(b.rows.len()) < 1 << 16 {
        1
    } else {
        opt.thread_budget().max(1)
    };
    let parts = in_ranges(a.rows.len(), ways, |range| join_range(a, b, opt, range));
    let added_parts = in_ranges(b.rows.len(), ways, |range| {
        range
            .filter(|&rb| {
                let hash = b.rows.key_hash(rb, key_size);
                a.index
                    .find(hash, |r| a.rows.key_eq(r, &b.rows, rb, key_size))
                    .is_none()
            })
            .map(|rb| to_cells(&b.rows.row(rb)))
            .collect::<Vec<_>>()
    });

    let mut changed_per = vec![0i64; nc];
    let mut blanked_per = vec![0i64; nc];
    let mut filled_per = vec![0i64; nc];
    let mut changed: Vec<Vec<Cell>> = Vec::new();
    let mut changed_a: Vec<Vec<Val>> = Vec::new();
    let mut changed_b: Vec<Vec<Val>> = Vec::new();
    let mut removed: Vec<Vec<Cell>> = Vec::new();
    let mut matched = 0i64;
    for part in parts {
        for i in 0..nc {
            changed_per[i] += part.changed_per[i];
            blanked_per[i] += part.blanked_per[i];
            filled_per[i] += part.filled_per[i];
        }
        changed.extend(part.changed);
        changed_a.extend(part.changed_a);
        changed_b.extend(part.changed_b);
        removed.extend(part.removed);
        matched += part.matched;
    }
    let mut added: Vec<Vec<Cell>> = added_parts.into_iter().flatten().collect();

    let columns = (0..nc)
        .map(|i| ColumnStat {
            name: a.compared[i].clone(),
            changed: changed_per[i],
            blanked: blanked_per[i],
            filled: filled_per[i],
        })
        .collect();

    sort_by_key_cells(&mut added, key_size, "the added rows' order")?;
    sort_by_key_cells(&mut removed, key_size, "the removed rows' order")?;
    sort_changed_together(&mut changed, &mut changed_a, &mut changed_b, key_size)?;

    let counts = Counts {
        a_rows: a.rows(),
        b_rows: b.rows(),
        a_keys: a.unique_keys(),
        b_keys: b.unique_keys(),
        matched,
        unchanged: matched - changed.len() as i64,
        changed: changed.len() as i64,
        added: added.len() as i64,
        removed: removed.len() as i64,
        a_dup_keys: a.duplicate_keys(),
        a_dup_rows: a.duplicate_rows(),
        b_dup_keys: b.duplicate_keys(),
        b_dup_rows: b.duplicate_rows(),
    };

    Ok(Joined {
        counts,
        columns,
        changed,
        added,
        removed,
        changed_a,
        changed_b,
        changed_written: false,
    })
}

/// What one range of A's rows contributes to the join.
struct Part {
    changed_per: Vec<i64>,
    blanked_per: Vec<i64>,
    filled_per: Vec<i64>,
    changed: Vec<Vec<Cell>>,
    changed_a: Vec<Vec<Val>>,
    changed_b: Vec<Vec<Val>>,
    removed: Vec<Vec<Cell>>,
    matched: i64,
}

fn join_range(a: &RowStore, b: &RowStore, opt: &Options, rows: Range<usize>) -> Part {
    let key_size = opt.key.len();
    let nc = a.compared.len();
    let mut out = Part {
        changed_per: vec![0; nc],
        blanked_per: vec![0; nc],
        filled_per: vec![0; nc],
        changed: Vec::new(),
        changed_a: Vec::new(),
        changed_b: Vec::new(),
        removed: Vec::new(),
        matched: 0,
    };
    for ra in rows {
        let hash = a.rows.key_hash(ra, key_size);
        let found = b
            .index
            .find(hash, |r| b.rows.key_eq(r, &a.rows, ra, key_size));
        let Some(rb) = found else {
            out.removed.push(to_cells(&a.rows.row(ra)));
            continue;
        };
        out.matched += 1;

        let mut cells: Vec<CellDiff> = Vec::new();
        for i in 0..nc {
            // Equal text is never a difference, with or without a tolerance,
            // so only the cells that differ as text become values.
            if a.rows.cell_bytes(ra, key_size + i) == b.rows.cell_bytes(rb, key_size + i) {
                continue;
            }
            let (x, y) = (a.rows.cell(ra, key_size + i), b.rows.cell(rb, key_size + i));
            let (x, y) = (x.map(str::to_string), y.map(str::to_string));
            if differs(&x, &y, opt) {
                if y.is_none() {
                    out.blanked_per[i] += 1;
                }
                if x.is_none() {
                    out.filled_per[i] += 1;
                }
                out.changed_per[i] += 1;
                cells.push(CellDiff {
                    column: i,
                    a: x,
                    b: y,
                });
            }
        }
        if !cells.is_empty() {
            let (ar, br) = (a.rows.row(ra), b.rows.row(rb));
            let mut row: Vec<Cell> = ar[..key_size]
                .iter()
                .map(|v| Cell::Value(v.clone()))
                .collect();
            row.push(Cell::Diffs(cells));
            out.changed.push(row);
            out.changed_a.push(ar);
            out.changed_b.push(br);
        }
    }
    out
}

/// `f` over `0..n` split into `ways` contiguous ranges, each on a thread of
/// its own past the first, and the results in range order. A range whose
/// thread the OS refuses is run here instead.
fn in_ranges<T: Send>(n: usize, ways: usize, f: impl Fn(Range<usize>) -> T + Sync) -> Vec<T> {
    let ways = ways.clamp(1, n.max(1));
    let range = |p: usize| n * p / ways..n * (p + 1) / ways;
    if ways == 1 {
        return vec![f(range(0))];
    }
    std::thread::scope(|scope| {
        let f = &f;
        let handles: Vec<_> = (1..ways)
            .map(|p| crate::parallel::spawn_scoped(scope, move || f(range(p))).ok())
            .collect();
        let mut out = vec![f(range(0))];
        for (p, handle) in (1..ways).zip(handles) {
            let done = handle.and_then(|h| h.join().ok());
            out.push(done.unwrap_or_else(|| f(range(p))));
        }
        out
    })
}

fn to_cells(row: &[Val]) -> Vec<Cell> {
    row.iter().map(|v| Cell::Value(v.clone())).collect()
}

/// Sorts rows by their key cells, as `sort_by` would: see
/// [`crate::alloc::sort_stable`] for why not with `sort_by`.
fn sort_by_key_cells(rows: &mut [Vec<Cell>], key_size: usize, what: &str) -> Result<()> {
    crate::alloc::sort_stable(rows, what, |x, y| {
        for i in 0..key_size {
            let ord = match (x[i].value(), y[i].value()) {
                (None, None) => std::cmp::Ordering::Equal,
                (None, Some(_)) => std::cmp::Ordering::Greater,
                (Some(_), None) => std::cmp::Ordering::Less,
                (Some(a), Some(b)) => a.cmp(b),
            };
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    })
}

/// Sorts changed rows by key while keeping the parallel A and B row lists in
/// step, which `--export-dir` relies on: one checked order, put into all
/// three lists by swaps, where a copy of each list was made before.
fn sort_changed_together(
    changed: &mut [Vec<Cell>],
    changed_a: &mut [Vec<Val>],
    changed_b: &mut [Vec<Val>],
    key_size: usize,
) -> Result<()> {
    let mut order = crate::alloc::stable_order(changed_a, "the changed rows' order", |x, y| {
        compare_keys(x, y, key_size)
    })?;
    crate::alloc::in_order(&mut order, |i, j| {
        changed.swap(i, j);
        changed_a.swap(i, j);
        changed_b.swap(i, j);
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A row copied as its two slices reads back as the same cells, absent
    /// and empty ones included, as copying it cell by cell gives.
    #[test]
    fn a_row_copied_whole_is_the_row_copied_cell_by_cell() {
        let rows: [&[Option<&str>]; 4] = [
            &[Some("k1"), None, Some("été"), Some("x")],
            &[None, None, None, None],
            &[Some("k2"), Some("a,b"), None, Some("")],
            &[Some(""), Some("longer text here"), Some("1"), None],
        ];
        let mut from = Packed::new(4);
        for r in rows {
            from.push(r.iter().copied()).unwrap();
        }
        let (mut whole, mut by_cell) = (Packed::new(4), Packed::new(4));
        for row in [2, 0, 3, 1, 2] {
            whole.push_row_of(&from, row).unwrap();
            by_cell.push((0..4).map(|i| from.cell(row, i))).unwrap();
        }
        assert_eq!(whole.len(), by_cell.len());
        assert_eq!(whole.bytes(), by_cell.bytes());
        for row in 0..whole.len() {
            assert_eq!(whole.row(row), by_cell.row(row));
            assert_eq!(whole.row_raw(row), by_cell.row_raw(row));
        }
        // The first n cells copied as two slices, as cell by cell.
        for n in 1..=4 {
            let (mut prefix, mut by_cell) = (Packed::new(n), Packed::new(n));
            for row in [2, 0, 3, 1] {
                assert!(prefix.try_push_prefix_of(&from, row, n));
                by_cell.push((0..n).map(|i| from.cell(row, i))).unwrap();
            }
            for row in 0..4 {
                assert_eq!(prefix.row(row), by_cell.row(row), "{n} cells");
                assert_eq!(prefix.row_raw(row), by_cell.row_raw(row), "{n} cells");
            }
        }
    }

    /// Rows kept in place read back as the same rows pushed afresh, and the
    /// store takes rows after as before.
    #[test]
    fn rows_kept_in_place_are_the_rows_pushed_afresh() {
        let rows: [&[Option<&str>]; 6] = [
            &[Some("k1"), None],
            &[None, None],
            &[Some("été"), Some("a,b")],
            &[Some(""), Some("longer text here")],
            &[Some("x"), Some("")],
            &[Some("ü"), Some("y")],
        ];
        for mask in 0u32..64 {
            let mut kept = Packed::new(2);
            for r in rows {
                kept.push(r.iter().copied()).unwrap();
            }
            let keep: Vec<usize> = (0..6).filter(|r| mask & (1 << r) != 0).collect();
            kept.keep_rows(keep.iter().copied());
            kept.push([Some("after"), None]).unwrap();
            let mut fresh = Packed::new(2);
            for &r in &keep {
                fresh.push(rows[r].iter().copied()).unwrap();
            }
            fresh.push([Some("after"), None]).unwrap();
            assert_eq!(kept.len(), fresh.len(), "mask {mask:b}");
            assert_eq!(kept.bytes(), fresh.bytes(), "mask {mask:b}");
            for row in 0..kept.len() {
                assert_eq!(kept.row_raw(row), fresh.row_raw(row), "mask {mask:b}");
            }
        }
    }

    /// Room that cannot be had is `false`, and the store is as it was.
    #[test]
    fn room_that_cannot_be_had_takes_nothing() {
        let mut p = Packed::new(2);
        p.push([Some("a"), Some("b")]).unwrap();
        assert!(p.try_room(16));
        assert!(!p.try_room(usize::MAX / 2));
        assert_eq!(p.len(), 1);
        assert_eq!(p.row(0), vec![Some("a".to_string()), Some("b".to_string())]);
    }
}
