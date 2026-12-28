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
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use crate::columns::{as_number, differs_text};
use crate::contract::{Cell, ColumnStat, Counts, Section, Val};
use crate::engine::room::{self, HELD_ROWS_16, Lists, ReportRoom};
use crate::engine::sortmerge::{ADDED, CHANGED, Capped, PackedReport, REMOVED};
use crate::error::{Error, Result};
use crate::groups::{self, Rows};
use crate::keyhash;
use crate::memory::beside_promises;
use crate::normal;
use crate::options::Options;
use crate::sections::{ExportDir, ExportHeader, write_rows};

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
    /// The most the text's room doubles to ([`Packed::bound_text`]); 0 for
    /// no bound.
    text_most: usize,
}

const ABSENT: u32 = 1 << 31;

/// Bytes of `n` entries of `T`.
fn bytes_of<T>(n: usize) -> usize {
    n.saturating_mul(size_of::<T>())
}

/// The capacity a vector of `len` entries in `cap` takes on to hold `extra`
/// more, as `try_reserve` grows it: double, or what is asked if more.
fn amortised(len: usize, cap: usize, extra: usize) -> usize {
    len.saturating_add(extra).max(cap.saturating_mul(2))
}

/// What a store's buffers hold and have room for, to count rows by that are
/// not in it yet, or never will be.
#[derive(Clone, Copy, Default)]
pub(crate) struct Rooms {
    /// Of the text, the cells' ends and the rows' starts: entries, and room.
    text: (usize, usize),
    ends: (usize, usize),
    starts: (usize, usize),
}

impl Rooms {
    /// With another row, of `text` bytes and `cells` cells, as
    /// [`Packed::try_room`] makes room for one.
    pub(crate) fn and_row(mut self, text: usize, cells: usize) -> Rooms {
        for ((len, cap), more, least) in [
            (&mut self.text, text, 8),
            (&mut self.ends, cells, 4),
            (&mut self.starts, 1, 4),
        ] {
            if *cap - *len < more {
                // The least a vector of so small entries is made with.
                *cap = amortised(*len, *cap, more).max(least);
            }
            *len += more;
        }
        self
    }

    /// With no row, and the room as it is.
    pub(crate) fn emptied(self) -> Rooms {
        let empty = |(_, cap)| (0, cap);
        Rooms {
            text: empty(self.text),
            ends: empty(self.ends),
            starts: empty(self.starts),
        }
    }

    pub(crate) fn rows(&self) -> usize {
        self.starts.0
    }

    /// The bytes there is room for: [`Packed::held`].
    pub(crate) fn bytes(&self) -> usize {
        self.text.1 + self.ends.1 * 4 + self.starts.1 * 8
    }
}

/// `v.try_reserve(extra)`, amortised, beside promised room.
#[cold]
#[inline(never)]
fn grow<T>(v: &mut Vec<T>, extra: usize) -> bool {
    let to = bytes_of::<T>(amortised(v.len(), v.capacity(), extra));
    beside_promises(to, || v.try_reserve(extra).is_ok())
}

/// Gives back `v`'s room past what it holds, where that is worth a call.
pub(crate) fn fit<T>(v: &mut Vec<T>) {
    if v.capacity() - v.len() > v.len() / 32 {
        v.shrink_to_fit();
    }
}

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
        let text = more.saturating_mul(bytes);
        let ends = more.saturating_mul(self.width);
        if self.text.capacity() - self.text.len() < text {
            beside_promises(self.text.len().saturating_add(text), || {
                self.text.try_reserve(text).is_ok()
            });
        }
        if self.ends.capacity() - self.ends.len() < ends {
            beside_promises(
                bytes_of::<u32>(self.ends.len().saturating_add(ends)),
                || self.ends.try_reserve(ends).is_ok(),
            );
        }
        if self.starts.capacity() - self.starts.len() < more {
            beside_promises(
                bytes_of::<usize>(self.starts.len().saturating_add(more)),
                || self.starts.try_reserve(more).is_ok(),
            );
        }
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
        let more = bytes.saturating_sub(self.text.len());
        if self.text.capacity() - self.text.len() >= more {
            return;
        }
        beside_promises(self.text.len().saturating_add(more), || {
            self.text.try_reserve(more).is_ok()
        });
    }

    /// Room for one more row of up to `text` bytes, if the allocator has it:
    /// `false` when it has not, with nothing taken. Amortised as pushing is,
    /// so a row that fits what is already there costs three comparisons.
    #[inline]
    pub fn try_room(&mut self, text: usize) -> bool {
        (self.text.capacity() - self.text.len() >= text || self.grow_text(text))
            && (self.ends.capacity() - self.ends.len() >= self.width
                || grow(&mut self.ends, self.width))
            && (self.starts.len() < self.starts.capacity() || grow(&mut self.starts, 1))
    }

    /// The text's growth for [`Packed::try_room`]: amortised, up to a bound
    /// if the store has one, and beside promised room
    /// ([`crate::memory::beside_promises`]).
    #[cold]
    #[inline(never)]
    fn grow_text(&mut self, text: usize) -> bool {
        let len = self.text.len();
        let to = amortised(len, self.text.capacity(), text);
        if self.text_most == 0 || to <= self.text_most {
            return beside_promises(to, || self.text.try_reserve(text).is_ok());
        }
        let to = self.text_most.max(len.saturating_add(text));
        beside_promises(to, || self.text.try_reserve_exact(to - len).is_ok())
    }

    /// Has the text's room double to `most` bytes at the most, and past that
    /// grow to what a row needs, no further: for a store kept to `most`, which
    /// its last row would otherwise double to twice that.
    pub fn bound_text(&mut self, most: usize) {
        self.text_most = most;
    }

    /// Gives back the room past what it holds, where that is worth a call.
    pub(crate) fn fit(&mut self) {
        if self.text.capacity() - self.text.len() > self.text.len() / 32 {
            self.text.shrink_to_fit();
        }
        fit(&mut self.ends);
        fit(&mut self.starts);
    }

    /// Whether `text` more bytes fit the room the text has.
    #[inline]
    pub fn text_fits(&self, text: usize) -> bool {
        self.text.capacity() - self.text.len() >= text
    }

    /// The bytes of text the longest row holds.
    pub fn longest_row(&self) -> usize {
        let ends = self.starts.iter().skip(1).copied();
        let ends = ends.chain(std::iter::once(self.text.len()));
        let lengths = self.starts.iter().zip(ends).map(|(from, to)| to - from);
        lengths.max().unwrap_or(0)
    }

    /// The text of row `row`'s cells, end to end.
    pub fn text_of(&self, row: usize) -> &str {
        let end = self.starts.get(row + 1).copied();
        &self.text[self.starts[row]..end.unwrap_or(self.text.len())]
    }

    /// Reads a byte of each cache line row `row` is held in, and returns their
    /// sum, for the caller to use.
    pub fn touch(&self, row: usize) -> usize {
        const LINE: usize = 64;
        let text = self.text_of(row).as_bytes().iter().step_by(LINE);
        let ends = &self.ends[row * self.width..][..self.width];
        let ends = ends.iter().step_by(LINE / size_of::<u32>());
        text.map(|&b| b as usize).sum::<usize>() + ends.map(|&e| e as usize).sum::<usize>()
    }

    /// The text a row holds on average, so far.
    pub fn bytes_per_row(&self) -> usize {
        self.text.len() / self.len().max(1)
    }

    /// The bytes of text held.
    pub fn bytes_text(&self) -> usize {
        self.text.len()
    }

    /// The bytes held, for a caller that keeps to a budget.
    pub fn bytes(&self) -> usize {
        self.text.len() + self.ends.len() * 4 + self.starts.len() * 8
    }

    /// What its buffers hold and have room for.
    pub(crate) fn rooms(&self) -> Rooms {
        Rooms {
            text: (self.text.len(), self.text.capacity()),
            ends: (self.ends.len(), self.ends.capacity()),
            starts: (self.starts.len(), self.starts.capacity()),
        }
    }

    /// The bytes allocated, the room each buffer grew into included.
    pub fn held(&self) -> usize {
        self.text.capacity() + self.ends.capacity() * 4 + self.starts.capacity() * 8
    }

    /// Appends one row: a cell per column, `None` where there is no value.
    pub fn push<'a>(&mut self, cells: impl IntoIterator<Item = Option<&'a str>>) -> Result<()> {
        self.push_in::<false>(cells, "")
    }

    /// [`Packed::push`] with every buffer grown through a check, so a row
    /// there is no room for is refused as out of memory, naming `what`, where
    /// `push` would abort. For a store that is all a run holds of a file and
    /// grows with it (`native`), not one filled to a budget sized beforehand.
    /// The buffers grow as `push` grows them, so a row that fits one fits the
    /// other.
    pub fn push_checked<'a>(
        &mut self,
        cells: impl IntoIterator<Item = Option<&'a str>>,
        what: &str,
    ) -> Result<()> {
        self.push_in::<true>(cells, what)
    }

    #[inline(always)]
    fn push_in<'a, const CHECKED: bool>(
        &mut self,
        cells: impl IntoIterator<Item = Option<&'a str>>,
        what: &str,
    ) -> Result<()> {
        let start = self.text.len();
        if CHECKED {
            crate::alloc::room(&mut self.starts, 1, what)?;
            crate::alloc::room(&mut self.ends, self.width, what)?;
        }
        self.starts.push(start);
        for cell in cells {
            if let Some(s) = cell {
                if CHECKED
                    && self.text.capacity() - self.text.len() < s.len()
                    && !self.grow_text(s.len())
                {
                    let need = self.text.len().saturating_add(s.len());
                    return Err(crate::alloc::refuse(what, need));
                }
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
        self.push_normalised_in::<false>(cells, opt, "")
    }

    /// [`Packed::push_normalised`] through [`Packed::push_checked`].
    pub fn push_normalised_checked<'a>(
        &mut self,
        cells: impl IntoIterator<Item = Option<&'a str>>,
        opt: &Options,
        what: &str,
    ) -> Result<()> {
        self.push_normalised_in::<true>(cells, opt, what)
    }

    #[inline(always)]
    fn push_normalised_in<'a, const CHECKED: bool>(
        &mut self,
        cells: impl IntoIterator<Item = Option<&'a str>>,
        opt: &Options,
        what: &str,
    ) -> Result<()> {
        if !opt.trim && !opt.ignore_case {
            return self
                .push_in::<CHECKED>(cells.into_iter().map(|c| c.filter(|s| !s.is_empty())), what);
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
        self.push_in::<CHECKED>(normalised.iter().map(|c| c.as_deref()), what)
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

    /// Appends one row whose cells' text is `text`, end to end, each given as
    /// where it ends there, `None` for a cell with no value: copied at once,
    /// and not a cell at a time. The caller has the room
    /// ([`Packed::try_room`]).
    pub(crate) fn push_whole(
        &mut self,
        text: &str,
        cells: impl Iterator<Item = Option<usize>>,
    ) -> Result<()> {
        if text.len() >= ABSENT as usize {
            return Err(Error::new("a row holds more than 2 GB of text"));
        }
        let mut end = 0;
        self.ends.extend(cells.map(|cell| match cell {
            Some(at) => {
                debug_assert!(end <= at as u32 && text.is_char_boundary(at));
                end = at as u32;
                end
            }
            None => end | ABSENT,
        }));
        debug_assert_eq!(end as usize, text.len());
        self.starts.push(self.text.len());
        self.text.push_str(text);
        Ok(())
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
    /// The slots of a table made for `keys` keys.
    fn slots(keys: usize) -> usize {
        let least = keys.saturating_mul(2).saturating_add(1);
        least
            .checked_next_power_of_two()
            .unwrap_or(usize::MAX)
            .max(1024)
    }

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
        let size = Self::slots(keys);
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

    /// Records `row` as the first holder of a key `find` did not find, or
    /// refuses, naming `what`, when the index has no room to grow.
    fn insert(&mut self, hash: u64, row: usize, what: &str) -> Result<()> {
        crate::alloc::push(&mut self.hashes, hash, what)?;
        if self.hashes.len() * 2 > self.slots.len() {
            let size = (self.slots.len() * 2).max(1024);
            self.slots = crate::alloc::filled(0, size, what)?;
            for (r, &h) in self.hashes.iter().enumerate() {
                Self::place(&mut self.slots, h, r);
            }
        } else {
            Self::place(&mut self.slots, hash, row);
        }
        Ok(())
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

/// The most rows a store reads, duplicates included. A row's number is
/// kept in 32 bits -- in the key index as the row plus one, which keeps 0 for
/// an empty slot, in the join's lists and in the duplicate list -- and so is
/// each key's count, so past this a run would answer wrong rather than fail.
/// The bound is `turbo`'s for its own index, refused with its words.
const MOST_ROWS: i64 = u32::MAX as i64 - 1;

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
    /// The rows after a key's first, in file order, and the first's row in
    /// `rows`: they are compared with the other file's as a group.
    later: Packed,
    later_of: Vec<u32>,
    /// Each key's row in `rows`.
    index: KeyIndex,
    total: i64,
    /// What a refusal to grow names: the rows, and the key index.
    what: [&'static str; 2],
    /// Under a stated budget, what it leaves for `later` and the list of
    /// duplicate keys, and what that list holds.
    room: Option<Arc<Later>>,
    listed: u64,
}

/// What a store of `rows` rows of `width` cells and `text` bytes holds, each
/// key on one row, sized once ([`RowStore::within`]).
pub(crate) fn stored(rows: u64, text: u64, width: u64) -> u64 {
    // An end a cell and a start, and the key's count and hash.
    let a_row = width.saturating_mul(4).saturating_add(8 + 4 + 8);
    let slots = KeyIndex::slots(usize::try_from(rows).unwrap_or(usize::MAX)) as u64;
    text.saturating_add(rows.saturating_mul(a_row))
        .saturating_add(slots.saturating_mul(8))
}

/// The most the join's lists of `rows` rows of either file hold: a row
/// removed or added is one of four bytes, and a changed one, of both files,
/// eight. A list doubles as it fills; those of several threads are put
/// together in one that is made beside them. Measured with every one of 1.1M
/// rows different: 1.9 times the rows' own on a thread, 2.5 times on four.
pub(crate) fn joined(rows: u64, threads: usize) -> u64 {
    let times = if threads > 1 { 3 } else { 2 };
    rows.saturating_mul(4 * times)
}

/// The most the rows after their key's first hold, where every one of `rows`
/// is: in buffers that double, the rows, their key's row, and what comparing
/// them as a group takes.
pub(crate) fn later_most(rows: u64, text: u64, width: u64) -> u64 {
    let a_row = width.saturating_mul(4).saturating_add(8 + 4 + GROUPED);
    let once = text.saturating_add(rows.saturating_mul(a_row));
    once.saturating_mul(2)
}

/// The most the list of a file's duplicate keys holds ([`listed`]), where
/// every one of its rows is of one.
pub(crate) fn listed_most(rows: u64, text: u64, key: u64, max_rows: usize) -> u64 {
    let keys = (rows / 2).min(max_rows as u64);
    let a_key = listed((0..key).map(|_| 0)).saturating_add(key * BLOCK);
    (text / 2).saturating_add(keys.saturating_mul(a_key))
}

/// What a row of that list holds of a key whose cells are as long as `cells`
/// says: a value each and the count, in a list of its own.
fn listed(cells: impl Iterator<Item = u64>) -> u64 {
    let of = |held: u64, cell: u64| held + size_of::<Cell>() as u64 + block(cell);
    let row = (size_of::<Vec<Cell>>() + size_of::<Cell>()) as u64;
    cells.fold(row + BLOCK, of)
}

/// The most the C library adds to a block, and what it gives one of `bytes`.
const BLOCK: u64 = 24;

pub(crate) fn block(bytes: u64) -> u64 {
    (bytes.saturating_add(BLOCK) & !15).max(32)
}

/// What comparing a row as one of its key's group takes, for each row after
/// the first: its place in the order of the keys, in the group's lists, and
/// its hash there.
const GROUPED: u64 = 40;

/// The room a stated budget leaves both stores for the rows after their key's
/// first, and the refusal where it is not enough.
pub(crate) struct Later {
    room: u64,
    /// What the run holds beside its stores all the while: the columns' names.
    names: u64,
    taken: AtomicU64,
    said: String,
    hint: String,
}

impl Later {
    pub(crate) fn new(room: u64, names: u64, said: String, hint: String) -> Later {
        Later {
            room,
            names,
            taken: AtomicU64::new(0),
            said,
            hint,
        }
    }

    /// Takes `bytes` of the room. What is over is over in whichever order the
    /// two files' rows come.
    fn take(&self, bytes: u64) -> Result<()> {
        let was = self.taken.fetch_add(bytes, AtomicOrdering::Relaxed);
        if was.saturating_add(bytes) <= self.room {
            return Ok(());
        }
        Err(Error::input(self.said.clone()).with_hint(self.hint.clone()))
    }
}

impl RowStore {
    /// An empty store. Every structure in it grows through a check, so a file
    /// that does not fit is refused naming `what`: its rows (`what[0]`), or
    /// its key index (`what[1]`). The compared columns' names are copied with
    /// a check too: a header's field can be megabytes long.
    ///
    /// `compared` is the store's own copy of the compared names, made by the
    /// caller ([`crate::alloc::names`]) before the files are read.
    pub fn new(opt: &Options, compared: Vec<String>, what: [&'static str; 2]) -> Result<Self> {
        Ok(RowStore {
            key: opt.key.clone(),
            key_size: opt.key.len(),
            max_rows: opt.max_rows,
            rows: Packed::new(opt.key.len() + compared.len()),
            later: Packed::new(opt.key.len() + compared.len()),
            later_of: Vec::new(),
            compared,
            counts: Vec::new(),
            index: KeyIndex::default(),
            total: 0,
            what,
            room: None,
            listed: 0,
        })
    }

    /// Sizes the store once for `rows` rows of `text` bytes in all, as
    /// [`stored`] counts it, for a stated budget; the rows after their key's
    /// first draw on `later`.
    pub(crate) fn within(&mut self, rows: usize, text: usize, later: Arc<Later>) {
        self.index.reserve(rows);
        self.rows.reserve_text(text);
        self.rows.reserve(rows, 0);
        let _ = self.counts.try_reserve(rows);
        self.room = Some(later);
    }

    /// What the rows after their key's first hold ([`later_most`]) with room
    /// for one more of `text` bytes, or with `None` as they are.
    fn later_held(&self, text: Option<usize>) -> u64 {
        let of = |len: usize, cap: usize, more: usize| match text {
            Some(_) if cap - len < more => amortised(len, cap, more),
            _ => cap,
        };
        let later = &self.later;
        let text = of(later.text.len(), later.text.capacity(), text.unwrap_or(0));
        let ends = of(later.ends.len(), later.ends.capacity(), later.width);
        let starts = of(later.starts.len(), later.starts.capacity(), 1);
        let keys = of(self.later_of.len(), self.later_of.capacity(), 1) as u64;
        (text + ends * 4 + starts * 8) as u64 + keys * (4 + GROUPED)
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
        if self.total >= MOST_ROWS {
            return Err(Error::new(format!(
                "too many rows for the 32-bit key index: {} pass {MOST_ROWS}",
                self.what[0]
            )));
        }
        self.total += 1;
        self.rows
            .push_normalised_checked(cells, opt, self.what[0])?;
        let last = self.rows.len() - 1;
        let (rows, ks) = (&self.rows, self.key_size);
        let hash = rows.key_hash(last, ks);
        if let Some(first) = self.index.find(hash, |r| rows.key_eq(r, rows, last, ks)) {
            if let Some(room) = &self.room {
                let with = self.later_held(Some(self.rows.text_of(last).len()));
                room.take(with - self.later_held(None))?;
            }
            self.counts[first] += 1;
            self.later.push_row_of(&self.rows, last)?;
            crate::alloc::push(&mut self.later_of, first as u32, groups::ROWS)?;
            self.rows.pop();
        } else {
            self.index.insert(hash, last, self.what[1])?;
            crate::alloc::push(&mut self.counts, 1, self.what[1])?;
        }
        Ok(())
    }

    /// Row `row`: a key's first by its number in `rows`, the later ones after
    /// all of those, in file order.
    fn row(&self, row: u32) -> (&Packed, usize) {
        match (row as usize).checked_sub(self.rows.len()) {
            None => (&self.rows, row as usize),
            Some(later) => (&self.later, later),
        }
    }

    /// The later rows by their key's first row, then in file order.
    fn by_first(&self) -> Result<Vec<u32>> {
        let mut order = crate::alloc::sized(self.later_of.len(), groups::ROWS)?;
        order.extend(0..self.later_of.len() as u32);
        order.sort_unstable_by_key(|&later| (self.later_of[later as usize], later));
        Ok(order)
    }

    /// The rows of the key whose first is `first`, into `out`, from the later
    /// ones in the order [`RowStore::by_first`] gave.
    fn group(&self, by_first: &[u32], first: u32, out: &mut Vec<u32>) -> Result<()> {
        out.clear();
        crate::alloc::push(out, first, groups::ROWS)?;
        let of = |later: &u32| self.later_of[*later as usize];
        let from = by_first.partition_point(|later| of(later) < first);
        for &later in by_first[from..].iter().take_while(|l| of(l) == first) {
            crate::alloc::push(out, self.rows.len() as u32 + later, groups::ROWS)?;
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
    ///
    /// Ordered as row numbers, and only the rows shown become values: every
    /// duplicated key was copied out first, a `String` a cell, and sorted as
    /// copies.
    pub fn duplicate_section(&mut self) -> Result<Section> {
        let what = "the duplicate keys";
        let dups = self.duplicate_keys() as usize;
        let mut entries: Vec<u32> = crate::alloc::sized(dups, what)?;
        entries.extend(
            self.counts
                .iter()
                .enumerate()
                .filter(|(_, c)| **c > 1)
                .map(|(row, _)| row as u32),
        );
        let (rows, ks) = (&self.rows, self.key_size);
        let shown = in_key_order(&mut entries, self.max_rows, |&x, &y| {
            let (x, y) = (x as usize, y as usize);
            self.counts[y]
                .cmp(&self.counts[x])
                .then_with(|| rows.key_order(x, rows, y, ks))
                .then(x.cmp(&y))
        });
        if let Some(room) = &self.room {
            let cells = |&row: &u32| {
                listed((0..ks).map(|i| {
                    rows.cell_bytes(row as usize, i)
                        .map_or(0, |c| c.len() as u64)
                }))
            };
            let held = shown.iter().map(cells).sum::<u64>() + bytes_of::<u32>(dups) as u64;
            room.take(held)?;
            self.listed = held;
        }
        let mut out: Vec<Vec<Cell>> = crate::alloc::sized(shown.len(), what)?;
        for &row in shown {
            let row = row as usize;
            let mut cells: Vec<Cell> = crate::alloc::sized(ks + 1, what)?;
            for i in 0..ks {
                cells.push(Cell::Value(crate::alloc::val(rows.cell(row, i), what)?));
            }
            cells.push(Cell::Count(i64::from(self.counts[row])));
            out.push(cells);
        }

        let mut cols = self.key.clone();
        cols.push("count".to_string());
        Ok(Section {
            cols,
            rows: out,
            truncated: dups > self.max_rows,
        })
    }

    /// The compared column names this store was built for.
    pub fn compared(&self) -> &[String] {
        &self.compared
    }
}

/// Sorts `list` by `cmp` far enough that its first `keep` entries are the
/// least, in order, and returns them: what a capped list shows. `cmp` must
/// be a total order (a row number as its last key makes it one).
fn in_key_order<T>(list: &mut [T], keep: usize, cmp: impl Fn(&T, &T) -> Ordering) -> &[T] {
    if keep < list.len() {
        list.select_nth_unstable_by(keep, &cmp);
        list[..keep].sort_unstable_by(cmp);
        &list[..keep]
    } else {
        list.sort_unstable_by(cmp);
        list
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

/// The full outer join of two stores on the composite key, as row numbers.
///
/// The report's rows and the export files are made from these. The join
/// copied every added, removed and changed row out of the stores first, a
/// `String` a cell and both whole sides of each changed row, with no refusal:
/// under a heap limit that copy was where the engine aborted, and it was most
/// of what a run held beside the stores. A row costs four or
/// eight bytes here, in lists grown through [`crate::alloc`], and only the
/// rows the report shows are copied out, packed ([`Join::into_packed`]); the export
/// files are written from the stores ([`Join::export`]).
pub struct Join<'s> {
    a: &'s RowStore,
    b: &'s RowStore,
    counts: Counts,
    columns: Vec<ColumnStat>,
    /// A's rows whose key B lacks, in key order: all of them for an export,
    /// else the report's cap and one more.
    removed: Vec<u32>,
    /// B's rows whose key A lacks, the same.
    added: Vec<u32>,
    /// Matched rows that differ, A's row and B's, the same.
    changed: Vec<(u32, u32)>,
}

/// What `native` holds besides the report's lists, for a stated budget's
/// [`ReportRoom`], counted from what it holds: each store's rows, counts and
/// key index as allocated, its list of duplicate keys, the join's lists of
/// rows (`beside`), the columns' names, the program's own and what the allocator kept of the reading ([`room::Base`]). Nothing
/// without a stated budget.
fn stores_base(stores: [&RowStore; 2], beside: u64, opt: &Options) -> room::Base {
    if crate::memory::stated(opt.memory).is_none() {
        return room::Base::default();
    }
    let (rows, held) = stores.iter().fold((0u64, beside), |(rows, held), store| {
        let index = (store.index.slots.capacity() + store.index.hashes.capacity()) * 8;
        let later = store.later.held() + store.later_of.capacity() * 4;
        let bytes = store.rows.held() + later + store.counts.capacity() * 4 + index;
        (
            rows.saturating_add(store.rows.len() as u64),
            held.saturating_add(bytes as u64 + store.listed),
        )
    });
    let names = stores[0].room.as_ref().map_or(0, |room| room.names);
    let held = held.saturating_add(names);
    let input = |store: &RowStore| crate::memory::Input::Text {
        rows: store.rows.len() as u64,
        fewest: store.rows.len() as u64,
        columns: store.rows.width() as u64,
        bytes: store.rows.bytes_text() as u64,
    };
    room::Base::of(rows, held).planned(
        [input(stores[0]), input(stores[1])],
        crate::Engine::Native,
        opt,
    )
}

/// The full outer join of two stores on the composite key.
pub fn join<'s>(a: &'s RowStore, b: &'s RowStore, opt: &Options) -> Result<Join<'s>> {
    let key_size = opt.key.len();
    let nc = a.compared.len();

    // Each A row's match is looked up in B's index and its cells compared on
    // their own, so contiguous ranges of rows are joined at once and their
    // parts put together in order. Nearly all of the time is waiting on
    // memory -- B's rows are visited in A's order -- which is what threads
    // overlap. The lists are sorted by key below, so the order the parts
    // arrive in cannot show.
    let ways = if a.rows.len().max(b.rows.len()) < 1 << 16 {
        1
    } else {
        opt.thread_budget().max(1)
    };
    let by_first = [a.by_first()?, b.by_first()?];
    let parts = in_ranges(a.rows.len(), ways, |range| {
        join_range(a, b, &by_first, opt, range)
    });
    let added_parts = in_ranges(b.rows.len(), ways, |range| {
        let mut added = Vec::new();
        for rb in range {
            let hash = b.rows.key_hash(rb, key_size);
            if a.index
                .find(hash, |r| a.rows.key_eq(r, &b.rows, rb, key_size))
                .is_none()
            {
                crate::alloc::push(&mut added, rb as u32, "the added rows")?;
            }
        }
        Ok(added)
    });

    let mut changed_per = crate::alloc::filled(0i64, nc, TALLIES)?;
    let mut blanked_per = crate::alloc::filled(0i64, nc, TALLIES)?;
    let mut filled_per = crate::alloc::filled(0i64, nc, TALLIES)?;
    let mut changed_parts = Vec::with_capacity(parts.len());
    let mut removed_parts = Vec::with_capacity(parts.len());
    let (mut matched, mut changed_dup_keys) = (0i64, 0i64);
    for part in parts {
        let part = part?;
        changed_dup_keys += part.changed_dup_keys;
        for i in 0..nc {
            changed_per[i] += part.changed_per[i];
            blanked_per[i] += part.blanked_per[i];
            filled_per[i] += part.filled_per[i];
        }
        changed_parts.push(part.changed);
        removed_parts.push(part.removed);
        matched += part.matched;
    }
    let mut changed = concat(changed_parts, "the changed rows")?;
    let mut removed = concat(removed_parts, "the removed rows")?;
    let mut added = concat(
        added_parts.into_iter().collect::<Result<Vec<_>>>()?,
        "the added rows",
    )?;

    let columns = crate::alloc::tallies(&a.compared, &changed_per, &blanked_per, &filled_per)?;

    // An export writes every row in key order; a report shows the first
    // `max_rows`, so only those, and one more to say the cap was reached,
    // need be put in order.
    let ordered = if opt.export_dir.is_some() {
        usize::MAX
    } else {
        opt.max_rows.saturating_add(1)
    };
    let (ar, br) = (&a.rows, &b.rows);
    in_key_order(&mut removed, ordered, |&x, &y| {
        ar.key_order(x as usize, ar, y as usize, key_size)
            .then(x.cmp(&y))
    });
    in_key_order(&mut added, ordered, |&x, &y| {
        br.key_order(x as usize, br, y as usize, key_size)
            .then(x.cmp(&y))
    });
    in_key_order(&mut changed, ordered, |&(x, _), &(y, _)| {
        let ((ax, i), (ay, j)) = (a.row(x), a.row(y));
        ax.key_order(i, ay, j, key_size).then(x.cmp(&y))
    });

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
        changed_dup_keys,
    };

    Ok(Join {
        a,
        b,
        counts,
        columns,
        removed,
        added,
        changed,
    })
}

impl Join<'_> {
    /// Writes the uncapped export files, a row at a time from the stores.
    pub fn export(&self, dir: &ExportDir, opt: &Options, compared: &[String]) -> Result<()> {
        let row = ExportHeader::row(&opt.key, compared);
        let (a, b) = (&self.a.rows, &self.b.rows);
        write_rows(dir, "added.csv", row, self.added.iter().copied(), |r, i| {
            b.cell(r as usize, i)
        })?;
        write_rows(
            dir,
            "removed.csv",
            row,
            self.removed.iter().copied(),
            |r, i| a.cell(r as usize, i),
        )?;
        // A changed row is its key, then each compared column's A and B values.
        let key_size = opt.key.len();
        write_rows(
            dir,
            "changed.csv",
            ExportHeader::changed(&opt.key, compared),
            self.changed.iter().copied(),
            |(ra, rb), i| {
                let ((a, ra), (b, rb)) = (self.a.row(ra), self.b.row(rb));
                match i.checked_sub(key_size) {
                    None => a.cell(ra, i),
                    Some(m) if m / 2 < compared.len() && m % 2 == 0 => a.cell(ra, key_size + m / 2),
                    Some(m) if m / 2 < compared.len() => b.cell(rb, key_size + m / 2),
                    Some(_) => None,
                }
            },
        )
    }

    /// The report's share of the join, still packed: the rows each section
    /// shows, and one more where there are more, copied out of the stores as
    /// the stores hold them, the text of a row and an end per cell. The
    /// report is written from these, and the stores can go before it is.
    ///
    /// They were made values first, a `String` a cell in a `Vec` a row, the
    /// stores still held: for a 100,000-row file against 10,000, the 50,001
    /// removed rows of 20 cells took 44 MB that way (malloc's own overhead
    /// on a million small blocks 18 MB more), against about 14 MB packed.
    ///
    /// No row is kept when the caller asked for none (`row_lists`): only a
    /// report shows them.
    pub fn into_packed(self, opt: &Options, compared: &[String]) -> Result<PackedReport> {
        let (a, b) = (self.a, self.b);
        let key_size = a.key_size;
        let cap = opt.max_rows;
        // The cap and one more, which says it was reached: the lists are in
        // order at least that far, all the way for an export.
        let shown = |n: usize| {
            if opt.row_lists {
                n.min(cap.saturating_add(1))
            } else {
                0
            }
        };
        // Under a stated budget the lists' rows are counted as they are held,
        // beside the stores ([`ReportRoom`]).
        let lists =
            self.removed.capacity() * 4 + self.added.capacity() * 4 + self.changed.capacity() * 8;
        let room = ReportRoom::of(
            opt,
            stores_base([a, b], lists as u64, opt),
            0,
            Lists::Doubling(HELD_ROWS_16),
            [false; 3],
        );
        let room = room.as_ref();
        let mut removed = Capped::new(cap, false, REMOVED, a.rows.width()).within(room);
        for &r in &self.removed[..shown(self.removed.len())] {
            removed.hold_row_of(&a.rows, r as usize)?;
        }
        removed.set_total(self.counts.removed);
        let mut added = Capped::new(cap, false, ADDED, b.rows.width()).within(room);
        for &r in &self.added[..shown(self.added.len())] {
            added.hold_row_of(&b.rows, r as usize)?;
        }
        added.set_total(self.counts.added);
        let mut changed = Capped::changed(cap, key_size).within(room);
        // The compared columns of a changed row that differ, reused row to row.
        let mut differing: Vec<u32> = crate::alloc::sized(a.compared.len(), CHANGED[0])?;
        for &(ra, rb) in &self.changed[..shown(self.changed.len())] {
            let ((ar, ra), (br, rb)) = (a.row(ra), b.row(rb));
            differing.clear();
            for i in 0..a.compared.len() {
                let c = key_size + i;
                let (x, y) = (ar.cell(ra, c), br.cell(rb, c));
                if x != y && differs_text(x, y, opt) {
                    differing.push(i as u32);
                }
            }
            changed.hold_changed_of(ar, ra, br, rb, key_size, &differing)?;
        }
        changed.set_total(self.counts.changed);
        if let Some(room) = room {
            room.check()?;
        }
        PackedReport::new(
            self.counts,
            self.columns,
            [changed, added, removed],
            &opt.key,
            compared,
        )
    }
}

/// The parts' lists end to end, in part order.
fn concat<T>(mut parts: Vec<Vec<T>>, what: &str) -> Result<Vec<T>> {
    let total: usize = parts.iter().map(Vec::len).sum();
    let Some(first) = parts.first_mut() else {
        return Ok(Vec::new());
    };
    let mut all = std::mem::take(first);
    let more = total - all.len();
    crate::alloc::grow(&mut all, more, what)?;
    for part in parts.into_iter().skip(1) {
        all.extend(part);
    }
    Ok(all)
}

/// What a refused tally of the columns says it was for.
const TALLIES: &str = crate::alloc::COLUMN_TALLIES;

/// What one range of A's rows contributes to the join.
struct Part {
    changed_per: Vec<i64>,
    blanked_per: Vec<i64>,
    filled_per: Vec<i64>,
    changed: Vec<(u32, u32)>,
    removed: Vec<u32>,
    matched: i64,
    changed_dup_keys: i64,
}

/// Rows held as the text of their cells, compared as a group: `at` says where
/// a row of A's (or of B's) is held.
pub(crate) struct CellRows<'o, L> {
    pub(crate) at: L,
    pub(crate) key_size: usize,
    pub(crate) opt: &'o Options,
}

impl<'s, L: Fn(bool, u32) -> (&'s Packed, usize)> CellRows<'_, L> {
    /// The cell's number, where the tolerance applies to it.
    fn number(&self, rows: &Packed, row: usize, i: usize) -> Option<f64> {
        if self.opt.tolerance > 0.0 {
            as_number(rows.cell(row, i))
        } else {
            None
        }
    }
}

impl<'s, L: Fn(bool, u32) -> (&'s Packed, usize)> Rows for CellRows<'_, L> {
    fn same(&mut self, a: u32, b: u32) -> bool {
        let ((a, ra), (b, rb)) = ((self.at)(true, a), (self.at)(false, b));
        (self.key_size..a.width()).all(|i| {
            a.cell_bytes(ra, i) == b.cell_bytes(rb, i)
                || !differs_text(a.cell(ra, i), b.cell(rb, i), self.opt)
        })
    }

    fn hash(&mut self, of_a: bool, row: u32) -> u64 {
        let (rows, row) = (self.at)(of_a, row);
        let keys = keyhash::keys();
        (self.key_size..rows.width()).fold(keys.start, |h, i| {
            let kind = |n: u64| keyhash::word(h, n, keys.mul);
            match rows.cell_bytes(row, i) {
                None => kind(1),
                Some(_) if self.number(rows, row, i).is_some() => kind(2),
                Some(v) => normal::hash(v, kind(3), keys.mul, self.opt),
            }
        })
    }

    fn carries(&self) -> bool {
        self.opt.tolerance <= 0.0
    }

    fn tolerance(&self) -> f64 {
        self.opt.tolerance
    }

    fn numbers(&mut self, of_a: bool, row: u32, out: &mut Vec<Option<f64>>) -> Result<()> {
        let (rows, row) = (self.at)(of_a, row);
        crate::alloc::room(out, rows.width() - self.key_size, groups::ROWS)?;
        out.extend((self.key_size..rows.width()).map(|i| self.number(rows, row, i)));
        Ok(())
    }
}

/// `by_first` is each store's later rows ([`RowStore::by_first`]).
fn join_range(
    a: &RowStore,
    b: &RowStore,
    by_first: &[Vec<u32>; 2],
    opt: &Options,
    rows: Range<usize>,
) -> Result<Part> {
    let key_size = opt.key.len();
    let nc = a.compared.len();
    let mut out = Part {
        changed_per: crate::alloc::filled(0, nc, TALLIES)?,
        blanked_per: crate::alloc::filled(0, nc, TALLIES)?,
        filled_per: crate::alloc::filled(0, nc, TALLIES)?,
        changed: Vec::new(),
        removed: Vec::new(),
        matched: 0,
        changed_dup_keys: 0,
    };
    let repeats = by_first.iter().any(|later| !later.is_empty());
    let (mut group_a, mut group_b) = (Vec::new(), Vec::new());
    for ra in rows {
        let hash = a.rows.key_hash(ra, key_size);
        let found = b
            .index
            .find(hash, |r| b.rows.key_eq(r, &a.rows, ra, key_size));
        let Some(rb) = found else {
            crate::alloc::push(&mut out.removed, ra as u32, "the removed rows")?;
            continue;
        };
        out.matched += 1;

        // The two rows compared: the key's one in each file, or the ones that
        // are left of its group.
        let mut differ = false;
        let mut pair = (ra as u32, rb as u32);
        if repeats && (a.counts[ra] > 1 || b.counts[rb] > 1) {
            a.group(&by_first[0], ra as u32, &mut group_a)?;
            b.group(&by_first[1], rb as u32, &mut group_b)?;
            let mut rows = CellRows {
                at: |of_a, row| if of_a { a.row(row) } else { b.row(row) },
                key_size,
                opt,
            };
            let key = || groups::named((0..key_size).map(|i| a.rows.cell(ra, i)));
            let settled = groups::settle(&mut rows, &group_a, &group_b)?;
            let Some(left) = settled.pair(&group_a, &group_b, key)? else {
                continue;
            };
            pair = left;
            differ = true;
            out.changed_dup_keys += 1;
        }
        let ((ar, ra), (br, rb)) = (a.row(pair.0), b.row(pair.1));
        for i in 0..nc {
            // Equal text is never a difference, with or without a tolerance.
            if ar.cell_bytes(ra, key_size + i) == br.cell_bytes(rb, key_size + i) {
                continue;
            }
            let (x, y) = (ar.cell(ra, key_size + i), br.cell(rb, key_size + i));
            if differs_text(x, y, opt) {
                if y.is_none() {
                    out.blanked_per[i] += 1;
                }
                if x.is_none() {
                    out.filled_per[i] += 1;
                }
                out.changed_per[i] += 1;
                differ = true;
            }
        }
        if differ {
            crate::alloc::push(&mut out.changed, pair, "the changed rows")?;
        }
    }
    Ok(out)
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

    /// Rows are counted by the room their buffers will take, before they are
    /// held and once no more are: the room a store then has.
    #[test]
    fn rows_are_counted_by_the_room_a_store_takes_for_them() {
        let of = |rows: &Packed| (rows.held(), rows.len());
        for (cells, long) in [(1, 0), (3, 2), (3, 40), (7, 1), (20, 300)] {
            let mut from = Packed::new(cells);
            for long in [long * 3, long] {
                let cell = "x".repeat(long);
                from.push(vec![Some(cell.as_str()); cells]).unwrap();
            }
            let (mut held, mut rooms) = (Packed::new(cells), Rooms::default());
            for round in 1..4 {
                for row in 0..500 * round {
                    let one = usize::from(row % 5 != 0);
                    assert!(held.try_push_row_of(&from, one));
                    rooms = rooms.and_row(from.row_raw(one).1.len(), cells);
                    let counted = (rooms.bytes(), rooms.rows());
                    assert_eq!(counted, of(&held), "{cells} cells of {long}, row {row}");
                }
                held.clear();
                rooms = rooms.emptied();
                assert_eq!((rooms.bytes(), rooms.rows()), of(&held));
            }
        }
    }

    /// A store takes rows up to the most a 32-bit row number holds with the
    /// key index's +1, and refuses the next, as `turbo` does, rather than
    /// wrap a row number and answer wrong. Four billion rows are not read
    /// here: the count is set at the bound.
    #[test]
    fn a_store_refuses_the_row_past_the_32_bit_key_index() {
        let opt = Options {
            key: vec!["k".to_string()],
            ..Options::default()
        };
        let mut store = RowStore::new(&opt, vec!["v".to_string()], ["the A file's rows", "index"])
            .expect("store");
        store.add([Some("1"), Some("x")], &opt).unwrap();
        store.total = MOST_ROWS - 1;
        store.add([Some("2"), Some("y")], &opt).unwrap();
        assert_eq!(store.rows(), i64::from(u32::MAX) - 1);
        let e = store.add([Some("3"), Some("z")], &opt).unwrap_err();
        assert_eq!(
            e.to_string(),
            "too many rows for the 32-bit key index: the A file's rows pass 4294967294"
        );
        // Refused before anything was taken: the store is as it was.
        assert_eq!((store.rows(), store.unique_keys()), (MOST_ROWS, 2));
        // The largest row number the bound allows still fits the index's slot.
        let last = (MOST_ROWS - 1) as usize;
        assert_eq!(
            KeyIndex::slot(0, last) & 0xFFFF_FFFF,
            u64::from(u32::MAX) - 1
        );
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
