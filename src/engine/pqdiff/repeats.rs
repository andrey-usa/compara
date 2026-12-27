//! The rows of a repeated key, compared as a group ([`crate::groups`]) a
//! column at a time.
//!
//! No row is ever held whole. Each row of a group has a class, one for the
//! whole group at first, and every compared column splits the classes whose
//! rows it tells apart, while it is in memory for the pairs of rows anyway.
//! After the last column two rows are one exactly where their class is, so
//! nothing rests on a hash, and a group takes a few bytes a row however many
//! columns there are. What a group that differs shows is known only then: its
//! cells come from a copy of the groups' cells where that is small, and from
//! the columns read again where it is not ([`Kept`]).
//!
//! Within a tolerance equality does not carry over from row to row, and there
//! are no classes: the groups' rows are paired off from that copy
//! ([`Whole`]), which the run then cannot do without.

use super::*;
use crate::columns::as_number;
use crate::groups;
use std::sync::OnceLock;

/// The rows of groups that one lock covers.
const CHUNK: usize = 1 << 13;

/// The rows of every key that is in both files and more than once in one.
pub(super) struct Repeats {
    /// Each group's rows in A and in B, group after group, each in file order.
    pub(super) a: Vec<i32>,
    pub(super) b: Vec<i32>,
    /// Where each group begins in `a` and in `b`, and where the last one ends.
    starts: Vec<(u32, u32)>,
    chunks: Vec<Chunk>,
}

struct Chunk {
    /// The first of its groups, and how many there are.
    first: usize,
    groups: usize,
    /// For each row of its groups, A's of a group before B's, the place in the
    /// group of the first row of its class: itself, or one before it.
    leads: Mutex<Vec<u32>>,
}

/// The rows `list`, in order, has for the key that `first` is the first of.
fn run_of(list: &[u64], first: i32, n: usize) -> impl Iterator<Item = i32> + '_ {
    let from = match n {
        0 => 0,
        _ => list.partition_point(|&later| later >> 32 < first as u64),
    };
    list[from..from + n]
        .iter()
        .map(|&later| later as u32 as i32)
}

/// A bit for each row of a file, set for those that a row of `later` repeats
/// the key of.
fn firsts(ix: &Index, later: &[u64]) -> Result<Vec<u64>> {
    let mut bits = alloc::filled(0u64, ix.rows as usize / 64 + 1, groups::ROWS)?;
    for first in later.iter().map(|&later| (later >> 32) as usize) {
        bits[first >> 6] |= 1 << (first & 63);
    }
    Ok(bits)
}

impl Repeats {
    /// Takes the groups out of the matched pairs, `pa` and `pb`, and the lists
    /// of repeating rows out of the indexes. `None` where there is no group.
    pub(super) fn of(
        ai: &mut Index,
        bi: &mut Index,
        pa: &mut Vec<i32>,
        pb: &mut Vec<i32>,
    ) -> Result<Option<Repeats>> {
        let mut later_a = std::mem::take(&mut ai.later);
        let mut later_b = std::mem::take(&mut bi.later);
        if later_a.is_empty() && later_b.is_empty() {
            return Ok(None);
        }
        // The pairs of a key that repeats, by a bit for each row that is the
        // first of one: nearly every pair is none, and is asked no more.
        let (in_a, in_b) = (firsts(ai, &later_a)?, firsts(bi, &later_b)?);
        let has = |bits: &[u64], row: i32| bits[row as usize >> 6] >> (row & 63) & 1 != 0;
        let mut at: Vec<u32> = Vec::new();
        for (p, (&x, &y)) in pa.iter().zip(&*pb).enumerate() {
            if has(&in_a, x) | has(&in_b, y) {
                alloc::push(&mut at, p as u32, groups::ROWS)?;
            }
        }
        drop((in_a, in_b));
        if at.is_empty() {
            return Ok(None);
        }
        let more = |ix: &Index, row: i32| ix.extra.get(row as usize).map_or(0, |&n| n as usize);
        let groups = at.len();
        let (mut rows_a, mut rows_b) = (groups, groups);
        for &p in &at {
            rows_a += more(ai, pa[p as usize]);
            rows_b += more(bi, pb[p as usize]);
        }
        later_a.sort_unstable();
        later_b.sort_unstable();
        let mut out = Repeats {
            a: alloc::sized(rows_a, groups::ROWS)?,
            b: alloc::sized(rows_b, groups::ROWS)?,
            starts: alloc::sized(groups + 1, groups::ROWS)?,
            chunks: Vec::new(),
        };
        // Each run of the pairs between two of these moves up over them.
        let mut kept = at[0] as usize;
        for (g, &p) in at.iter().enumerate() {
            let p = p as usize;
            let (x, y) = (pa[p], pb[p]);
            out.starts.push(out.ends());
            out.a.push(x);
            out.a.extend(run_of(&later_a, x, more(ai, x)));
            out.b.push(y);
            out.b.extend(run_of(&later_b, y, more(bi, y)));
            let run = p + 1..at.get(g + 1).map_or(pa.len(), |&next| next as usize);
            pa.copy_within(run.clone(), kept);
            pb.copy_within(run.clone(), kept);
            kept += run.len();
        }
        out.starts.push(out.ends());
        pa.truncate(kept);
        pb.truncate(kept);
        let (mut first, mut rows) = (0, 0);
        for g in 0..groups {
            rows += out.rows_of(g).len();
            if rows >= CHUNK || g + 1 == groups {
                let leads = Mutex::new(alloc::filled(0, rows, groups::ROWS)?);
                let groups = g + 1 - first;
                let chunk = Chunk {
                    first,
                    groups,
                    leads,
                };
                alloc::push(&mut out.chunks, chunk, groups::ROWS)?;
                (first, rows) = (g + 1, 0);
            }
        }
        Ok(Some(out))
    }

    fn ends(&self) -> (u32, u32) {
        (self.a.len() as u32, self.b.len() as u32)
    }

    /// What the groups hold.
    pub(super) fn bytes(&self) -> u64 {
        // A row's own four bytes and its class's.
        let rows = 8 * (self.a.len() + self.b.len());
        (rows + self.starts.len() * size_of::<(u32, u32)>()) as u64
    }

    fn rows_of(&self, group: usize) -> GroupRows<'_> {
        let ((a, b), (to_a, to_b)) = (self.starts[group], self.starts[group + 1]);
        GroupRows {
            a: &self.a[a as usize..to_a as usize],
            b: &self.b[b as usize..to_b as usize],
        }
    }

    /// Splits the classes whose rows column `c` tells apart. Columns may come
    /// in any order and at once: each begins at a chunk of its own, and the
    /// classes come out the same.
    pub(super) fn split(&self, c: usize, cells: &Cells2<'_>) -> Result<()> {
        // The rows of a group that are not their class's first in this column.
        let mut apart: Vec<u32> = Vec::new();
        for k in 0..self.chunks.len() {
            let chunk = &self.chunks[(c + k) % self.chunks.len()];
            let mut leads = chunk.leads.lock().unwrap_or_else(|e| e.into_inner());
            let mut leads = leads.as_mut_slice();
            for group in chunk.first..chunk.first + chunk.groups {
                let rows = self.rows_of(group);
                let (own, rest) = std::mem::take(&mut leads).split_at_mut(rows.len());
                leads = rest;
                if cells.alike(&rows, own) {
                    continue;
                }
                apart.clear();
                for (i, &lead) in own.iter().enumerate() {
                    if lead as usize != i && !cells.same(rows.at(lead as usize), rows.at(i)) {
                        alloc::push(&mut apart, i as u32, groups::ROWS)?;
                    }
                }
                // Those of one class before, and of one value now, side by
                // side, the first in the group first: it leads them.
                apart.sort_unstable_by(|&i, &j| {
                    let class = own[i as usize].cmp(&own[j as usize]);
                    let value = || cells.order(rows.at(i as usize), rows.at(j as usize));
                    class.then_with(value).then(i.cmp(&j))
                });
                let mut last: Option<(u32, u32)> = None;
                for &i in &apart {
                    let class = own[i as usize];
                    let lead = match last {
                        Some((was, lead))
                            if was == class
                                && cells.same(rows.at(lead as usize), rows.at(i as usize)) =>
                        {
                            lead
                        }
                        _ => i,
                    };
                    last = Some((class, lead));
                    own[i as usize] = lead;
                }
            }
        }
        Ok(())
    }

    /// Once every column is read: of each group that differs the two rows
    /// shown, by their places in `a` and `b`, group after group. By the
    /// classes, or from the rows held `whole` where there are none.
    pub(super) fn differing(
        &self,
        threads: usize,
        whole: Option<&Whole<'_, '_>>,
    ) -> Result<Vec<(i32, i32)>> {
        let n = self.chunks.len();
        let of_chunk = |k: usize| -> Result<Vec<(i32, i32)>> {
            let chunk = &self.chunks[k];
            let leads = chunk.leads.lock().unwrap_or_else(|e| e.into_inner());
            let mut leads = leads.as_slice();
            let (mut out, mut others) = (Vec::new(), Vec::new());
            for group in chunk.first..chunk.first + chunk.groups {
                let ((a, b), (to_a, to_b)) = (self.starts[group], self.starts[group + 1]);
                let (own_a, rest) = leads.split_at((to_a - a) as usize);
                let (own_b, rest) = rest.split_at((to_b - b) as usize);
                leads = rest;
                let shown = match whole {
                    Some(whole) => whole.settle(a..to_a, b..to_b, self.a[a as usize])?,
                    None => {
                        let x = first_left(own_a, own_b, &mut others)?;
                        let y = first_left(own_b, own_a, &mut others)?;
                        let place = |at: Option<usize>| at.unwrap_or(0) as u32;
                        (x.is_some() || y.is_some()).then(|| (a + place(x), b + place(y)))
                    }
                };
                if let Some((x, y)) = shown {
                    alloc::push(&mut out, (x as i32, y as i32), groups::ROWS)?;
                }
            }
            Ok(out)
        };
        let each = on_lanes(n, threads.clamp(1, n), |k| k, of_chunk)?;
        let mut out = alloc::sized(each.iter().map(Vec::len).sum(), groups::ROWS)?;
        each.iter().for_each(|shown| out.extend_from_slice(shown));
        Ok(out)
    }
}

/// The first row of a group in one file, its rows' classes `own`, that has no
/// partner once each is paired with one of its class among `other`: as
/// [`groups::Settled`] has it. `counts` is scratch.
fn first_left(own: &[u32], other: &[u32], counts: &mut Vec<u32>) -> Result<Option<usize>> {
    let n = own.len() + other.len();
    counts.clear();
    alloc::room(counts, n, groups::ROWS)?;
    counts.resize(n, 0);
    for &lead in other {
        counts[lead as usize] += 1;
    }
    Ok(own.iter().position(|&lead| {
        let more = &mut counts[lead as usize];
        let none = *more == 0;
        *more = more.saturating_sub(1);
        none
    }))
}

/// One group's rows, A's before B's.
struct GroupRows<'r> {
    a: &'r [i32],
    b: &'r [i32],
}

impl GroupRows<'_> {
    fn len(&self) -> usize {
        self.a.len() + self.b.len()
    }

    /// The row at a place in the group: whether it is A's, and which.
    #[inline]
    fn at(&self, place: usize) -> (bool, usize) {
        match self.a.get(place) {
            Some(&row) => (true, row as usize),
            None => (false, self.b[place - self.a.len()] as usize),
        }
    }
}

/// One compared column of both files, any two cells of which can be told
/// apart, of one file or of both, as the pass over the pairs tells two.
/// Never under a tolerance.
pub(super) struct Cells2<'c> {
    pub(super) a: &'c Col<'c>,
    pub(super) b: &'c Col<'c>,
    pub(super) way: &'c Way,
    pub(super) opt: &'c Options,
}

impl Cells2<'_> {
    fn side(&self, of_a: bool) -> &Col<'_> {
        if of_a { self.a } else { self.b }
    }

    #[inline]
    fn id(&self, (of_a, row): (bool, usize), amap: &[i32], bmap: &[i32]) -> i32 {
        let k = self.side(of_a).c.index[row];
        let map = if of_a { amap } else { bmap };
        if k < 0 { -1 } else { map[k as usize] }
    }

    /// A word, and whether the row has one.
    #[inline]
    fn word(&self, (of_a, row): (bool, usize)) -> Option<[u8; 8]> {
        let words = self.side(of_a).c.words.as_ref()?;
        (!words.is_null(row)).then(|| words.values[row])
    }

    #[inline]
    fn look(&self, (of_a, row): (bool, usize)) -> Look<'_> {
        self.side(of_a).at(row)
    }

    #[inline]
    fn same(&self, x: (bool, usize), y: (bool, usize)) -> bool {
        match self.way {
            Way::Coded { amap, bmap } => self.id(x, amap, bmap) == self.id(y, amap, bmap),
            Way::Words => self.word(x) == self.word(y),
            Way::Bytes if !self.a.rewritten(self.opt) => self.look(x).bytes == self.look(y).bytes,
            _ => self.order(x, y).is_eq(),
        }
    }

    /// Whether each of a group's rows has the value of the one it is led by,
    /// told at one go for a group of a few rows: most columns tell none apart.
    /// `false` says nothing.
    #[inline]
    fn alike(&self, rows: &GroupRows<'_>, leads: &[u32]) -> bool {
        const MOST: usize = 16;
        /// The rows' values, A's before B's, against each other's.
        #[inline(always)]
        fn one<T: Copy + Default + PartialEq>(
            rows: &GroupRows<'_>,
            leads: &[u32],
            of_a: impl Fn(usize) -> T,
            of_b: impl Fn(usize) -> T,
        ) -> bool {
            let mut values = [T::default(); MOST];
            let (a, b) = values[..rows.len()].split_at_mut(rows.a.len());
            for (value, &row) in a.iter_mut().zip(rows.a) {
                *value = of_a(row as usize);
            }
            for (value, &row) in b.iter_mut().zip(rows.b) {
                *value = of_b(row as usize);
            }
            let mut led = leads.iter().zip(&values);
            led.all(|(&lead, value)| values.get(lead as usize) == Some(value))
        }
        if rows.len() > MOST {
            return false;
        }
        let (a, b) = (&self.a.c, &self.b.c);
        match (self.way, &a.words, &b.words) {
            (Way::Coded { amap, bmap }, ..) => {
                let id = |k: i32, map: &[i32]| if k < 0 { -1 } else { map[k as usize] };
                let (of_a, of_b) = (|r| id(a.index[r], amap), |r| id(b.index[r], bmap));
                one(rows, leads, of_a, of_b)
            }
            (Way::Words, Some(x), Some(y)) => {
                let word = |w: &parquet::Words, r: usize| (w.values[r], w.is_null(r));
                one(rows, leads, |r| word(x, r), |r| word(y, r))
            }
            _ => false,
        }
    }

    /// An order of the cells in which two are equal exactly where they are one
    /// value.
    fn order(&self, x: (bool, usize), y: (bool, usize)) -> Ordering {
        match self.way {
            Way::Coded { amap, bmap } => self.id(x, amap, bmap).cmp(&self.id(y, amap, bmap)),
            Way::Words => self.word(x).cmp(&self.word(y)),
            // A null has no bytes, as an empty value.
            Way::Bytes if !self.a.rewritten(self.opt) => self.look(x).bytes.cmp(self.look(y).bytes),
            Way::Bytes | Way::Unlike => {
                let [x, y] = [x, y].map(|at| normalised(self.look(at), self.opt));
                normal::order(&x, &y, self.opt)
            }
        }
    }
}

/// The groups' own cells of the compared columns, copied while each is in
/// memory, so that showing the groups that differ reads no column again: the
/// places of their values, where those lie in the file as they are.
/// Only as many as `room` has bytes for: the rest are read again.
pub(super) struct Kept<'m> {
    room: Mutex<u64>,
    /// None at all where no copy is asked for: of thousands of columns the
    /// places alone are megabytes.
    columns: Vec<OnceLock<Copied<'m>>>,
}

/// One column's cells at [`Repeats::a`] and at [`Repeats::b`].
pub(super) type Copied<'m> = (Col<'m>, Col<'m>);

impl<'m> Kept<'m> {
    /// What a column's place takes, before anything is copied to it.
    pub(super) const PLACE: u64 = size_of::<OnceLock<Copied<'_>>>() as u64;

    pub(super) fn new(columns: usize, room: u64) -> Result<Self> {
        Ok(Kept {
            room: Mutex::new(room),
            columns: listed(columns, (0..columns).map(|_| OnceLock::new()))?,
        })
    }

    /// Copies column `c`'s cells if there is room, and says what they take:
    /// `None` where there is none.
    pub(super) fn keep(&self, c: usize, rows: &Repeats, a: &Col<'m>, b: &Col<'m>) -> Option<u64> {
        let place = self.columns.get(c)?;
        let bytes = a.bytes_at(&rows.a) + b.bytes_at(&rows.b);
        {
            let mut room = self.room.lock().unwrap_or_else(|e| e.into_inner());
            *room = room.checked_sub(bytes)?;
        }
        let copied = (a.taken(&rows.a).ok()?, b.taken(&rows.b).ok()?);
        place.set(copied).ok().map(|()| bytes)
    }

    /// Column `c`'s copy, `None` where it had no room.
    pub(super) fn at(&self, c: usize) -> Option<&Copied<'m>> {
        self.columns.get(c)?.get()
    }
}

/// The groups' rows, every compared column of them copied: what pairs them off
/// within a tolerance. A row is its place in [`Repeats::a`] or in `b`.
pub(super) struct Whole<'c, 'm> {
    pub(super) columns: &'c Kept<'m>,
    pub(super) opt: &'c Options,
    /// Told what a group's own lists take in all: an error stops there.
    pub(super) holds: &'c (dyn Fn(u64) -> Result<()> + Sync),
    /// The key of a row of A, for a refusal's words.
    pub(super) key: &'c (dyn Fn(i32) -> String + Sync),
}

impl Whole<'_, '_> {
    /// The rows shown of the group whose rows are at `a` and at `b`, if it
    /// differs. `first` is its first row in A.
    fn settle(
        &self,
        a: std::ops::Range<u32>,
        b: std::ops::Range<u32>,
        first: i32,
    ) -> Result<Option<(u32, u32)>> {
        let list = |places: std::ops::Range<u32>| -> Result<Vec<u32>> {
            let mut out = alloc::sized(places.len(), groups::ROWS)?;
            out.extend(places);
            Ok(out)
        };
        let (a, b) = (list(a)?, list(b)?);
        groups::settle(&mut { self }, &a, &b)?.pair(&a, &b, || (self.key)(first))
    }

    /// A row's cell in each compared column.
    fn cells(&self, of_a: bool, row: u32) -> impl Iterator<Item = Look<'_>> {
        let copies = self.columns.columns.iter().filter_map(OnceLock::get);
        copies.map(move |(a, b)| if of_a { a } else { b }.at(row as usize))
    }

    fn number(&self, cell: &[u8]) -> Option<f64> {
        as_number(std::str::from_utf8(cell).ok())
    }
}

impl groups::Rows for &Whole<'_, '_> {
    /// As [`ask_options`] tells two cells that are not stored alike.
    fn same(&mut self, a: u32, b: u32) -> bool {
        self.cells(true, a).zip(self.cells(false, b)).all(|(x, y)| {
            x.kind == y.kind && x.null == y.null && x.bytes == y.bytes
                || !normal::differ(&normalised(x, self.opt), &normalised(y, self.opt), self.opt)
        })
    }

    fn hash(&mut self, of_a: bool, row: u32) -> u64 {
        let keys = keyhash::keys();
        self.cells(of_a, row).fold(keys.start, |h, cell| {
            let cell = normalised(cell, self.opt);
            if self.number(&cell).is_some() {
                keyhash::word(h, 1, keys.mul)
            } else {
                normal::hash(&cell, h, keys.mul, self.opt)
            }
        })
    }

    fn carries(&self) -> bool {
        false
    }

    fn tolerance(&self) -> f64 {
        self.opt.tolerance
    }

    fn numbers(&mut self, of_a: bool, row: u32, out: &mut Vec<Option<f64>>) -> Result<()> {
        alloc::room(out, self.columns.columns.len(), groups::ROWS)?;
        out.extend(
            self.cells(of_a, row)
                .map(|cell| self.number(&normalised(cell, self.opt))),
        );
        Ok(())
    }

    fn holds(&mut self, bytes: u64) -> Result<()> {
        (self.holds)(bytes)
    }
}

impl<'m> Col<'m> {
    /// Whether [`Col::taken`] copies the dictionary, and for each row its place
    /// there: less than a cell a row where the dictionary is no longer.
    fn by_dictionary(&self, rows: &[i32]) -> bool {
        self.c.dictionary && self.c.dict.len() <= rows.len()
    }

    /// What [`Col::taken`] holds.
    fn bytes_at(&self, rows: &[i32]) -> u64 {
        // Values that lie in the file stay there.
        let text = |slices: &mut dyn Iterator<Item = parquet::Slice>| match self.c.owned.is_empty()
        {
            true => 0,
            false => slices.map(parquet::Slice::length).sum(),
        };
        let slice = size_of::<parquet::Slice>();
        (if self.c.words.is_some() {
            slice * rows.len()
        } else if self.by_dictionary(rows) {
            let dict = &self.c.dict;
            size_of_val(rows) + slice * dict.len() + text(&mut dict.iter().copied())
        } else {
            slice * rows.len() + text(&mut rows.iter().map(|&r| self.slice_at(r as usize)))
        }) as u64
    }

    /// The cells at `rows`, in that order, as a column of their own.
    fn taken(&self, rows: &[i32]) -> Result<Col<'m>> {
        let mut c = parquet::Column::default();
        if let Some(words) = &self.c.words {
            let mut taken = parquet::Words::default();
            alloc::grow(&mut taken.values, rows.len(), groups::ROWS)?;
            taken
                .values
                .extend(rows.iter().map(|&r| words.values[r as usize]));
            if !words.nulls.is_empty() {
                taken.nulls = alloc::filled(0, rows.len().div_ceil(64), groups::ROWS)?;
                for (i, &r) in rows.iter().enumerate() {
                    taken.nulls[i >> 6] |= u64::from(words.is_null(r as usize)) << (i & 63);
                }
            }
            c.words = Some(taken);
        } else if self.by_dictionary(rows) {
            c.dictionary = true;
            c.index = alloc::sized(rows.len(), groups::ROWS)?;
            c.index
                .extend(rows.iter().map(|&r| self.c.index[r as usize]));
            (c.dict, c.owned) = self.copied(self.c.dict.iter().copied())?;
        } else {
            let slices = rows.iter().map(|&r| self.slice_at(r as usize));
            (c.values, c.owned) = self.copied(slices)?;
        }
        Ok(Col {
            c,
            map: self.map,
            kind: self.kind,
        })
    }

    /// `slices`, values of this column, with their bytes where the column holds
    /// those itself: the ones in the file are read there.
    fn copied(
        &self,
        slices: impl ExactSizeIterator<Item = parquet::Slice> + Clone,
    ) -> Result<(Vec<parquet::Slice>, Vec<u8>)> {
        let mut values = alloc::sized(slices.len(), groups::ROWS)?;
        if self.c.owned.is_empty() {
            values.extend(slices);
            return Ok((values, Vec::new()));
        }
        let bytes = slices.clone().map(parquet::Slice::length).sum();
        let mut owned = alloc::sized(bytes, groups::ROWS)?;
        values.extend(slices.map(|s| {
            let at = owned.len() as u64;
            owned.extend_from_slice(look(&self.c.owned, s).bytes);
            match s.is_null() {
                true => s,
                false => parquet::Slice::at(at, s.length() as u32),
            }
        }));
        Ok((values, owned))
    }
}
