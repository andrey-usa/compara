//! The rows of a repeated key, compared as a group ([`groups`]) where the
//! files hold them.
//!
//! The insertion of each index notes the rows that repeat a key ([`word`]).
//! Once both indexes are made, a key that is in both files, and in one of them
//! more than once, is settled here, and the join passes over it. Nothing is
//! asked of a pair without one.

use super::*;
use crate::columns::as_number;
use crate::groups;

/// A row that repeats the key at position `key` of its index, as a word:
/// ordered by key, then by row.
pub(super) fn word(key: usize, row: i32) -> u64 {
    (key as u64) << 32 | u64::from(row as u32)
}

/// The position and the row of a [`word`].
pub(super) fn parts(word: u64) -> (usize, i32) {
    ((word >> 32) as usize, word as u32 as i32)
}

/// The rows of A and of B that repeat a key, taken out of the two indexes.
#[derive(Default)]
pub(super) struct Repeats {
    a: Vec<u64>,
    b: Vec<u64>,
}

impl Repeats {
    /// Both files' rows, as the insertion noted them: A's taken from its index,
    /// and B's.
    pub(super) fn of(ai: &mut RowIndex, b: Vec<u64>) -> Repeats {
        let a = std::mem::take(&mut ai.later);
        Repeats { a, b }
    }

    /// The same rows once more.
    pub(super) fn copied(&self) -> Result<Repeats> {
        let copy = |list: &Vec<u64>| -> Result<Vec<u64>> {
            let mut out = alloc::sized(list.len(), groups::ROWS)?;
            out.extend_from_slice(list);
            Ok(out)
        };
        Ok(Repeats {
            a: copy(&self.a)?,
            b: copy(&self.b)?,
        })
    }

    /// A's rows.
    pub(super) fn in_a(&self) -> impl ExactSizeIterator<Item = i32> {
        self.a.iter().map(|&later| parts(later).1)
    }

    fn held(&self) -> u64 {
        ((self.a.capacity() + self.b.capacity()) * size_of::<u64>()) as u64
    }

    /// The most rows a key can have in both files together: those of the key
    /// that repeats most in each. Both lists are in order.
    fn longest(&self) -> usize {
        let of = |list: &[u64]| {
            let keys = list.chunk_by(|&x, &y| parts(x).0 == parts(y).0);
            1 + keys.map(<[u64]>::len).max().unwrap_or(0)
        };
        of(&self.a) + of(&self.b)
    }
}

/// The rows in `list`, which is in order, that repeat the key at `key`.
fn run_of(list: &[u64], key: usize) -> &[u64] {
    let from = list.partition_point(|&later| parts(later).0 < key);
    run_at(&list[from..], key)
}

/// The rows that `list` begins with of those that repeat the key at `key`.
fn run_at(list: &[u64], key: usize) -> &[u64] {
    let rows = list.iter().take_while(|&&later| parts(later).0 <= key);
    &list[..rows.count()]
}

/// What the keys came to that are in both files and more than once in one.
#[derive(Default)]
pub(super) struct Groups {
    /// The first row of each in A, in file order: the join passes over them.
    pub(super) firsts: Vec<i32>,
    /// Their counts and tallies, and the pairs shown of those that differ.
    pub(super) parts: Vec<Part>,
    /// The most bytes held at once while they were compared, counted from
    /// what the groups take: the same on every run.
    pub(super) most: u64,
}

impl Groups {
    /// The runs of `keys`, rows in file order, between the groups' first ones.
    pub(super) fn between<'g>(
        &'g self,
        keys: &'g [i32],
    ) -> impl Iterator<Item = std::ops::Range<usize>> + 'g {
        let from = keys.first().map_or(0, |&first| {
            self.firsts.partition_point(|&group| group < first)
        });
        let last = keys.last().copied().unwrap_or(-1);
        let groups = self.firsts[from..].iter().take_while(move |&&g| g <= last);
        // The end of the keys ends the last run, as a group would.
        let ends = groups
            .map(|group| keys.partition_point(|key| key < group))
            .chain(std::iter::once(keys.len()));
        ends.scan(0, |from, to| {
            let run = *from..to;
            *from = to + 1;
            Some(run)
        })
    }
}

/// The rows that repeat a key which one task looks at, at the least.
const TASK: usize = 1 << 12;

/// The tasks a file's list is cut into while they are shorter than the join's:
/// each has tallies of its own, a few words a column, so they are as few as
/// the join's are on a long list.
const TASKS: usize = 64;

/// The rows that repeat a key which one task looks at, of `rows` in all.
fn task_of(rows: usize) -> usize {
    rows.div_ceil(TASKS).clamp(TASK, JOIN_CHUNK)
}

/// The rows of a group past which it is compared alone under a stated budget,
/// so that what the threads hold at once is a count and not a matter of time.
const LARGE: usize = 1 << 14;

/// The run's budget, as a group's lists are weighed against it: beside either
/// of two counts of what the run holds, as each bounds it.
pub(super) struct Weighed {
    /// What it holds now, and what the allocator may have kept: the lists are
    /// made in that before they need more.
    pub(super) base: room::Base,
    /// The most it held until now, where that was counted before the reading,
    /// for two threads fewer ([`super::plan_text`]). Nothing was given back
    /// that this does not have, so the lists are on top.
    pub(super) swept: Option<room::Base>,
    pub(super) keep_16: u64,
}

/// What a row of a group takes in the lists it is compared by: its place and
/// its hash.
const LISTED: usize = size_of::<u32>() + groups::HASHED;

impl Weighed {
    /// Refuses the run where the budget does not hold `bytes` of the groups'
    /// own lists at once, naming one that holds those of any group.
    fn weigh(&self, ctx: &JoinCtx, repeats: &Repeats, bytes: u64) -> Result<()> {
        let threads = ctx.opt.thread_budget() as u64;
        let floor = |bytes: u64| {
            let need = |(base, threads)| {
                room::ReportRoom::floor_need(ctx.opt, base, threads, self.keep_16)
            };
            let now = (self.base.joined(bytes), threads);
            let swept = self
                .swept
                .map(|base| (base.and(bytes), threads.saturating_sub(2)));
            let (base, threads) = swept.filter(|&by| need(by) < need(now)).unwrap_or(now);
            room::ReportRoom::floor(
                ctx.opt,
                base,
                threads,
                self.keep_16,
                "turbo",
                "both files' key indexes, the rows of the key that repeats most, and the program \
                 and its threads",
                None,
            )
            .map(|_| ())
        };
        floor(bytes).or_else(|refused| {
            let rows = repeats.longest();
            let mut lists = (rows * size_of::<u32>()) as u64 + groups::hashed_bytes(rows);
            if !carries(ctx) {
                lists += groups::matching_bytes(rows);
            }
            floor(bytes.max(lists)).and(Err(refused))
        })
    }
}

/// What a task made: its part, A's first rows, and the most bytes that one of
/// its groups took, the smaller ones and the [`LARGE`] ones apart.
struct Settled {
    part: Part,
    firsts: Vec<i32>,
    most: [u64; 2],
}

/// Compares the rows of every key that is in both files and more than once in
/// one of them. `ai` is A's index, which the fused join's context has not.
pub(super) fn settle(
    ctx: &JoinCtx,
    ai: &RowIndex,
    seen: &[AtomicU64],
    mut repeats: Repeats,
    threads: usize,
    mut weighed: Weighed,
) -> Result<Groups> {
    if repeats.a.is_empty() && repeats.b.is_empty() {
        return Ok(Groups::default());
    }
    repeats.a.sort_unstable();
    repeats.b.sort_unstable();
    if crate::memory::stated(ctx.opt.memory).is_some() {
        // Of the groups that are not weighed one by one, one a thread.
        let small = (repeats.longest().min(LARGE) * LISTED * threads) as u64;
        // Beside what the allocator may have kept alone, a few rows that repeat
        // a key would refuse a budget that was named, and holds.
        let more = weighed.swept.is_some()
            || repeats.held().saturating_add(small) > weighed.base.held / 16;
        weighed.base = weighed.base.and(repeats.held());
        weighed.swept = weighed.swept.map(|swept| swept.and(repeats.held()));
        // What a report or an export lists is weighed next, with
        // [`Groups::most`] beside it, and names a budget for them all. The
        // join inside A's sweep that was picked for the machine is weighed
        // here too: past the budget the ordinary join takes over, and the
        // run would have held more than it was given before that.
        if more && (!ctx.keep_picks || (ai.swept && !super::fused_forced())) {
            weighed.weigh(ctx, &repeats, small)?;
        }
    }
    let kinds = kinds(ctx)?;
    let sizes = [&repeats.a, &repeats.b].map(|list| task_of(list.len()));
    let tasks = [(&repeats.a, sizes[0]), (&repeats.b, sizes[1])];
    let tasks = tasks.map(|(list, size)| list.len().div_ceil(size));
    let alone = std::sync::Mutex::new(());
    let one = |task: usize| -> Result<Settled> {
        let (of_a, at, size) = match task.checked_sub(tasks[0]) {
            None => (true, task * sizes[0], sizes[0]),
            Some(task) => (false, task * sizes[1], sizes[1]),
        };
        let mut rows = GroupRows {
            ctx,
            ai,
            kinds: &kinds,
            scratch: RowScratch::new(ctx.width, ctx.runs.as_ref().map_or(0, Runs::len))?,
            at: [None; 2],
            spans_of: None,
            met: None,
            keys: [
                alloc::filled(ABSENT, ctx.key_size, ROW_SCRATCH)?,
                alloc::filled(ABSENT, ctx.key_size, ROW_SCRATCH)?,
            ],
            weighed: &weighed,
            repeats: &repeats,
            beside: 0,
            most: 0,
        };
        let mut out = Settled {
            part: Part::blank(ctx.nc)?,
            firsts: Vec::new(),
            most: [0; 2],
        };
        let own = if of_a { &repeats.a } else { &repeats.b };
        let (mut group_a, mut group_b) = (Vec::new(), Vec::new());
        let mut from = at;
        // A key's rows are its first one's task.
        if let Some(before) = at.checked_sub(1) {
            from += run_at(&own[at..], parts(own[before]).0).len();
        }
        while from < own.len().min(at + size) {
            let key = parts(own[from]).0;
            let run = run_at(&own[from..], key);
            from += run.len();
            let first = if of_a { ai } else { ctx.bi }.first_row[key];
            let Some(mut mate) = rows.likely(of_a, first) else {
                continue;
            };
            let run_there = |mate: i32| -> &[u64] {
                let (index, list) = if of_a {
                    (ctx.bi, &repeats.b)
                } else {
                    (ai, &repeats.a)
                };
                let found = index.first_row.binary_search(&mate);
                found.map_or(&[], |key| run_of(list, key))
            };
            let mut other = run_there(mate);
            // A's repeats have led to it.
            if !of_a && !other.is_empty() && rows.one_key(mate, first) {
                continue;
            }
            if !rows.confirmed(of_a, first, mate) {
                match rows.other_of(of_a, first) {
                    Some(row) => mate = row,
                    None => continue,
                }
                other = run_there(mate);
                if !of_a && !other.is_empty() {
                    continue;
                }
            }
            let ((first_a, run_a), (first_b, run_b)) = if of_a {
                ((first, run), (mate, other))
            } else {
                ((mate, other), (first, run))
            };
            let large = run_a.len() + run_b.len() >= LARGE;
            let _alone = (large && crate::memory::stated(ctx.opt.memory).is_some()).then(|| {
                alone
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
            });
            for (group, first, run) in [
                (&mut group_a, first_a, run_a),
                (&mut group_b, first_b, run_b),
            ] {
                group.clear();
                alloc::grow(group, 1 + run.len(), groups::ROWS)?;
                group.push(first as u32);
                group.extend(run.iter().map(|&later| parts(later).1 as u32));
            }
            rows.beside = ((group_a.capacity() + group_b.capacity()) * size_of::<u32>()) as u64;
            rows.most = rows.beside;
            settle_one(&mut rows, &group_a, &group_b, seen, &mut out)?;
            out.most[usize::from(large)] = out.most[usize::from(large)].max(rows.most);
            if large {
                (group_a, group_b) = (Vec::new(), Vec::new());
            }
        }
        settle_picks(ctx, &mut out.part)?;
        Ok(out)
    };
    let next = AtomicUsize::new(0);
    // A place for each task's outcome, asked for before the threads begin: a
    // list that one of them grew could not be refused.
    let mut done: Vec<std::sync::OnceLock<Result<Settled>>> =
        alloc::sized(tasks[0] + tasks[1], groups::ROWS)?;
    done.resize_with(tasks[0] + tasks[1], Default::default);
    on_threads::<()>(threads, || {
        loop {
            let task = next.fetch_add(1, Ordering::Relaxed);
            let Some(place) = done.get(task) else {
                return Vec::new();
            };
            let _ = place.set(one(task));
        }
    });

    let mut groups = Groups::default();
    let mut most = [0; 2];
    for settled in done.into_iter().filter_map(|place| place.into_inner()) {
        let settled = settled?;
        most = [0, 1].map(|i| settled.most[i].max(most[i]));
        alloc::grow(&mut groups.firsts, settled.firsts.len(), groups::ROWS)?;
        groups.firsts.extend(settled.firsts);
        alloc::push(&mut groups.parts, settled.part, groups::ROWS)?;
    }
    groups.firsts.sort_unstable();
    let firsts = (groups.firsts.capacity() * size_of::<i32>()) as u64;
    groups.most = repeats.held() + firsts + most[0] * threads as u64 + most[1];
    Ok(groups)
}

/// Compares one group, `a` its rows in A and `b` in B, into `out`.
fn settle_one(
    rows: &mut GroupRows,
    a: &[u32],
    b: &[u32],
    seen: &[AtomicU64],
    out: &mut Settled,
) -> Result<()> {
    let ctx = rows.ctx;
    alloc::push(&mut out.firsts, a[0] as i32, groups::ROWS)?;
    let part = &mut out.part;
    part.matched += 1;
    mark_seen(seen, b[0] as i32);
    let settled = groups::settle(rows, a, b)?;
    let named = || {
        let mut key = RowText::default();
        match key.push_key(ctx.a, rows.ai, a[0] as i32, ctx.key_size, ctx.opt) {
            Ok(()) => groups::named(key.cells(0, ctx.key_size)),
            Err(_) => String::from("(too long to show)"),
        }
    };
    let Some((x, y)) = settled.pair(a, b, named)? else {
        return Ok(());
    };
    part.changed_total += 1;
    part.changed_dup_keys += 1;
    let from = rows.read(true, x);
    rows.read(false, y);
    // They may be equal: one file has the row once more.
    join_cells(ctx, part, &rows.scratch, from, y as i32);
    if ctx.keep_picks {
        let (row, mate) = (x as i32, y as i32);
        take_pick(
            ctx,
            &mut part.changed,
            &mut part.changed_keys,
            &mut part.refused,
            Pick { row, mate },
            from as usize,
            CHANGED_PICKS,
        );
    }
    Ok(())
}

/// Per compared column, whether two of its cells may be compared as numbers
/// and as times by their value: what [`Typed::of_pair`] makes of any two rows.
fn kinds(ctx: &JoinCtx) -> Result<Vec<[bool; 2]>> {
    let mut kinds = alloc::filled([false; 2], ctx.nc, STORED)?;
    if ctx.nc == 0 {
        return Ok(kinds);
    }
    for typed in [&ctx.a.stored.typed, &ctx.b.stored.typed] {
        // A run of rows after another ([`Stored`]).
        for (i, typed) in typed.iter().enumerate() {
            let kind = &mut kinds[i % ctx.nc];
            kind[0] |= *typed == Typed::Number;
            kind[1] |= *typed == Typed::Instant;
        }
    }
    Ok(kinds)
}

/// The two files' rows, read as the join reads them.
struct GroupRows<'c> {
    ctx: &'c JoinCtx<'c>,
    ai: &'c RowIndex,
    kinds: &'c [[bool; 2]],
    /// The fields of a row of A's and one of B's, and which rows those are.
    scratch: RowScratch,
    at: [Option<u32>; 2],
    /// The row of A whose spans `scratch` has ([`Runs::of_row`]).
    spans_of: Option<u32>,
    /// The two rows last shown to be the same as they were found.
    met: Option<(u32, u32)>,
    /// The key fields of a row of each file, for [`GroupRows::one_key`].
    keys: [Vec<Field>; 2],
    weighed: &'c Weighed,
    repeats: &'c Repeats,
    /// What the group's lists of rows take, beside those [`groups`] makes.
    beside: u64,
    /// The most bytes the group took.
    most: u64,
}

/// [`Rows::carries`](groups::Rows::carries) for the rows of a join.
fn carries(ctx: &JoinCtx) -> bool {
    ctx.opt.tolerance <= 0.0 && !ctx.a.slab.json_text() && !ctx.by_row()
}

impl GroupRows<'_> {
    /// Reads row `row` of A or of B into `scratch`, unless it is there, and
    /// says where it is.
    fn read(&mut self, of_a: bool, row: u32) -> u64 {
        let (side, index, fields) = if of_a {
            (self.ctx.a, self.ai, &mut self.scratch.fa)
        } else {
            (self.ctx.b, self.ctx.bi, &mut self.scratch.fb)
        };
        let from = index.row_at.get(row as usize);
        let at = &mut self.at[usize::from(!of_a)];
        if *at != Some(row) {
            side.fields_at(from, fields);
            *at = Some(row);
        }
        from
    }

    /// Whether the two rows' bytes alone show that they agree, as the join asks
    /// before it reads a cell ([`join_row`]). `false` says nothing of them.
    fn proved(&mut self, a: u32, b: u32) -> bool {
        let ctx = self.ctx;
        let (of_a, of_b) = (ctx.a.slab.data(), ctx.b.slab.data());
        let span = |index: &RowIndex, row: u32, data: &[u8]| {
            let from = index.row_at.get(row as usize) as usize;
            (from, row_end(index, row as i32, data.len()))
        };
        if let Some((delimiter, commas)) = ctx.guard {
            let (from, end) = span(self.ai, a, of_a);
            let Some(runs) = &ctx.runs else {
                return guard_span(of_a, from, end, delimiter, commas).is_some_and(|len| {
                    let bytes = &of_a[from..from + len];
                    ctx.bi.row_matches(ctx.b, b as i32, bytes, delimiter)
                });
            };
            let spans = &mut self.scratch.spans;
            if self.spans_of != Some(a) {
                let whole = runs.of_row(of_a, from, end, delimiter, spans);
                self.spans_of = whole.then_some(a);
            }
            let (lo, hi) = span(ctx.bi, b, of_b);
            return self.spans_of.is_some() && runs.matches(of_a, spans, of_b, lo, hi, delimiter);
        }
        let Some(parser) = ctx.a.parser().filter(|_| ctx.json_proof) else {
            return false;
        };
        let ((from, end), (lo, hi)) = (span(self.ai, a, of_a), span(ctx.bi, b, of_b));
        json_rows_match_at(parser, of_a, from, end, of_b, lo, hi)
    }

    /// The other file's first row with the hash of the key of `first`, a row of
    /// A or of B: nearly always one of that key ([`GroupRows::confirmed`]).
    fn likely(&self, of_a: bool, first: i32) -> Option<i32> {
        let (own, other) = if of_a {
            (self.ai, self.ctx.bi)
        } else {
            (self.ctx.bi, self.ai)
        };
        let hash = own.row_hash[first as usize];
        let check = own.row_check[first as usize];
        // A walk of its own: asked of the join's lookup too, it cost that one
        // 15 instructions a row.
        let mut slot = other.slot(hash);
        loop {
            let word = other.table[slot];
            if word == EMPTY_SLOT {
                return None;
            }
            if other.tag_is(word, hash) {
                let row = other.first_row[other.pos_of(word)];
                if other.row_hash[row as usize] == hash && other.row_check[row as usize] == check {
                    return Some(row);
                }
            }
            slot = other.next(slot);
        }
    }

    /// The other file's first row with the key of `first`, whose fields are
    /// read already.
    fn other_of(&mut self, of_a: bool, first: i32) -> Option<i32> {
        let ctx = self.ctx;
        let RowScratch { fa, fb, .. } = &mut self.scratch;
        let (from, own, to, other, fields, probe) = if of_a {
            (ctx.a, self.ai, ctx.b, ctx.bi, fa, fb)
        } else {
            (ctx.b, ctx.bi, ctx.a, self.ai, fb, fa)
        };
        // The lookup leaves the fields of some row there.
        self.at[usize::from(of_a)] = None;
        let found = other.lookup(
            to,
            &from.slab,
            Some(fields),
            own.row_hash[first as usize],
            own.row_check[first as usize],
            ctx.key_size,
            ctx.opt,
            None,
            probe,
        );
        found.map(|(row, _)| row)
    }

    /// Whether A's row `a` and B's `b` have one key, reading no more of them.
    fn one_key(&mut self, a: i32, b: i32) -> bool {
        let ctx = self.ctx;
        let [mine, theirs] = &mut self.keys;
        self.ai.keys_of(ctx.a, a, ctx.key_size, mine);
        ctx.bi.keys_of(ctx.b, b, ctx.key_size, theirs);
        let mut fields = mine.iter().zip(&*theirs);
        fields.all(|(&x, &y)| same(&ctx.a.slab, x, &ctx.b.slab, y, ctx.opt))
    }

    /// Whether `first` and `mate`, [`GroupRows::likely`]'s row, have one key.
    /// By their bytes where those are alike, and then the two rows are the
    /// same; else by the fields, which telling the rows apart reads anyway.
    fn confirmed(&mut self, of_a: bool, first: i32, mate: i32) -> bool {
        let (a, b) = if of_a { (first, mate) } else { (mate, first) };
        if self.proved(a as u32, b as u32) {
            self.met = Some((a as u32, b as u32));
            return true;
        }
        self.read(true, a as u32);
        self.read(false, b as u32);
        let ctx = self.ctx;
        let keys = self.scratch.fa.iter().zip(&self.scratch.fb);
        let mut keys = keys.take(ctx.key_size);
        keys.all(|(&x, &y)| same(&ctx.a.slab, x, &ctx.b.slab, y, ctx.opt))
    }

    /// The slab and the compared fields of the row last read.
    fn cells(&self, of_a: bool) -> (&Slab, &[Field]) {
        let (side, fields) = if of_a {
            (self.ctx.a, &self.scratch.fa)
        } else {
            (self.ctx.b, &self.scratch.fb)
        };
        (&side.slab, &fields[self.ctx.key_size..])
    }
}

/// The number the tolerance compares a cell as, if it is one.
fn number(slab: &Slab, f: Field, opt: &Options) -> Option<f64> {
    if opt.tolerance <= 0.0 || plain_absent(f) {
        return None;
    }
    as_number(std::str::from_utf8(&normalised(slab, f, opt)).ok())
}

impl groups::Rows for GroupRows<'_> {
    fn same(&mut self, a: u32, b: u32) -> bool {
        // Two rows that are read already are told by their fields.
        if self.met == Some((a, b)) || self.at != [Some(a), Some(b)] && self.proved(a, b) {
            return true;
        }
        let (from, mate) = (self.read(true, a), self.read(false, b));
        let ctx = self.ctx;
        let by_row = ctx.by_row().then(|| ctx.stored_at(from, mate));
        let ((sa, fa), (sb, fb)) = (self.cells(true), self.cells(false));
        fa.iter().zip(fb).enumerate().all(|(i, (&x, &y))| {
            same_as_written(sa, x, sb, y) || {
                let kind = by_row
                    .as_ref()
                    .map_or_else(|| ctx.typed[i], |typed| typed(i));
                !cell_changed(kind, sa, x, sb, y, ctx.opt)
            }
        })
    }

    /// Each cell by the reading that joins it with the most others: whichever
    /// makes two cells equal, they hash alike.
    fn hash(&mut self, of_a: bool, row: u32) -> u64 {
        self.read(of_a, row);
        let opt = self.ctx.opt;
        let keys = keyhash::keys();
        let normalise = normal::rewrites(opt);
        let (slab, fields) = self.cells(of_a);
        let json_text = slab.json_text();
        fields
            .iter()
            .zip(self.kinds)
            .fold(keys.start, |h, (&f, kind)| {
                if number(slab, f, opt).is_some() {
                    return keyhash::word(h, 1, keys.mul);
                }
                if kind.contains(&true) && !plain_absent(f) {
                    let value = normalised(slab, f, opt);
                    let by = |may: bool, kind: Typed| {
                        may.then(|| kind.hash_value(&value, h, keys.mul)).flatten()
                    };
                    let hashed = by(kind[0], Typed::Number).or_else(|| by(kind[1], Typed::Instant));
                    if let Some(h) = hashed {
                        return h;
                    }
                }
                hash_field(slab, f, opt, normalise, json_text, h, keys.mul)
            })
    }

    /// Not where a cell may equal two others that are not equal: a JSON value
    /// is the text that spells it and the string of that text is it too, and a
    /// column of files that store it otherwise goes by the row.
    fn carries(&self) -> bool {
        carries(self.ctx)
    }

    fn tolerance(&self) -> f64 {
        self.ctx.opt.tolerance
    }

    fn numbers(&mut self, of_a: bool, row: u32, out: &mut Vec<Option<f64>>) -> Result<()> {
        self.read(of_a, row);
        let (slab, fields) = self.cells(of_a);
        alloc::room(out, fields.len(), groups::ROWS)?;
        out.extend(fields.iter().map(|&f| number(slab, f, self.ctx.opt)));
        Ok(())
    }

    fn holds(&mut self, bytes: u64) -> Result<()> {
        let bytes = bytes + self.beside;
        self.most = self.most.max(bytes);
        // Few enough to go uncounted before they are taken.
        if bytes < (LARGE * size_of::<u64>()) as u64 {
            return Ok(());
        }
        self.weighed.weigh(self.ctx, self.repeats, bytes)
    }
}
