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

    /// What [`Groups::taken_back`] takes at the most, but for the groups' first
    /// rows.
    pub(super) fn taken_back(&self) -> u64 {
        (self.a.len() * size_of::<i32>()) as u64
    }

    /// Whether both lists may be held once more while they are sorted: under a
    /// budget they are not, so that none has to count it, nor near a heap limit.
    fn spare(&self, opt: &Options) -> bool {
        let far = |room: u64| room / 8 >= self.held();
        crate::memory::stated(opt.memory).is_none() && crate::memory::headroom().is_none_or(far)
    }

    /// Puts both lists in order on `threads` threads: in place, or where there is
    /// room to `spare` by a copy of each, in less time. `keys` is how many keys
    /// each file has.
    fn sort(&mut self, threads: usize, spare: bool, keys: [usize; 2]) {
        let lists = [&mut self.a, &mut self.b].into_iter().zip(keys);
        let lists = std::sync::Mutex::new(lists);
        let parts = on_threads(threads.min(2), || {
            let mut parts = Vec::new();
            while let Some((list, keys)) = next_of(&lists) {
                match spare.then(|| counted(list, keys)).flatten() {
                    Some(sorted) => *list = sorted,
                    None => parts.extend(by_key(list)),
                }
            }
            parts
        });
        let parts = std::sync::Mutex::new(parts.into_iter());
        on_threads::<()>(threads, || {
            while let Some(part) = next_of(&parts) {
                part.sort_unstable();
            }
            Vec::new()
        });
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

/// What `queue` gives next, to one of the threads that empty it.
fn next_of<T>(queue: &std::sync::Mutex<impl Iterator<Item = T>>) -> Option<T> {
    queue
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .next()
}

/// The rows past which a list is parted before it is sorted ([`by_key`]).
const PARTED: usize = 1 << 14;

/// The parts of a list that is parted: few enough that a pass over it writes to
/// no more places than a CPU's nearest cache and its page table hold.
const PARTS: usize = 256;

/// The rows of `list` in order, in a list of their own: counted by blocks of
/// keys, of which there are `keys`, then each written once, to its block. The
/// insertion notes them in file order: where that is seen and a block is one key,
/// nothing is left to sort. `None` for a list that is short or in order, or where
/// there is no room.
fn counted(list: &[u64], keys: usize) -> Option<Vec<u64>> {
    if list.len() < PARTED || list.is_sorted() {
        return None;
    }
    // About four rows a block or more.
    let shift = keys.div_ceil(list.len() / 4).next_power_of_two();
    let shift = shift.trailing_zeros();
    let block = |later: u64| parts(later).0 >> shift;
    let blocks = keys.div_ceil(1 << shift);
    let mut next: Vec<u32> = alloc::tried(blocks + 1)?;
    next.resize(blocks + 1, 0);
    let (mut rising, mut before) = (true, -1);
    for &later in list {
        let row = parts(later).1;
        rising &= before < row;
        before = row;
        next[block(later) + 1] += 1;
    }
    let mut at = 0;
    for next in &mut next {
        at += *next;
        *next = at;
    }
    let mut out: Vec<u64> = alloc::tried(list.len())?;
    out.resize(list.len(), 0);
    for &later in list {
        let to = &mut next[block(later)];
        out[*to as usize] = later;
        *to += 1;
    }
    if shift > 0 || !rising {
        let mut from = 0;
        for &end in &next[..blocks] {
            out[from..end as usize].sort_unstable();
            from = end as usize;
        }
    }
    Some(out)
}

/// Moves the rows of `list` so that each part has the keys between those of the
/// parts beside it, and gives the parts that are still to be sorted: none of a
/// list in order. One pass, in place, where a sort of it all makes one for each
/// doubling of its length, on one thread.
fn by_key(list: &mut [u64]) -> Vec<&mut [u64]> {
    if list.is_sorted() {
        return Vec::new();
    }
    if list.len() < PARTED {
        return vec![list];
    }
    let most = list.iter().fold(0, |most, &later| most.max(parts(later).0));
    let shift = (usize::BITS - most.leading_zeros()).saturating_sub(PARTS.trailing_zeros());
    let part = |later: u64| (parts(later).0 >> shift) % PARTS;
    let mut ends = [0; PARTS];
    list.iter().for_each(|&later| ends[part(later)] += 1);
    let mut next = [0; PARTS];
    let mut at = 0;
    for (next, end) in next.iter_mut().zip(&mut ends) {
        *next = at;
        at += *end;
        *end = at;
    }
    for i in 0..PARTS {
        while next[i] < ends[i] {
            let mut later = list[next[i]];
            // To its place, and on with the row that was there.
            while part(later) != i {
                let to = &mut next[part(later)];
                std::mem::swap(&mut later, &mut list[*to]);
                *to += 1;
            }
            list[next[i]] = later;
            next[i] += 1;
        }
    }
    let (mut rest, mut from) = (list, 0);
    let parts = ends.iter().map(|&end| {
        let (part, after) = std::mem::take(&mut rest).split_at_mut(end - from);
        (rest, from) = (after, end);
        part
    });
    parts.filter(|part| part.len() > 1).collect()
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

/// Where in a list, which is in order, the rows of each block of keys begin: a
/// key's rows are found without a search of the whole list, each step of which
/// is a miss to memory. A search is left inside a block, so that one key's many
/// rows beside others cost no more than that.
struct Blocks {
    /// A place a block, and the list's end after the last.
    from: Vec<u32>,
    /// A block is `1 << shift` keys.
    shift: u32,
}

impl Blocks {
    /// The most that the places of a list of `rows` take ([`Blocks::of`]).
    fn bytes(rows: usize) -> u64 {
        (((rows / 4).max(1) + 1) * size_of::<u32>()) as u64
    }

    fn of(list: &[u64]) -> Result<Blocks> {
        let keys = list.last().map_or(0, |&later| parts(later).0 + 1);
        // At most a quarter as many blocks as rows: a byte a row.
        let shift = keys.div_ceil((list.len() / 4).max(1)).next_power_of_two();
        let shift = shift.trailing_zeros();
        let blocks = keys.div_ceil(1 << shift);
        let mut from = alloc::sized(blocks + 1, groups::ROWS)?;
        for (at, &later) in list.iter().enumerate() {
            while from.len() <= parts(later).0 >> shift {
                from.push(at as u32);
            }
        }
        from.resize(blocks + 1, list.len() as u32);
        Ok(Blocks { from, shift })
    }

    /// Starts the fetch of where the rows of the key at `key` begin.
    fn fetch(&self, key: usize) {
        fetch(&self.from, key >> self.shift);
    }

    /// Starts the fetch of those rows in `list`.
    fn fetch_rows(&self, list: &[u64], key: usize) {
        if let Some(&from) = self.from.get(key >> self.shift) {
            fetch(list, from as usize);
        }
    }

    /// The rows of `list`, which this was made of, that repeat the key at `key`.
    fn run_of<'l>(&self, list: &'l [u64], key: usize) -> &'l [u64] {
        let block = key >> self.shift;
        match self.from.get(block..block + 2) {
            Some(&[from, to]) => run_of(&list[from as usize..to as usize], key),
            _ => &[],
        }
    }
}

/// The keys of B, by position, that A's repeated keys have led to: a bit each.
/// Set by the tasks of A's list, and read once those have ended.
struct Met(Vec<AtomicU64>);

impl Met {
    /// What the bits of so many keys take.
    fn bytes(keys: usize) -> u64 {
        (keys.div_ceil(64) * size_of::<u64>()) as u64
    }

    fn of(keys: usize) -> Result<Met> {
        let words = keys.div_ceil(64);
        let mut bits = alloc::sized(words, groups::ROWS)?;
        bits.resize_with(words, AtomicU64::default);
        Ok(Met(bits))
    }

    fn mark(&self, key: usize) {
        self.0[key >> 6].fetch_or(1 << (key & 63), Ordering::Relaxed);
    }

    fn has(&self, key: usize) -> bool {
        let word = self.0.get(key >> 6);
        word.is_some_and(|word| word.load(Ordering::Relaxed) >> (key & 63) & 1 == 1)
    }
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
    /// The rows of A that the fused sweep joined and that are in a group, or
    /// repeat a key that B has not, in file order: their counts are taken back.
    pub(super) taken_back: Vec<i32>,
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

/// The rows of `run`, which repeat the key that row `first` has, but for those
/// that follow the one before them in the file: they come with it.
fn strewn(first: i32, run: &[u64]) -> impl Iterator<Item = u32> {
    let mut before = first;
    run.iter().filter_map(move |&later| {
        let row = parts(later).1;
        let follows = row == before + 1;
        before = row;
        (!follows).then_some(row as u32)
    })
}

/// The keys a task looks up at once, and the rows of their files past which it
/// takes no more: what they lead to is spread over both files, so each step is a
/// miss to memory, and those of all of them overlap. Few enough that what was
/// fetched for the first is still in the nearest cache for the last.
const AHEAD: usize = 32;

/// A repeated key of the file whose list a task reads, before it is looked up.
struct Ahead<'l> {
    first: i32,
    /// Its other rows there.
    run: &'l [u64],
    /// Where the other file's keys may have it.
    there: Option<usize>,
    /// The rows that repeat it there, where that is B.
    theirs: &'l [u64],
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

/// What a task made: its part, A's first rows, those of them whose key is on
/// one row of B, and the most bytes that one of its groups took, the smaller
/// ones and the [`LARGE`] ones apart.
struct Settled {
    part: Part,
    firsts: Vec<i32>,
    once_in_b: Vec<i32>,
    most: [u64; 2],
}

/// Compares the rows of every key that is in both files and more than once in
/// one of them. `ai` is A's index, which the fused join's context has not.
///
/// `swept` is some after the fused sweep, which joined A's rows already: whether
/// it left out those whose key B repeats ([`super::Repeated`]).
pub(super) fn settle(
    ctx: &JoinCtx,
    ai: &RowIndex,
    seen: &[AtomicU64],
    mut repeats: Repeats,
    threads: usize,
    mut weighed: Weighed,
    swept: Option<bool>,
) -> Result<Groups> {
    if repeats.a.is_empty() && repeats.b.is_empty() {
        return Ok(Groups::default());
    }
    let keys = [ai, ctx.bi].map(|index| index.first_row.len());
    repeats.sort(threads, repeats.spare(ctx.opt), keys);
    // Nothing leads from one file to the other's repeats where either has none.
    let both = !repeats.a.is_empty() && !repeats.b.is_empty();
    let keys = if both { ctx.bi.first_row.len() } else { 0 };
    let left_out = swept == Some(true);
    let a_keys = if left_out { ai.first_row.len() } else { 0 };
    // The two lists, and what leads from A's to B's.
    let mut held = repeats.held() + Met::bytes(a_keys);
    if both {
        held += Met::bytes(keys) + Blocks::bytes(repeats.b.len());
    }
    if crate::memory::stated(ctx.opt.memory).is_some() {
        // Of the groups that are not weighed one by one, one a thread.
        let small = (repeats.longest().min(LARGE) * LISTED * threads) as u64;
        // Beside what the allocator may have kept alone, a few rows that repeat
        // a key would refuse a budget that was named, and holds.
        let more = weighed.swept.is_some() || held.saturating_add(small) > weighed.base.held / 16;
        weighed.base = weighed.base.and(held);
        weighed.swept = weighed.swept.map(|swept| swept.and(held));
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
    let bare = Bare::of(ctx, ai, &kinds)?;
    let start = ctx.a.start_as(ctx.b);
    let sizes = [&repeats.a, &repeats.b].map(|list| task_of(list.len()));
    let tasks = [(&repeats.a, sizes[0]), (&repeats.b, sizes[1])];
    let tasks = tasks.map(|(list, size)| list.len().div_ceil(size));
    let alone = std::sync::Mutex::new(());
    let met = Met::of(keys)?;
    // A's keys that B repeats too: the sweep left their rows out.
    let outside = Met::of(a_keys)?;
    let blocks = Blocks::of(if both { &repeats.b } else { &[] })?;
    let reader = |notes| -> Result<GroupRows> {
        Ok(GroupRows {
            ctx,
            ai,
            kinds: &kinds,
            bare: bare.as_ref(),
            start,
            scratch: RowScratch::new(ctx.width, ctx.runs.as_ref().map_or(0, Runs::len))?,
            at: [None; 2],
            spans_of: None,
            met: None,
            notes,
            weighed: &weighed,
            repeats: &repeats,
            beside: 0,
            most: 0,
        })
    };
    let notes = match &bare {
        Some(bare) if bare.lines && both && repeats.spare(ctx.opt) => {
            let strewn = notes_pay(&mut reader(None)?, &blocks)?;
            let mut phases = Phases::new("");
            let files = [(ctx.a, ai), (ctx.b, ctx.bi)];
            let files = files.map(|(side, index)| (side.slab.data(), &index.row_at));
            let notes = strewn
                .then(|| Notes::of(files, bare.delimiter, threads))
                .flatten();
            if notes.is_some() {
                phases.mark("  repeated keys' lines (par)");
            }
            notes
        }
        _ => None,
    };
    let one = |of_a: bool, task: usize| -> Result<Settled> {
        let size = sizes[usize::from(!of_a)];
        let at = task * size;
        let mut rows = reader(notes.as_ref())?;
        let mut out = Settled {
            part: Part::blank(ctx.nc)?,
            firsts: Vec::new(),
            once_in_b: Vec::new(),
            most: [0; 2],
        };
        let own = if of_a { &repeats.a } else { &repeats.b };
        let (index, other) = if of_a { (ai, ctx.bi) } else { (ctx.bi, ai) };
        let (mut group_a, mut group_b) = (Vec::new(), Vec::new());
        let mut from = at;
        // A key's rows are its first one's task.
        if let Some(before) = at.checked_sub(1) {
            from += run_at(&own[at..], parts(own[before]).0).len();
        }
        let end = own.len().min(at + size);
        let mut ahead: Vec<Ahead> = alloc::sized(AHEAD, groups::ROWS)?;
        // Those of them that led to a key which B repeats too.
        let mut led: Vec<usize> = alloc::sized(AHEAD, groups::ROWS)?;
        loop {
            ahead.clear();
            let mut listed = 0;
            while from < end && ahead.len() < AHEAD && listed < 2 * AHEAD {
                let key = parts(own[from]).0;
                let run = run_at(&own[from..], key);
                from += run.len();
                // A's rows of it have led here.
                if !of_a && met.has(key) {
                    continue;
                }
                listed += 1 + run.len();
                ahead.push(Ahead {
                    first: index.first_row[key],
                    run,
                    there: None,
                    theirs: &[],
                });
            }
            if ahead.is_empty() {
                break;
            }
            rows.fetch(of_a, &mut ahead, &blocks);
            for key in &ahead {
                let (first, run) = (key.first, key.run);
                // Its hash is not in the other file.
                if key.there.is_none() {
                    continue;
                }
                let Some((mut mate, mut there)) = rows.likely(of_a, first) else {
                    continue;
                };
                if !rows.confirmed(of_a, first, mate) {
                    match rows.other_of(of_a, first) {
                        Some(row) => mate = row,
                        None => continue,
                    }
                    there = other.first_row.partition_point(|&row| row < mate);
                }
                let ((first_a, run_a), (first_b, run_b)) = if of_a {
                    let run_b = match key.there == Some(there) {
                        true => key.theirs,
                        false => blocks.run_of(&repeats.b, there),
                    };
                    if !run_b.is_empty() {
                        led.push(there);
                    }
                    if left_out && !run_b.is_empty() {
                        outside.mark(parts(run[0]).0);
                    } else if left_out {
                        alloc::push(&mut out.once_in_b, first, groups::ROWS)?;
                    }
                    ((first, run), (mate, run_b))
                } else {
                    // A key that A has more than once has led here.
                    ((mate, &[][..]), (first, run))
                };
                let large = run_a.len() + run_b.len() >= LARGE;
                let _alone =
                    (large && crate::memory::stated(ctx.opt.memory).is_some()).then(|| {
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
            // Together: each waits for every read before it to end.
            led.drain(..).for_each(|there| met.mark(there));
        }
        settle_picks(ctx, &mut out.part)?;
        Ok(out)
    };
    // A place for each task's outcome, asked for before the threads begin: a
    // list that one of them grew could not be refused.
    let mut done: Vec<std::sync::OnceLock<Result<Settled>>> =
        alloc::sized(tasks[0] + tasks[1], groups::ROWS)?;
    done.resize_with(tasks[0] + tasks[1], Default::default);
    let (of_a, of_b) = done.split_at(tasks[0]);
    // B's once all of A's have ended: most often they leave it nothing.
    for (is_a, places) in [(true, of_a), (false, of_b)] {
        let next = AtomicUsize::new(0);
        if places.is_empty() {
            continue;
        }
        on_threads::<()>(threads, || {
            loop {
                let task = next.fetch_add(1, Ordering::Relaxed);
                let Some(place) = places.get(task) else {
                    return Vec::new();
                };
                let _ = place.set(one(is_a, task));
            }
        });
    }

    let mut groups = Groups::default();
    let mut once_in_b = Vec::new();
    let mut most = [0; 2];
    for settled in done.into_iter().filter_map(|place| place.into_inner()) {
        let settled = settled?;
        most = [0, 1].map(|i| settled.most[i].max(most[i]));
        alloc::grow(&mut groups.firsts, settled.firsts.len(), groups::ROWS)?;
        groups.firsts.extend(settled.firsts);
        alloc::grow(&mut once_in_b, settled.once_in_b.len(), groups::ROWS)?;
        once_in_b.extend(settled.once_in_b);
        alloc::push(&mut groups.parts, settled.part, groups::ROWS)?;
    }
    groups.firsts.sort_unstable();
    let firsts = (groups.firsts.capacity() * size_of::<i32>()) as u64;
    groups.most = held + firsts + most[0] * threads as u64 + most[1];
    if swept.is_some() {
        let firsts = if left_out { &once_in_b } else { &groups.firsts };
        let joined = |&&later: &&u64| !outside.has(parts(later).0);
        let rows = repeats.a.iter().filter(joined).count() + firsts.len();
        let mut back = alloc::sized(rows, groups::ROWS)?;
        back.extend(repeats.a.iter().filter(joined).map(|&later| parts(later).1));
        back.extend(firsts);
        back.sort_unstable();
        groups.taken_back = back;
    }
    Ok(groups)
}

/// Half the hash of every row's line in A and in B ([`half_of`]), made in one pass
/// over each file: where a key's rows are strewn over it, a line is a miss to
/// memory each time it is asked for by its key.
struct Notes([Vec<u32>; 2]);

/// How far before a byte is read its line is fetched.
const SOONER: usize = 1 << 10;

/// The rows of a file that a thread notes at once.
const NOTED: usize = 1 << 16;

impl Notes {
    /// Of A and of B, each its bytes and where its rows start. `None` where there is
    /// no room.
    fn of(files: [(&[u8], &Offsets); 2], delimiter: u8, threads: usize) -> Option<Notes> {
        let mut notes = Notes(Default::default());
        for (halves, (_, row_at)) in notes.0.iter_mut().zip(files) {
            *halves = alloc::tried(row_at.len())?;
            halves.resize(row_at.len(), 0);
        }
        let parts = notes.0.iter_mut().zip(files).flat_map(|(halves, file)| {
            let parts = halves.chunks_mut(NOTED).enumerate();
            parts.map(move |(i, part)| (file, i * NOTED, part))
        });
        let parts = std::sync::Mutex::new(parts);
        on_threads::<()>(threads, || {
            while let Some(((data, row_at), first, part)) = next_of(&parts) {
                for (row, half) in (first..).zip(part) {
                    let (from, end) = row_at.span(row, data.len());
                    // Not every machine brings what is read in order by itself.
                    (from..end)
                        .step_by(64)
                        .for_each(|at| fetch(data, at + SOONER));
                    *half = half_of(&data[from..end], delimiter);
                }
            }
            Vec::new()
        });
        Some(notes)
    }
}

/// How many of the repeated keys are looked at before the files' lines are noted.
const SAMPLED: usize = 8;

/// Whether [`Notes`] take less time than they save: some of A's keys are compared,
/// and it is counted how many lines of theirs were read for a hash alone.
fn notes_pay(rows: &mut GroupRows, blocks: &Blocks) -> Result<bool> {
    let list = &rows.repeats.a;
    let all = rows.ai.row_at.len() + rows.ctx.bi.row_at.len();
    let listed = list.len() + rows.repeats.b.len();
    let (mut saved, mut looked_at) = (0, 0);
    for i in 0..SAMPLED {
        let key = parts(list[list.len() * (2 * i + 1) / (2 * SAMPLED)]).0;
        let (first, run) = (rows.ai.first_row[key], run_of(list, key));
        let Some((mate, there)) = rows.likely(true, first) else {
            continue;
        };
        let run_b = blocks.run_of(&rows.repeats.b, there);
        let len = run.len() + run_b.len();
        // One that long would be a part of the work, and lies close.
        if len > all / (64 * SAMPLED) {
            continue;
        }
        looked_at += len;
        // The lines of few rows are fetched before the group is looked at.
        if run.len().min(run_b.len()) < groups::SOON {
            continue;
        }
        let group = |first: i32, run: &[u64]| -> Result<Vec<u32>> {
            let mut group = alloc::sized(1 + run.len(), groups::ROWS)?;
            group.push(first as u32);
            group.extend(run.iter().map(|&later| parts(later).1 as u32));
            Ok(group)
        };
        let (a, b) = (group(first, run)?, group(mate, run_b)?);
        let far = [&a, &b].map(|rows| rows.windows(2).filter(|w| w[1] - w[0] > NEAR).count());
        let (hashed, read) = (0, 0);
        let mut counted = Counted { rows, hashed, read };
        groups::settle(&mut counted, &a, &b)?;
        let once = counted.hashed.saturating_sub(2 * counted.read);
        saved += once * (far[0] + far[1]) / len;
    }
    Ok(looked_at > 0 && saved as u64 * listed as u64 * 2 > looked_at as u64 * all as u64)
}

/// Rows no further apart than this are brought by the CPU as it reads on.
const NEAR: u32 = 16;

/// A group's rows, counted as they are asked for.
struct Counted<'r, 'c> {
    rows: &'r mut GroupRows<'c>,
    /// The rows whose hash was asked for.
    hashed: usize,
    /// The pairs compared after that.
    read: usize,
}

impl groups::Rows for Counted<'_, '_> {
    fn same(&mut self, a: u32, b: u32) -> bool {
        self.read += usize::from(self.hashed > 0);
        self.rows.same(a, b)
    }

    fn hash(&mut self, of_a: bool, row: u32) -> u64 {
        self.hashed += 1;
        self.rows.hash(of_a, row)
    }

    fn carries(&self) -> bool {
        self.rows.carries()
    }

    fn tolerance(&self) -> f64 {
        self.rows.tolerance()
    }

    fn numbers(&mut self, of_a: bool, row: u32, out: &mut Vec<Option<f64>>) -> Result<()> {
        self.rows.numbers(of_a, row, out)
    }

    fn soon(&mut self, of_a: bool, rows: &[u32]) {
        self.rows.soon(of_a, rows);
    }

    fn holds(&mut self, bytes: u64) -> Result<()> {
        self.rows.holds(bytes)
    }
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

/// How the rows of two CSV files of one shape are told apart by their bytes: a
/// row that [`bare_span`] answers for is its bytes, and another is hashed as if it
/// had been written so.
struct Bare {
    delimiter: u8,
    /// The columns up to the last wanted one, and the slot of each.
    slots: Vec<u32>,
    /// Whether those are all of them, in every row of both files: then a line
    /// without a quote is its row's cells. Its one carriage return is at its end: the sweep
    /// refuses any other ([`Stops`]).
    lines: bool,
}

/// A row's bytes without the line ends after them: its own, and those of empty
/// lines before the next row.
fn without_end(line: &[u8]) -> &[u8] {
    match line {
        // Nearly always one newline.
        [row @ .., b'\n'] if !matches!(row.last(), Some(b'\n' | b'\r')) => row,
        _ => {
            let row = line.iter().rposition(|byte| !matches!(byte, b'\n' | b'\r'));
            &line[..row.map_or(0, |last| last + 1)]
        }
    }
}

/// Whether the first byte in which two lines differ shows that their rows do,
/// where a line is its row's cells ([`Bare::lines`]): `false` says nothing of them.
///
/// Up to there the two are read alike, so two bytes that are no quotes are told
/// apart by the value they stand in, or by where it ends. A quote is another way
/// to write the same value only where a cell begins, or before text that
/// follows its end.
fn apart(x: &[u8], y: &[u8], delimiter: u8) -> bool {
    let at = first_unlike(x, y);
    let shows = |line: &[u8]| {
        let inside = at > 0 && line[at - 1] != delimiter;
        inside
            && line
                .get(at + 1)
                .is_none_or(|&next| next == b'"' || next == delimiter)
    };
    match (x.get(at), y.get(at)) {
        (Some(b'"'), other) => other.is_some() && shows(x),
        (other, Some(b'"')) => other.is_some() && shows(y),
        _ => true,
    }
}

/// How many of the cells that two lines begin with are the same, where a line is
/// its row's cells ([`Bare::lines`]), however each is quoted: [`ALL`] where no
/// cell is another. `None` where a quote is anywhere but around a cell or
/// doubled inside one, which the parser reads, or one line has more cells.
fn cells_alike(x: &[u8], y: &[u8], delimiter: u8) -> Option<usize> {
    let (mut i, mut j) = (0, 0);
    let mut cells = 0;
    loop {
        let [of_x, of_y] = [(x, i), (y, j)].map(|(line, at)| line.get(at) == Some(&b'"'));
        i += usize::from(of_x);
        j += usize::from(of_y);
        loop {
            let run = plain_run(&x[i..], &y[j..], delimiter);
            i += run;
            j += run;
            match (
                in_cell(&x[i..], of_x, delimiter)?,
                in_cell(&y[j..], of_y, delimiter)?,
            ) {
                (None, None) => break,
                (Some((p, n)), Some((q, m))) if p == q => {
                    i += n;
                    j += m;
                }
                _ => return Some(cells),
            }
        }
        cells += 1;
        i += usize::from(of_x);
        j += usize::from(of_y);
        match (i == x.len(), j == y.len()) {
            (true, true) => return Some(ALL),
            (false, false) => {
                i += 1;
                j += 1;
            }
            _ => return None,
        }
    }
}

/// What [`cells_alike`] says of two lines whose cells are all the same.
const ALL: usize = usize::MAX;

/// What a cell's value goes on with at the start of `rest`, and the bytes that
/// spell it: nothing where it ends there. `None` where the parser is to be asked.
fn in_cell(rest: &[u8], quoted: bool, delimiter: u8) -> Option<Option<(u8, usize)>> {
    match *rest {
        [b'"', b'"', ..] if quoted => Some(Some((b'"', 2))),
        [b'"'] if quoted => Some(None),
        [b'"', next, ..] if quoted && next == delimiter => Some(None),
        [] if quoted => None,
        [b'"', ..] => None,
        [] => Some(None),
        [byte, ..] if byte == delimiter && !quoted => Some(None),
        [byte, ..] => Some(Some((byte, 1))),
    }
}

/// How many bytes `x` and `y` both begin with, up to the first that is a quote or
/// the delimiter.
fn plain_run(x: &[u8], y: &[u8], delimiter: u8) -> usize {
    let mut at = 0;
    for (p, q) in x.as_chunks::<8>().0.iter().zip(y.as_chunks::<8>().0) {
        let (p, q) = (u64::from_le_bytes(*p), u64::from_le_bytes(*q));
        let stops = (p ^ q) | every(p, b'"') | every(p, delimiter);
        if stops != 0 {
            return at + stops.trailing_zeros() as usize / 8;
        }
        at += 8;
    }
    let rest = x[at..].iter().zip(&y[at..]);
    let plain = |&(&p, &q): &(&u8, &u8)| p == q && p != b'"' && p != delimiter;
    at + rest.take_while(plain).count()
}

/// The first place where `x` and `y` differ: where the shorter one ends, at the
/// latest.
fn first_unlike(x: &[u8], y: &[u8]) -> usize {
    let mut at = 0;
    for (p, q) in x.as_chunks::<8>().0.iter().zip(y.as_chunks::<8>().0) {
        let unlike = u64::from_le_bytes(*p) ^ u64::from_le_bytes(*q);
        if unlike != 0 {
            return at + unlike.trailing_zeros() as usize / 8;
        }
        at += 8;
    }
    let rest = x[at..].iter().zip(&y[at..]);
    at + rest.take_while(|(p, q)| p == q).count()
}

/// A hash of bytes that come in pieces: that of [`hash_bytes`] of all of them,
/// and then of how many they are.
struct Pieces {
    h: u64,
    mul: u64,
    /// The bytes after the last whole word, and how many bits they are.
    word: u64,
    bits: usize,
}

impl Pieces {
    /// Of bytes whose first words are hashed as `h`.
    fn after(h: u64) -> Pieces {
        let mul = keyhash::keys().mul;
        let (word, bits) = (0, 0);
        Pieces { h, mul, word, bits }
    }

    /// The low `n` bytes of `bytes`, at most eight, the others being zero.
    #[inline(always)]
    fn push(&mut self, bytes: u64, n: usize) {
        let at = self.bits;
        self.word |= bytes << at;
        self.bits = at + 8 * n;
        if self.bits >= 64 {
            self.bits -= 64;
            self.h = keyhash::word(self.h, self.word, self.mul);
            // None are left of eight that began a word.
            self.word = (bytes >> 1) >> (63 - at);
        }
    }

    fn push_all(&mut self, bytes: &[u8]) {
        let (words, tail) = bytes.as_chunks::<8>();
        for word in words {
            self.push(u64::from_le_bytes(*word), 8);
        }
        if !tail.is_empty() {
            self.push(keyhash::tail_word(bytes, tail.len()), tail.len());
        }
    }

    /// Where `len` bytes were given in all.
    fn end(mut self, len: usize) -> u64 {
        if self.bits > 0 {
            self.h = keyhash::word(self.h, self.word, self.mul);
        }
        keyhash::word(self.h, len as u64, self.mul)
    }
}

/// The hash of a line that is its row's cells, as [`Bare::hash`] makes it:
/// `None` for one that [`unquoted_hash`] has none for.
fn line_hash(line: &[u8], delimiter: u8) -> Option<u64> {
    let keys = keyhash::keys();
    let mut h = keys.start;
    let (words, tail) = line.as_chunks::<8>();
    for (at, word) in words.iter().enumerate() {
        let word = u64::from_le_bytes(*word);
        if quotes_of(word) != 0 {
            return unquoted_hash(line, 8 * at, h, delimiter);
        }
        h = keyhash::word(h, word, keys.mul);
    }
    if !tail.is_empty() {
        let word = keyhash::tail_word(line, tail.len());
        if quotes_of(word) != 0 {
            return unquoted_hash(line, 8 * words.len(), h, delimiter);
        }
        h = keyhash::word(h, word, keys.mul);
    }
    Some(keyhash::word(h, line.len() as u64, keys.mul))
}

/// Half a line's hash, which is its row's where a line is its row's cells: 0 for
/// one that the parser is to be asked of, or whose half that is.
fn half_of(line: &[u8], delimiter: u8) -> u32 {
    line_hash(without_end(line), delimiter).map_or(0, groups::half)
}

/// [`line_hash`] of a line with a quote, its words before `from` hashed as `h`
/// and without one: the quotes around a cell are left out, and one of each two
/// that stand for one inside it. `None` where a quote is anywhere else, which
/// the parser reads.
///
/// A word at a time, each byte told by whether the quotes up to it, itself too,
/// are odd in number: then it is inside some.
fn unquoted_hash(line: &[u8], from: usize, h: u64, delimiter: u8) -> Option<u64> {
    let (mut out, mut len) = (Pieces::after(h), line.len());
    // Of the byte before the word: whether it is inside quotes, which is said of
    // every byte, and whether it lets a cell begin, or has ended one's quotes.
    let mut inside = 0;
    let mut begins = u64::from(from == 0 || line[from - 1] == delimiter);
    let mut ended = 0;
    let mut rest = &line[from..];
    while !rest.is_empty() {
        let (mut word, n) = match rest.split_first_chunk() {
            Some((word, after)) => {
                rest = after;
                (u64::from_le_bytes(*word), 8)
            }
            None => {
                let n = std::mem::take(&mut rest).len();
                (keyhash::tail_word(line, n), n)
            }
        };
        let quotes = every(word, b'"');
        if quotes | ended == 0 {
            begins = u64::from(word >> 56 == u64::from(delimiter));
            out.push(word, n);
            continue;
        }
        // The line's end ends a cell as a delimiter does.
        let past = EACH << (4 * n) << (4 * n);
        let delimiters = every(word, delimiter) | past;
        let within = (quotes.wrapping_mul(EACH) ^ inside) & EACH;
        let (opening, closing) = (quotes & within, quotes & !within);
        let after = closing << 8 | ended;
        let stray = opening & !(delimiters << 8 | begins | after);
        if stray | (after & !(quotes | delimiters)) != 0 {
            return None;
        }
        // The second of two inside quotes is the one that stays.
        let mut left_out = quotes & !(opening & after);
        let fewer = (left_out.wrapping_mul(EACH) >> 56) as usize;
        while left_out != 0 {
            let before = (1 << left_out.ilog2()) - 1;
            word = word & before | word >> 8 & !before;
            left_out &= before;
        }
        out.push(word, n - fewer);
        len -= fewer;
        inside = (within >> 56) * EACH;
        (begins, ended) = (delimiters >> 56, closing >> 56);
    }
    (inside == 0).then(|| out.end(len))
}

const EACH: u64 = u64::from_ne_bytes([1; 8]);

/// Not 0 where one of the eight bytes of `word` is a quote.
fn quotes_of(word: u64) -> u64 {
    let apart = word ^ (EACH * b'"' as u64);
    apart.wrapping_sub(EACH) & !apart & (EACH << 7)
}

/// The lowest bit of each byte of `word` that is `byte`, and no other bit.
fn every(word: u64, byte: u8) -> u64 {
    let (apart, low) = (word ^ (EACH * u64::from(byte)), EACH * 0x7f);
    !(((apart & low) + low) | apart | low) >> 7
}

impl Bare {
    /// `None` where a cell is not compared as it is written, or a column that is
    /// not compared lies among them.
    fn of(ctx: &JoinCtx, ai: &RowIndex, kinds: &[[bool; 2]]) -> Result<Option<Bare>> {
        let typed = kinds.iter().any(|kind| kind.contains(&true));
        let parsers = (ctx.a.parser(), ctx.b.parser());
        let (Some((delimiter, columns)), (Some(a), Some(b))) = (ctx.guard, parsers) else {
            return Ok(None);
        };
        if !ctx.plain || typed || ctx.runs.is_some() {
            return Ok(None);
        }
        let mut slots = alloc::sized(columns, STORED)?;
        slots.extend(a.slots_in_order());
        // Of both files: one may have a column more, after those of the other.
        let lines = a.wants_last() && b.wants_last() && !ai.ragged && !ctx.bi.ragged;
        Ok((slots.len() == columns).then_some(Bare {
            delimiter,
            slots,
            lines,
        }))
    }

    /// The hash of the bytes a row has where [`bare_span`] answers for it, of its
    /// fields: each cell's value, a delimiter between two.
    fn hash(&self, slab: &Slab, fields: &[Field]) -> u64 {
        let (mut out, mut len) = (Pieces::after(keyhash::keys().start), 0);
        for (i, &slot) in self.slots.iter().enumerate() {
            if i > 0 {
                out.push(u64::from(self.delimiter), 1);
                len += 1;
            }
            let field = fields[slot as usize];
            if field::is_escaped(field) {
                for byte in slab.logical(field) {
                    out.push(u64::from(byte), 1);
                    len += 1;
                }
            } else {
                let bytes = slab.raw(field);
                out.push_all(bytes);
                len += bytes.len();
            }
        }
        out.end(len)
    }
}

/// The two files' rows, read as the join reads them.
struct GroupRows<'c> {
    ctx: &'c JoinCtx<'c>,
    ai: &'c RowIndex,
    kinds: &'c [[bool; 2]],
    bare: Option<&'c Bare>,
    /// How the first bytes of a row of each file show one key ([`Side::start_as`]).
    start: Option<(u8, usize)>,
    /// The fields of a row of A's and one of B's, and which rows those are.
    scratch: RowScratch,
    at: [Option<u32>; 2],
    /// The row of A whose spans `scratch` has ([`Runs::of_row`]).
    spans_of: Option<u32>,
    /// The two rows last looked at as they were found, and whether they are the
    /// same, where their bytes told that.
    met: Option<((u32, u32), bool)>,
    notes: Option<&'c Notes>,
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

impl<'c> GroupRows<'c> {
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

    /// A row's line in a text file, without its end.
    fn line(&self, of_a: bool, row: u32) -> &'c [u8] {
        let (side, index) = if of_a {
            (self.ctx.a, self.ai)
        } else {
            (self.ctx.b, self.ctx.bi)
        };
        let data = side.slab.data();
        let (from, end) = index.row_at.span(row as usize, data.len());
        without_end(&data[from..end])
    }

    /// The bytes that a row of A or of B is told by, where they are its cells.
    fn bytes(&self, of_a: bool, row: u32) -> Option<&'c [u8]> {
        let bare = self.bare?;
        let (side, index) = if of_a {
            (self.ctx.a, self.ai)
        } else {
            (self.ctx.b, self.ctx.bi)
        };
        let data = side.slab.data();
        let (from, end) = index.row_at.span(row as usize, data.len());
        let len = bare_span(data, from, end, bare.delimiter, bare.slots.len())?;
        Some(&data[from..from + len])
    }

    /// Whether the two rows are the same, where their bytes tell that either way.
    fn told(&self, a: u32, b: u32) -> Option<bool> {
        self.told_by(a, b, &mut 0)
    }

    /// [`GroupRows::told`], and into `cells` how many that the two lines begin with
    /// were seen to be the same.
    #[inline(always)]
    fn told_by(&self, a: u32, b: u32, cells: &mut usize) -> Option<bool> {
        let ctx = self.ctx;
        ctx.guard?;
        // One shape, so one line is one row, whatever is in it.
        let lines = (self.line(true, a), self.line(false, b));
        if lines.0 == lines.1 {
            return Some(true);
        }
        let bare = self.bare?;
        if bare.lines {
            if apart(lines.0, lines.1, bare.delimiter) {
                return Some(false);
            }
            if let Some(alike) = cells_alike(lines.0, lines.1, bare.delimiter) {
                *cells = alike;
                return Some(alike == ALL);
            }
        }
        let bytes = self.bytes(true, a)?;
        if ctx.bi.row_matches(ctx.b, b as i32, bytes, bare.delimiter) {
            return Some(true);
        }
        Some(self.bytes(false, b)? == bytes)
    }

    /// Whether the two rows' bytes alone show that they agree, as the join asks
    /// before it reads a cell ([`join_row`]). `false` says nothing of them.
    fn proved(&mut self, a: u32, b: u32) -> bool {
        let ctx = self.ctx;
        let (of_a, of_b) = (ctx.a.slab.data(), ctx.b.slab.data());
        let span =
            |index: &RowIndex, row: u32, data: &[u8]| index.row_at.span(row as usize, data.len());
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

    /// Starts to fetch what `keys` of A or of B lead to in both files, a step of
    /// all of them at a time, and looks where the other file may have each. What
    /// a fetch is asked for here is read, and told, by the compare alone.
    fn fetch(&self, of_a: bool, keys: &mut [Ahead<'c>], blocks: &Blocks) {
        let (own, other) = if of_a {
            (self.ai, self.ctx.bi)
        } else {
            (self.ctx.bi, self.ai)
        };
        let list = &self.repeats.b;
        for key in &*keys {
            other.prefetch(own.row_hash[key.first as usize]);
        }
        for key in &mut *keys {
            let hash = own.row_hash[key.first as usize];
            let mut slot = other.slot(hash);
            while other.table[slot] != EMPTY_SLOT && !other.tag_is(other.table[slot], hash) {
                slot = other.next(slot);
            }
            if other.table[slot] != EMPTY_SLOT {
                let there = other.pos_of(other.table[slot]);
                key.there = Some(there);
                fetch(&other.first_row, there);
                if of_a {
                    blocks.fetch(there);
                }
            }
        }
        let few = |run: &[u64]| run.len() < groups::SOON;
        for key in &*keys {
            let Some(there) = key.there else { continue };
            let mate = other.first_row[there] as usize;
            fetch(&other.row_hash, mate);
            fetch(&other.row_check, mate);
            other.row_at.fetch(mate);
            if of_a {
                blocks.fetch_rows(list, there);
            }
            if few(key.run) {
                for row in strewn(key.first, key.run) {
                    own.row_at.fetch(row as usize);
                }
            }
        }
        for key in &mut *keys {
            let Some(there) = key.there else { continue };
            self.fetch_row(of_a, key.first as u32);
            self.fetch_row(!of_a, other.first_row[there] as u32);
            if few(key.run) {
                for row in strewn(key.first, key.run) {
                    self.fetch_row(of_a, row);
                }
            }
            if of_a {
                key.theirs = blocks.run_of(list, there);
                if few(key.theirs) {
                    for row in strewn(other.first_row[there], key.theirs) {
                        other.row_at.fetch(row as usize);
                    }
                }
            }
        }
        if of_a {
            for key in &*keys {
                let Some(there) = key.there else { continue };
                if few(key.theirs) {
                    for row in strewn(other.first_row[there], key.theirs) {
                        self.fetch_row(false, row);
                    }
                }
            }
        }
    }

    /// Starts the fetch of a row's bytes: of where it begins, and of where it
    /// ends or the line after.
    fn fetch_row(&self, of_a: bool, row: u32) {
        let (side, index) = if of_a {
            (self.ctx.a, self.ai)
        } else {
            (self.ctx.b, self.ctx.bi)
        };
        if matches!(side.rows, Rows::Text { .. }) {
            let data = side.slab.data();
            let (from, end) = index.row_at.span(row as usize, data.len());
            let last = end.saturating_sub(1);
            fetch(data, from);
            fetch(data, last.min(from + 64));
        }
    }

    /// The other file's first row with the hash of the key of `first`, a row of
    /// A or of B, and that key's position: nearly always the same key
    /// ([`GroupRows::confirmed`]).
    fn likely(&self, of_a: bool, first: i32) -> Option<(i32, usize)> {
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
                let key = other.pos_of(word);
                let row = other.first_row[key];
                if other.row_hash[row as usize] == hash && other.row_check[row as usize] == check {
                    return Some((row, key));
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

    /// Whether `first` and `mate`, [`GroupRows::likely`]'s row, have one key.
    /// By their bytes where those are alike, and then the two rows are the
    /// same; else by the first bytes, or by the fields.
    fn confirmed(&mut self, of_a: bool, first: i32, mate: i32) -> bool {
        let (a, b) = if of_a { (first, mate) } else { (mate, first) };
        let rows = (a as u32, b as u32);
        // One file may quote what the other does not.
        let mut cells = 0;
        let told = self.told_by(rows.0, rows.1, &mut cells);
        let told = told.or_else(|| self.proved(rows.0, rows.1).then_some(true));
        self.met = told.map(|same| (rows, same));
        if told == Some(true) {
            return true;
        }
        if self.start.is_some_and(|(_, columns)| cells >= columns) {
            return true;
        }
        let ctx = self.ctx;
        let from = [
            self.ai.row_at.get(a as usize),
            ctx.bi.row_at.get(b as usize),
        ];
        let at = [(ctx.a, from[0]), (ctx.b, from[1])];
        let [x, y] = at.map(|(side, from)| (side.slab.data(), from as usize));
        let alike = |(delimiter, columns)| text::same_start(x, y, delimiter, columns);
        if self.start.is_some_and(alike) {
            return true;
        }
        if self.bare.is_some() {
            // The rows are told apart by their bytes: only the keys are read.
            self.at = [None; 2];
            let RowScratch { fa, fb, .. } = &mut self.scratch;
            self.ai.keys_of(ctx.a, a, ctx.key_size, fa);
            ctx.bi.keys_of(ctx.b, b, ctx.key_size, fb);
        } else {
            self.read(true, a as u32);
            self.read(false, b as u32);
        }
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
    /// Where each row starts first, then its bytes.
    fn soon(&mut self, of_a: bool, rows: &[u32]) {
        let index = if of_a { self.ai } else { self.ctx.bi };
        for &row in rows {
            index.row_at.fetch(row as usize);
        }
        for &row in rows {
            self.fetch_row(of_a, row);
        }
    }

    fn noted(&mut self, of_a: bool, rows: &[u32], halves: &mut [u32]) -> bool {
        let Some(Notes(notes)) = self.notes else {
            return false;
        };
        let notes = &notes[usize::from(!of_a)];
        for &row in rows {
            fetch(notes, row as usize);
        }
        for (half, &row) in halves.iter_mut().zip(rows) {
            *half = notes[row as usize];
        }
        true
    }

    fn same(&mut self, a: u32, b: u32) -> bool {
        let met = self.met.filter(|&(rows, _)| rows == (a, b));
        if let Some(same) = met.map(|(_, same)| same).or_else(|| self.told(a, b)) {
            return same;
        }
        // Two rows that are read already are told by their fields.
        if self.at != [Some(a), Some(b)] && self.proved(a, b) {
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
        let lines = self.bare.filter(|bare| bare.lines);
        if let Some(hash) = lines.and_then(|bare| line_hash(self.line(of_a, row), bare.delimiter)) {
            return hash;
        }
        if let Some(bytes) = self.bytes(of_a, row) {
            let keys = keyhash::keys();
            let h = hash_bytes(bytes, keys.start, keys.mul);
            return keyhash::word(h, bytes.len() as u64, keys.mul);
        }
        self.read(of_a, row);
        if let Some(bare) = self.bare {
            let (side, fields) = if of_a {
                (self.ctx.a, &self.scratch.fa)
            } else {
                (self.ctx.b, &self.scratch.fb)
            };
            return bare.hash(&side.slab, fields);
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn random(mut seed: u64) -> impl FnMut(usize) -> usize {
        move |below| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % below as u64) as usize
        }
    }

    /// A list sorted in parts is the list a plain sort makes, whether its keys
    /// are many or few, one has most of the rows, or it is in order already.
    #[test]
    fn a_list_sorted_in_parts_is_sorted() {
        let mut below = random(0x9E37_79B9_7F4A_7C15);
        let lens = [0, 1, 2, 100, PARTED - 1, PARTED, 3 * PARTED + 7];
        let keys = [
            1,
            2,
            PARTS - 1,
            PARTS,
            PARTS + 1,
            100_000,
            i32::MAX as usize,
        ];
        for (len, keys) in lens.iter().flat_map(|&n| keys.map(|k| (n, k))) {
            if cfg!(miri) && len > PARTED {
                continue;
            }
            let mut list = |skewed: bool| -> Vec<u64> {
                (0..len)
                    .map(|row| {
                        let key = below(keys);
                        let key = if skewed && row % 8 > 0 { keys / 2 } else { key };
                        word(key, row as i32)
                    })
                    .collect()
            };
            let lists = [list(false), list(true)];
            let sorted = lists.clone().map(|mut list| {
                list.sort_unstable();
                list
            });
            // One that no insertion made: its rows do not rise.
            let turned: Vec<u64> = lists[0].iter().rev().copied().collect();
            let in_order = counted(&turned, keys);
            assert!(
                in_order.is_none_or(|list| list == sorted[0]),
                "{len} rows of {keys} keys, turned"
            );
            for (threads, spare) in [(1, false), (4, false), (1, true), (4, true)] {
                let [a, b] = lists.clone();
                let mut repeats = Repeats { a, b };
                // The second time in order already.
                for _ in 0..2 {
                    repeats.sort(threads, spare, [keys; 2]);
                    assert!(repeats.a == sorted[0], "{len} rows of {keys} keys");
                    assert!(repeats.b == sorted[1], "{len} rows of {keys} keys, skewed");
                }
            }
        }
    }

    #[test]
    fn a_line_loses_all_its_ends_and_nothing_else() {
        // Every line of five bytes and fewer of a cell's byte and the two ends.
        for len in 0..=5u32 {
            for n in 0..3usize.pow(len) {
                let line: Vec<u8> = (0..len).map(|i| b"a\r\n"[n / 3usize.pow(i) % 3]).collect();
                let mut want = &line[..];
                while let [row @ .., b'\n' | b'\r'] = want {
                    want = row;
                }
                assert_eq!(without_end(&line), want, "{line:?}");
            }
        }
    }

    /// Every cell of a line as the parser reads it, and the hash made of those.
    fn parsed(line: &[u8]) -> (Vec<Vec<u8>>, u64) {
        const MOST: usize = 12;
        let keep = (0..MOST).map(Some).collect();
        let parser = text::RowParser::csv(b',', keep, MOST).expect("a parser");
        let mut fields = [field::ABSENT; MOST];
        parser.parse(line, 0, line.len(), &mut fields);
        let slab = Slab::owned(line.to_vec(), slab::Dialect::Csv);
        let real = fields.iter().take_while(|&&f| field::is_real(f)).count();
        let cells = fields[..real].iter().map(|&f| slab.logical(f).collect());
        let bare = Bare {
            delimiter: b',',
            slots: (0..real as u32).collect(),
            lines: true,
        };
        (cells.collect(), bare.hash(&slab, &fields))
    }

    /// A row's note is half the hash of its cells as the parser reads them, however
    /// they are written and whatever ends the row, in each of two files at every
    /// width of an offset; 0 where a quote stands bare inside a cell, and there alone.
    #[test]
    fn a_row_s_note_is_half_the_hash_of_its_cells() {
        let mut below = random(0xBB67_AE85_84CA_A73B);
        // A's rows are noted in two parts.
        let rows = if cfg!(miri) {
            [40, 9]
        } else {
            [NOTED + 1_000, 3_000]
        };
        let files = rows.map(|rows| {
            let (mut data, mut starts, mut want) = (Vec::new(), Vec::new(), Vec::new());
            let mut strays = 0;
            for row in 0..rows {
                let cells = [
                    "ab",
                    "",
                    "a\"b",
                    "\"a,b\"",
                    "\"a\"\"b\"",
                    "\"\"",
                    "\"a\nb\"",
                ];
                let cells = [(); 3].map(|()| cells[below(cells.len())]);
                let line = format!("{row},{}", cells.join(",")).into_bytes();
                let stray = cells.contains(&"a\"b");
                let hash = groups::half(parsed(&line).1);
                want.push(if stray { 0 } else { hash });
                strays += usize::from(stray);
                starts.push(data.len() as u64);
                data.extend(line);
                if row + 1 < rows {
                    data.extend(["\n", "\r\n", "\n\n", "\r\n\r\n"][below(4)].bytes());
                }
            }
            assert!(strays > 0 && strays < rows, "{strays} of {rows}");
            (data, starts, want)
        });
        for (width, threads) in [4, 5, 8].into_iter().flat_map(|w| [(w, 1), (w, 4)]) {
            let row_at = files.each_ref().map(|(_, starts, _)| {
                let mut row_at = Offsets::sized(width, starts.len(), "offsets").expect("room");
                row_at.extend(starts);
                row_at
            });
            let sides = [0, 1].map(|i| (&files[i].0[..], &row_at[i]));
            let Notes(notes) = Notes::of(sides, b',', threads).expect("room");
            for (i, (notes, (_, _, want))) in notes.iter().zip(&files).enumerate() {
                let unlike = notes.iter().zip(want).position(|(note, want)| note != want);
                assert_eq!(unlike, None, "file {i}, width {width}, {threads} threads");
                assert_eq!(notes.len(), want.len());
            }
        }
    }

    fn joined_hash(cells: &[Vec<u8>]) -> u64 {
        let keys = keyhash::keys();
        let bytes = cells.join(&b',');
        let h = hash_bytes(&bytes, keys.start, keys.mul);
        keyhash::word(h, bytes.len() as u64, keys.mul)
    }

    /// A line's hash is that of its cells, each with or without quotes around it,
    /// wherever in a word they stand; and a line of such cells has one.
    #[test]
    fn a_line_s_hash_is_that_of_its_cells_however_they_are_written() {
        let mut below = random(0x6A09_E667_F3BC_C909);
        let mut with = [0; 2];
        for case in 0..if cfg!(miri) { 300 } else { 60_000 } {
            let mut cells: Vec<Vec<u8>> = Vec::new();
            let mut line = Vec::new();
            let mut quotes = 0;
            for column in 0..1 + below(5) {
                let long = if below(4) == 0 { 30 } else { 4 };
                // The bytes beside a quote's in value too, and those with the top bit.
                let cell: Vec<u8> = (0..below(long))
                    .map(|_| b"!#a\xA2\xFF\0 ,\n\""[below(if case % 2 == 0 { 7 } else { 10 })])
                    .collect();
                let bare = !cell.iter().any(|b| b",\n\"".contains(b));
                line.extend((column > 0).then_some(b','));
                if bare && below(2) == 0 {
                    line.extend(&cell);
                } else {
                    let twice = |&b: &u8| std::iter::repeat_n(b, 1 + usize::from(b == b'"'));
                    line.push(b'"');
                    line.extend(cell.iter().flat_map(twice));
                    line.push(b'"');
                    quotes += 1;
                }
                cells.push(cell);
            }
            let want = joined_hash(&cells);
            assert_eq!(line_hash(&line, b','), Some(want), "{line:?}");
            with[usize::from(quotes > 0)] += 1;
            if !line.is_empty() {
                assert_eq!(parsed(&line), (cells, want), "{line:?}");
            }
        }
        assert!(cfg!(miri) || with.iter().all(|&n| n > 5_000), "{with:?}");
    }

    /// Every line of six bytes and fewer of a quote, a delimiter and two letters:
    /// one that has a hash has that of the cells the parser reads, and two that
    /// their first unlike byte tells apart are two rows by the parser.
    #[test]
    fn a_line_s_quotes_are_read_as_the_parser_reads_them() {
        let most = if cfg!(miri) { 3 } else { 6 };
        let mut lines = vec![Vec::new()];
        for from in 0.. {
            let Some(line) = lines.get(from).filter(|line| line.len() < most) else {
                break;
            };
            let longer = b"\",ab".map(|byte| [&line[..], &[byte]].concat());
            lines.extend(longer);
        }
        // None that no engine reads: a quote is never closed.
        let closed = |line: &[u8]| {
            let mut walk = crate::strays::Walk::new(b',', 0);
            walk.feed(line);
            walk.open().is_none()
        };
        let all = lines.clone();
        lines.retain(|line| !line.is_empty() && closed(line));
        let read: Vec<_> = lines.iter().map(|line| parsed(line)).collect();
        let mut none = 0;
        for (line, (cells, hash)) in lines.iter().zip(&read) {
            assert_eq!(*hash, joined_hash(cells), "{line:?}");
            match line_hash(line, b',') {
                Some(h) => assert_eq!(h, *hash, "{line:?}"),
                // A stray quote.
                None => none += 1,
            }
            assert!(line.contains(&b'"') || line_hash(line, b',').is_some());
        }
        // After one to eight letters, where a word of the line ends at each of their
        // places: alone, and after a word that has a quoted cell.
        for (line, n) in all.iter().flat_map(|line| (1..9).map(move |n| (line, n))) {
            for before in [&b""[..], b"\"\",ababa"] {
                let line = [before, &b"abababab"[..n], line].concat();
                if closed(&line)
                    && let Some(hash) = line_hash(&line, b',')
                {
                    assert_eq!(hash, parsed(&line).1, "{line:?}");
                }
            }
        }
        let (mut told, mut differ) = (0u64, 0u64);
        for (x, (ours, _)) in lines.iter().zip(&read) {
            for (y, (theirs, _)) in lines.iter().zip(&read) {
                if x == y || ours.len() != theirs.len() {
                    continue;
                }
                differ += u64::from(ours != theirs);
                match cells_alike(x, y, b',') {
                    Some(cells) => assert_eq!(cells, first_cells(ours, theirs), "{x:?} {y:?}"),
                    // A stray quote.
                    None => assert!([x, y].iter().any(|line| line_hash(line, b',').is_none())),
                }
                if apart(x, y, b',') {
                    assert_ne!(ours, theirs, "{x:?} {y:?}");
                    told += 1;
                } else {
                    assert!(x.contains(&b'"') || y.contains(&b'"'), "{x:?} {y:?}");
                }
            }
        }
        println!(
            "{none} of {} lines have no hash; {told} of {differ} told apart",
            lines.len()
        );
        assert!(told > differ / 2, "{told} of {differ}");
    }

    /// What [`cells_alike`] is to say of two rows with as many cells.
    fn first_cells(x: &[Vec<u8>], y: &[Vec<u8>]) -> usize {
        let other = x.iter().zip(y).position(|(p, q)| p != q);
        other.unwrap_or(ALL)
    }

    /// Two lines of longer cells, each quoted in one, in both or in none, and one
    /// byte changed at any place of half of them.
    #[test]
    fn two_lines_are_alike_as_far_as_their_cells_are() {
        let mut below = random(0xBB67_AE85_84CA_A73B);
        let mut found = [0; 2];
        for case in 0..if cfg!(miri) { 300 } else { 60_000 } {
            let mut row = Vec::new();
            for _ in 0..1 + below(5) {
                let long = if below(4) == 0 { 30 } else { 4 };
                let cell = (0..below(long)).map(|_| b"!#a\xA2\xFF\0 ,\n\""[below(10)]);
                row.push(cell.collect::<Vec<u8>>());
            }
            let mut other = row.clone();
            let cell = below(row.len());
            if case % 2 == 0 && !row[cell].is_empty() {
                let at = below(row[cell].len());
                other[cell][at] = b"a,\"!"[below(4)];
            }
            let [x, y] = [&row, &other].map(|row| {
                let mut line = Vec::new();
                for (i, cell) in row.iter().enumerate() {
                    line.extend((i > 0).then_some(b','));
                    if below(2) == 0 && !cell.iter().any(|b| b",\n\"".contains(b)) {
                        line.extend(cell);
                        continue;
                    }
                    line.push(b'"');
                    for &b in cell {
                        line.extend(std::iter::repeat_n(b, 1 + usize::from(b == b'"')));
                    }
                    line.push(b'"');
                }
                line
            });
            let want = first_cells(&row, &other);
            assert_eq!(cells_alike(&x, &y, b','), Some(want), "{x:?} {y:?}");
            assert_eq!(cells_alike(&y, &x, b','), Some(want), "{x:?} {y:?}");
            found[usize::from(want == ALL)] += 1;
        }
        assert!(cfg!(miri) || found.iter().all(|&n| n > 15_000), "{found:?}");
    }

    /// The first unlike byte, at every place in lines of every length.
    #[test]
    fn the_first_unlike_byte_is_found_at_every_place() {
        for len in 0..40 {
            let x = vec![b'x'; len];
            assert_eq!(first_unlike(&x, &x), len);
            for at in 0..len {
                let mut y = x.clone();
                y[at] = b'y';
                // Not the last that differs, either.
                y[len - 1] = b'z';
                assert_eq!(first_unlike(&x, &y), at.min(len - 1));
                assert_eq!(
                    (first_unlike(&x, &x[..at]), first_unlike(&x[..at], &x)),
                    (at, at)
                );
            }
        }
    }
}
