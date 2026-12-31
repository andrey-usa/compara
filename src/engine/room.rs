//! What a run's report and export lists may hold under a stated budget,
//! shared by the engines that hold them ([`ReportRoom`]).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};

use crate::error::{Error, Result};
use crate::options::Options;

/// What a run's report and export lists may hold under a stated budget
/// (`--memory`, `COMPARA_MEMORY`), decided from counts alone, so that the
/// same input, budget, `--threads` and `--max-rows` answer or are refused
/// the same on every machine and every run, and in a library call.
///
/// Each row a list holds is counted at the bytes the list keeps of it
/// ([`row_bytes`]), whatever the allocator makes of them. The run needs a
/// [`Base`] besides the lists, which its engine counts from what it holds;
/// what the lists take is counted as that engine fills them ([`Lists`]); a
/// report adds [`REPORT_WRITER`]. The lists are made in
/// the room the allocator kept of the reading ([`Base::retained`]) before
/// they need more. Once that passes the budget the lists hold no more rows
/// but go on counting them, so the run stays within the budget, and the
/// refusal made once they are filled ([`ReportRoom::check`]) names a
/// `--memory` that holds every row and a `--max-rows` whose rows fit.
#[derive(Debug)]
pub(crate) struct ReportRoom {
    budget: u64,
    /// Whether the budget came from `--memory`, not `COMPARA_MEMORY`.
    flag: bool,
    /// What the run needs besides its lists and its threads.
    base: u64,
    /// The room the allocator kept of the reading, which the lists fill
    /// first ([`Base::retained`]).
    retained: u64,
    /// The most the join held at once besides `base`, before the lists are
    /// made ([`Base::join`]).
    join: u64,
    /// The threads that decode rows for the lists ([`Base::decoding`]).
    decoding: u64,
    /// What is made before the lists or after them ([`Base::unmade`]).
    unmade: [u64; 2],
    /// The planning estimate the arenas are chosen on ([`Base::plan`]).
    plan: u64,
    /// The threads the run may start, each counted as the budget has the
    /// arenas chosen on the planning estimate ([`Base::plan`]).
    threads: u64,
    /// The share of the budget the engine sizes its own buffers by, in
    /// sixteenths: counted beside `base`.
    keep_16: u64,
    lists: Lists,
    /// The rows a report shows per section (`--max-rows`); `None` without
    /// a report.
    shown: Option<u64>,
    /// Whether each list, changed, added and removed, holds an export's
    /// every row, which `--max-rows` does not shorten.
    every: [bool; 3],
    /// Bytes counted at their own size: an export's changed keys.
    fixed: AtomicU64,
    /// Whether the rows of a repeated key are among them.
    groups: AtomicBool,
    /// Per list, its counted bytes, rows, and the most bytes one row took.
    bytes: [AtomicU64; 3],
    rows: [AtomicU64; 3],
    most: [AtomicU64; 3],
}

/// How the engine holds the rows its lists count, past the run's [`Base`],
/// its threads and [`REPORT_WRITER`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum Lists {
    /// Each in one list that doubles as it fills: a counted byte takes so many
    /// sixteenths, the most measured for the engine: the list, the room it
    /// doubled into, and the copies made of it.
    Doubling(u64),
    /// Each in parts one after another ([`crate::engine::sortmerge::Filling`]),
    /// made so many times. As they are filled they take [`FILLING_16`]; filled,
    /// a 32nd more than they hold at the most, and the order they are read in,
    /// [`ORDER_ROW`] a row.
    InParts(u64),
}

/// What a counted byte takes in sixteenths, on the 50,000-, 200,000- and
/// 1M-row pairs, mostly the same and every cell changed: 1.50 times under
/// `native` and 1.41 under `sortmerge`.
pub(crate) const HELD_ROWS_16: u64 = 28;

/// What a counted byte takes in sixteenths while lists are filled in parts
/// ([`Lists::InParts`]). A part is an eighth of those before it and a
/// sixteenth more; at the worst the rows turn from long texts to bare cells
/// once it is sized, and one of its buffers doubles: 1.21 times what is held,
/// 1.24 with the 32nd that a full part may leave unused.
const FILLING_16: u64 = 20;

/// The bytes of a row's place in the order a list is read in
/// ([`crate::engine::key_order::KeyOrder`]).
const ORDER_ROW: u64 = 8;

/// The fewest rows of a list that `turbo` decodes on a thread more.
pub(crate) const PART_ROWS: u64 = 1 << 12;

/// The rows of a list, each as long as its longest, counted at all of the
/// room a list may double into: 2, 4 or 8 long rows that lengthen by a byte
/// leave it with twice their text, up to 1.03 times the budget when only the
/// longest was counted so. With 16 and more the rest of the count covers it.
const LONG_ROWS: u64 = 8;

/// [`HELD_ROWS_16`] for `sortmerge`'s lists made cells, a `String` a cell,
/// beside the packed rows, as an export has them. Measured 4.7 times what
/// they hold packed.
pub(crate) const CELLS_ROWS_16: u64 = 88;

/// What a run holds past its report's lists while the report is written:
/// measured 0.3 MB with lists of a few rows.
pub(crate) const REPORT_WRITER: u64 = 1 << 20;

/// What a run holds whatever its inputs: the program's own data and the C
/// library's and the runtime's. Measured 3.4 to 3.6 MB of `VmData` comparing
/// two 100-row files, at 1 and 4 threads under one arena.
pub(crate) const PROGRAM: u64 = 4 << 20;

/// What the allocator still holds, for each row of the inputs, of the room
/// that reading and joining them took and gave back: freed, but not handed
/// back to the system. Measured past what the index, the decoded values and
/// the join's lists hold: 3.5 to 3.7 B a row on gen-data's CSV pairs of
/// 50,000, 200,000 and 1M rows, 6 to 8 B on its 200,000-row Parquet pairs,
/// at 1 and 4 threads.
pub(crate) const RETAINED_ROW: u64 = 8;

/// What a run needs besides its threads and its report's and export's
/// lists, counted from what it holds, so the same on every machine.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Base {
    /// The program's own ([`PROGRAM`]) and what the engine holds: its
    /// indexes, decoded values, stores and the join's own lists.
    pub held: u64,
    /// The room the allocator kept of what reading the inputs took and gave
    /// back ([`RETAINED_ROW`] a row). The lists are made in it before they
    /// need more, so it counts beside them as the larger of the two.
    pub retained: u64,
    /// The most the join held at once, before the lists are made and beside
    /// `held`: its parts' and chunks' picks, and their keys while they chose
    /// among them, counted from what they held. It is held where the lists
    /// are held later, so it counts beside them as the larger.
    pub join: u64,
    /// The threads that decode a list's rows, each a row at a time in a
    /// buffer of its own, where the engine fills its lists so (`turbo`): what
    /// the longest row takes there counts beside the lists
    /// ([`ReportRoom::decoded`]). 0 for an engine that does not.
    pub decoding: u64,
    /// What making `turbo`'s sections of repeated keys takes where the budget
    /// did not hold them before the join: once the lists are filled, beside
    /// them; and before there are any. The run makes them after the lists, and
    /// under a budget that holds the second before them, so the less counts.
    pub unmade: [u64; 2],
    /// The planning estimate of the run ([`crate::memory::need_of`]) from
    /// the inputs as read, which the budget weighs to choose the arenas, as
    /// the command line chooses them before the inputs are read: each thread
    /// counts as that choice has it ([`Base::planned`]).
    pub plan: u64,
}

impl Base {
    /// The base of a run that holds `held` bytes besides the program,
    /// having read `rows` input rows.
    pub(crate) fn of(rows: u64, held: u64) -> Base {
        Base {
            held: PROGRAM.saturating_add(held),
            retained: RETAINED_ROW.saturating_mul(rows),
            join: 0,
            decoding: 0,
            unmade: [0; 2],
            plan: 0,
        }
    }

    /// The base with its planning estimate ([`crate::memory::planned`]) of
    /// `inputs` as read, by `engine`, with the threads and outputs `opt`
    /// asks for.
    pub(crate) fn planned(
        self,
        inputs: [crate::memory::Input; 2],
        engine: crate::Engine,
        opt: &Options,
    ) -> Base {
        Base {
            plan: crate::memory::planned(inputs, engine, opt),
            ..self
        }
    }

    /// The base whose join held at most `bytes` besides it ([`Base::join`]).
    pub(crate) fn joined(self, bytes: u64) -> Base {
        Base {
            join: bytes,
            ..self
        }
    }

    /// The base plus `bytes` more held.
    pub(crate) fn and(self, bytes: u64) -> Base {
        Base {
            held: self.held.saturating_add(bytes),
            ..self
        }
    }
}

/// The bytes a list holds for a row of `cells` cells and `text` bytes of
/// text, as [`crate::rowstore::Packed::bytes`] counts them: the text, an end
/// a cell and a start.
pub(crate) fn row_bytes(text: usize, cells: usize) -> usize {
    text.saturating_add(cells.saturating_mul(4))
        .saturating_add(8)
}

/// The bytes a changed row's differing cell holds: its two sides, a row of
/// two cells, and its column.
pub(crate) fn diff_bytes(x: Option<&str>, y: Option<&str>) -> usize {
    row_bytes(x.map_or(0, str::len) + y.map_or(0, str::len), 2) + 4
}

/// What a report and an export may hold once their pair is joined, beside
/// what a plan before the reading weighs, reckoned from counts.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Unread {
    /// Both files' rows, as planned.
    pub rows: u64,
    /// The bytes an export holds at their own size ([`ReportRoom::hold`])
    /// with every row changed that can be; 0 without one.
    pub every: u64,
    /// With one row in [`FEW`] different, changed or else one added for each
    /// removed: the bytes held at their own size, and the lists.
    pub few: [(u64, [List; 3]); 2],
}

/// A list of rows not read yet: how many, and what one of them and the longest
/// count ([`ReportRoom::count`]).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct List {
    pub rows: u64,
    pub row: u64,
    pub longest: u64,
}

/// One row in how many differs, at most, in a pair whose rows a refusal before
/// the reading counts in the budget it names ([`Unread::few`]).
pub(crate) const FEW: u64 = 100;

/// ": give `--memory NM` or more" for `least` megabytes, or `COMPARA_MEMORY=NM`
/// where the budget came from there (not `flag`). `smaller` is another budget,
/// said where it is lower, and the pairs it answers, of a refusal before the
/// files are read. The larger comes first: whoever takes the first value named
/// takes one that answers. How many rows differ and how long the longest is are
/// known only once they are read, and no bound known before is near them (a
/// file may be one long row, and every row may differ), so that refusal says
/// the budget may be refused again.
pub(crate) fn budget_hint(least: u64, smaller: Option<(u64, String)>, flag: bool) -> String {
    let again = smaller.is_some();
    let mut hint = budgets_hint(least, smaller, flag);
    if again {
        hint.push_str(unread(true));
    }
    hint
}

/// What a refusal before the files are read says of the budget it names: what
/// may take more is known only then. `lists`: a report or an export holds rows.
pub(crate) fn unread(lists: bool) -> &'static str {
    if lists {
        "; with more or longer rows that differ, or where many keys repeat, it may be refused \
         again, once they are read"
    } else {
        "; where many keys repeat it may be refused again, once they are read"
    }
}

/// [`budget_hint`] of a refusal before the files are read, `smaller` told where
/// a report or an export holds rows.
pub(crate) fn unread_hint(least: u64, smaller: Option<(u64, String)>, flag: bool) -> String {
    let more = if smaller.is_none() { unread(false) } else { "" };
    budget_hint(least, smaller, flag) + more
}

/// [`budget_hint`] of a run that `least` holds however many rows differ.
pub(crate) fn budgets_hint(least: u64, smaller: Option<(u64, String)>, flag: bool) -> String {
    let give = |megabytes: u64| {
        if flag {
            format!("`--memory {megabytes}M`")
        } else {
            format!("`COMPARA_MEMORY={megabytes}M`")
        }
    };
    let mut hint = format!(": give {} or more", give(least));
    if let Some((smaller, pairs)) = smaller
        && smaller < least
    {
        hint.push_str(&format!(", or {} where {pairs}", give(smaller)));
    }
    hint
}

impl ReportRoom {
    /// The room for a run whose engine needs `base` besides its lists, its
    /// threads and `keep_16` sixteenths of the budget for buffers it sizes
    /// by it, and holds its lists as `lists` says,
    /// `every` saying which of them (changed, added, removed) hold an
    /// export's every row; `None` without a stated budget or with no list
    /// held.
    pub(crate) fn of(
        opt: &Options,
        base: Base,
        keep_16: u64,
        lists: Lists,
        every: [bool; 3],
    ) -> Option<Arc<ReportRoom>> {
        let budget = crate::memory::stated(opt.memory)?;
        if !opt.row_lists && !every.contains(&true) {
            return None;
        }
        Some(Arc::new(ReportRoom {
            budget,
            flag: opt.memory.is_some(),
            base: base.held,
            retained: base.retained,
            join: base.join,
            decoding: base.decoding,
            unmade: base.unmade,
            plan: base.plan,
            threads: opt.thread_budget() as u64,
            keep_16: keep_16.min(8),
            lists,
            shown: opt.row_lists.then_some(opt.max_rows as u64),
            every,
            fixed: AtomicU64::new(0),
            groups: AtomicBool::new(false),
            bytes: Default::default(),
            rows: Default::default(),
            most: Default::default(),
        }))
    }

    /// What the run needs under the budget `budget` besides its lists, the
    /// room the allocator kept and the share of the budget its engine keeps:
    /// `base` and its threads.
    fn fixed_at(&self, budget: u64) -> u64 {
        let per_thread = crate::memory::thread_need_planned(budget, self.plan);
        self.base
            .saturating_add(per_thread.saturating_mul(self.threads))
    }

    /// What the run needs besides its lists under the budget `budget`.
    fn without(&self, budget: u64) -> u64 {
        self.fixed_at(budget)
            .saturating_add(self.retained.max(self.join))
            .saturating_add(budget / 16 * self.keep_16)
    }

    /// What lists of `bytes` counted bytes and `rows` rows take, the most of as
    /// they are filled and as they are read.
    fn taken(&self, bytes: u64, rows: u64) -> u64 {
        let times = |n: u64, sixteenths: u64| {
            let all = u128::from(n) * u128::from(sixteenths) / 16;
            u64::try_from(all).unwrap_or(u64::MAX)
        };
        match self.lists {
            Lists::Doubling(sixteenths) => times(bytes, sixteenths)
                .saturating_add(self.doubled(32u64.saturating_sub(sixteenths))),
            Lists::InParts(made) => times(bytes, FILLING_16)
                .saturating_add(self.doubled(32 - FILLING_16))
                .max((bytes + bytes / 32).saturating_add(rows.saturating_mul(ORDER_ROW)))
                .saturating_mul(made),
        }
    }

    /// What the run needs under `budget` with lists of `lists`, counted bytes
    /// and rows, and `fixed` more, besides the share of the budget its engine
    /// keeps.
    fn rest(&self, budget: u64, lists: [u64; 2], fixed: u64) -> u64 {
        let writer = if self.shown.is_some() {
            REPORT_WRITER
        } else {
            0
        };
        // Bytes held at their own size (an export's changed keys) are held
        // beside the room the allocator kept, not in it: within 1% of the
        // peak of a Parquet export when they were counted in it.
        let lists = writer.saturating_add(self.taken(lists[0], lists[1]));
        let [after, before] = self.unmade;
        let unmade = lists.saturating_add(after).min(before);
        let lists = lists.saturating_add(self.decoded()).max(unmade);
        self.fixed_at(budget)
            .saturating_add(lists.max(self.retained).max(self.join))
            .saturating_add(fixed)
    }

    /// What lists of a few long rows take past the sixteenths a counted byte
    /// is given, `short` of twice its own: a list doubles as it fills, so a
    /// short row after a long one takes the long one's room again, and a list
    /// that is mostly [`LONG_ROWS`] rows or fewer may hold twice its bytes.
    fn doubled(&self, short: u64) -> u64 {
        let load = |n: &AtomicU64| n.load(AtomicOrdering::Relaxed);
        self.bytes
            .iter()
            .zip(&self.most)
            .fold(0, |sum, (all, most)| {
                let long = load(all).min(load(most).saturating_mul(LONG_ROWS));
                sum.saturating_add((long / 16).saturating_mul(short))
            })
    }

    /// What the longest row takes in the buffers it is decoded into, one a
    /// thread that fills the list it is in: a list has a thread for every
    /// [`PART_ROWS`] rows. The lists are filled one after another, so it is
    /// the most any of them takes.
    fn decoded(&self) -> u64 {
        let load = |n: &AtomicU64| n.load(AtomicOrdering::Relaxed);
        let a_list = |(rows, most): (&AtomicU64, &AtomicU64)| {
            let threads = self.decoding.min(load(rows).div_ceil(PART_ROWS));
            load(most).saturating_mul(threads)
        };
        let lists = self.rows.iter().zip(&self.most).map(a_list);
        lists.max().unwrap_or(0)
    }

    /// What the run needs under `budget` with lists of `lists`, counted bytes
    /// and rows, and `fixed` more.
    fn need_under(&self, budget: u64, lists: [u64; 2], fixed: u64) -> u64 {
        self.rest(budget, lists, fixed)
            .saturating_add(budget / 16 * self.keep_16)
    }

    /// [`ReportRoom::need_under`] the run's budget.
    fn need(&self, lists: [u64; 2], fixed: u64) -> u64 {
        self.need_under(self.budget, lists, fixed)
    }

    /// The least budget, in megabytes, that holds lists of `lists`, counted
    /// bytes and rows, and `fixed` more. Weighed first as under one arena shared by
    /// every thread; a budget that large may give each thread its own, which
    /// counts more a thread, and is then weighed as that. So is one at or
    /// under the budget refused: that budget gave each thread its own, where
    /// a smaller one, which would answer, gives them one to share.
    pub(crate) fn least(&self, lists: [u64; 2], fixed: u64) -> u64 {
        let at = |budget: u64| {
            let named =
                u128::from(self.rest(budget, lists, fixed)) * 16 / u128::from(16 - self.keep_16);
            u64::try_from(named)
                .unwrap_or(u64::MAX)
                .div_ceil(1 << 20)
                .max(1)
        };
        let over = (self.budget >> 20) + 1;
        let shared = at(0);
        let bytes = shared.saturating_mul(1 << 20);
        if shared >= over && self.need_under(bytes, lists, fixed) <= bytes {
            shared
        } else {
            at(u64::MAX).max(over)
        }
    }

    /// The room for weighing, before its inputs are read, a run whose
    /// `base` holds what it does and `threads` threads ([`ReportRoom::floor`]);
    /// `None` without a stated budget.
    pub(crate) fn before(
        opt: &Options,
        base: Base,
        threads: u64,
        keep_16: u64,
    ) -> Option<ReportRoom> {
        let budget = crate::memory::stated(opt.memory)?;
        Some(ReportRoom {
            budget,
            flag: opt.memory.is_some(),
            base: base.held,
            retained: base.retained,
            join: base.join,
            decoding: base.decoding,
            unmade: base.unmade,
            plan: base.plan,
            threads,
            keep_16: keep_16.min(8),
            lists: Lists::Doubling(0),
            shown: opt.row_lists.then_some(opt.max_rows as u64),
            every: [false; 3],
            fixed: AtomicU64::new(0),
            groups: AtomicBool::new(false),
            bytes: Default::default(),
            rows: Default::default(),
            most: Default::default(),
        })
    }

    /// What [`ReportRoom::floor`] weighs a run to need under the stated
    /// budget, 0 without one.
    pub(crate) fn floor_need(opt: &Options, base: Base, threads: u64, keep_16: u64) -> u64 {
        ReportRoom::before(opt, base, threads, keep_16).map_or(0, |room| room.need([0; 2], 0))
    }

    /// Refuses, before its inputs are read, a run whose `base` alone needs
    /// more than a stated budget: what it holds, `threads` threads as the
    /// budget has the arenas chosen ([`Base::plan`]), `keep_16` sixteenths of
    /// the budget its engine sizes buffers by, and, with a report, what the
    /// report's writer holds or the room the allocator kept, the larger
    /// ([`ReportRoom::check`] counts the same, with the rows the lists hold,
    /// which are not known yet). With a report or an export the refusal names
    /// budgets that also hold `unread`, what the run may hold once its inputs
    /// are joined ([`ReportRoom::named`]). `unread` does not decide the
    /// refusal, as a run may hold far less.
    /// `what` says what the named budget holds. Every figure is a count, so
    /// the same inputs, budget and `--threads` answer or are refused the
    /// same everywhere. Answers what the run was weighed to need, 0 without
    /// a stated budget.
    pub(crate) fn floor(
        opt: &Options,
        base: Base,
        threads: u64,
        keep_16: u64,
        engine: &str,
        what: &str,
        unread: Option<Unread>,
    ) -> Result<u64> {
        let Some(room) = ReportRoom::before(opt, base, threads, keep_16) else {
            return Ok(0);
        };
        let need = room.need([0; 2], 0);
        if std::env::var_os("COMPARA_PHASES").is_some() {
            crate::tell!(
                "budget floor: held {} retained {} plan {} need {need} budget {}",
                base.held,
                base.retained,
                base.plan,
                room.budget
            );
        }
        if need <= room.budget {
            return Ok(need);
        }
        let budget = room.budget;
        let floor = room.least([0; 2], 0);
        let (least, smaller) = room.named(opt, unread, floor);
        Err(Error::input(format!(
            "comparing these files with the {engine} engine needs about {least} MB here ({what}), \
             more than the {} budget",
            crate::source::human(budget)
        ))
        .with_hint(budget_hint(least, smaller, opt.memory.is_some()))
        .of_budget())
    }

    /// The budgets, in megabytes, a refusal before the reading names, for
    /// [`budget_hint`]: `floor`, or the least that holds every row changed and
    /// few rows different ([`Unread`]), where that is more; and a smaller one
    /// with the pairs it holds. Weighed as [`ReportRoom::check`] weighs the
    /// lists once they are filled, every thread counted.
    pub(crate) fn named(
        self,
        opt: &Options,
        unread: Option<Unread>,
        floor: u64,
    ) -> (u64, Option<(u64, String)>) {
        let Some(unread) = unread else {
            return (floor, None);
        };
        let threads = opt.thread_budget() as u64;
        let mut room = ReportRoom {
            threads,
            decoding: threads,
            lists: Lists::InParts(1),
            ..self
        };
        let mut least = |beside: u64, lists: [List; 3]| {
            let bytes = lists.map(|l| l.rows.saturating_mul(l.row));
            room.bytes = bytes.map(AtomicU64::new);
            room.rows = lists.map(|l| l.rows.into());
            room.most = lists.map(|l| l.longest.into());
            let all = room.counted();
            // Held by the budget refused, these did not refuse it: `floor` did.
            if room.need(all, beside) <= room.budget {
                floor
            } else {
                room.least(all, beside).max(floor)
            }
        };
        let [none, every] = [0, unread.every].map(|beside| least(beside, Default::default()));
        let [changed, apart] = unread.few.map(|(beside, lists)| least(beside, lists));
        let few = changed.max(apart);
        let smaller = if few < every {
            (few, format!("at most 1 row in {FEW} differs"))
        } else if opt.row_lists {
            (none, "no row differs".into())
        } else {
            (every, "no row was added or removed".into())
        };
        (every.max(few), Some(smaller))
    }

    /// Counts a row of `bytes` for list `slot`, and says whether the lists
    /// may still hold it: whether every row counted so far fits.
    pub(crate) fn count(&self, slot: usize, bytes: usize) -> bool {
        let bytes = bytes as u64;
        self.bytes[slot].fetch_add(bytes, AtomicOrdering::Relaxed);
        self.rows[slot].fetch_add(1, AtomicOrdering::Relaxed);
        self.most[slot].fetch_max(bytes, AtomicOrdering::Relaxed);
        !self.over()
    }

    /// Counts `bytes` held at their own size beside the lists.
    pub(crate) fn hold(&self, bytes: u64) {
        self.fixed.fetch_add(bytes, AtomicOrdering::Relaxed);
    }

    /// [`ReportRoom::hold`] for the rows of a repeated key while they are
    /// compared.
    pub(crate) fn hold_group(&self, bytes: u64) {
        self.groups.store(true, AtomicOrdering::Relaxed);
        self.hold(bytes);
    }

    /// The bytes and the rows counted for the lists so far.
    pub(crate) fn counted(&self) -> [u64; 2] {
        [&self.bytes, &self.rows].map(|all| {
            let each = all.iter().map(|n| n.load(AtomicOrdering::Relaxed));
            each.fold(0, u64::saturating_add)
        })
    }

    /// Whether what was counted so far already takes the run past the budget,
    /// so that [`ReportRoom::check`] refuses it whatever is counted next.
    pub(crate) fn over(&self) -> bool {
        let fixed = self.fixed.load(AtomicOrdering::Relaxed);
        self.need(self.counted(), fixed) > self.budget
    }

    /// Refuses the run if what its lists counted takes it past the budget:
    /// called once they are filled, before anything is made of them. Every
    /// figure in the refusal is a count, so it reads the same on every run.
    pub(crate) fn check(&self) -> Result<()> {
        let load = |a: &[AtomicU64; 3]| a.each_ref().map(|n| n.load(AtomicOrdering::Relaxed));
        let (bytes, rows, most) = (load(&self.bytes), load(&self.rows), load(&self.most));
        let fixed = self.fixed.load(AtomicOrdering::Relaxed);
        let lists = self.counted();
        let need = self.need(lists, fixed);
        if std::env::var_os("COMPARA_PHASES").is_some() {
            crate::tell!(
                "report room: without {} join {} counted {} fixed {fixed} rows {rows:?} need {need} budget {}",
                self.without(self.budget),
                self.join,
                lists[0],
                self.budget
            );
        }
        if need <= self.budget {
            return Ok(());
        }
        let human = crate::source::human;
        let least = self.least(lists, fixed);
        let mut hint = budget_hint(least, None, self.flag);
        // The most rows a section may show that fit: each list holds one
        // past them, each row at most the most one took.
        let fits = |shown: u64| {
            let lists = (0..3).fold([0u64; 2], |sum, s| {
                let shown = if self.every[s] {
                    u64::MAX
                } else {
                    shown.saturating_add(1)
                };
                [
                    sum[0].saturating_add(bytes[s].min(shown.saturating_mul(most[s]))),
                    sum[1].saturating_add(rows[s].min(shown)),
                ]
            });
            self.need(lists, fixed) <= self.budget
        };
        if let Some(cap) = self.shown
            && cap > 1
            && fits(1)
        {
            let (mut lo, mut hi) = (1u64, cap - 1);
            while lo < hi {
                let mid = lo + (hi - lo).div_ceil(2);
                if fits(mid) {
                    lo = mid;
                } else {
                    hi = mid - 1;
                }
            }
            hint.push_str(&format!(", or `--max-rows {lo}` or fewer"));
        }
        let groups = self.groups.load(AtomicOrdering::Relaxed);
        let what = match (self.shown.is_some(), self.every.contains(&true), groups) {
            (true, true, false) => "the report's and the export's rows",
            (true, true, true) => "the report's, the export's and the repeated keys' rows",
            (false, true, false) => "the export's rows",
            (false, true, true) => "the export's and the repeated keys' rows",
            (true, false, false) => "the report's rows",
            (true, false, true) => "the report's and the repeated keys' rows",
            (false, false, _) => "the repeated keys' rows",
        };
        let without = self.without(self.budget);
        let budget = human(self.budget);
        let said = match need.saturating_sub(without) {
            // What was held before there were any is over the budget alone.
            0 => format!(
                "comparing these files needs {} here before {what}, more than the {budget} budget",
                human(without)
            ),
            more => format!(
                "{what} need {} here beside the {} the run needs without them, more than the \
                 {budget} budget",
                human(more),
                human(without)
            ),
        };
        Err(Error::input(said).with_hint(hint).of_budget())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A list of a few long rows is counted at twice its bytes, and one of
    /// many rows as its engine is measured.
    #[test]
    fn long_rows_count_the_room_their_list_doubles_into() {
        let opt = Options {
            memory: Some(1 << 30),
            row_lists: true,
            ..Options::with_key(["id"])
        };
        let need = |lists: Lists, rows: usize, bytes: usize| {
            let room = ReportRoom::of(&opt, Base::default(), 0, lists, [false; 3]);
            let room = room.expect("a stated budget");
            let empty = room.need([0; 2], 0);
            (0..rows).for_each(|_| assert!(room.count(0, bytes)));
            room.need([(rows * bytes) as u64, rows as u64], 0) - empty
        };
        let doubling = Lists::Doubling(HELD_ROWS_16);
        assert_eq!(need(doubling, 1, 32 << 20), 64 << 20);
        assert_eq!(need(doubling, 8, 4 << 20), 64 << 20);
        assert_eq!(need(doubling, 32 << 10, 1 << 10), (56 << 20) + 8 * 256);
        // In parts, many rows take a quarter more as they are filled, and the
        // shortest the more when their order is made; made twice, twice that.
        for (made, times) in [(1, 1), (2, 2)] {
            let parts = Lists::InParts(made);
            assert_eq!(need(parts, 1, 32 << 20), times * (64 << 20));
            let many = (40 << 20) + 8 * 768;
            assert_eq!(need(parts, 32 << 10, 1 << 10), times * many);
            let short = ((33 * 16) << 15) + (8 << 20);
            assert_eq!(need(parts, 1 << 20, 16), times * short);
        }
    }

    /// The buffers a list's rows are decoded into count for as many threads as
    /// decode them, once a list and for the list where they are the most.
    #[test]
    fn the_longest_row_counts_once_a_thread_that_decodes_its_list() {
        const MB: u64 = 1 << 20;
        let opt = Options {
            memory: Some(1 << 40),
            row_lists: true,
            ..Options::with_key(["id"])
        };
        let need = |decoding: u64, slot: usize, rows: u64| {
            let base = Base {
                decoding,
                ..Base::default()
            };
            let room = ReportRoom::of(&opt, base, 0, Lists::Doubling(32), [false; 3])
                .expect("a stated budget");
            let empty = room.need([0; 2], 0);
            room.count(0, MB as usize);
            for _ in 0..rows {
                room.count(slot, 2 * MB as usize);
            }
            room.need([0; 2], 0) - empty
        };
        assert_eq!(need(0, 1, 5), 0);
        assert_eq!(need(4, 1, 5), 2 * MB);
        assert_eq!(need(4, 0, 5), 2 * MB);
        assert_eq!(need(4, 1, PART_ROWS), 2 * MB);
        assert_eq!(need(4, 1, PART_ROWS + 1), 4 * MB);
        assert_eq!(need(4, 2, 9 * PART_ROWS), 8 * MB);
    }

    /// A refusal names a budget over the one it refuses, and that one holds
    /// what it was named for: also where the budget refused gives each thread
    /// an arena and one below it, which has them share one, would answer.
    #[test]
    fn a_refusal_names_a_budget_over_the_one_refused_that_answers() {
        const MB: u64 = 1 << 20;
        let mut refused_over_one_that_answers = 0;
        for keep_16 in [0, 4] {
            for plan in (40..100).step_by(5) {
                let mut answered = false;
                for budget in 2..300 {
                    let opt = Options {
                        memory: Some(budget * MB + 7),
                        threads: Some(4),
                        row_lists: true,
                        ..Options::with_key(["id"])
                    };
                    let base = Base {
                        plan: plan * MB,
                        ..Base::of(1000, 100 * MB)
                    };
                    let room = ReportRoom::of(&opt, base, keep_16, Lists::InParts(1), [false; 3])
                        .expect("a stated budget");
                    let lists = [3 * MB, 1];
                    room.count(0, lists[0] as usize);
                    if room.check().is_ok() {
                        answered = true;
                        continue;
                    }
                    let named = room.least(lists, 0);
                    assert!(named > budget, "{budget}M refused, {named}M named");
                    let need = room.need_under(named * MB, lists, 0);
                    assert!(need <= named * MB, "{named}M named, {need} needed");
                    refused_over_one_that_answers += u32::from(answered);
                }
            }
        }
        assert!(refused_over_one_that_answers > 0, "the case is not covered");
    }
}
