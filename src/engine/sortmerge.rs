//! The out-of-core engine: sort both files by key, then walk them together.
//!
//! The other engines hold at least one whole file in memory, so the largest
//! comparison is bounded by the machine. This one is bounded by disk instead.
//! Batches of rows are sorted and spilled, the spilled runs are merged back as
//! one ordered stream, and the join is a single ordered pass down both sides at
//! once — so memory holds a few batches, one row per run, and the capped
//! report, and nothing else grows with the file.
//!
//! The two files are sorted at once, on two threads, and each spills a batch on
//! a thread of its own while the next one is read: two batches per file are in
//! memory at the peak. A row is held as text packed into the batch's one buffer
//! ([`Packed`]), not as a `String` per cell, which is where this engine used to
//! spend most of its time.
//!
//! That is the classical answer to comparing data larger than memory, and it is
//! what reconciliation systems have done since the files lived on tape. It is
//! not the fastest engine here and is not meant to be: sorting is `O(n log n)`
//! where a hash join is linear, and the spill writes the data twice more. What
//! it buys is that the answer does not depend on how much RAM you have.
//!
//! Duplicate keys are nearly free, because sorting puts the repeats next to each
//! other, and the sections come out in key order for the same reason, so nothing
//! is sorted a second time at the end.

use std::cmp::Ordering;
use std::fs::File;
use std::io::{BufRead, Read, Write};
use std::path::Path;
use std::sync::{Arc, mpsc};

use crate::buffered::{Buffered, Flushed};
use crate::columns::{differs_text, names_listed, names_read, resolve};
use crate::contract::{Cell, CellDiff, ColumnStat, Counts, EngineResult, Section, Uneven, Val};
use crate::engine::key_order::KeyOrder;
use crate::engine::room::{
    self, CELLS_ROWS_16, HELD_ROWS_16, Lists, ReportRoom, diff_bytes, row_bytes,
};
use crate::error::{Error, Result};
use crate::groups::{self, Rows as _, Settled};
use crate::options::Options;
use crate::phases::Phases;
use crate::report::{Checked, PackedRow, PayloadHead, ReportSections, Rows};
use crate::rowstore::{CellRows, Joined, Packed, Rooms, fit};
use crate::sections::{ExportDir, ExportHeader, assemble, finish_export, row_headers};
use crate::source::WorkDir;

/// How much memory a batch may occupy before it is spilled: its packed text,
/// four bytes a cell and the sort's four bytes a row.
const DEFAULT_BATCH_BYTES: usize = 32 << 20;

/// Overrides the batch budget so the spill and merge path can be exercised on a
/// file small enough to assert about. A comparison below the default never
/// spills at all, which would leave the interesting half of this module untested.
pub const BATCH_BYTES_ENV: &str = "COMPARA_SORTMERGE_BATCH_BYTES";

/// A spilled run's read buffer when the merge has the room: the size every
/// run was read through before the budget sized them.
const RUN_BUFFER_MAX: usize = 64 << 10;

/// The least a spilled run is read through, a page. The merge reads at most
/// as many runs at once as its memory holds buffers of this size; more are
/// merged a group at a time first.
const RUN_BUFFER_MIN: usize = 4 << 10;

/// The batch size: the override, or the default -- unless the process has a
/// heap limit (`ulimit -d`, or a container's, see `memory::contain`) or a stated budget
/// (`--memory`), when it is a sixteenth of that, so a comparison handed to
/// this engine for want of memory fits what it was handed with. Both files
/// are sorted at once, each with a batch being filled and one being written,
/// and a batch can briefly hold twice its size while it grows. Of the limit,
/// what an engine before this one left `held` is not this one's.
fn batch_bytes(opt: &Options, held: u64) -> usize {
    if let Some(n) = batch_named() {
        return n;
    }
    let allowance = [
        crate::memory::heap_limit().map(|h| h.saturating_sub(held)),
        crate::memory::stated(opt.memory),
    ]
    .into_iter()
    .flatten()
    .min();
    allowance.map_or(DEFAULT_BATCH_BYTES, batch_within)
}

/// The batch size [`BATCH_BYTES_ENV`] names, if it does.
fn batch_named() -> Option<usize> {
    let named = std::env::var(BATCH_BYTES_ENV).ok()?;
    named.trim().parse().ok().filter(|n| *n > 0)
}

/// The batch size of a sort that may use `bytes` in all.
fn batch_within(bytes: u64) -> usize {
    ((bytes / 16) as usize).clamp(1 << 20, DEFAULT_BATCH_BYTES)
}

pub fn compare(
    a_path: &Path,
    b_path: &Path,
    opt: &Options,
    want_packed: bool,
) -> Result<EngineResult> {
    compare_after(a_path, b_path, opt, 0, want_packed)
}

/// [`compare`], in a process where the engine that ran before it left `held`
/// bytes of the heap limit mapped: `auto` hands a pair `turbo` refused to this
/// engine, and what `turbo` mapped -- its threads' stacks, which the C library
/// keeps for the next thread, and their heaps -- stays counted against the
/// limit. Sized from the whole limit, the batches and the merge's buffers did
/// not fit beside it (the 2M-row pair at 16 threads, 31 and 32 MB: 2 of 6
/// runs refused where a named sortmerge answered).
pub(crate) fn compare_after(
    a_path: &Path,
    b_path: &Path,
    opt: &Options,
    held: u64,
    want_packed: bool,
) -> Result<EngineResult> {
    let budget = batch_bytes(opt, held);
    let a_header = read_header(a_path, opt)?;
    let b_header = read_header(b_path, opt)?;
    let resolved = resolve(&a_header, &b_header, opt)?;

    let key_size = opt.key.len();
    let width = key_size + resolved.compared.len();
    // The runs hold every row of both files: the directory is this user's
    // alone, and goes with what is in it however the run ends.
    let guard = crate::source::TempDir::new("sortmerge")?;
    let work = guard.dir();
    let room = crate::source::free_space(&std::env::temp_dir());

    let mut phases = Phases::new("");
    let paths = [a_path, b_path];
    let headers = [&a_header, &b_header];
    let weigh = Weigh::of(paths, headers, &resolved.compared, opt, budget)?;
    let weigh = weigh.as_ref();
    let sort = |side: usize| -> Result<Runs> {
        let (path, header) = (paths[side], headers[side]);
        stream_into(
            work,
            side,
            path,
            header,
            &resolved.compared,
            opt,
            budget,
            weigh,
        )
        .map_err(|e| match e.no_room() {
            Some(kind) => no_room_for_runs(&e, kind, paths, room),
            None => e,
        })
    };
    let sort_b = || sort(1);
    let (a_runs, b_runs) = if opt.thread_budget() > 1 {
        std::thread::scope(|scope| {
            // Refused a thread, B is sorted here, after A.
            let b = crate::parallel::spawn(scope, &sort_b);
            let a = sort(0);
            let b = b
                .join()
                .unwrap_or_else(|_| Err(Error::new("sorting the B file panicked")));
            (a, b)
        })
    } else {
        (sort(0), sort_b())
    };
    let (a_runs, b_runs) = (a_runs?, b_runs?);
    let (a_rows, b_rows) = (a_runs.rows, b_runs.rows);
    let (a_uneven, b_uneven) = (a_runs.uneven, b_runs.uneven);
    let longest = [a_runs.held.longest, b_runs.held.longest];
    let held = [a_runs.held, b_runs.held];
    let mut read_ahead = opt.thread_budget() > 2;
    if let Some(weigh) = weigh {
        weigh.refuse_over(held, held)?;
        // Read ahead only where the budget has the room, which rows longer
        // than a block can take: read in turn, the merge holds none of it.
        read_ahead &= weigh.need(held, true) <= weigh.budget;
    }
    phases.mark("read and sort (2 ways)");

    let (ca, cb) = (a_runs.sorted()?, b_runs.sorted()?);

    // Under a stated budget the report's and export's rows are counted as
    // the merge holds them ([`ReportRoom`]); with an export they are made
    // cells, beside the packed rows. A caller that asks for cells rather than
    // the packed rows is weighed as the command line is, so the same options
    // answer or are refused the same either way.
    let exporting = opt.export_dir.is_some();
    let room = ReportRoom::of(
        opt,
        weigh.map_or(room::Base::default(), |weigh| {
            weigh.merge_base(held, read_ahead, opt, opt.thread_budget() as u64)
        }),
        MERGE_KEEP_16,
        Lists::Doubling(if exporting {
            CELLS_ROWS_16
        } else {
            HELD_ROWS_16
        }),
        [false, exporting, exporting],
    )
    .or_else(|| {
        // With no list, the rows of a repeated key are all there is to count.
        let weigh = weigh?;
        let base = weigh.merge_base(held, read_ahead, opt, weigh.threads);
        ReportRoom::before(opt, base, weigh.threads, MERGE_KEEP_16).map(Arc::new)
    });
    let dups = || Dups::new(&opt.key, opt.max_rows, opt.row_lists).within(room.as_ref());
    let (mut dup_a, mut dup_b) = (dups(), dups());
    let mut join = |mut ca: Box<dyn Cursor>, mut cb: Box<dyn Cursor>| {
        merge_join(
            &mut ca,
            &mut cb,
            opt,
            &resolved.compared,
            a_rows,
            b_rows,
            longest,
            &mut dup_a,
            &mut dup_b,
            exporting,
            room.as_ref(),
        )
    };
    let merged = if read_ahead {
        std::thread::scope(|scope| {
            let ca = Ahead::start(scope, ca, width, Block::of(budget, longest[0]))?;
            let cb = Ahead::start(scope, cb, width, Block::of(budget, longest[1]))?;
            join(ca, cb)
        })?
    } else {
        join(ca, cb)?
    };
    if let Some(room) = &room {
        // The duplicate keys' sections are made one after the other, each
        // one's packed keys going once it is, and in the room the merge's
        // buffers had.
        let (a, b) = (dup_a.section_held(), dup_b.section_held());
        let sections = a.max((a + b).saturating_sub(dup_a.counted));
        let merge = weigh.map_or(0, |weigh| weigh.after_merge(held, read_ahead));
        room.hold(sections.saturating_sub(merge));
        room.check()?;
    }
    // The cursors, their runs' buffers and the read-ahead threads are gone
    // here: the report's rows are built in the room they had, packed, and the
    // cells are decoded only for an engine that has to hand them on.
    let packed = want_packed && opt.row_lists && opt.export_dir.is_none();
    let (joined, packed) = if packed {
        let packed = merged.into_packed(&opt.key, &resolved.compared)?;
        (None, Some(packed))
    } else {
        (Some(merged.joined()?), None)
    };
    phases.mark("merge join");

    let mut meta = resolved.meta(&opt.key, a_header.len(), b_header.len())?;
    (meta.a_uneven, meta.b_uneven) = (a_uneven, b_uneven);
    let (dup_a, dup_b) = (dup_a.section()?, dup_b.section()?);
    let out = match joined {
        Some(joined) => assemble(meta, joined, dup_a, dup_b, opt)?,
        None => {
            let packed = packed.expect("a packed join");
            let counts = packed.counts;
            let columns = crate::alloc::column_stats(&packed.columns)?;
            // The rows travel packed: the report is built from them. The
            // sections here stay empty, so no cell is decoded for a report
            // that never reads them; `--json` reads the counts alone.
            EngineResult {
                meta,
                counts,
                columns,
                changed: Section::empty(opt.key.clone()),
                added: Section::empty(Vec::new()),
                removed: Section::empty(Vec::new()),
                dup_a,
                dup_b,
                packed: Some(packed),
            }
        }
    };
    drop(guard);
    Ok(out)
}

// ---------------------------------------------------------------------------
// Weighing a stated budget
// ---------------------------------------------------------------------------

/// What the sort and the merge hold of one file, counted.
#[derive(Clone, Copy, Debug, Default)]
struct Side {
    /// The file's bytes, which a batch's text is sized from.
    file: usize,
    /// Its rows and their bytes in the batches, as the batches are cut.
    rows: usize,
    packed: usize,
    /// The most rows of one batch.
    most: usize,
    /// The bytes of text its longest row holds, and of its longest record.
    longest: usize,
    record: usize,
    /// What its runs' buffers and heads hold ([`merge_cost`]), once it is
    /// sorted.
    merge: usize,
}

impl Side {
    /// Counts a batch that has all of its rows.
    fn batch(&mut self, batch: &Packed) {
        self.rows = self.rows.saturating_add(batch.len());
        self.packed = self.packed.saturating_add(batch_size(batch));
        self.most = self.most.max(batch.len());
        self.longest = self.longest.max(batch.longest_row());
    }

    /// Whether the file takes more than one batch of `batch` bytes.
    fn spills(&self, batch: usize) -> bool {
        self.packed >= batch
    }

    /// What a batch holds: its text, sized at once or as long as a row past
    /// that, and its cells' ends and rows' starts, which double as they fill.
    fn a_batch(&self, batch: usize, width: usize) -> usize {
        let text = self.file.min(batch).max(self.longest);
        text.saturating_add(ends_held(self.most, width))
    }

    /// What sorting it holds: the batch being filled and the one being
    /// written, its order, the buffers it is read and written through, and
    /// the record being read, whose buffer doubles.
    fn sort(&self, batch: usize, width: usize) -> usize {
        let batches = if self.spills(batch) { 2 } else { 1 };
        self.a_batch(batch, width)
            .saturating_mul(batches)
            .saturating_add(self.most.saturating_mul(SORT_ROW))
            .saturating_add(RUN_BUFFER_MAX)
            .saturating_add(self.record.saturating_add(1).next_power_of_two())
    }

    /// What it holds once sorted: nothing but its runs' names if it spilled,
    /// or else its one batch and that one's order. Nothing is certain of a
    /// file no batch of which was seen.
    fn sorted(&self, batch: usize, width: usize) -> usize {
        if self.rows == 0 || self.spills(batch) {
            return 0;
        }
        self.a_batch(batch, width)
            .saturating_add(self.most.saturating_mul(size_of::<u32>()))
    }

    /// What merging it holds: its batch, or its runs' buffers and heads and a
    /// row as it is read back; the row being compared; and the blocks read
    /// ahead of it, if they are.
    fn merge(&self, batch: usize, width: usize, ahead: bool) -> usize {
        let row = self.longest.saturating_add(ends_held(1, width));
        let from = if self.spills(batch) {
            let runs = if self.merge > 0 {
                self.merge
            } else {
                batch.max(2 * RUN_BUFFER_MIN + 2 * head_cost(self.longest, width))
            };
            runs.saturating_add(row)
        } else {
            self.sorted(batch, width)
        };
        let blocks = if ahead {
            Block::of(batch, self.longest).held(width) * AHEAD_BLOCKS
        } else {
            0
        };
        from.saturating_add(row).saturating_add(blocks)
    }

    /// The same file in batches of `to` bytes, not `from`.
    fn in_batches(self, from: usize, to: usize) -> Side {
        if from == to {
            return self;
        }
        let most = self.most as u128 * to as u128 / from.max(1) as u128 + 1;
        Side {
            most: usize::try_from(most).unwrap_or(usize::MAX).min(self.rows),
            merge: 0,
            ..self
        }
    }
}

/// What sorting a batch holds for each of its rows ([`sorted_order`]).
const SORT_ROW: usize = size_of::<u128>() + size_of::<u32>();

/// The bytes a batch is counted at against its budget: its rows, and four a
/// row for its order.
fn batch_size(batch: &Packed) -> usize {
    batch.bytes() + batch.len() * 4
}

/// What [`Packed`] holds of `rows` rows of `width` cells besides their text:
/// four bytes a cell and eight a row, in rooms that double as they fill.
fn ends_held(rows: usize, width: usize) -> usize {
    let doubled = |least: usize, n: usize| {
        let mut room = if n == 0 { 0 } else { least.max(4) };
        while room < n {
            room = room.saturating_mul(2);
        }
        room
    };
    let ends = doubled(width, rows.saturating_mul(width));
    let starts = doubled(1, rows);
    ends.saturating_mul(4)
        .saturating_add(starts.saturating_mul(8))
}

/// A run under a stated budget (`--memory`, `COMPARA_MEMORY`), weighed by what
/// its sort and its merge hold. All of it is counted from the files and the
/// options, never asked of the process, so the same files, budget and
/// `--threads` answer or are refused the same on every machine and in a
/// library call.
struct Weigh {
    budget: u64,
    /// Whether the budget came from `--memory`, not `COMPARA_MEMORY`.
    flag: bool,
    /// Whether a report or an export holds rows.
    lists: bool,
    width: usize,
    /// The threads it starts besides the caller's: B's, and one a file to
    /// write its batches, whose stacks the merge's read-ahead takes over.
    /// One, with one thread: the files are sorted in turn.
    threads: u64,
    /// The planning estimate the arenas are chosen on, from the files'
    /// samples, as the command line has it.
    plan: u64,
    /// The bytes of a batch in this run.
    batch: usize,
    /// What the columns' names and their tallies hold ([`names_held`]).
    names: u64,
    /// Each file as its first rows have it: `certain` counts nothing they do
    /// not show, `likely` takes the rest of the file to be like them.
    certain: [Side; 2],
    likely: [Side; 2],
}

/// What the names of the files' columns hold: each header's list, that of the
/// compared ones, and what reading a file takes for its header, of both files
/// where they are read at once: its reader's buffers, and in each of the two
/// batches it fills, which are given the file's size, room for the header's
/// text. Once they are read, three more lists of the compared names, tallied,
/// over the report's rows and in the answer. A column also has its places in
/// the files and its tallies.
fn names_held(headers: [&Vec<String>; 2], at_once: bool) -> u64 {
    let [a, b] = headers.map(|header| names_listed(header));
    let [read_a, read_b] = headers.map(|header| {
        let text = header.iter().map(|name| name.len() as u64 + 1).sum::<u64>();
        names_read(header).saturating_add(2 * text)
    });
    let read = if at_once {
        read_a.saturating_add(read_b)
    } else {
        read_a.max(read_b)
    };
    let columns = headers.map(|header| header.len() as u64);
    (a + b + a.min(b))
        .saturating_add(read.max(3 * a.min(b)))
        .saturating_add(16 * (columns[0] + columns[1]) + 96 * columns[0].min(columns[1]))
}

/// What a thread's own arena takes, but for the blocks it keeps once freed:
/// 0 to 1.1 MB for all three threads together over ten shapes of rows up to
/// 500 KB.
const ARENA: u64 = 1 << 20;

/// The longest block an arena may hold: the C library moves the size from
/// which a block is a mapping of its own up to this, as mapped ones are freed.
/// So a record's buffer, doubled as it fills, stays with the arena: on rows of
/// 2 to 16 MB the arenas took 4 to 5.5 times the longest record in all, where
/// one arena, whose size is set, gives them back.
const ARENA_BLOCK_MOST: usize = 32 << 20;

/// How much of a file [`Weigh::of`] reads, and how much more, for this many
/// rows, where they are long.
const SAMPLE_BYTES: u64 = 64 << 10;
const SAMPLE_ROWS: usize = 16;
const SAMPLE_LONG: u64 = 1 << 20;

impl Weigh {
    /// `None` without a stated budget; the refusal, before either file is
    /// sorted, where the budget does not hold what is certain to be held.
    fn of(
        paths: [&Path; 2],
        headers: [&Vec<String>; 2],
        compared: &[String],
        opt: &Options,
        batch: usize,
    ) -> Result<Option<Weigh>> {
        let Some(budget) = crate::memory::stated(opt.memory) else {
            return Ok(None);
        };
        let [a, b] = [0, 1].map(|side| sampled(paths[side], headers[side], compared, opt, batch));
        let ((a, like_a), (b, like_b)) = (a?, b?);
        // As the command line estimates it before either file is read; what
        // has no estimate there gets one arena, as a run of any size does.
        let input = |side: usize| crate::memory::input(&paths[side].to_string_lossy()).ok();
        let plan = input(0).zip(input(1)).map_or(u64::MAX, |(a, b)| {
            crate::memory::planned([a, b], crate::Engine::SortMerge, opt)
        });
        let weigh = Weigh {
            budget,
            flag: opt.memory.is_some(),
            lists: opt.row_lists || opt.export_dir.is_some(),
            width: opt.key.len() + compared.len(),
            threads: if opt.thread_budget() > 1 { 3 } else { 1 },
            plan,
            batch,
            names: names_held(headers, opt.thread_budget() > 1),
            certain: [a, b],
            likely: [like_a, like_b],
        };
        weigh.refuse_over(weigh.certain, weigh.likely)?;
        Ok(Some(weigh))
    }

    /// What the run needs under `budget`, in batches of `batch` bytes, holding
    /// `sides`, and with `ahead`, the merge's read-ahead.
    fn need_at(&self, budget: u64, batch: usize, sides: [Side; 2], ahead: bool) -> u64 {
        let [a, b] = sides;
        let w = self.width;
        let sort = if self.threads > 1 {
            a.sort(batch, w).saturating_add(b.sort(batch, w))
        } else {
            let then = a.sorted(batch, w).saturating_add(b.sort(batch, w));
            a.sort(batch, w).max(then)
        };
        let merge = a
            .merge(batch, w, ahead)
            .saturating_add(b.merge(batch, w, ahead));
        let threads = self.a_thread(budget, sides).saturating_mul(self.threads);
        room::PROGRAM
            .saturating_add(self.names)
            .saturating_add(threads)
            .saturating_add(sort.max(merge) as u64)
    }

    /// What a thread holds under `budget` besides what is counted by name.
    /// With an arena each, also the longest records' buffers it freed.
    fn a_thread(&self, budget: u64, sides: [Side; 2]) -> u64 {
        let shared = crate::memory::thread_need_planned(0, self.plan);
        if crate::memory::thread_need_planned(budget, self.plan) == shared {
            return shared;
        }
        let record = sides[0].record.max(sides[1].record);
        let buffer = record.saturating_add(1).next_power_of_two();
        ARENA.saturating_add(2 * buffer.min(ARENA_BLOCK_MOST) as u64)
    }

    /// [`Weigh::need_at`] the run's budget.
    fn need(&self, sides: [Side; 2], ahead: bool) -> u64 {
        self.need_at(self.budget, self.batch, sides, ahead)
    }

    /// The least budget over this one, in megabytes, that holds `sides`.
    fn least(&self, sides: [Side; 2]) -> u64 {
        let mut mb = (self.budget >> 20) + 1;
        loop {
            let budget = mb.saturating_mul(1 << 20);
            let batch = batch_named().unwrap_or_else(|| batch_within(budget));
            let sides = sides.map(|side| side.in_batches(self.batch, batch));
            let need = self.need_at(budget, batch, sides, false).div_ceil(1 << 20);
            // What a run needs grows with its budget, by a part of it.
            if need <= mb {
                return mb;
            }
            mb = need;
        }
    }

    /// Refuses the run if `sides` take it past the budget, naming one that
    /// holds `likely`, what the files are taken to hold in all.
    fn refuse_over(&self, sides: [Side; 2], likely: [Side; 2]) -> Result<()> {
        let need = self.need(sides, false);
        if std::env::var_os("COMPARA_PHASES").is_some() {
            crate::tell!(
                "sortmerge budget: need {need} of {} for {sides:?}",
                self.budget
            );
        }
        if need <= self.budget {
            return Ok(());
        }
        let least = self.least(likely);
        Err(Error::input(format!(
            "comparing these files with the sortmerge engine needs about {least} MB here (two \
             batches of each file's rows to sort, a merge's buffers, and the program and its \
             threads), more than the {} budget",
            crate::source::human(self.budget)
        ))
        .with_hint(room::budget_hint(least, None, self.flag) + room::unread(self.lists)))
    }

    /// Refuses the run once what file `side` has shown so far takes it past
    /// the budget: a budget short of a file's long rows is not found out
    /// after hours of sorting. Only this file's rows are counted, with what
    /// is certain of the other's, so what is said does not depend on how far
    /// the other's sort is.
    fn refuse_side(&self, side: usize, held: Side) -> Result<()> {
        let mut sides = self.certain;
        sides[side] = held;
        let likely = self.likely.map(|like| Side {
            rows: like.rows.max(held.rows),
            packed: like.packed.max(held.packed),
            most: like.most.max(held.most),
            longest: like.longest.max(held.longest),
            record: like.record.max(held.record),
            ..like
        });
        self.refuse_over(sides, likely)
    }

    /// What the merge of `sides` holds besides its lists, the columns' names
    /// among it.
    fn merged(&self, sides: [Side; 2], ahead: bool) -> u64 {
        let merge = sides.iter().fold(0usize, |sum, side| {
            sum.saturating_add(side.merge(self.batch, self.width, ahead))
        });
        self.names.saturating_add(merge as u64)
    }

    /// The room there is once the merge is done: the share of the budget kept
    /// for it, or what it held past that, but for the names, held to the end.
    fn after_merge(&self, sides: [Side; 2], ahead: bool) -> u64 {
        let kept = self.budget / 16 * MERGE_KEEP_16;
        kept.max(self.merged(sides, ahead))
            .saturating_sub(self.names)
    }

    /// What the merge holds besides its lists and [`MERGE_KEEP_16`], for the
    /// budget's [`ReportRoom`]: the program's own, and what the merge of
    /// `sides` takes past that share, with `counted` threads in the room.
    fn merge_base(&self, sides: [Side; 2], ahead: bool, opt: &Options, counted: u64) -> room::Base {
        let kept = self.budget / 16 * MERGE_KEEP_16;
        // The room counts its own threads, but not the records' buffers.
        let threads = self
            .a_thread(self.budget, sides)
            .saturating_mul(self.threads);
        let theirs =
            crate::memory::thread_need_planned(self.budget, self.plan).saturating_mul(counted);
        let input = |side: Side| crate::memory::Input::Text {
            rows: side.rows as u64,
            fewest: side.rows as u64,
            columns: self.width as u64,
            bytes: side.file as u64,
        };
        room::Base {
            held: room::PROGRAM
                .saturating_add(self.merged(sides, ahead).saturating_sub(kept))
                .saturating_add(threads.saturating_sub(theirs)),
            ..room::Base::default()
        }
        .planned(sides.map(input), crate::Engine::SortMerge, opt)
    }
}

/// A file as its first rows have it ([`Weigh`]): what they show, and what the
/// whole file is likely to hold if the rest are like them.
fn sampled(
    path: &Path,
    header: &[String],
    compared: &[String],
    opt: &Options,
    batch: usize,
) -> Result<(Side, Side)> {
    let width = opt.key.len() + compared.len();
    let index = crate::columns::places(header, opt.key.iter().chain(compared))?;
    let file = std::fs::metadata(path).map_or(0, |m| m.len());
    let mut rdr = reader(path, opt)?;
    let mut record = csv::StringRecord::new();
    let mut certain = Side {
        file: usize::try_from(file).unwrap_or(usize::MAX),
        ..Side::default()
    };
    let (mut rows, mut packed, mut longest) = (0usize, 0usize, 0usize);
    let (mut from, mut read) = (None, 0);
    // A row that cannot be read is the sort's to report, in its order.
    while (read < SAMPLE_BYTES || (rows < SAMPLE_ROWS && read < SAMPLE_LONG))
        && crate::engine::native::read_record(&mut rdr, &mut record).unwrap_or(false)
    {
        let start = *from.get_or_insert(record.position().map_or(0, |p| p.byte()));
        read = rdr.position().byte().saturating_sub(start);
        let text = kept_text(&index, &record, false);
        (rows, packed) = (rows + 1, packed + text + width * 4 + 12);
        certain.record = certain.record.max(record.as_slice().len());
        longest = longest.max(text);
    }
    // Trimmed, or its case folded, a cell can be held shorter than it is.
    if !opt.trim && !opt.ignore_case {
        certain.longest = longest;
    }
    let Some(start) = from else {
        return Ok((certain, certain));
    };
    let of_file = |n: usize| {
        let body = file.saturating_sub(start);
        let all = n as u128 * u128::from(body) / u128::from(read.max(1)) + 1;
        usize::try_from(all).unwrap_or(usize::MAX)
    };
    let (all, row) = (of_file(rows), packed / rows);
    let likely = Side {
        rows: all,
        packed: of_file(packed),
        most: all.min(batch / row.max(1) + 1),
        longest,
        ..certain
    };
    Ok((certain, likely))
}

// ---------------------------------------------------------------------------
// Reading
// ---------------------------------------------------------------------------

fn reader(path: &Path, opt: &Options) -> Result<csv::Reader<crate::engine::native::Capped<File>>> {
    let mut file = crate::source::open_input(path)
        .map_err(|e| Error::new(format!("cannot read {}: {e}", path.display())))?;
    let given = opt.delimiter_byte()?;
    let delimiter = match given.or_else(|| crate::source::joined_delimiter(path)) {
        Some(d) => d,
        None => crate::engine::native::detected(&mut file)
            .map_err(|e| Error::new(format!("cannot read {}: {e}", path.display())))?,
    };
    Ok(csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .has_headers(true)
        .flexible(true)
        .from_reader(crate::engine::native::Capped::new(file, delimiter).of(path)?))
}

fn read_header(path: &Path, opt: &Options) -> Result<Vec<String>> {
    let mut head = Vec::with_capacity(1024);
    crate::source::open_input(path)
        .and_then(|f| f.take(1024).read_to_end(&mut head))
        .map_err(|e| Error::new(format!("cannot read {}: {e}", path.display())))?;
    crate::engine::turbo::refuse_non_text(&head, path)?;
    let mut rdr = reader(path, opt)?;
    let headers = crate::engine::native::headers(&mut rdr).map_err(|e| match e.kind() {
        csv::ErrorKind::Utf8 { .. } => crate::engine::native::read_error(path, e, "sortmerge"),
        _ if crate::engine::native::Capped::refused(&e) => {
            crate::engine::native::read_error(path, e, "sortmerge")
        }
        _ => Error::new(format!("file has no header row: {}", path.display())),
    })?;
    if headers.is_empty() {
        return Err(Error::new(format!(
            "file has no header row: {}",
            path.display()
        )));
    }
    crate::alloc::names(headers.iter())
}

/// `e`, a run the sort or a merge pass had no room to write in the temporary
/// directory, which had `room` bytes free when the sort began. It passed on
/// the system's words alone, which say neither where nor how much it takes.
fn no_room_for_runs(
    e: &Error,
    kind: std::io::ErrorKind,
    paths: [&Path; 2],
    room: Option<u64>,
) -> Error {
    let size = |path| crate::source::input_metadata(path).map_or(0, |m| m.len());
    let what = format!(
        "the sorted runs of both files, about as much as the columns compared (the files are \
         {}),",
        crate::source::human(paths.into_iter().map(size).sum())
    );
    crate::source::no_room_in_temp(e, kind, &what, room)
}

/// Streams a file into the sorter, projecting and normalising a row at a time.
#[allow(clippy::too_many_arguments)]
fn stream_into(
    work: &WorkDir,
    side: usize,
    path: &Path,
    header: &[String],
    compared: &[String],
    opt: &Options,
    budget: usize,
    weigh: Option<&Weigh>,
) -> Result<Runs> {
    let width = opt.key.len() + compared.len();
    let dir = Arc::new(work.make_dir(["a", "b"][side])?);
    let index = crate::columns::places(header, opt.key.iter().chain(compared))?;
    let key_size = opt.key.len();
    let halves = room_halves(&index, opt.ignore_case)?;
    // A batch's text is sized once, from the file (bounded by the budget), so
    // filling it never reallocates its store as it grows: a growing `Vec`'s
    // realloc copies to a new block or extends in place with the heap layout,
    // which depends on how the threads interleaved, and that was part of the
    // threaded count's wobble at 50k. The file's bytes bound a side's text; the
    // budget bounds a batch's.
    let file_len = std::fs::metadata(path)
        .map(|m| m.len() as usize)
        .unwrap_or(budget);
    let text_room = file_len.min(budget);
    let mut uneven = Uneven::default();

    // Sorts a full batch and writes it as the run numbered `n`. The order and
    // the write buffer are asked for with a refusal: under a heap limit they
    // were what a sort aborted on (`ulimit -d` 8-17 MB, the 200k- and 2M-row
    // pairs).
    let spill = |batch: &Packed, n: usize, rowbuf: &mut Vec<u8>| -> Result<Run> {
        let name = format!("run-{n}.bin");
        let order = sorted_order(batch, key_size)?;
        let mut w = create_run(dir.create(&name)?, RUN_BUFFER_MAX, SPILL_BUFFER)?;
        for row in order {
            write_row(&mut w, batch, row as usize, rowbuf)?;
        }
        let file = w.into_inner()?;
        crate::memory::write_out(&file);
        Ok(Run {
            name,
            longest: batch.longest_row(),
        })
    };

    // Full batches go to a thread that sorts and writes them while this one
    // reads on. The channel holds one, so at most two are in memory: the one
    // being written and the one being filled. A batch written comes back to
    // be filled again, so after the first two the reading allocates nothing.
    let (to_spill, batches) = mpsc::sync_channel::<Packed>(0);
    let (written, back) = mpsc::channel::<Packed>();
    let new_batch = || {
        let mut batch = Packed::new(width);
        batch.bound_text(budget);
        batch.reserve_text(text_room);
        batch
    };
    std::thread::scope(|scope| {
        let spill = &spill;
        let spiller = crate::parallel::spawn_scoped(scope, move || -> Result<Vec<Run>> {
            let mut spilled = Vec::new();
            let mut rowbuf: Vec<u8> = Vec::new();
            for batch in batches {
                let run = spill(&batch, spilled.len(), &mut rowbuf)?;
                crate::alloc::push(&mut spilled, run, RUN_NAMES)?;
                let _ = written.send(batch);
            }
            Ok(spilled)
        });
        // A thread the OS refuses (a process limit, or a data limit its stack
        // counts against) leaves the batches to be written here, between reads.
        let mut here: Option<(Vec<Run>, Vec<u8>)> =
            spiller.is_err().then(|| (Vec::new(), Vec::new()));

        let mut read = || -> Result<(Packed, i64, Side)> {
            let mut held = Side {
                file: file_len,
                ..Side::default()
            };
            let mut batch = new_batch();
            let mut rows = 0i64;
            let mut sent = false;
            // Batches at the spiller, not back yet.
            let mut out = 0usize;
            // Hands the batch over to be sorted and written, and starts the
            // next in the one that comes back; `false` if the spiller has
            // failed (it says why when it is joined). The one being written
            // is waited for: this batch is not taken before it is done, and a
            // third made meanwhile was held for nothing.
            let mut hand_over =
                |batch: &mut Packed, out: &mut usize, held: &mut Side| -> Result<bool> {
                    held.batch(batch);
                    if let Some(weigh) = weigh {
                        weigh.refuse_side(side, *held)?;
                    }
                    let returned = if *out > 0 { back.recv().ok() } else { None };
                    let next = match returned {
                        Some(b) => {
                            *out -= 1;
                            b
                        }
                        None => new_batch(),
                    };
                    let full = std::mem::replace(batch, next);
                    batch.clear();
                    if let Some((spilled, rowbuf)) = here.as_mut() {
                        let run = spill(&full, spilled.len(), rowbuf)?;
                        crate::alloc::push(spilled, run, RUN_NAMES)?;
                        *batch = full;
                        batch.clear();
                    } else if to_spill.send(full).is_err() {
                        return Ok(false);
                    } else {
                        *out += 1;
                    }
                    Ok(true)
                };
            let mut rdr = reader(path, opt)?;
            crate::engine::native::headers(&mut rdr)
                .map_err(|e| crate::engine::native::read_error(path, e, "sortmerge"))?;
            let mut record = csv::StringRecord::new();
            while crate::engine::native::read_record(&mut rdr, &mut record)
                .map_err(|e| crate::engine::native::read_error(path, e, "sortmerge"))?
            {
                rows += 1;
                let columns = header.len();
                crate::engine::native::hold_to_header(&record, columns, path, opt, &mut uneven)?;
                held.record = held.record.max(record.as_slice().len());
                // A batch that cannot grow to take the row -- under a heap
                // limit, `ulimit -d` or a container's -- is spilled as it is,
                // early, rather than aborting the process. An empty one waits
                // for the batch being written to come back, and only a row no
                // batch has room for, with both here, is refused.
                let mut need = record.as_slice().len() * halves / 2;
                if !batch.text_fits(need) {
                    // Few rows come here, so the row's own cells are added up:
                    // of a long record it may keep little. A row that would
                    // take the text past the budget starts the next batch;
                    // added to this one, it doubled its room.
                    need = kept_text(&index, &record, opt.ignore_case);
                    if !batch.is_empty() && batch.bytes_text().saturating_add(need) > budget {
                        sent = true;
                        if !hand_over(&mut batch, &mut out, &mut held)? {
                            return Ok((batch, rows, held)); // the spiller says why
                        }
                    }
                }
                while !batch.try_room(need) {
                    if !batch.is_empty() {
                        sent = true;
                        if !hand_over(&mut batch, &mut out, &mut held)? {
                            return Ok((batch, rows, held)); // the spiller says why
                        }
                    } else if out > 0 {
                        match back.recv() {
                            Ok(b) => {
                                out -= 1;
                                batch = b;
                                batch.clear();
                            }
                            Err(_) => return Ok((batch, rows, held)),
                        }
                    } else {
                        return Err(no_room_to_sort(need, width));
                    }
                }
                batch
                    .push_normalised(index.iter().map(|at| at.and_then(|i| record.get(i))), opt)?;
                if batch_size(&batch) >= budget {
                    sent = true;
                    if !hand_over(&mut batch, &mut out, &mut held)? {
                        break; // the spiller failed, and says why below
                    }
                }
            }
            held.batch(&batch);
            // Once anything has spilled, the rest is one more run; a file that
            // never filled a batch stays in memory and is sorted here.
            if sent && !batch.is_empty() {
                let rest = std::mem::replace(&mut batch, Packed::new(width));
                if let Some((spilled, rowbuf)) = here.as_mut() {
                    let run = spill(&rest, spilled.len(), rowbuf)?;
                    crate::alloc::push(spilled, run, RUN_NAMES)?;
                } else {
                    let _ = to_spill.send(rest);
                }
            }
            Ok((batch, rows, held))
        };
        let got = read();
        drop(to_spill);
        let spilled = match spiller {
            Ok(spiller) => spiller
                .join()
                .unwrap_or_else(|_| Err(Error::new("spilling a sorted run panicked")))?,
            Err(_) => here.map(|(spilled, _)| spilled).unwrap_or_default(),
        };
        // The batches the spiller gave back are not filled again, and the
        // channel holding them lives as long as this call: they go now, not
        // after the passes below, which would otherwise find two batches'
        // room taken (the 2M-row pair was refused a run's buffer at 13-20 MB
        // of heap with them held).
        while back.try_recv().is_ok() {}
        let (last, rows, mut held) = got?;
        // Here rather than when the merge starts, so the two files' passes,
        // if they need any, run at once as their sorts did.
        let merge_budget = budget;
        let spilled = merge_down(&dir, spilled, width, key_size, merge_budget)?;
        let order = if spilled.is_empty() {
            sorted_order(&last, key_size)?
        } else {
            Vec::new()
        };
        held.merge = merge_cost(merge_budget, &spilled, width);
        Ok(Runs {
            width,
            key_size,
            dir: dir.clone(),
            spilled,
            last,
            order,
            rows,
            uneven,
            held,
            merge_budget,
        })
    })
}

/// The most bytes of text a batch takes for the row `record` becomes: its kept
/// cells, one kept twice counted twice, and half as much again where their
/// case is folded (see [`room_halves`]).
fn kept_text(index: &[Option<usize>], record: &csv::StringRecord, ignore_case: bool) -> usize {
    let cells = index.iter().flatten().filter_map(|&i| record.get(i));
    let text = cells.fold(0usize, |sum, cell| sum.saturating_add(cell.len()));
    if ignore_case {
        text.saturating_add(text / 2)
    } else {
        text
    }
}

/// How long a row can be against its record, in halves: the room a row asks
/// a batch for, so that it is never written past. A column read twice
/// (`-k id,id`) is held twice, and lower case can be half as long again
/// (U+023A is two bytes, its lower case three; see
/// `lower_case_grows_by_half_at_most`).
fn room_halves(index: &[Option<usize>], ignore_case: bool) -> Result<usize> {
    let mut read: Vec<usize> = crate::alloc::sized(index.len(), crate::alloc::COLUMN_LOOKUP)?;
    read.extend(index.iter().flatten());
    read.sort_unstable();
    let repeats = read.chunk_by(|x, y| x == y).map(<[usize]>::len).max();
    Ok(repeats.unwrap_or(1) * if ignore_case { 3 } else { 2 })
}

// ---------------------------------------------------------------------------
// External sort
// ---------------------------------------------------------------------------

/// A batch's rows in key order. Equal keys keep file order: batches are
/// filled in file order and the merge breaks equal keys by run number, so the
/// first row carrying a key is still the first row the join sees -- which is
/// what makes first-occurrence-wins mean the same thing here as in every other
/// engine.
///
/// Equal keys are ordered by row number, so the sort is the stable one
/// without being a stable sort: the standard library's takes a scratch copy
/// of what it sorts from the allocator, with no way to refuse it, and under a
/// heap limit that copy was the allocation the process aborted on ("memory
/// allocation of 79040 bytes failed", the 200k- and 2M-row pairs at 8-17 MB).
/// What is held here is asked for with a refusal instead.
fn sorted_order(batch: &Packed, key_size: usize) -> Result<Vec<u32>> {
    let n = batch.len();
    let mut order: Vec<u32> = crate::alloc::sized(n, SORT_ORDER)?;
    if key_size == 0 || n < 2 {
        order.extend(0..n as u32);
        order.sort_unstable_by(|&x, &y| {
            batch
                .key_order(x as usize, batch, y as usize, key_size)
                .then(x.cmp(&y))
        });
        return Ok(order);
    }
    // The first key cell's bytes after what every row in the batch shares
    // (ids that all begin `ACC-0000`), eight of them, as a big-endian number,
    // above the row's number: the rows are sorted as plain integers, which
    // reads nothing from the batch's text, where a sort on 144 thousand rows
    // spent its time (a cache miss for each cell of each comparison). Rows
    // whose eight bytes tie, or whose cell is absent, come out in file order,
    // and are then put in the order `key_order` gives, equal keys by row.
    let mut shared = usize::MAX;
    let first = (0..n).find_map(|r| batch.cell_bytes(r, 0));
    if let Some(first) = first {
        for r in 0..n {
            if let Some(c) = batch.cell_bytes(r, 0) {
                let l = first.iter().zip(c).take_while(|(x, y)| x == y).count();
                shared = shared.min(l);
                if shared == 0 {
                    break;
                }
            }
        }
    }
    let shared = if shared == usize::MAX { 0 } else { shared };
    let mut rows: Vec<u128> = crate::alloc::sized(n, SORT_ORDER)?;
    rows.extend((0..n as u32).map(|r| {
        let prefix = match batch.cell_bytes(r as usize, 0) {
            None => u64::MAX,
            Some(c) => {
                let mut word = [0u8; 8];
                let rest = c.get(shared..).unwrap_or(&[]);
                let k = rest.len().min(8);
                word[..k].copy_from_slice(&rest[..k]);
                u64::from_be_bytes(word)
            }
        };
        u128::from(prefix) << 32 | u128::from(r)
    }));
    rows.sort_unstable();
    let row = |x: u128| x as u32 as usize;
    let mut at = 0;
    while at < n {
        let prefix = rows[at] >> 32;
        let tied = rows[at + 1..]
            .iter()
            .take_while(|&&x| x >> 32 == prefix)
            .count();
        if tied > 0 {
            rows[at..=at + tied].sort_unstable_by(|&x, &y| {
                batch
                    .key_order(row(x), batch, row(y), key_size)
                    .then(x.cmp(&y))
            });
        }
        at += tied + 1;
    }
    order.extend(rows.iter().map(|&x| row(x) as u32));
    Ok(order)
}

/// The list of a file's spilled runs, in a refusal: a batch that cannot grow
/// is spilled early, so under a tight heap a file spills thousands of runs,
/// and the list growing by doubling was another allocation the sort aborted
/// on ("memory allocation of 98304 bytes failed", the 2M-row pair at 8 MB).
const RUN_NAMES: &str = "the list of sorted runs";

/// What [`sorted_order`] holds, in a refusal.
const SORT_ORDER: &str = "the sort order of a batch of rows";

/// A sorted run on disk: its name in the runs' directory, and the bytes of
/// text its longest row holds, which is what the merge holds at its head.
struct Run {
    name: String,
    longest: usize,
}

/// One file, sorted: the runs spilled to disk, or the one batch it took and
/// that batch's order.
struct Runs {
    width: usize,
    key_size: usize,
    /// The directory the runs are in, held open.
    dir: Arc<WorkDir>,
    spilled: Vec<Run>,
    last: Packed,
    order: Vec<u32>,
    rows: i64,
    /// Its rows of fewer or more fields than its header.
    uneven: Uneven,
    /// What was held of it, and will be, as counted.
    held: Side,
    /// What the merge may spend on its read buffers: a batch's worth. The
    /// sort holds none once it is done, but the other file may still be
    /// sorting, with two of its own, while this one merges in passes.
    merge_budget: usize,
}

impl Runs {
    /// Finishes the sort and returns the rows in key order. A sort that never
    /// spilled is returned straight from memory, so the common case of a file
    /// that fits pays nothing for the machinery that handles one that does not.
    fn sorted(self) -> Result<Box<dyn Cursor + Send>> {
        if self.spilled.is_empty() {
            return Ok(Box::new(BatchCursor {
                rows: self.last,
                order: self.order,
                at: 0,
            }));
        }
        Ok(Box::new(MergeCursor::open(
            &self.dir,
            &self.spilled,
            self.width,
            self.key_size,
            run_buffer(self.merge_budget, &self.spilled, self.width, 0),
        )?))
    }
}

/// What a run costs the merge besides its buffer and its head row: its
/// reader and its place in the heap, with room to spare, and the row while it
/// is short.
const RUN_OVERHEAD: usize = 512;

/// What a run whose longest row holds `longest` bytes of text costs the merge
/// besides its buffer: [`RUN_OVERHEAD`], and past what that has room for, its
/// head row: the text and four bytes a cell.
fn head_cost(longest: usize, width: usize) -> usize {
    let row = longest.saturating_add(width.saturating_mul(4));
    RUN_OVERHEAD.max(row.saturating_add(RUN_OVERHEAD / 2))
}

/// The most runs one merge reads at once, whatever they hold: as many as can
/// be open while the other file merges too, one more being written in a pass.
fn most_open() -> usize {
    // `ulimit -n`, less some for the inputs, the report and the export; where
    // it cannot be asked, macOS's default of 256.
    let files = crate::memory::open_files_limit().unwrap_or(256);
    usize::try_from(files.saturating_sub(64) / 2)
        .unwrap_or(usize::MAX)
        .saturating_sub(1)
        .max(2)
}

/// The read buffer of each of `runs`, and of `more` files beside them, when
/// they share what `budget` leaves beside the runs' heads: whole pages, from
/// [`RUN_BUFFER_MIN`] to [`RUN_BUFFER_MAX`].
fn run_buffer(budget: usize, runs: &[Run], width: usize, more: usize) -> usize {
    // A head within RUN_OVERHEAD is not taken off, as the buffers' least
    // counts it.
    let heads = runs.iter().fold(0usize, |sum, run| {
        sum.saturating_add(head_cost(run.longest, width) - RUN_OVERHEAD)
    });
    let files = (runs.len() + more).max(1);
    (budget.saturating_sub(heads) / files).clamp(RUN_BUFFER_MIN, RUN_BUFFER_MAX)
        & !(RUN_BUFFER_MIN - 1)
}

/// What a merge of `runs` holds: each one's buffer and head.
fn merge_cost(budget: usize, runs: &[Run], width: usize) -> usize {
    let buffer = run_buffer(budget, runs, width, 0);
    runs.iter().fold(0usize, |sum, run| {
        sum.saturating_add(buffer + head_cost(run.longest, width))
    })
}

/// Merges runs into one, in order, until those left fit one merge: until
/// `budget` holds a buffer of [`RUN_BUFFER_MIN`] and a head row for each
/// ([`head_cost`]), and as many can be open at once. Two always fit.
///
/// A file spills about sixteen runs per heap it is larger than, so under a
/// heap limit the count grows with the file, not with the limit, and a buffer
/// per run outgrew the limit it was started under: the 2M-row pair at 30 MB
/// aborted opening its runs. So did a head per run where the rows are long:
/// a hundred runs of 40 KB rows held 8 MB of them under an 8 MB budget. Only
/// the first runs are merged, and only as many as it takes, so a file a little
/// over the line rewrites a little of itself, not all of it. The groups are
/// consecutive and the merge breaks equal keys by run, so a key's rows keep
/// their order in the file.
fn merge_down(
    dir: &WorkDir,
    mut runs: Vec<Run>,
    width: usize,
    key_size: usize,
    budget: usize,
) -> Result<Vec<Run>> {
    let most = most_open();
    let cost = |longest: usize| RUN_BUFFER_MIN.saturating_add(head_cost(longest, width));
    let fits = |held: usize, n: usize| n <= 2 || (held <= budget && n <= most);
    let mut held = runs
        .iter()
        .fold(0usize, |sum, run| sum.saturating_add(cost(run.longest)));
    let mut pass = 0;
    while !fits(held, runs.len()) {
        let mut merged: Vec<Run> = Vec::new();
        let (mut at, mut left) = (0, runs.len());
        while !fits(held, left) && runs.len() - at >= 2 {
            // As many as one merge reads within the budget, beside the buffer
            // it writes through, and no more than bring the rest down to fit.
            let (mut k, mut group, mut longest) = (0, 0usize, 0usize);
            while at + k < runs.len() {
                let next = runs[at + k].longest;
                let with = group.saturating_add(cost(next));
                if k >= 2 && (with.saturating_add(RUN_BUFFER_MIN) > budget || k >= most) {
                    break;
                }
                (k, group, longest) = (k + 1, with, longest.max(next));
                let after = held.saturating_sub(group).saturating_add(cost(longest));
                if k >= 2 && fits(after, left - (k - 1)) {
                    break;
                }
            }
            let name = format!("merge-{pass}-{}.bin", merged.len());
            merge_runs(dir, &runs[at..at + k], &name, width, key_size, budget)?;
            for done in &runs[at..at + k] {
                let _ = dir.remove(&done.name);
            }
            crate::alloc::push(&mut merged, Run { name, longest }, RUN_NAMES)?;
            held = held.saturating_sub(group).saturating_add(cost(longest));
            at += k;
            left -= k - 1;
        }
        // Moved, not copied: a file under a tight limit has thousands.
        crate::alloc::room(&mut merged, runs.len() - at, RUN_NAMES)?;
        merged.extend(runs.drain(at..));
        runs = merged;
        pass += 1;
    }
    Ok(runs)
}

/// Merges `runs` into one run, `name`, in `dir`.
fn merge_runs(
    dir: &WorkDir,
    runs: &[Run],
    name: &str,
    width: usize,
    key_size: usize,
    budget: usize,
) -> Result<()> {
    let buffer = run_buffer(budget, runs, width, 1);
    let mut from = MergeCursor::open(dir, runs, width, key_size, buffer)?;
    let mut to = create_run(dir.create(name)?, buffer, MERGE_BUFFER)?;
    let mut rowbuf = Vec::new();
    while let Some((rows, row)) = from.peek() {
        write_row(&mut to, rows, row, &mut rowbuf)?;
        from.next()?;
    }
    let file = to.into_inner()?;
    crate::memory::write_out(&file);
    Ok(())
}

/// The refusal of a run's buffer: the merge reads its runs through buffers
/// sized to fit, so only a heap that is full already gets here.
fn no_room_to_merge(bytes: usize) -> Error {
    no_room_for(MERGE_BUFFER, bytes)
}

/// What a run's read buffer is, in a refusal.
const MERGE_BUFFER: &str = "a sorted run's buffer for the merge";

/// What a sorted batch is written through, in a refusal.
const SPILL_BUFFER: &str = "the buffer a sorted run is written through";

/// The refusal of a buffer, a row or a table the sort or the merge needs:
/// they are sized to fit, so only a heap that is full already gets here.
fn no_room_for(what: &str, bytes: usize) -> Error {
    refused(what, bytes)
}

/// [`crate::alloc::refuse`], with what to do. Under a heap limit `refuse` has
/// said it, in room set aside for the refusal: the heap is full to the byte
/// here, and writing the same words again, into a string of its own, was the
/// allocation the refusal aborted on ("memory allocation of 64 bytes failed",
/// the 2M-row pair at 6 and 9.5 MB). With no limit set, it is the machine
/// that has no more to give, and that is said here.
fn refused(what: &str, bytes: usize) -> Error {
    refused_saying(what, bytes, "", "")
}

/// [`refused`], with `after` said after the size and `or` after what to do,
/// both written by [`crate::alloc::refuse_saying`] into the room it set aside.
fn refused_saying(what: &str, bytes: usize, after: &str, or: &str) -> Error {
    let refusal = crate::alloc::refuse_saying(what, bytes, after, or);
    if crate::memory::heap_limit().is_some() {
        return refusal;
    }
    refusal.without_hint().context_after(what_to_do(or))
}

/// A buffer for a run, from the allocator, or the refusal naming `what`.
fn run_buffer_of(size: usize, what: &str) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    buf.try_reserve_exact(size)
        .map_err(|_| no_room_for(what, size))?;
    Ok(buf)
}

/// A spilled run read through a buffer of the size the merge chose, taken
/// from the allocator with a refusal rather than the abort a `BufReader`'s
/// would end in.
type RunReader = Buffered<File>;

fn open_run(file: File, size: usize) -> Result<RunReader> {
    let mut buf = run_buffer_of(size, MERGE_BUFFER)?;
    buf.resize(size, 0);
    Ok(Buffered::with_buffer(file, buf.into_boxed_slice()))
}

/// A run written by the sort or a merge pass, through a buffer taken as
/// [`RunReader`]'s is.
type RunWriter = Flushed<File>;

fn create_run(file: File, size: usize, what: &str) -> Result<RunWriter> {
    let mut buf = run_buffer_of(size, what)?;
    buf.resize(size, 0);
    Ok(Flushed::with_buffer(file, buf.into_boxed_slice()))
}

/// One ordered pass over sorted rows.
trait Cursor {
    /// The row at the cursor, as a row of a packed store, or `None` once the
    /// rows are exhausted.
    fn peek(&mut self) -> Option<(&Packed, usize)>;
    /// Advances past the current row.
    fn next(&mut self) -> Result<()>;
}

/// The most rows a cursor running ahead hands over at a time. A block of long
/// rows is cut by their bytes instead ([`Block`]): at 4,096 rows of 10 KB
/// each, the read-ahead held 264 MB under an 8 MB budget.
const AHEAD_ROWS: usize = 4096;

/// The most blocks a read-ahead ever has. It makes a block only when none has
/// come back, and then every other is in the channel to the reader (two) or
/// with the reader (one): four in all. The channel they come back through has
/// room for all of them from the start, so giving one back never allocates.
/// It was a channel that grows, a list of slots asked for as it fills: at a
/// heap full to the byte -- the report's lists, under a heap limit -- the
/// reader aborted in giving a block back ("memory allocation of 2736 bytes
/// failed", the 2M-row pair at 32 and 35 MB with `-o`, 16 threads).
const AHEAD_BLOCKS: usize = 4;

/// What a read-ahead's block holds: rows of up to `bytes` in all, or one row
/// longer than that, of at most `longest` bytes of text.
#[derive(Clone, Copy)]
struct Block {
    bytes: usize,
    longest: usize,
}

impl Block {
    /// The blocks of a file whose longest row holds `longest` bytes of text,
    /// sorted in batches of `batch` bytes: all of them hold a batch at most.
    fn of(batch: usize, longest: usize) -> Self {
        Block {
            bytes: batch / (2 * AHEAD_BLOCKS),
            longest,
        }
    }

    /// The most a block holds: twice its bytes, since the ends and starts of
    /// its rows are in rooms that double, or its one long row.
    fn held(self, width: usize) -> usize {
        let row = self.longest.saturating_add(ends_held(1, width));
        self.bytes.saturating_mul(2).max(row)
    }
}

/// A cursor run on a thread of its own, a block of rows ahead of whoever reads
/// it, so that both files' merges and the join run at once rather than in turn.
///
/// A block read to its end goes back to the thread to be filled again, so
/// once the first few have grown to their size the read-ahead allocates
/// nothing. Under a heap limit (`ulimit -d`, a container's) a block that
/// cannot grow is handed over as it is, and a row with no room at all waits
/// for the reader to give a block back: the merge slows down rather than
/// aborting, and only a row that fits no block -- with every block back --
/// is refused, with what to do.
struct Ahead {
    blocks: mpsc::Receiver<Result<Packed>>,
    /// Where a block read to its end goes back to be filled again.
    spent: mpsc::SyncSender<Packed>,
    block: Packed,
    at: usize,
}

impl Ahead {
    /// `inner` run ahead on a thread, or, where the OS refuses one (a process
    /// limit, or a data limit its stack counts against), `inner` itself, read
    /// in turn with the other file's.
    fn start<'s>(
        scope: &'s std::thread::Scope<'s, '_>,
        inner: Box<dyn Cursor + Send>,
        width: usize,
        size: Block,
    ) -> Result<Box<dyn Cursor>> {
        let (to_join, blocks) = mpsc::sync_channel(2);
        let (spent, returned) = mpsc::sync_channel::<Packed>(AHEAD_BLOCKS);
        // Handed over through a slot rather than moved: a refused spawn drops
        // its closure, and the cursor must outlive that.
        let slot = std::sync::Arc::new(std::sync::Mutex::new(Some(inner)));
        let theirs = std::sync::Arc::clone(&slot);
        let spawned = crate::parallel::spawn_scoped(scope, move || {
            let taken = theirs.lock().unwrap_or_else(|e| e.into_inner()).take();
            let Some(mut inner) = taken else {
                return;
            };
            // Blocks handed over and not given back yet: the reader holds one
            // and the channel up to two.
            let mut out = 0usize;
            loop {
                let mut block = match returned.try_recv() {
                    Ok(b) => {
                        out -= 1;
                        b
                    }
                    Err(_) => {
                        let mut block = Packed::new(width);
                        block.bound_text(size.bytes.max(size.longest));
                        block
                    }
                };
                block.clear();
                while block.len() < AHEAD_ROWS {
                    let Some((rows, row)) = inner.peek() else {
                        break;
                    };
                    if !block.is_empty() && block.room_for_row_of(rows, row) > size.bytes {
                        break; // full; the row starts the next
                    }
                    if !block.try_push_row_of(rows, row) {
                        if !block.is_empty() {
                            break; // handed over as it is; the next starts empty
                        }
                        if out > 0 {
                            // The room a block the reader is done with holds
                            // is this row's: wait for one, and try again in it.
                            match returned.recv() {
                                Ok(b) => {
                                    out -= 1;
                                    block = b;
                                    block.clear();
                                    continue;
                                }
                                Err(_) => return,
                            }
                        }
                        // Every block is back and the row still has no room:
                        // the last try, which names what it needed.
                        if !block.try_push_row_of(rows, row) {
                            let _ = to_join.send(Err(no_room(block.room_for_row_of(rows, row))));
                            return;
                        }
                    }
                    if let Err(e) = inner.next() {
                        let _ = to_join.send(Err(e));
                        return;
                    }
                }
                if block.is_empty() || to_join.send(Ok(block)).is_err() {
                    return;
                }
                out += 1;
            }
        });
        if spawned.is_err() {
            let inner = slot.lock().unwrap_or_else(|e| e.into_inner()).take();
            return inner
                .map(|c| c as Box<dyn Cursor>)
                .ok_or_else(|| Error::new("a merge cursor was taken twice"));
        }
        let mut ahead = Ahead {
            blocks,
            spent,
            block: Packed::new(width),
            at: 0,
        };
        ahead.refill()?;
        Ok(Box::new(ahead))
    }

    /// The next block, or an empty one once the rows are done. An error on the
    /// other thread arrives here rather than looking like the end of the file.
    /// The block read to its end goes back first, so a read-ahead waiting for
    /// room has it before this waits on the read-ahead.
    fn refill(&mut self) -> Result<()> {
        self.at = 0;
        let done = std::mem::take(&mut self.block);
        if !done.is_empty() {
            // Never full (`AHEAD_BLOCKS`); the suites run with debug
            // assertions check that it is not.
            if let Err(mpsc::TrySendError::Full(done)) = self.spent.try_send(done) {
                debug_assert!(false, "more read-ahead blocks than AHEAD_BLOCKS");
                let _ = self.spent.send(done);
            }
        }
        if let Ok(block) = self.blocks.recv() {
            self.block = block?;
        }
        Ok(())
    }
}

/// The refusal of a row the sort has no room for, with no batch left to
/// spill or wait for.
fn no_room_to_sort(text: usize, width: usize) -> Error {
    refused("a batch of rows to sort", text + width * 4 + 8)
}

/// The refusal of a row the read-ahead has no room for with every block back,
/// `bytes` being the block with the row in it. Said in the room set aside for
/// a refusal, as [`refused`] is: formatted afresh, its words were a new
/// string at a heap full to the byte.
fn no_room(bytes: usize) -> Error {
    refused_saying(
        "a block of sorted rows",
        bytes,
        " to read the sorted runs ahead of the merge",
        ", or `--threads 2` merges without reading ahead",
    )
}

/// What a refusal of room says after what ran out: the heap limit, if there
/// is one, and what to do.
fn what_to_do(or: &str) -> String {
    match crate::memory::heap_limit() {
        Some(h) => format!(
            ", and this process may use {} (a container limit or `ulimit -d`): raise it{or}",
            crate::source::human(h)
        ),
        None => format!(": the machine has no more to give; free some{or}"),
    }
}

impl Cursor for Ahead {
    fn peek(&mut self) -> Option<(&Packed, usize)> {
        (self.at < self.block.len()).then_some((&self.block, self.at))
    }

    fn next(&mut self) -> Result<()> {
        self.at += 1;
        if self.at >= self.block.len() && !self.block.is_empty() {
            self.refill()?;
        }
        Ok(())
    }
}

struct BatchCursor {
    rows: Packed,
    order: Vec<u32>,
    at: usize,
}

impl Cursor for BatchCursor {
    fn peek(&mut self) -> Option<(&Packed, usize)> {
        let row = *self.order.get(self.at)?;
        Some((&self.rows, row as usize))
    }

    fn next(&mut self) -> Result<()> {
        self.at += 1;
        Ok(())
    }
}

/// A k-way merge over the spilled runs, holding one row from each.
struct MergeCursor {
    readers: Vec<RunReader>,
    /// Each run's current row, or an empty store once the run is done.
    heads: Vec<Packed>,
    /// The runs that still have rows, as a binary heap ordered by their heads:
    /// the smallest at the top. A file of ten million rows spills about eighty
    /// runs, and a scan of every head per row was eighty key comparisons a row
    /// where the heap takes about a dozen.
    heap: Vec<usize>,
    key_size: usize,
    scratch: Vec<u8>,
    ends: Vec<u32>,
}

impl MergeCursor {
    /// The runs `runs` in `dir`, each read through `buffer` bytes.
    fn open(
        dir: &WorkDir,
        runs: &[Run],
        width: usize,
        key_size: usize,
        buffer: usize,
    ) -> Result<Self> {
        let mut c = Self {
            readers: Vec::new(),
            heads: Vec::new(),
            heap: Vec::new(),
            key_size,
            scratch: Vec::new(),
            ends: Vec::new(),
        };
        // The room rows are read back into, sized for the longest: grown by
        // the rows, it doubled past it. One past a megabyte is read a step at
        // a time. Where there is no room, the first row says so.
        let longest = runs.iter().map(|run| run.longest).max().unwrap_or(0);
        let whole = longest.saturating_add(row_lengths_most(width, longest));
        let _ = c.scratch.try_reserve_exact(whole.min(LONG_ROW_STEP));
        // Taken whole and checked: a thousand runs' heads are 80 KB, and
        // grown by doubling they were the allocation a heap near its limit
        // aborted on.
        let n = runs.len();
        let each = std::mem::size_of::<RunReader>() + std::mem::size_of::<Packed>() + 8;
        if c.readers.try_reserve_exact(n).is_err()
            || c.heads.try_reserve_exact(n).is_err()
            || c.heap.try_reserve_exact(n).is_err()
        {
            return Err(no_room_to_merge(n * each));
        }
        for run in runs {
            c.readers.push(open_run(dir.open(&run.name)?, buffer)?);
            let mut head = Packed::new(width);
            head.bound_text(run.longest);
            c.heads.push(head);
        }
        for run in 0..c.readers.len() {
            c.pull(run)?;
            if !c.heads[run].is_empty() {
                c.heap.push(run);
            }
        }
        for at in (0..c.heap.len() / 2).rev() {
            c.sift_down(at);
        }
        Ok(c)
    }

    fn pull(&mut self, run: usize) -> Result<()> {
        self.heads[run].clear();
        read_row(
            &mut self.readers[run],
            &mut self.heads[run],
            &mut self.scratch,
            &mut self.ends,
        )
    }

    /// Whether run `x`'s head comes before run `y`'s: by key, and between equal
    /// keys by run number, so that file order survives the merge.
    fn before(&self, x: usize, y: usize) -> bool {
        match self.heads[x].key_order(0, &self.heads[y], 0, self.key_size) {
            Ordering::Less => true,
            Ordering::Equal => x < y,
            Ordering::Greater => false,
        }
    }

    fn sift_down(&mut self, mut at: usize) {
        loop {
            let (l, r) = (2 * at + 1, 2 * at + 2);
            let mut least = at;
            if l < self.heap.len() && self.before(self.heap[l], self.heap[least]) {
                least = l;
            }
            if r < self.heap.len() && self.before(self.heap[r], self.heap[least]) {
                least = r;
            }
            if least == at {
                return;
            }
            self.heap.swap(at, least);
            at = least;
        }
    }
}

impl Cursor for MergeCursor {
    fn peek(&mut self) -> Option<(&Packed, usize)> {
        Some((&self.heads[*self.heap.first()?], 0))
    }

    fn next(&mut self) -> Result<()> {
        let Some(&run) = self.heap.first() else {
            return Ok(());
        };
        self.pull(run)?;
        if self.heads[run].is_empty() {
            let last = self.heap.pop().expect("the heap holds this run");
            if self.heap.is_empty() {
                return Ok(());
            }
            self.heap[0] = last;
        }
        self.sift_down(0);
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The spill format: per row, a little-endian u32 with the length of what
// follows, a varint per cell (zero for an absent cell, otherwise its length
// plus one), then the row's text. A row comes back in two reads, and the
// lengths are decoded from memory, not from the file a cell at a time.
// ---------------------------------------------------------------------------

fn write_row<W: Write>(w: &mut W, rows: &Packed, row: usize, buf: &mut Vec<u8>) -> Result<()> {
    let (ends, text) = rows.row_raw(row);
    buf.clear();
    // The lengths are as many as the row's cells, so the buffer is taken
    // with a refusal, beside promised room. Grown by its pushes, it doubled
    // to 128 KB for 100,000 cells in the thread writing a run while the
    // readers' batches had taken the heap to its limit, and aborted ("memory
    // allocation of 131072 bytes failed": sortmerge at 47-50 MB beside four
    // busy loops, 2 runs in 1,000).
    crate::alloc::room(buf, row_lengths_most(ends.len(), text.len()), RUN_WRITTEN)?;
    buf.extend_from_slice(&[0; 4]);
    let mut prev = 0u32;
    for &e in ends {
        if e & Packed::ABSENT_FLAG != 0 {
            buf.push(0);
        } else {
            push_varint(buf, u64::from(e - prev) + 1);
        }
        prev = e & !Packed::ABSENT_FLAG;
    }
    let len = buf.len() - 4 + text.len();
    let len = u32::try_from(len).map_err(|_| Error::new("a row holds more than 4 GB of text"))?;
    buf[..4].copy_from_slice(&len.to_le_bytes());
    debug_assert!(
        buf.len() <= row_lengths_most(ends.len(), text.len()),
        "a row's lengths past their bound"
    );
    w.write_all(buf)?;
    w.write_all(text)?;
    Ok(())
}

/// The most bytes [`write_row`] writes before a row's text: its length,
/// and a byte a cell, and one more for every 127 bytes of text. A cell's
/// length takes `k + 1` bytes only from `128^k - 1` bytes long, which is
/// at least `127 k`.
fn row_lengths_most(cells: usize, text: usize) -> usize {
    4usize.saturating_add(cells).saturating_add(text / 127)
}

/// What [`write_row`] holds, in a refusal.
const RUN_WRITTEN: &str = "a row written to a sorted run";

fn push_varint(buf: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        buf.push((value as u8 & 0x7F) | 0x80);
        value >>= 7;
    }
    buf.push(value as u8);
}

/// Reads one row from a run and appends it to `into`; appends nothing at the
/// end of the run. A damaged run is an error: a row cut short, lengths that do
/// not add up to the text, or text that is not UTF-8.
fn read_row<R: BufRead>(
    r: &mut R,
    into: &mut Packed,
    scratch: &mut Vec<u8>,
    ends: &mut Vec<u32>,
) -> Result<()> {
    let width = into.width();
    if r.fill_buf()?.is_empty() {
        return Ok(());
    }
    let short = |_| Error::new("spilled run ended mid-row".to_string());
    let corrupt = || Error::new("corrupt spilled run: cell lengths do not match the row");
    let mut head = [0u8; 4];
    r.read_exact(&mut head).map_err(short)?;
    let len = u32::from_le_bytes(head) as usize;
    scratch.clear();
    if len <= 1 << 20 {
        if scratch.capacity() < len {
            room_to_read(scratch, len)?;
        }
        scratch.resize(len, 0);
        r.read_exact(&mut scratch[..]).map_err(short)?;
    } else {
        read_long_row(r, scratch, len)?;
    }
    ends.clear();
    // A cell's end each, as many as the header's columns: taken with a
    // refusal, where pushed one at a time they doubled unchecked to 512 KB
    // for 100,000 cells.
    crate::alloc::room(ends, width, RUN_ROW)?;
    let mut at = 0usize;
    let mut end = 0usize;
    for _ in 0..width {
        // Nearly every length is one byte; take that without a loop.
        let b = *scratch.get(at).ok_or_else(corrupt)?;
        at += 1;
        let v = if b < 0x80 {
            u64::from(b)
        } else {
            let mut v = u64::from(b & 0x7F);
            let mut shift = 7;
            loop {
                let b = *scratch.get(at).ok_or_else(corrupt)?;
                at += 1;
                v |= u64::from(b & 0x7F) << shift;
                if b & 0x80 == 0 {
                    break;
                }
                shift += 7;
                if shift > 28 {
                    return Err(corrupt());
                }
            }
            v
        };
        // The ends only grow, so the last one is the one to check below.
        if v == 0 {
            ends.push(end as u32 | Packed::ABSENT_FLAG);
        } else {
            end += (v - 1) as usize;
            ends.push(end as u32);
        }
    }
    if scratch.len() - at != end || end >= Packed::ABSENT_FLAG as usize {
        return Err(corrupt());
    }
    // A head row longer than the one before it grows its store: near a heap
    // limit that small allocation was another the merge aborted on.
    if !into.push_raw(ends, &scratch[at..])? {
        return Err(no_room_for(RUN_ROW, end + width * 4 + 8));
    }
    Ok(())
}

/// A row of `len` bytes, more than a megabyte, read into `scratch`. Too
/// rare a length to trust with sizing a buffer, so the buffer grows with what
/// the run holds, a step at a time, and each step is checked: grown by
/// `read_to_end`, it was refused as a bare "out of memory", with no size, no
/// limit and nothing to do about it (a 6 MB field under `ulimit -d` 48-56 MB,
/// sortmerge `--threads 4`).
#[cold]
#[inline(never)]
fn read_long_row<R: BufRead>(r: &mut R, scratch: &mut Vec<u8>, len: usize) -> Result<()> {
    let mut left = len;
    while left > 0 {
        let step = left.min(LONG_ROW_STEP);
        let at = scratch.len();
        if scratch.capacity() - at < step {
            // Doubled as it fills, but not past the row.
            let to = scratch.capacity().saturating_mul(2).min(len).max(at + step);
            if !crate::memory::beside_promises(to, || scratch.try_reserve_exact(to - at).is_ok()) {
                return Err(no_room_for(RUN_ROW, len));
            }
        }
        scratch.resize(at + step, 0);
        r.read_exact(&mut scratch[at..])
            .map_err(|_| Error::new("spilled run ended mid-row"))?;
        left -= step;
    }
    Ok(())
}

/// Room for `len` bytes in the buffer [`read_row`] reads a row into, which
/// grows only for a row longer than any before it, or the refusal.
#[cold]
#[inline(never)]
fn room_to_read(v: &mut Vec<u8>, len: usize) -> Result<()> {
    v.try_reserve(len.saturating_sub(v.len()))
        .map_err(|_| no_room_for(RUN_ROW, len))
}

/// What [`read_row`] holds, in a refusal.
const RUN_ROW: &str = "a row read back from a sorted run";

/// How much more of a row longer than a megabyte [`read_row`] reads at a
/// time: what a damaged length can make it hold before the run ends.
const LONG_ROW_STEP: usize = 1 << 20;

/// The spill record: what is written reads back, and a damaged run is an
/// error, not a panic or a wrong row.
#[cfg(test)]
mod run_format {
    use super::*;
    use std::io::Cursor;

    fn run(rows: &[&[Option<&str>]]) -> Vec<u8> {
        let mut p = Packed::new(rows[0].len());
        for r in rows {
            p.push(r.iter().copied()).unwrap();
        }
        let (mut out, mut buf) = (Vec::new(), Vec::new());
        for i in 0..p.len() {
            write_row(&mut out, &p, i, &mut buf).unwrap();
        }
        out
    }

    fn read_all(bytes: &[u8], width: usize) -> Result<Packed> {
        let mut r = Cursor::new(bytes.to_vec());
        let mut p = Packed::new(width);
        let (mut s, mut e) = (Vec::new(), Vec::new());
        loop {
            let before = p.len();
            read_row(&mut r, &mut p, &mut s, &mut e)?;
            if p.len() == before {
                return Ok(p);
            }
        }
    }

    #[test]
    fn a_run_reads_back_as_written() {
        let bytes = run(&[
            &[Some("a"), None, Some(""), Some("héllo")],
            &[None, None, None, None],
            &[Some("x"), Some("y"), Some("z"), None],
        ]);
        let p = read_all(&bytes, 4).unwrap();
        assert_eq!(p.len(), 3);
        assert_eq!(p.cell(0, 1), None);
        assert_eq!(p.cell(0, 2), Some(""));
        assert_eq!(p.cell(0, 3), Some("héllo"));
        assert_eq!(p.cell(1, 0), None);
        assert_eq!(p.cell(2, 3), None);
        assert_eq!(p.cell(2, 1), Some("y"));
    }

    /// Each cell's length takes the bytes its size needs, from one to
    /// three here, and the lengths stay within the room taken for them
    /// before the row is written: a length of 127 bytes is the first that
    /// takes two, one of 16,383 the first that takes three.
    #[test]
    fn a_row_s_lengths_stay_within_the_room_taken_for_them() {
        let sizes = [
            0, 1, 126, 127, 128, 254, 255, 16_382, 16_383, 16_384, 40_000,
        ];
        let cells: Vec<String> = sizes.iter().map(|&n| "x".repeat(n)).collect();
        let mut rows: Vec<Vec<Option<&str>>> = cells
            .iter()
            .map(|c| vec![Some(c.as_str()), None, Some(c.as_str())])
            .collect();
        rows.push(cells.iter().map(|c| Some(c.as_str())).collect());
        rows.push(vec![Some("x"); 100_000]);
        for row in rows {
            let mut p = Packed::new(row.len());
            p.push(row.iter().copied()).unwrap();
            let (mut out, mut buf) = (Vec::new(), Vec::new());
            write_row(&mut out, &p, 0, &mut buf).unwrap();
            let (ends, text) = p.row_raw(0);
            let most = row_lengths_most(ends.len(), text.len());
            assert!(
                buf.len() <= most,
                "{} bytes of lengths, {most} taken",
                buf.len()
            );
            assert!(buf.capacity() >= most);
            assert_eq!(buf.len() + text.len(), out.len());
            let back = read_all(&out, row.len()).unwrap();
            assert_eq!(
                (0..row.len()).map(|i| back.cell(0, i)).collect::<Vec<_>>(),
                row
            );
        }
    }

    #[test]
    fn a_run_cut_short_is_an_error() {
        let bytes = run(&[&[Some("abc"), Some("def")], &[Some("ghi"), Some("jkl")]]);
        for cut in [2, 5, bytes.len() / 2 + 1, bytes.len() - 1] {
            assert!(read_all(&bytes[..cut], 2).is_err(), "cut at {cut}");
        }
    }

    #[test]
    fn lengths_that_do_not_fit_the_text_are_an_error() {
        let mut bytes = run(&[&[Some("abc"), Some("def")]]);
        bytes[4] += 1; // first cell claims one byte more
        assert!(read_all(&bytes, 2).is_err());
        let mut bytes = run(&[&[Some("abc"), Some("def")]]);
        bytes[4] = 0x7f; // a length well past the text
        assert!(read_all(&bytes, 2).is_err());
        let bytes = run(&[&[Some("abc"), Some("def")]]);
        assert!(read_all(&bytes, 3).is_err(), "a row wider than the run's");
    }

    #[test]
    fn invalid_utf8_and_a_split_character_are_errors() {
        let mut bytes = run(&[&[Some("abc"), Some("def")]]);
        let last = bytes.len() - 1;
        bytes[last] = 0xFF;
        assert!(read_all(&bytes, 2).is_err());
        // "é" is two bytes; cut a cell between them.
        let mut bytes = run(&[&[Some("é"), Some("")]]);
        bytes[4] = 2; // first cell is one byte, second is zero bytes, one byte left over
        bytes[5] = 2;
        assert!(read_all(&bytes, 2).is_err());
    }

    #[test]
    fn a_row_of_a_few_megabytes_reads_back_whole() {
        // Longer than a megabyte, and not a whole number of the steps it is
        // read in.
        let long = "x".repeat(3 * LONG_ROW_STEP + 12_345);
        let bytes = run(&[
            &[Some("k1"), Some(long.as_str())],
            &[Some("k2"), Some("short")],
        ]);
        let p = read_all(&bytes, 2).unwrap();
        assert_eq!(p.len(), 2);
        assert_eq!(p.cell(0, 0), Some("k1"));
        assert_eq!(p.cell(0, 1), Some(long.as_str()));
        assert_eq!(p.cell(1, 1), Some("short"));
        // Cut inside its last step and inside an earlier one.
        for cut in [bytes.len() - 20, 2 * LONG_ROW_STEP] {
            let e = read_all(&bytes[..cut], 2).unwrap_err();
            assert_eq!(e.to_string(), "spilled run ended mid-row", "cut at {cut}");
        }
    }

    #[test]
    fn a_huge_claimed_length_does_not_allocate_it() {
        let mut bytes = vec![0xFF, 0xFF, 0xFF, 0x7F];
        bytes.extend_from_slice(b"abc");
        assert!(read_all(&bytes, 2).is_err());
    }
}

// ---------------------------------------------------------------------------
// The join
// ---------------------------------------------------------------------------

/// The share of a stated budget the merge's buffers take, in sixteenths:
/// each side's batch or its runs' read buffers, a sixteenth of the budget
/// each ([`batch_bytes`]), and as much again for a batch's order or the blocks
/// read ahead of its runs. What they take past it is counted beside it
/// ([`Weigh::merge_base`]).
const MERGE_KEEP_16: u64 = 4;

/// Walks two sorted cursors and builds the finished join.
///
/// Every other engine indexes a whole file so it can ask "is this key on the
/// other side?". This one never asks. Both sides arrive in key order, so the
/// smaller key can only be missing from the other file, equal keys are a match,
/// and the answer falls out of walking the two cursors forward.
#[allow(clippy::too_many_arguments)]
fn merge_join(
    a: &mut Box<dyn Cursor>,
    b: &mut Box<dyn Cursor>,
    opt: &Options,
    compared: &[String],
    a_rows: i64,
    b_rows: i64,
    longest: [usize; 2],
    dup_a: &mut Dups,
    dup_b: &mut Dups,
    exporting: bool,
    room: Option<&Arc<ReportRoom>>,
) -> Result<Merged> {
    let key_size = opt.key.len();
    let nc = compared.len();
    let width = key_size + nc;

    let tallies = crate::alloc::COLUMN_TALLIES;
    let mut changed_per = crate::alloc::filled(0i64, nc, tallies)?;
    let mut blanked_per = crate::alloc::filled(0i64, nc, tallies)?;
    let mut filled_per = crate::alloc::filled(0i64, nc, tallies)?;

    // The rows a report shows: only when there is a report to show them. A
    // summary was building fifty thousand of each anyway, decoded into
    // strings, which is most of what this engine holds in memory -- and it is
    // the engine a comparison falls back to for want of memory.
    let cap = if opt.row_lists { opt.max_rows } else { 0 };
    // An export's changed rows are written as the merge finds them, so the
    // report's list stays at its cap either way, and holds none without a
    // report: an export alone held fifty thousand changed rows nothing read,
    // and decoded them into cells, 125 of the 143 MB the 200,000-row pair
    // whose every cell changed took.
    // Held packed while the merge runs, as the rows arrive, and decoded into
    // the report's cells only once the merge's buffers are gone.
    let list = |list: Capped| list.within(room).shown(opt.row_lists);
    let mut changed = list(Capped::changed(cap, key_size));
    let mut added = list(Capped::new(cap, exporting, ADDED, width));
    let mut removed = list(Capped::new(cap, exporting, REMOVED, width));
    // The compared columns of a matched row that differ, reused row to row.
    let mut differing: Vec<u32> = crate::alloc::sized(nc, CHANGED[0])?;
    // The merge visits matched keys in key order, which is the order of the
    // file, so each changed row goes straight to it and is dropped.
    let mut changed_out = match (&opt.export_dir, exporting) {
        (Some(_), true) => {
            let header = ExportHeader::changed(&opt.key, compared);
            Some(ExportDir::of(opt)?.file("changed.csv", header)?)
        }
        _ => None,
    };

    let (mut matched, mut a_keys, mut b_keys) = (0i64, 0i64, 0i64);
    // Each side's current row, copied out of its cursor: the cursor moves on
    // past the row's duplicates while the row is still being compared.
    let (mut ar, mut br) = (Packed::new(width), Packed::new(width));
    ar.bound_text(longest[0]);
    br.bound_text(longest[1]);
    current(a, &mut ar)?;
    current(b, &mut br)?;
    let mut repeats = Repeats::new(opt, width, room);
    let mut changed_dup_keys = 0i64;

    loop {
        let order = match (ar.is_empty(), br.is_empty()) {
            (true, true) => break,
            (false, true) => Ordering::Less,
            (true, false) => Ordering::Greater,
            (false, false) => ar.key_order(0, &br, 0, key_size),
        };

        match order {
            Ordering::Less => {
                a_keys += 1;
                removed.push_row(&ar)?;
                skip_key(a, &mut ar, key_size, dup_a)?;
            }
            Ordering::Greater => {
                b_keys += 1;
                added.push_row(&br)?;
                skip_key(b, &mut br, key_size, dup_b)?;
            }
            Ordering::Equal => {
                a_keys += 1;
                b_keys += 1;
                matched += 1;

                a.next()?;
                b.next()?;
                let mut differs = false;
                if at_key(a, &ar, key_size) || at_key(b, &br, key_size) {
                    differs = repeats.settle([a, b], [&mut ar, &mut br], [dup_a, dup_b])?;
                    if !differs {
                        current(a, &mut ar)?;
                        current(b, &mut br)?;
                        continue;
                    }
                    changed_dup_keys += 1;
                }

                // Counted from the cells in place: a changed row is copied
                // only when the report's list holds it.
                differing.clear();
                for i in 0..nc {
                    let c = key_size + i;
                    // Equal text is never a difference, with or without a
                    // tolerance, so only cells that differ as text are compared
                    // as values.
                    if ar.cell_bytes(0, c) == br.cell_bytes(0, c) {
                        continue;
                    }
                    let (x, y) = (ar.cell(0, c), br.cell(0, c));
                    if differs_text(x, y, opt) {
                        if y.is_none() {
                            blanked_per[i] += 1;
                        }
                        if x.is_none() {
                            filled_per[i] += 1;
                        }
                        changed_per[i] += 1;
                        differing.push(i as u32);
                    }
                }
                if differs || !differing.is_empty() {
                    if let Some(out) = changed_out.as_mut() {
                        let mut record: Vec<&str> =
                            crate::alloc::sized(key_size + 2 * nc, "an exported row")?;
                        for i in 0..key_size {
                            record.push(ar.cell(0, i).unwrap_or(""));
                        }
                        for c in key_size..width {
                            record.push(ar.cell(0, c).unwrap_or(""));
                            record.push(br.cell(0, c).unwrap_or(""));
                        }
                        out.write_record(&record)?;
                    }
                    changed.push_changed(&ar, &br, key_size, &differing)?;
                }
                current(a, &mut ar)?;
                current(b, &mut br)?;
            }
        }
    }

    if let (Some(out), Some(dir)) = (changed_out.take(), &opt.export_dir) {
        finish_export(out, &std::path::Path::new(dir).join("changed.csv"))?;
    }
    let columns = crate::alloc::tallies(compared, &changed_per, &blanked_per, &filled_per)?;

    let counts = Counts {
        a_rows,
        b_rows,
        a_keys,
        b_keys,
        matched,
        unchanged: matched - changed.total,
        changed: changed.total,
        added: added.total,
        removed: removed.total,
        a_dup_keys: dup_a.keys,
        a_dup_rows: dup_a.rows,
        b_dup_keys: dup_b.keys,
        b_dup_rows: dup_b.rows,
        changed_dup_keys,
    };

    Ok(Merged {
        counts,
        columns,
        changed,
        added,
        removed,
        exporting,
    })
}

/// What the merge found: the counts, and the report's rows still packed.
struct Merged {
    counts: Counts,
    columns: Vec<ColumnStat>,
    changed: Capped,
    added: Capped,
    removed: Capped,
    exporting: bool,
}

impl Merged {
    /// The join, its rows decoded into the report's cells. Called once the
    /// merge's runs, buffers and read-ahead blocks are freed, so the cells
    /// take the room they had rather than room beside them. Each list's
    /// packed rows go as soon as its cells are built.
    fn joined(self) -> Result<Joined> {
        let Merged {
            counts,
            columns,
            changed,
            added,
            removed,
            exporting,
        } = self;
        let changed = RowList::from(changed).into_cells()?;
        let added = RowList::from(added).into_cells()?;
        let removed = RowList::from(removed).into_cells()?;
        Ok(Joined {
            counts,
            columns,
            changed,
            added,
            removed,
            // `sections` reads these only for an export, and this engine writes
            // its export's changed rows itself, as the merge finds them: rows
            // kept here were copied for nothing.
            changed_a: Vec::new(),
            changed_b: Vec::new(),
            changed_written: exporting,
        })
    }

    /// The same join, its rows still packed: the report is built straight from
    /// them, so no `Vec<Vec<Cell>>` is ever held beside the merge's buffers.
    /// Each list's packed rows go as the report writes that list.
    ///
    /// The headers' names are copied with a check: a header's field can be
    /// megabytes long, and these copies come after the merge, beside the
    /// rows it kept (a 6 MB name aborted here at 96 and 128 MB).
    fn into_packed(self, key: &[String], compared: &[String]) -> Result<PackedReport> {
        let Merged {
            counts,
            columns,
            changed,
            added,
            removed,
            exporting: _,
        } = self;
        PackedReport::new(counts, columns, [changed, added, removed], key, compared)
    }
}

/// A join whose report rows are still packed: the report is built from these,
/// one list written and freed before the next.
#[derive(Debug)]
pub struct PackedReport {
    pub counts: Counts,
    pub columns: Vec<ColumnStat>,
    pub changed: PackedList,
    pub added: PackedList,
    pub removed: PackedList,
}

impl PackedReport {
    /// The bytes its lists hold, for a budget that counts them beside a
    /// second join's.
    pub(crate) fn held(&self) -> u64 {
        [&self.changed, &self.added, &self.removed]
            .iter()
            .map(|list| list.rows.held())
            .sum()
    }

    /// The report of a join whose lists, changed, added and removed, are
    /// held packed: by this engine's merge, or by `native` and `turbo` from
    /// the rows they picked out of their stores.
    ///
    /// The headers' names are copied with a check, and once, the added rows'
    /// header being the removed rows' too: a header's field can be megabytes
    /// long, and this copy comes after the join, beside the rows it kept (a
    /// 6 MB name aborted here at 96 and 128 MB).
    pub(crate) fn new(
        counts: Counts,
        columns: Vec<ColumnStat>,
        lists: [impl Into<RowList>; 3],
        key: &[String],
        compared: &[String],
    ) -> Result<PackedReport> {
        let [changed, added, removed] = lists.map(Into::into);
        let rows = Arc::new(row_headers(key, compared)?);
        Ok(PackedReport {
            counts,
            columns,
            changed: PackedList::new(changed, Arc::new(crate::alloc::names(key)?)),
            added: PackedList::new(added, Arc::clone(&rows)),
            removed: PackedList::new(removed, rows),
        })
    }

    /// The lists as the report's cells, capped as [`Section::capped`] caps
    /// them, for a caller that wants the cells rather than the payload (the
    /// library's [`crate::compare`]). Each list's packed rows go as its
    /// cells are built.
    pub(crate) fn into_sections(self) -> Result<(Section, Section, Section)> {
        let PackedReport {
            changed,
            added,
            removed,
            ..
        } = self;
        let section = |list: PackedList| -> Result<Section> {
            let PackedList { rows, cols } = list;
            let max = rows.cap();
            // The cap and one more, which says it was reached: a list held
            // for an export holds every row.
            let rows = rows.into_first_cells(max.saturating_add(1))?;
            let cols = match Arc::try_unwrap(cols) {
                Ok(own) => own,
                Err(shared) => crate::alloc::names(shared.iter())?,
            };
            Ok(Section::capped(cols, rows, max))
        };
        Ok((section(changed)?, section(added)?, section(removed)?))
    }

    /// Whether `other` shows the same rows in every list: for a join checked
    /// against another (the fused join's, when it is forced). Compared where
    /// they are held: written out first, as the payload has them, they took as
    /// much again as both lists, which no budget counted.
    pub(crate) fn same_rows(&self, other: &PackedReport) -> bool {
        [
            (&self.changed, &other.changed),
            (&self.added, &other.added),
            (&self.removed, &other.removed),
        ]
        .into_iter()
        .all(|(x, y)| x.shows_the_same(y))
    }

    /// The report's own facts, for the payload's head.
    pub fn head<'a>(&'a self, meta: &'a crate::contract::Meta) -> PayloadHead<'a> {
        PayloadHead {
            meta,
            counts: &self.counts,
            columns: &self.columns,
        }
    }

    /// The lists as the report writes them; the duplicate lists come from the
    /// engine, which owns them.
    pub fn sections<'a>(&'a self, dup_a: &'a Section, dup_b: &'a Section) -> ReportSections<'a> {
        ReportSections {
            changed: Rows::Packed(&self.changed),
            added: Rows::Packed(&self.added),
            removed: Rows::Packed(&self.removed),
            dup_a: Rows::Cells(dup_a),
            dup_b: Rows::Cells(dup_b),
        }
    }
}

/// One list of the report, its rows still packed.
#[derive(Debug)]
pub struct PackedList {
    rows: RowList,
    cols: Arc<Vec<String>>,
}

impl PackedList {
    fn new(rows: RowList, cols: Arc<Vec<String>>) -> Self {
        PackedList { rows, cols }
    }
}

impl PackedList {
    /// Whether `other` shows the same rows, in the same order.
    fn shows_the_same(&self, other: &PackedList) -> bool {
        let same = |r: usize| {
            let ((x, at), (y, by)) = (self.rows.place(r), other.rows.place(r));
            x.same_row(at, y, by)
        };
        self.len() == other.len()
            && self.truncated() == other.truncated()
            && (0..self.len()).all(same)
    }

    /// The rows the report shows, as the payload writes them.
    #[cfg(test)]
    fn json(&self) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        let mut out = Checked::new(&mut buf, "a report's list of rows");
        for i in 0..self.len() {
            if let Err(e) = self.write_row(i, &mut out) {
                return Err(out.refused().unwrap_or_else(|| Error::new(e.to_string())));
            }
        }
        Ok(buf)
    }
}

impl PackedRow for PackedList {
    /// The rows the report shows: the list holds one past its cap, which says
    /// only that the cap was reached ([`RowList::truncated`]), and is not shown,
    /// as [`Section::capped`] does not show it.
    fn len(&self) -> usize {
        self.rows.len().min(self.rows.cap())
    }

    fn cols(&self) -> &[String] {
        &self.cols
    }

    fn truncated(&self) -> bool {
        self.rows.truncated()
    }

    fn write_row(&self, i: usize, out: &mut Checked<'_>) -> std::io::Result<()> {
        self.rows.write_row(i, out)
    }
}

/// Copies the cursor's row into `into`, which is left empty past the end.
fn current(c: &mut Box<dyn Cursor>, into: &mut Packed) -> Result<()> {
    into.clear();
    match c.peek() {
        Some((rows, row)) => into.push_row_of(rows, row),
        None => Ok(()),
    }
}

/// Whether the cursor is at a row of `row`'s key.
fn at_key(c: &mut Box<dyn Cursor>, row: &Packed, key_size: usize) -> bool {
    c.peek()
        .is_some_and(|(rows, at)| rows.key_order(at, row, 0, key_size) == Ordering::Equal)
}

/// The rows of the matched key the merge is at, where a file has it more than
/// once: compared as a group ([`groups`]), in any order.
///
/// They come one at a time, each file's in file order, and cannot be read
/// again. So the ones not yet paired with an equal row are held, and equal
/// ones let go of as they meet: what is held goes with how far the files'
/// orders are apart, not with how often the key repeats. Under a tolerance no
/// two rows are surely each other's partners before all are read, and the
/// whole group is held.
///
/// Under a stated budget the rows held count in it, and what is made to compare
/// them. Once that passes it no more are held, but they go on being counted, as
/// the report's lists are: the refusal is made at the merge's end, and names a
/// budget that holds every group.
struct Repeats<'o> {
    opt: &'o Options,
    /// Each file's rows held, in file order.
    held: [Packed; 2],
    /// What `held` takes, or would once no more are held.
    rooms: [Rooms; 2],
    /// `0..`, as many as either file's rows held.
    ids: Vec<u32>,
    /// The bytes held at which equal rows are next looked for.
    full: usize,
    room: Option<&'o Arc<ReportRoom>>,
    /// The most held so far, counted in `room`.
    counted: u64,
    /// Whether the budget was passed.
    over: bool,
}

/// The bytes of a key's rows held before equal ones are looked for.
const REPEATS_FULL: usize = 1 << 20;

impl<'o> Repeats<'o> {
    fn new(opt: &'o Options, width: usize, room: Option<&'o Arc<ReportRoom>>) -> Self {
        Repeats {
            opt,
            held: [Packed::new(width), Packed::new(width)],
            rooms: Default::default(),
            ids: Vec::new(),
            full: REPEATS_FULL,
            room,
            counted: 0,
            over: false,
        }
    }

    /// Reads the cursors, both past the key's first row, to its end. `rows`
    /// are the two first rows. Says whether the group differs: `rows` are
    /// then the two that the report shows of it.
    fn settle(
        &mut self,
        [a, b]: [&mut Box<dyn Cursor>; 2],
        [ar, br]: [&mut Packed; 2],
        [dup_a, dup_b]: [&mut Dups; 2],
    ) -> Result<bool> {
        let key_size = self.opt.key.len();
        let drops = self.opt.tolerance <= 0.0;
        self.held.iter_mut().for_each(Packed::clear);
        self.rooms = self.rooms.map(Rooms::emptied);
        self.full = REPEATS_FULL;
        if !(drops && same_rows((ar, 0), (br, 0), self.opt)) {
            self.hold(0, (ar, 0))?;
            self.hold(1, (br, 0))?;
        }
        let (mut in_a, mut in_b) = (1i64, 1i64);
        loop {
            let (more_a, more_b) = (at_key(a, ar, key_size), at_key(b, br, key_size));
            if !more_a && !more_b {
                break;
            }
            in_a += i64::from(more_a);
            in_b += i64::from(more_b);
            let x = a.peek().filter(|_| more_a);
            let y = b.peek().filter(|_| more_b);
            let met = drops
                && self.rooms.iter().all(|held| held.rows() == 0)
                && matches!((x, y), (Some(x), Some(y)) if same_rows(x, y, self.opt));
            if !met {
                for (side, row) in [x, y].into_iter().enumerate() {
                    if let Some(row) = row {
                        self.hold(side, row)?;
                    }
                }
                if drops && self.held.iter().map(Packed::bytes).sum::<usize>() >= self.full {
                    self.let_go()?;
                }
            }
            if more_a {
                a.next()?;
            }
            if more_b {
                b.next()?;
            }
        }
        for (dups, row, count) in [(dup_a, &*ar, in_a), (dup_b, &*br, in_b)] {
            if count > 1 {
                dups.record(row, count)?;
            }
        }
        if self.over {
            return Ok(false);
        }
        let (n, m) = self.ids()?;
        let mut rows = held_rows(&self.held, self.opt);
        let (ids_a, ids_b) = (&self.ids[..n], &self.ids[..m]);
        match groups::settle(&mut rows, ids_a, ids_b)? {
            Settled::Differs(x, y) => {
                for (row, left, held) in [(ar, x, &self.held[0]), (br, y, &self.held[1])] {
                    if let Some(left) = left {
                        row.clear();
                        row.push_row_of(held, left)?;
                    }
                }
                Ok(true)
            }
            other => {
                let key = || groups::named((0..key_size).map(|i| ar.cell(0, i)));
                other.pair(ids_a, ids_b, key).map(|_| false)
            }
        }
    }

    fn hold(&mut self, side: usize, (rows, at): (&Packed, usize)) -> Result<()> {
        let room = self.rooms[side].and_row(rows.row_raw(at).1.len(), rows.width());
        self.rooms[side] = room;
        self.count();
        if self.over {
            return Ok(());
        }
        let held = &mut self.held[side];
        if !held.try_push_row_of(rows, at) {
            return Err(refused_saying(
                groups::ROWS,
                held.room_for_row_of(rows, at),
                "",
                ", or a column more in `--key` tells them apart",
            ));
        }
        Ok(())
    }

    /// Counts what the group takes with the rows it has: they, and the lists
    /// that [`Repeats::let_go`] and [`groups::settle`] make of them. Lets go of
    /// them all where the budget does not hold that.
    fn count(&mut self) {
        let Some(room) = self.room else {
            return;
        };
        let [n, m] = self.rooms.each_ref().map(Rooms::rows);
        let paired = if self.opt.tolerance > 0.0 {
            groups::matching_bytes(n + m)
        } else {
            ((n + m) * size_of::<u32>()) as u64
        };
        let lists = n.max(m) * size_of::<u32>() + (n + m) * groups::HASHED;
        let rows: usize = self.rooms.iter().map(Rooms::bytes).sum();
        let held = (rows + lists) as u64 + paired;
        if held > self.counted {
            room.hold_group(held - self.counted);
            self.counted = held;
            if !self.over && room.over() {
                self.over = true;
                let width = self.held[0].width();
                self.held = [Packed::new(width), Packed::new(width)];
                self.ids = Vec::new();
            }
        }
    }

    /// Makes `ids` as long as the longer of the two sides held, and says how
    /// long each is.
    fn ids(&mut self) -> Result<(usize, usize)> {
        let (n, m) = (self.held[0].len(), self.held[1].len());
        if let Some(more) = n.max(m).checked_sub(self.ids.len()) {
            crate::alloc::grow(&mut self.ids, more, groups::ROWS)?;
            self.ids.extend(self.ids.len() as u32..n.max(m) as u32);
        }
        Ok((n, m))
    }

    /// Lets go of the rows held that have an equal one on the other side.
    fn let_go(&mut self) -> Result<()> {
        let (n, m) = self.ids()?;
        let sized = |rows: usize| crate::alloc::sized::<u32>(rows, groups::ROWS);
        let mut left = [sized(n)?, sized(m)?];
        {
            let ids = (&self.ids[..n], &self.ids[..m]);
            let mut rows = held_rows(&self.held, self.opt);
            groups::pair_off(groups::EACH, &mut rows, ids, 0, |of_a, at| {
                left[usize::from(!of_a)].push(at as u32);
                Ok(())
            })?;
        }
        for ((held, room), mut left) in self.held.iter_mut().zip(&mut self.rooms).zip(left) {
            left.sort_unstable();
            held.keep_rows(left.into_iter().map(|row| row as usize));
            *room = held.rooms();
        }
        let bytes: usize = self.held.iter().map(Packed::bytes).sum();
        self.full = REPEATS_FULL.max(2 * bytes);
        Ok(())
    }
}

/// The rows held of both files, by their number there.
fn held_rows<'s>(held: &'s [Packed; 2], opt: &'s Options) -> impl groups::Rows + 's {
    CellRows {
        at: move |of_a: bool, row: u32| (&held[usize::from(!of_a)], row as usize),
        key_size: opt.key.len(),
        opt,
    }
}

/// Whether two rows agree in every compared column.
fn same_rows(x: (&Packed, usize), y: (&Packed, usize), opt: &Options) -> bool {
    let at = |of_a, _| if of_a { x } else { y };
    let key_size = opt.key.len();
    CellRows { at, key_size, opt }.same(0, 0)
}

/// Advances past every row sharing the current key, counting the repeats as
/// duplicates, and loads the next key's first row into `row`. The first row
/// of a run is the one the join used, which is first-occurrence-wins: the sort
/// is stable and the merge breaks ties by run.
fn skip_key(
    c: &mut Box<dyn Cursor>,
    row: &mut Packed,
    key_size: usize,
    dups: &mut Dups,
) -> Result<()> {
    c.next()?;
    let mut repeats = 0i64;
    while let Some((rows, at)) = c.peek() {
        if rows.key_order(at, row, 0, key_size) != Ordering::Equal {
            break;
        }
        repeats += 1;
        c.next()?;
    }
    if repeats > 0 {
        dups.record(row, repeats + 1)?;
    }
    current(c, row)
}

/// A row list that stops growing at the report cap but keeps counting.
///
/// The counts in the contract are always exact and the embedded rows are always
/// capped, so holding more than the cap only ever serves `--export-dir`. Not
/// holding them is what lets this engine compare a file far larger than memory.
///
/// The rows are held packed, as the merge reads them: an added or removed row
/// whole, a changed row as its key and the two sides of each compared cell
/// that differs. They become the report's cells, a `String` a cell, only
/// once the merge is done ([`RowList::into_cells`]). Built as cells while the
/// merge ran, a pair whose every key repeats held about 280 bytes a row beside
/// the merge's buffers, against about 50 packed, and with a report, under a
/// heap limit, was refused below 40 MB where without one it answered from 10.
///
/// All of it is asked for with a refusal. Under a heap limit it was built with
/// ones that abort: a pair whose every key repeats, with a report, ended in
/// "memory allocation of 1572864 bytes failed" -- the added rows' list
/// doubling past 32,768 rows -- at `ulimit -d` 10-28 MB.
#[derive(Debug)]
pub(crate) struct Capped {
    /// The rows held: an added or removed row whole, a changed row's key.
    rows: Packed,
    /// A changed row's differing cells, a row each: its A side and its B side.
    diffs: Packed,
    /// The compared column of each of `diffs`.
    columns: Vec<u32>,
    /// Where each changed row's cells end in `diffs`.
    diff_ends: Vec<u32>,
    /// Whether this is the list of changed rows.
    changed: bool,
    cap: usize,
    unbounded: bool,
    /// Whether a report shows it. Without one it holds no row, not the one
    /// past a cap of none, which was as long as the pair's longest rows.
    shown: bool,
    total: i64,
    /// What the list is, in a refusal.
    what: &'static str,
    /// The stated budget the list is counted in, shared by a run's lists
    /// ([`Capped::within`]).
    room: Option<Arc<ReportRoom>>,
    /// Which of a run's lists this is in its room: changed, added, removed.
    slot: usize,
    /// Rows counted but not held, once the room's budget was passed.
    skipped: usize,
}

/// A report's or an export's list of rows as it is read: what each thread
/// held of it, one after another and kept apart, so that no row is copied to
/// put them together, and the order the rows are read in.
#[derive(Debug)]
pub(crate) struct RowList {
    /// The threads' lists, at least one, in the order of their rows.
    lists: Vec<Capped>,
    /// Where each list's rows start among them all, and how many those are.
    starts: Vec<usize>,
    /// The order the rows are read in, once they are put in one that is not
    /// the one they are held in ([`RowList::read_in`]).
    order: Option<KeyOrder>,
    /// How many rows the list had in all, held or not.
    total: i64,
}

impl From<Capped> for RowList {
    fn from(list: Capped) -> Self {
        RowList {
            starts: vec![0, list.len()],
            total: list.total,
            lists: vec![list],
            order: None,
        }
    }
}

/// The report's row lists, in a refusal. A list held for `--export-dir`
/// is every row, which `--max-rows` does not shorten.
pub(crate) const CHANGED: [&str; 2] = [
    "the report's list of changed rows",
    "the changed rows for the export",
];
pub(crate) const ADDED: [&str; 2] = [
    "the report's list of added rows",
    "the added rows for the export",
];
pub(crate) const REMOVED: [&str; 2] = [
    "the report's list of removed rows",
    "the removed rows for the export",
];
const FEWER_ROWS: &str = ", or a lower `--max-rows` lists fewer";

/// The bytes of text of the first `n` cells of `rows`' row `at`.
fn prefix_text(rows: &Packed, at: usize, n: usize) -> usize {
    (0..n)
        .map(|i| rows.cell_bytes(at, i).map_or(0, <[u8]>::len))
        .sum()
}

impl Capped {
    /// The bytes the list holds.
    fn held(&self) -> u64 {
        let bytes = self.rows.bytes()
            + self.diffs.bytes()
            + (self.columns.len() + self.diff_ends.len()) * size_of::<u32>();
        bytes as u64
    }

    /// A list of added or removed rows, `width` cells wide.
    pub(crate) fn new(cap: usize, unbounded: bool, what: [&'static str; 2], width: usize) -> Self {
        Self {
            rows: Packed::new(width),
            diffs: Packed::new(2),
            columns: Vec::new(),
            diff_ends: Vec::new(),
            changed: false,
            cap,
            unbounded,
            shown: true,
            total: 0,
            what: what[usize::from(unbounded)],
            room: None,
            slot: if what == ADDED {
                1
            } else if what == REMOVED {
                2
            } else {
                0
            },
            skipped: 0,
        }
    }

    /// The same list, its rows counted in `room`, if any ([`ReportRoom`]).
    pub(crate) fn within(mut self, room: Option<&Arc<ReportRoom>>) -> Self {
        self.room = room.cloned();
        self
    }

    /// The same list, `shown` by a report or not.
    fn shown(mut self, shown: bool) -> Self {
        self.shown = shown;
        self
    }

    /// Counts a row of `bytes` in the list's room, if any, and says whether
    /// to hold it: not once the room's budget is passed. Without a room the
    /// row is not weighed.
    fn admit(&mut self, bytes: impl FnOnce() -> usize) -> bool {
        match &self.room {
            Some(room) if !room.count(self.slot, bytes()) => {
                self.skipped += 1;
                false
            }
            _ => true,
        }
    }

    /// A list of changed rows, whose keys are `key_size` cells.
    pub(crate) fn changed(cap: usize, key_size: usize) -> Self {
        Self {
            changed: true,
            ..Self::new(cap, false, CHANGED, key_size)
        }
    }

    /// Counts a row, and whether it will be held: one past the cap, so a
    /// section can still report that it was truncated.
    fn count(&mut self) -> bool {
        self.total += 1;
        self.unbounded || self.shown && self.rows.len() + self.skipped <= self.cap
    }

    /// An added or removed row: the first row of `row`.
    fn push_row(&mut self, row: &Packed) -> Result<()> {
        if self.count() {
            self.hold_row_of(row, 0)?;
        }
        Ok(())
    }

    /// A changed row: the key of `a`'s first row, and the two sides of the
    /// compared columns `differing` (counted from the first after the key).
    fn push_changed(
        &mut self,
        a: &Packed,
        b: &Packed,
        key_size: usize,
        differing: &[u32],
    ) -> Result<()> {
        if !self.count() {
            return Ok(());
        }
        self.hold_changed_of(a, 0, b, 0, key_size, differing)
    }

    /// For an engine that picks the rows a list holds itself (`native`,
    /// `turbo`): row `at` of `rows`, held whatever the cap, and not counted
    /// ([`Capped::set_total`] says how many there were).
    pub(crate) fn hold_row_of(&mut self, rows: &Packed, at: usize) -> Result<()> {
        let n = self.rows.width();
        if !self.admit(|| row_bytes(prefix_text(rows, at, n), n)) {
            return Ok(());
        }
        self.keep(rows, at)
    }

    /// The changed row of `a`'s row `ra` against `b`'s row `rb`, held as
    /// [`Capped::push_changed`] holds one, whatever the cap, and not counted.
    pub(crate) fn hold_changed_of(
        &mut self,
        a: &Packed,
        ra: usize,
        b: &Packed,
        rb: usize,
        key_size: usize,
        differing: &[u32],
    ) -> Result<()> {
        let n = self.rows.width();
        let cell = |i: u32| {
            (
                a.cell(ra, key_size + i as usize),
                b.cell(rb, key_size + i as usize),
            )
        };
        let bytes = || {
            differing
                .iter()
                .fold(row_bytes(prefix_text(a, ra, n), n) + 4, |sum, &i| {
                    let (x, y) = cell(i);
                    sum + diff_bytes(x, y)
                })
        };
        if !self.admit(bytes) {
            return Ok(());
        }
        self.keep(a, ra)?;
        for &i in differing {
            let c = key_size + i as usize;
            self.hold_diff(i, a.cell(ra, c), b.cell(rb, c))?;
        }
        self.end_diffs()
    }

    /// A row given as its cells' text, at most `most` bytes between them, held
    /// whatever the cap and not counted: an added or removed row's every cell,
    /// or a changed row's key.
    pub(crate) fn hold_text<'a>(
        &mut self,
        most: usize,
        cells: impl Iterator<Item = Option<&'a str>> + Clone,
    ) -> Result<()> {
        let bytes = || {
            let (text, n) = cells
                .clone()
                .fold((0, 0), |(text, n), c| (text + c.map_or(0, str::len), n + 1));
            row_bytes(text, n)
        };
        if !self.admit(bytes) {
            return Ok(());
        }
        debug_assert!(cells.clone().flatten().map(str::len).sum::<usize>() <= most);
        self.hold_cells_of(most, cells)
    }

    /// [`Capped::hold_text`] for a row whose `n` cells' text is `text`, end to
    /// end, each given as where it ends there, `None` for no value.
    pub(crate) fn hold_whole(
        &mut self,
        text: &str,
        n: usize,
        cells: impl Iterator<Item = Option<usize>>,
    ) -> Result<()> {
        debug_assert_eq!(n, self.rows.width());
        if !self.admit(|| row_bytes(text.len(), n)) {
            return Ok(());
        }
        if !self.rows.try_room(text.len()) {
            return Err(self.refusal(self.rows.bytes() + row_bytes(text.len(), n)));
        }
        self.rows.push_whole(text, cells)
    }

    /// A row given as its cells' text, unweighed, read
    /// twice: once for the room, once to copy.
    pub(crate) fn hold_cells<'a>(
        &mut self,
        cells: impl Iterator<Item = Option<&'a str>> + Clone,
    ) -> Result<()> {
        let text = cells.clone().flatten().map(str::len).sum::<usize>();
        self.hold_cells_of(text, cells)
    }

    /// [`Capped::hold_cells`] of at most `text` bytes of text between them,
    /// for a caller that has their number: summing it reads every cell once
    /// more than copying them does.
    fn hold_cells_of<'a>(
        &mut self,
        text: usize,
        cells: impl Iterator<Item = Option<&'a str>>,
    ) -> Result<()> {
        if !self.rows.try_room(text) {
            let ends = self.rows.width() * 4;
            return Err(self.refusal(self.rows.bytes() + text + ends + 8));
        }
        // The room for the whole row is had: this push does not grow.
        self.rows.push(cells)
    }

    /// A changed row given as its key's text and, for each differing cell,
    /// its compared column and its two sides' text, held whatever the cap and
    /// not counted.
    pub(crate) fn hold_changed_text<'a>(
        &mut self,
        key: impl Iterator<Item = Option<&'a str>> + Clone,
        diffs: impl Iterator<Item = (usize, Option<&'a str>, Option<&'a str>)> + Clone,
    ) -> Result<()> {
        let bytes = || {
            let (text, n) = key
                .clone()
                .fold((0, 0), |(text, n), c| (text + c.map_or(0, str::len), n + 1));
            diffs
                .clone()
                .fold(row_bytes(text, n) + 4, |sum, (_, a, b)| {
                    sum + diff_bytes(a, b)
                })
        };
        if !self.admit(bytes) {
            return Ok(());
        }
        self.hold_changed_cells(key, diffs)
    }

    /// [`Capped::hold_changed_text`] unweighed: the key's cells and, for each
    /// differing cell, its compared column (counted from the first after the
    /// key) and its two sides' text.
    pub(crate) fn hold_changed_cells<'a>(
        &mut self,
        key: impl Iterator<Item = Option<&'a str>> + Clone,
        diffs: impl Iterator<Item = (usize, Option<&'a str>, Option<&'a str>)>,
    ) -> Result<()> {
        self.hold_cells(key)?;
        for (column, x, y) in diffs {
            let column = u32::try_from(column)
                .map_err(|_| Error::new("a report's row has more than 4 billion columns"))?;
            self.hold_diff(column, x, y)?;
        }
        self.end_diffs()
    }

    /// One differing cell of the changed row being held: its compared
    /// column and its two sides.
    fn hold_diff(&mut self, column: u32, x: Option<&str>, y: Option<&str>) -> Result<()> {
        let text = x.map_or(0, str::len) + y.map_or(0, str::len);
        if !self.diffs.try_room(text) {
            return Err(self.refusal(self.diffs.bytes() + text + 16));
        }
        self.diffs.push([x, y])?;
        room_for_one(&mut self.columns).map_err(|bytes| self.refusal(bytes))?;
        self.columns.push(column);
        Ok(())
    }

    /// Ends the changed row being held: its differing cells end here.
    fn end_diffs(&mut self) -> Result<()> {
        let end = u32::try_from(self.columns.len())
            .map_err(|_| Error::new("a report's list holds more than 4 billion cells"))?;
        room_for_one(&mut self.diff_ends).map_err(|bytes| self.refusal(bytes))?;
        self.diff_ends.push(end);
        Ok(())
    }

    /// Room for `rows` more rows of `text` bytes in all, as far as the
    /// allocator will: a list whose rows are known before they are held is
    /// sized once rather than doubled into. Holding a row still checks.
    pub(crate) fn reserve(&mut self, rows: usize, text: usize) {
        self.rows.reserve(self.rows.len() + rows, 0);
        self.rows.reserve_text(self.rows.bytes_text() + text);
    }

    /// [`Capped::reserve`] for a changed list's differing cells: room for
    /// `cells` more, of `text` bytes in all, both sides.
    pub(crate) fn reserve_diffs(&mut self, cells: usize, text: usize) {
        self.diffs.reserve(self.diffs.len() + cells, 0);
        self.diffs.reserve_text(self.diffs.bytes_text() + text);
        let _ = self.columns.try_reserve_exact(cells);
    }

    /// Room for about `bytes` of rows like those `other` holds, as far as the
    /// allocator will.
    fn reserve_like(&mut self, other: &Capped, bytes: usize) {
        let share = bytes as f64 / other.held().max(1) as f64;
        let of = |n: usize| (n as f64 * share) as usize + 1;
        self.reserve(of(other.rows.len()), of(other.rows.bytes_text()));
        if self.changed {
            self.reserve_diffs(of(other.columns.len()), of(other.diffs.bytes_text()));
            let _ = self.diff_ends.try_reserve_exact(of(other.rows.len()));
        }
    }

    /// Gives back the room its rows did not take.
    fn fit(&mut self) {
        self.rows.fit();
        self.diffs.fit();
        fit(&mut self.columns);
        fit(&mut self.diff_ends);
    }

    /// How many rows the list had in all, for a list whose rows were held
    /// rather than pushed: the report says it was truncated by this.
    pub(crate) fn set_total(&mut self, total: i64) {
        self.total = total;
    }

    /// How many rows are held.
    pub(crate) fn len(&self) -> usize {
        self.rows.len()
    }

    /// `more`'s row `r` held after this list's.
    fn append_row(&mut self, more: &Capped, r: usize) -> Result<()> {
        debug_assert_eq!(self.rows.width(), more.rows.width());
        self.keep(&more.rows, r)?;
        if self.changed {
            for d in more.diff_range(r) {
                let column = more.columns[d];
                self.hold_diff(column, more.diffs.cell(d, 0), more.diffs.cell(d, 1))?;
            }
            self.end_diffs()?;
        }
        Ok(())
    }

    /// Whether the row held at `r` is `other`'s at `s`: its cells and, for a
    /// changed row, its differing cells.
    fn same_row(&self, r: usize, other: &Capped, s: usize) -> bool {
        if self.rows.row_raw(r) != other.rows.row_raw(s) || self.changed != other.changed {
            return false;
        }
        if !self.changed {
            return true;
        }
        let (x, y) = (self.diff_range(r), other.diff_range(s));
        x.len() == y.len()
            && x.zip(y).all(|(d, e)| {
                self.columns[d] == other.columns[e]
                    && self.diffs.row_raw(d) == other.diffs.row_raw(e)
            })
    }

    /// Where the changed row held at `r` has its differing cells in `diffs`.
    fn diff_range(&self, r: usize) -> std::ops::Range<usize> {
        let from = if r == 0 {
            0
        } else {
            self.diff_ends[r - 1] as usize
        };
        from..self.diff_ends[r] as usize
    }

    /// The row held at `at`: its cells, those of its key for a changed row,
    /// and their text end to end.
    pub(crate) fn row(&self, at: usize) -> (impl Iterator<Item = Option<&str>>, &str) {
        let cells = (0..self.rows.width()).map(move |i| self.rows.cell(at, i));
        (cells, self.rows.text_of(at))
    }

    /// The first `rows.width()` cells of row `at` of `row`, held.
    fn keep(&mut self, row: &Packed, at: usize) -> Result<()> {
        let n = self.rows.width();
        if self.rows.try_push_prefix_of(row, at, n) {
            return Ok(());
        }
        let (ends, text) = row.row_raw(at);
        let bytes = self.rows.bytes() + text.len() + ends.len() * 4 + 8;
        Err(self.refusal(bytes))
    }

    /// The refusal of `bytes` for this list.
    fn refusal(&self, bytes: usize) -> Error {
        let or = if self.unbounded { "" } else { FEWER_ROWS };
        refused_saying(self.what, bytes, "", or)
    }

    /// A cell's text, copied with this list's refusal.
    fn text(&self, text: Option<&str>) -> Result<Val> {
        copied(text, |bytes| self.refusal(bytes))
    }

    /// A row of `n` cells, asked for with this list's refusal.
    fn row_of(&self, n: usize) -> Result<Vec<Cell>> {
        let mut row = Vec::new();
        row.try_reserve_exact(n)
            .map_err(|_| self.refusal(n.saturating_mul(size_of::<Cell>())))?;
        Ok(row)
    }

    /// The row held at `r` as the report's cells: an added or removed row's
    /// every cell, a changed row's key and then its differing cells, both
    /// sides.
    fn cells(&self, r: usize) -> Result<Vec<Cell>> {
        let width = self.rows.width();
        let mut row = self.row_of(width + usize::from(self.changed))?;
        for i in 0..width {
            row.push(Cell::Value(self.text(self.rows.cell(r, i))?));
        }
        if self.changed {
            let diffs = self.diff_range(r);
            let mut cells: Vec<CellDiff> = Vec::new();
            cells
                .try_reserve_exact(diffs.len())
                .map_err(|_| self.refusal(diffs.len().saturating_mul(size_of::<CellDiff>())))?;
            for d in diffs {
                cells.push(CellDiff {
                    column: self.columns[d] as usize,
                    a: self.text(self.diffs.cell(d, 0))?,
                    b: self.text(self.diffs.cell(d, 1))?,
                });
            }
            row.push(Cell::Diffs(cells));
        }
        Ok(row)
    }

    /// The row held at `r` as the payload writes it, straight from the packed
    /// rows: an added or removed row's every cell, a changed row's key and
    /// then its differing cells with both sides. The same JSON
    /// [`Capped::cells`] gives, without the cells.
    ///
    /// The room for the row is asked for once, at the most its JSON can be
    /// (a byte escaped is at most six), and the row written straight into
    /// the payload's buffer: written a piece at a time through the buffer's
    /// check, the pieces cost more than the text. A row that may be longer
    /// than the buffer's slack asks for it a piece at a time
    /// ([`crate::report::Pieces`]).
    fn write_row(&self, r: usize, out: &mut Checked<'_>) -> std::io::Result<()> {
        let width = self.rows.width();
        let diffs = if self.changed {
            self.diff_range(r)
        } else {
            0..0
        };
        let text = self.rows.row_raw(r).1.len()
            + diffs
                .clone()
                .map(|d| self.diffs.row_raw(d).1.len())
                .sum::<usize>();
        let most = text * 6 + width * 8 + diffs.len() * 48 + 8;
        let mut to = out.pieces(most)?;
        to.room(1)?.push(b'[');
        for i in 0..width {
            if i > 0 {
                to.room(1)?.push(b',');
            }
            to.text(self.rows.cell(r, i))?;
        }
        if self.changed {
            to.room(2)?.extend_from_slice(b",[");
            for d in diffs.clone() {
                // The column, at most ten digits, and what is around it.
                let buf = to.room(16)?;
                if d > diffs.start {
                    buf.push(b',');
                }
                buf.push(b'[');
                serde_json::to_writer(&mut *buf, &self.columns[d])?;
                buf.push(b',');
                to.text(self.diffs.cell(d, 0))?;
                to.room(1)?.push(b',');
                to.text(self.diffs.cell(d, 1))?;
                to.room(1)?.push(b']');
            }
            to.room(1)?.push(b']');
        }
        to.room(1)?.push(b']');
        Ok(())
    }
}

/// A list of rows as it is filled: in lists one after another, each sized
/// before it is filled for all the rows to come, as long as those before
/// them. One list doubled as it fills holds up to twice its rows' bytes, and
/// three times while the block it doubles out of is moved.
///
/// The rows to come may be shorter than that: a list takes at most eight times
/// what those before it hold, and an eighth under a budget or a heap limit
/// (`tight`), where the lists take 1.25 times what they hold at the most
/// ([`room::Lists::InParts`]).
pub(crate) struct Filling<N> {
    new: N,
    /// The rows still to come, as far as is known.
    rows: usize,
    tight: bool,
    full: Vec<Capped>,
    /// The list being filled, ended once it holds `most` bytes.
    list: Capped,
    most: u64,
    /// The least `most` is ([`FIRST_LIST`]).
    least: u64,
    /// The bytes the lists before it hold.
    held: u64,
}

/// The bytes the first of a [`Filling`]'s lists holds, and the least another
/// does.
const FIRST_LIST: u64 = 64 << 10;

impl<N: Fn() -> Capped> Filling<N> {
    /// Lists for `rows` rows, made with `new`.
    pub(crate) fn new(rows: usize, tight: bool, new: N) -> Self {
        Self::from(FIRST_LIST, rows, tight, new)
    }

    fn from(least: u64, rows: usize, tight: bool, new: N) -> Self {
        Filling {
            list: new(),
            new,
            rows,
            tight,
            full: Vec::new(),
            most: least,
            least,
            held: 0,
        }
    }

    /// The list to hold the next row in.
    #[inline]
    pub(crate) fn list(&mut self) -> Result<&mut Capped> {
        if self.list.held() >= self.most {
            self.next()?;
        }
        Ok(&mut self.list)
    }

    /// `more`'s rows held after these, in their order.
    pub(crate) fn append(&mut self, more: &Capped) -> Result<()> {
        for r in 0..more.len() {
            self.list()?.append_row(more, r)?;
        }
        Ok(())
    }

    #[cold]
    #[inline(never)]
    fn next(&mut self) -> Result<()> {
        self.list.fit();
        let (rows, held) = (self.list.len(), self.list.held());
        self.held += held;
        self.rows = self.rows.saturating_sub(rows);
        let to_come = self.rows as f64 * (held as f64 / rows.max(1) as f64);
        let most = if self.tight {
            self.held / 8
        } else {
            self.held.saturating_mul(8)
        };
        self.most = most.min(to_come as u64).max(self.least);
        let mut list = (self.new)();
        // A sixteenth more, for rows whose text and cells are not in the
        // proportion those before them were in.
        list.reserve_like(&self.list, (self.most + self.most / 16) as usize);
        crate::alloc::room(&mut self.full, 1, "the threads' lists of rows")?;
        self.full.push(std::mem::replace(&mut self.list, list));
        Ok(())
    }

    /// The lists, at least one, in the order of their rows.
    pub(crate) fn done(mut self) -> Result<Vec<Capped>> {
        self.list.fit();
        crate::alloc::room(&mut self.full, 1, "the threads' lists of rows")?;
        self.full.push(self.list);
        Ok(self.full)
    }
}

impl RowList {
    /// The list `lists` are the parts of, at least one, in the order of their
    /// rows. They stay as they are: no row is copied.
    pub(crate) fn of(lists: Vec<Capped>) -> Result<Self> {
        let mut starts = crate::alloc::sized(lists.len() + 1, "the starts of a report's lists")?;
        starts.push(0);
        let (mut rows, mut total) = (0, 0);
        for list in &lists {
            rows += list.len();
            total += list.total;
            starts.push(rows);
        }
        Ok(RowList {
            lists,
            starts,
            order: None,
            total,
        })
    }

    /// The bytes the list holds.
    fn held(&self) -> u64 {
        let order = self.order.as_ref().map_or(0, KeyOrder::held);
        self.lists.iter().map(Capped::held).sum::<u64>() + order as u64
    }

    /// How many rows are held.
    pub(crate) fn len(&self) -> usize {
        self.starts[self.lists.len()]
    }

    /// The rows a report shows of it (`--max-rows`).
    fn cap(&self) -> usize {
        self.lists[0].cap
    }

    /// How many rows the list had in all, for a list whose rows were held
    /// rather than pushed: the report says it was truncated by this.
    pub(crate) fn set_total(&mut self, total: i64) {
        self.total = total;
    }

    /// Whether the list held more rows than the report shows.
    fn truncated(&self) -> bool {
        self.total > self.cap() as i64
    }

    /// The thread's list that holds row `r`, and which of its rows it is: a
    /// shift where the rows are read in an order of their own ([`KeyOrder`]),
    /// a search among the threads where they are read as held.
    #[inline(always)]
    fn place(&self, r: usize) -> (&Capped, usize) {
        let (list, at) = match &self.order {
            Some(order) => order.row(r),
            None => {
                let list = self.starts[1..].partition_point(|&start| start <= r);
                (list, r - self.starts[list])
            }
        };
        (&self.lists[list], at)
    }

    /// Finds the rows `run` and leaves in `found` where each is held, for
    /// [`Capped::row`], and brings them into the cache, if they are read out
    /// of the order they are held in. Formatting a row waits for its text and
    /// its ends before the next row's are asked for; read here with nothing
    /// done between them, many rows' are on their way at once.
    pub(crate) fn fetch<'l>(
        &'l self,
        run: std::ops::Range<usize>,
        found: &mut Vec<(&'l Capped, usize)>,
    ) {
        found.clear();
        found.extend(run.map(|r| self.place(r)));
        if self.order.is_some() {
            let read = found.iter().map(|&(list, at)| list.rows.touch(at));
            std::hint::black_box(read.fold(0, usize::wrapping_add));
        }
    }

    /// The text of row `r`'s cells, those of its key for a changed row, end to
    /// end.
    pub(crate) fn text(&self, r: usize) -> &str {
        let (list, at) = self.place(r);
        list.rows.text_of(at)
    }

    /// The order of the rows by their first `key_size` cells ([`KeyOrder`]),
    /// the held row's place breaking ties; `None` where they are held in it.
    pub(crate) fn key_order(&self, key_size: usize, threads: usize) -> Result<Option<KeyOrder>> {
        let refusal = |bytes| self.lists[0].refusal(bytes);
        // One thread's list is read without asking which it is, four times a
        // row or more.
        if let [Capped { rows, .. }] = &self.lists[..] {
            return KeyOrder::of(
                &self.starts,
                key_size,
                |_, r, i| rows.cell_bytes(r, i),
                threads,
                refusal,
            );
        }
        let cell = |list: usize, r, i| self.lists[list].rows.cell_bytes(r, i);
        KeyOrder::of(&self.starts, key_size, cell, threads, refusal)
    }

    /// Has the rows read in `order`, which is of this list's rows
    /// ([`RowList::key_order`]). They stay where they are held: no row is
    /// copied.
    pub(crate) fn read_in(&mut self, order: Option<KeyOrder>) {
        self.order = order;
    }

    /// Row `r` as the payload writes it ([`Capped::write_row`]).
    fn write_row(&self, r: usize, out: &mut Checked<'_>) -> std::io::Result<()> {
        let (list, at) = self.place(r);
        list.write_row(at, out)
    }

    /// The rows as the report's cells ([`Capped::cells`]). The packed rows go
    /// when this returns.
    fn into_cells(self) -> Result<Vec<Vec<Cell>>> {
        self.into_first_cells(usize::MAX)
    }

    /// [`RowList::into_cells`] for the first `most` rows.
    fn into_first_cells(self, most: usize) -> Result<Vec<Vec<Cell>>> {
        let n = self.len().min(most);
        let mut held: Vec<Vec<Cell>> = Vec::new();
        held.try_reserve_exact(n)
            .map_err(|_| self.lists[0].refusal(n.saturating_mul(size_of::<Vec<Cell>>())))?;
        for r in 0..n {
            let (list, at) = self.place(r);
            held.push(list.cells(at)?);
        }
        Ok(held)
    }
}

/// Room for one more in `v`, growing as `push` would; refused, the bytes it
/// asked for.
fn room_for_one(v: &mut Vec<u32>) -> std::result::Result<(), usize> {
    if v.len() < v.capacity() {
        return Ok(());
    }
    let extra = v.len().max(16);
    v.try_reserve(extra)
        .map_err(|_| (v.len() + extra).saturating_mul(size_of::<u32>()))
}

/// `text`, copied into a string asked for with `refusal`'s refusal.
fn copied(text: Option<&str>, refusal: impl FnOnce(usize) -> Error) -> Result<Val> {
    let Some(text) = text else {
        return Ok(None);
    };
    let mut s = String::new();
    s.try_reserve_exact(text.len())
        .map_err(|_| refusal(text.len()))?;
    s.push_str(text);
    Ok(Some(s))
}

/// The duplicate-key report, kept to the top `--max-rows` by count.
///
/// A bounded list of the worst offenders, rather than every duplicate, so a
/// pathological file where every key repeats does not undo the memory bound.
/// Ordering matches every other engine: most duplicated first, then by key.
///
/// Held in a heap with the least of them on top, so a key that would not make
/// the list is turned away by one comparison, with nothing copied. The list
/// was sorted whole, with a stable sort's scratch copy, at every key past the
/// cap, and its keys were copied whether kept or not: none of it asked for
/// with a refusal, so under a heap limit the join aborted in it ("memory
/// allocation of 4096 bytes failed", the 2M-row pair at 9.5 MB).
///
/// The keys are held packed, as the merge reads them, and become the report's
/// cells only in [`Dups::section`], after the merge: a key held as a `Vec` of
/// `String`s took about 160 bytes beside the merge's buffers, where packed it
/// is its text and 12 bytes a cell. The merge records keys in key order, so a
/// key's row in `held` orders the keys as their text does, and the heap
/// orders by count and row without reading a key.
struct Dups {
    key_cols: Vec<String>,
    key_size: usize,
    cap: usize,
    /// Whether there is a report to list them in; without one, as in
    /// `turbo`, only the counts are kept.
    listed: bool,
    /// The keys `best` points at, in the order they were recorded, and keys
    /// pushed out of it since the last [`Dups::compact`].
    held: Packed,
    /// The best `cap + 1` so far, as each key's count and its row in `held`:
    /// one past the cap, so that the section can say it was cut short. On
    /// top, the one that goes last in the report: the fewest rows, then the
    /// greatest key, which is the latest row.
    best: std::collections::BinaryHeap<(std::cmp::Reverse<i64>, u32)>,
    keys: i64,
    rows: i64,
    /// The stated budget it is counted in, if any, and the bytes counted: the
    /// most it held.
    room: Option<Arc<ReportRoom>>,
    counted: u64,
}

/// What the duplicate-key report is, in a refusal, and the way out it has.
const DUPLICATES: &str = "the list of duplicate keys";
const FEWER_DUPLICATES: &str = ", or a lower `--max-rows` lists fewer";

impl Dups {
    fn new(key_cols: &[String], cap: usize, listed: bool) -> Self {
        Self {
            key_cols: key_cols.to_vec(),
            key_size: key_cols.len(),
            cap,
            listed,
            held: Packed::new(key_cols.len()),
            best: std::collections::BinaryHeap::new(),
            keys: 0,
            rows: 0,
            room: None,
            counted: 0,
        }
    }

    /// The same list, what it holds counted in `room`, if any.
    fn within(mut self, room: Option<&Arc<ReportRoom>>) -> Self {
        self.room = room.cloned();
        self
    }

    /// What its section holds: a row of values a key, the count beside them.
    fn section_held(&self) -> u64 {
        let rows = self.best.len().min(self.cap);
        // A block of its own each, 16 bytes more than what is asked for.
        let row = size_of::<Vec<Cell>>() + 16 + (self.key_size + 1) * (size_of::<Cell>() + 16);
        (rows * row + self.held.bytes_text().min(rows * self.held.longest_row())) as u64
    }

    fn refusal(bytes: usize) -> Error {
        refused_saying(DUPLICATES, bytes, "", FEWER_DUPLICATES)
    }

    /// Counts the key of `row`'s first row, seen `count` times, and keeps it
    /// if it is among the most repeated. Keys come in key order, each greater
    /// than the last, as the merge reads them. The room a key is kept in is
    /// asked for with a refusal.
    fn record(&mut self, row: &Packed, count: i64) -> Result<()> {
        self.keys += 1;
        self.rows += count;
        if !self.listed {
            return Ok(());
        }
        debug_assert!(
            self.held.is_empty()
                || row.key_order(0, &self.held, self.held.len() - 1, self.key_size)
                    == Ordering::Greater,
            "duplicate keys recorded out of key order"
        );
        let full = self.best.len() > self.cap;
        // A key greater than every one held goes before the least only with
        // more rows.
        if full
            && self
                .best
                .peek()
                .is_some_and(|&(std::cmp::Reverse(least), _)| count <= least)
        {
            return Ok(());
        }
        if !full && self.best.len() == self.best.capacity() {
            let bytes = (self.best.len() + 1).saturating_mul(size_of::<(i64, u32)>());
            self.best.try_reserve(1).map_err(|_| Self::refusal(bytes))?;
        }
        if !self.held.try_push_prefix_of(row, 0, self.key_size) {
            let (_, text) = row.row_raw(0);
            return Err(Self::refusal(
                self.held.bytes() + text.len() + self.key_size * 4 + 8,
            ));
        }
        let at = u32::try_from(self.held.len() - 1)
            .map_err(|_| Error::new("the list of duplicate keys holds more than 4 billion"))?;
        let dup = (std::cmp::Reverse(count), at);
        if full {
            // The least goes; its key stays in `held` until the next compaction.
            if let Some(mut least) = self.best.peek_mut() {
                *least = dup;
            }
            if self.held.len() >= 2 * self.best.len() {
                self.compact();
            }
        } else {
            self.best.push(dup);
        }
        if let Some(room) = &self.room {
            let slots = self.best.capacity() * size_of::<(i64, u32)>();
            let held = (self.held.held() + slots) as u64;
            if held > self.counted {
                room.hold(held - self.counted);
                self.counted = held;
            }
        }
        Ok(())
    }

    /// Drops the keys pushed out of the list, in place, keeping the order of
    /// the rest. Run once as many have gone as are kept, so each key is moved
    /// a bounded number of times and `held` stays within twice the list.
    fn compact(&mut self) {
        let mut best = std::mem::take(&mut self.best).into_vec();
        best.sort_unstable_by_key(|&(_, at)| at);
        self.held.keep_rows(best.iter().map(|&(_, at)| at as usize));
        for (n, entry) in best.iter_mut().enumerate() {
            entry.1 = n as u32;
        }
        self.best = best.into();
    }

    /// The report's section, most repeated first, built with a refusal:
    /// at the end of a join under a heap limit it was the allocation that
    /// aborted ("memory allocation of 128 bytes failed", a pair whose every
    /// key repeats, at 20-22 MB).
    fn section(&mut self) -> Result<Section> {
        let mut cols = self.key_cols.clone();
        cols.push("count".to_string());
        if !self.listed {
            return Ok(Section::capped(cols, Vec::new(), self.cap));
        }
        // Most rows first, then the lesser key: the report's order.
        let best = std::mem::take(&mut self.best).into_sorted_vec();
        let held = std::mem::replace(&mut self.held, Packed::new(self.key_size));
        let n = best.len().min(self.cap);
        let mut rows: Vec<Vec<Cell>> = crate::alloc::sized(n, DUPLICATES)?;
        for &(std::cmp::Reverse(count), at) in best.iter().take(n) {
            let mut row: Vec<Cell> = crate::alloc::sized(self.key_size + 1, DUPLICATES)?;
            for i in 0..self.key_size {
                row.push(Cell::Value(copied(
                    held.cell(at as usize, i),
                    Self::refusal,
                )?));
            }
            row.push(Cell::Count(count));
            rows.push(row);
        }
        Ok(Section {
            cols,
            rows,
            truncated: self.keys > self.cap as i64,
        })
    }
}

/// The sort-merge engine has no optional dependency.
pub fn available() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::columns::compare_keys;

    /// The list of duplicate keys, kept in a heap, against the whole list
    /// sorted: the same rows in the same order, and the same cut, at caps
    /// below, at and above the number of keys, with absent key cells and
    /// counts that tie.
    #[test]
    fn the_duplicate_keys_kept_are_those_of_the_whole_list_sorted() {
        let mut all: Vec<(Vec<Val>, i64)> = Vec::new();
        for k in 0..500u32 {
            let first = (k % 7 != 0).then(|| format!("a{}", k % 13));
            let second = (k % 11 != 0).then(|| format!("t{k}"));
            // Some keys absent on purpose: a cell of neither column is a key.
            all.push((vec![first, second], i64::from(k * 7919 % 9) + 2));
        }
        // Counts that rise through the file: every key past the cap pushes
        // the least out, and the keys pushed out are compacted away.
        for k in 0..400u32 {
            all.push((vec![Some(format!("r{k:04}")), None], i64::from(k) + 2));
        }
        let mut seen = std::collections::HashSet::new();
        all.retain(|(key, _)| seen.insert(key.clone()));
        // Recorded in key order, as the merge reads them.
        all.sort_by(|x, y| compare_keys(&x.0, &y.0, 2));
        let mut sorted = all.clone();
        sorted.sort_by(|x, y| y.1.cmp(&x.1).then_with(|| compare_keys(&x.0, &y.0, 2)));
        let cols = ["k1".to_string(), "k2".to_string()];
        for cap in [1, 5, 64, all.len() - 1, all.len(), all.len() + 3] {
            let mut dups = Dups::new(&cols, cap, true);
            for (key, count) in &all {
                let mut row = Packed::new(2);
                row.push(key.iter().map(|v| v.as_deref())).unwrap();
                dups.record(&row, *count).unwrap();
            }
            assert!(
                dups.held.len() <= 2 * (cap + 1),
                "cap {cap}: held {}",
                dups.held.len()
            );
            let section = dups.section().unwrap();
            let want: Vec<Vec<Cell>> = sorted
                .iter()
                .take(cap)
                .map(|(key, count)| {
                    let mut row: Vec<Cell> = key.iter().cloned().map(Cell::Value).collect();
                    row.push(Cell::Count(*count));
                    row
                })
                .collect();
            assert_eq!(section.rows, want, "cap {cap}");
            assert_eq!(section.truncated, all.len() > cap, "cap {cap}");
            assert_eq!(dups.keys, all.len() as i64);
            assert_eq!(dups.rows, all.iter().map(|d| d.1).sum::<i64>());
        }
        // Without a report to list them in, only the counts are kept.
        let mut dups = Dups::new(&cols, 5, false);
        let mut row = Packed::new(2);
        row.push([Some("a"), Some("b")]).unwrap();
        dups.record(&row, 3).unwrap();
        let section = dups.section().unwrap();
        assert!(section.rows.is_empty() && !section.truncated);
        assert_eq!((dups.keys, dups.rows), (1, 3));
    }

    /// The report's row lists against what the join built before they were
    /// held packed: every cell decoded into a string, the compared cells
    /// that differ kept with both sides. Absent and empty cells, cells equal
    /// as text, and numbers within a tolerance.
    #[test]
    fn the_report_rows_are_the_rows_the_cells_give() {
        let pool = [
            None,
            Some(""),
            Some("1"),
            Some("1.0"),
            Some("x"),
            Some("héllo"),
        ];
        for tolerance in [0.0, 0.5] {
            let opt = Options {
                tolerance,
                ..Options::default()
            };
            let (key_size, width) = (2, 4);
            let mut added = Capped::new(1000, false, ADDED, width);
            let mut changed = Capped::changed(1000, key_size);
            let (mut want_added, mut want_changed) = (Vec::new(), Vec::new());
            for i in 0..pool.len().pow(3) {
                let pick = |n: usize| pool[(i / pool.len().pow(n as u32)) % pool.len()];
                let a_cells = [Some("k"), pick(0), pick(1), pick(2)];
                let b_cells = [Some("k"), pick(0), pick(2), pick(1)];
                let (mut a, mut b) = (Packed::new(width), Packed::new(width));
                a.push(a_cells).unwrap();
                b.push(b_cells).unwrap();
                let (arow, brow) = (a.row(0), b.row(0));

                added.push_row(&a).unwrap();
                want_added.push(arow.iter().cloned().map(Cell::Value).collect::<Vec<_>>());

                let differing: Vec<u32> = (0..width - key_size)
                    .filter(|&i| {
                        let c = key_size + i;
                        a.cell_bytes(0, c) != b.cell_bytes(0, c)
                            && differs_text(a.cell(0, c), b.cell(0, c), &opt)
                    })
                    .map(|i| i as u32)
                    .collect();
                let mut want: Vec<Cell> =
                    arow[..key_size].iter().cloned().map(Cell::Value).collect();
                let diffs: Vec<CellDiff> = (key_size..width)
                    .filter(|&c| crate::columns::differs(&arow[c], &brow[c], &opt))
                    .map(|c| CellDiff {
                        column: c - key_size,
                        a: arow[c].clone(),
                        b: brow[c].clone(),
                    })
                    .collect();
                if diffs.is_empty() {
                    continue;
                }
                want.push(Cell::Diffs(diffs));
                changed.push_changed(&a, &b, key_size, &differing).unwrap();
                want_changed.push(want);
            }
            assert_eq!(RowList::from(added).into_cells().unwrap(), want_added);
            assert_eq!(
                RowList::from(changed).into_cells().unwrap(),
                want_changed,
                "tolerance {tolerance}"
            );
        }
    }

    /// A list held from rows picked elsewhere (`native`, `turbo`): made in
    /// parts, kept apart or put end to end, then read in key order, it is the
    /// list of cells the rows give, sorted by key as the report sorts them
    /// (absent last), whatever order the parts came in and however they were
    /// split; as cells, as the payload writes it and as the export reads it.
    #[test]
    fn held_parts_in_key_order_are_the_cells_sorted_by_key() {
        let pool = [None, Some("a"), Some("b"), Some("é"), Some("ab")];
        let key_size = 2;
        let mut rows: Vec<Vec<Val>> = Vec::new();
        for i in 0..pool.len() * pool.len() {
            let k = [pool[i % pool.len()], pool[i / pool.len()]];
            let row = [k[0], k[1], Some("x"), pool[(i * 3) % pool.len()]];
            rows.push(row.iter().map(|c| c.map(str::to_string)).collect());
        }
        // A changed row's differing cells, one or two of them, per row.
        let diffs = |i: usize| -> Vec<CellDiff> {
            (0..1 + i % 2)
                .map(|c| CellDiff {
                    column: c,
                    a: pool[(i + c) % pool.len()].map(str::to_string),
                    b: pool[(i + c + 1) % pool.len()].map(str::to_string),
                })
                .collect()
        };
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        for split in [1, 2, 3, 7, rows.len()] {
            for given in ["as made", "shuffled", "in key order"] {
                let mut order: Vec<usize> = (0..rows.len()).collect();
                let by_key = |&x: &usize, &y: &usize| {
                    crate::columns::compare_keys(&rows[x], &rows[y], key_size)
                };
                if given == "in key order" {
                    order.sort_by(by_key);
                }
                if given == "shuffled" {
                    for i in (1..order.len()).rev() {
                        seed ^= seed << 13;
                        seed ^= seed >> 7;
                        seed ^= seed << 17;
                        order.swap(i, (seed % (i as u64 + 1)) as usize);
                    }
                }
                let (mut added, mut changed) = (Vec::new(), Vec::new());
                // Two parts more than the rows fill, the first and the last,
                // which hold none.
                let none = || [&[][..]].into_iter();
                for part in none().chain(order.chunks(split)).chain(none()) {
                    let (mut a, mut c) = (
                        Capped::new(1000, false, ADDED, 4),
                        Capped::changed(1000, key_size),
                    );
                    for &i in part {
                        let cells = rows[i].iter().map(Option::as_deref);
                        let text = cells.clone().flatten().map(str::len).sum();
                        a.hold_text(text, cells).unwrap();
                        let d = diffs(i);
                        c.hold_changed_text(
                            rows[i][..key_size].iter().map(Option::as_deref),
                            d.iter().map(|d| (d.column, d.a.as_deref(), d.b.as_deref())),
                        )
                        .unwrap();
                    }
                    added.push(a);
                    changed.push(c);
                }
                let mut want = order.clone();
                want.sort_by(by_key);
                let want_added: Vec<Vec<Cell>> = want
                    .iter()
                    .map(|&i| rows[i].iter().cloned().map(Cell::Value).collect())
                    .collect();
                let want_changed: Vec<Vec<Cell>> = want
                    .iter()
                    .map(|&i| {
                        let mut row: Vec<Cell> = rows[i][..key_size]
                            .iter()
                            .cloned()
                            .map(Cell::Value)
                            .collect();
                        row.push(Cell::Diffs(diffs(i)));
                        row
                    })
                    .collect();
                // Put end to end, in one list and in lists of a few rows.
                let again = |parts: &[Capped], least, new: &dyn Fn() -> Capped| {
                    let mut all = Filling::from(least, usize::MAX, true, new);
                    for part in parts {
                        all.append(part).unwrap();
                    }
                    let lists = all.done().unwrap();
                    assert_eq!(lists.len() > 1, least == 64);
                    RowList::of(lists).unwrap()
                };
                let new_added = || Capped::new(1000, false, ADDED, 4);
                let new_changed = || Capped::changed(1000, key_size);
                let held: u64 = added.iter().map(Capped::held).sum();
                assert_eq!(again(&added, 1 << 16, &new_added).held(), held);
                let lists = [
                    (again(&added, 1 << 16, &new_added), &want_added),
                    (again(&added, 64, &new_added), &want_added),
                    (again(&changed, 1 << 16, &new_changed), &want_changed),
                    (again(&changed, 64, &new_changed), &want_changed),
                    (RowList::of(added).unwrap(), &want_added),
                    (RowList::of(changed).unwrap(), &want_changed),
                ];
                for (n, (mut list, want)) in lists.into_iter().enumerate() {
                    let what = format!("split {split} {given} list {n}");
                    list.read_in(list.key_order(key_size, 1).unwrap());
                    assert_eq!(list.len(), want.len(), "{what}");
                    let mut found = Vec::new();
                    list.fetch(0..want.len(), &mut found);
                    for (r, row) in want.iter().enumerate() {
                        let values: Vec<Option<&str>> = row
                            .iter()
                            .filter_map(|cell| match cell {
                                Cell::Value(v) => Some(v.as_deref()),
                                _ => None,
                            })
                            .collect();
                        let text: String = values.iter().copied().flatten().collect();
                        let (held, at) = found[r];
                        let (cells, whole) = held.row(at);
                        assert_eq!(cells.collect::<Vec<_>>(), values, "{what} row {r}");
                        assert_eq!(whole, text, "{what} row {r}");
                        assert_eq!(list.text(r), text, "{what} row {r}");
                    }
                    let list = PackedList::new(list, Arc::default());
                    let json = String::from_utf8(list.json().unwrap()).unwrap();
                    let rows: Vec<String> = want
                        .iter()
                        .map(|row| serde_json::to_string(row).unwrap())
                        .collect();
                    assert_eq!(json, rows.concat(), "{what}");
                    assert_eq!(&list.rows.into_cells().unwrap(), want, "{what}");
                }
            }
        }
    }

    /// The bytes `list`'s buffers have room for.
    fn room_of(list: &Capped) -> u64 {
        let cells = list.columns.capacity() + list.diff_ends.capacity();
        (list.rows.held() + list.diffs.held() + cells * 4) as u64
    }

    /// A list filled a row at a time takes little past its rows once it is
    /// filled, and under a budget at most 1.25 times what they hold as it
    /// fills, whether they are as long as each other, longer and longer or
    /// shorter, long and then bare, or one is much longer: the room the budget
    /// counts it at.
    #[test]
    fn a_list_takes_little_more_than_its_rows_as_it_fills() {
        const ROWS: usize = 20_000;
        let long = "x".repeat(200_000);
        type Length = fn(usize) -> usize;
        // How long each row is, and the longest that is much longer.
        let shapes: [(&str, Length, u64); 5] = [
            ("alike", |_| 40, 0),
            ("longer", |r| r / 100, 0),
            ("shorter", |r| 200 - r / 100, 0),
            ("then bare", |r| if r < 4_000 { 400 } else { 0 }, 0),
            (
                "one long",
                |r| if r == 9_000 { 200_000 } else { r % 50 },
                200_000,
            ),
        ];
        for (shape, length, longest) in shapes {
            for (changed, tight) in [(false, true), (true, true), (false, false), (true, false)] {
                let what = format!("{shape}, changed {changed}, tight {tight}");
                let new = || match changed {
                    true => Capped::changed(usize::MAX, 1),
                    false => Capped::new(usize::MAX, false, ADDED, 1),
                };
                let mut all = Filling::new(ROWS, tight, new);
                let mut full = (0, 0);
                for r in 0..ROWS {
                    let text = Some(&long[..length(r)]);
                    let list = all.list().unwrap();
                    let sized = room_of(list);
                    if changed {
                        let diff = [(0, text, None)];
                        list.hold_changed_cells([Some("k")].into_iter(), diff.into_iter())
                    } else {
                        list.hold_cells([text].into_iter())
                    }
                    .unwrap();
                    // The room taken before the first row holds the last.
                    if shape == "alike" && !all.full.is_empty() {
                        assert_eq!(room_of(&all.list), sized, "{what}, row {r}");
                    }
                    if !tight {
                        continue;
                    }
                    if all.full.len() > full.0 {
                        full = (all.full.len(), all.full.iter().map(room_of).sum::<u64>());
                    }
                    let (room, held) = (full.1 + room_of(&all.list), all.held + all.list.held());
                    // The first list doubles, and so may the longest row's.
                    let few = 2 * FIRST_LIST + 2 * longest;
                    assert!(
                        room <= held * 5 / 4 + few,
                        "{what}, row {r}: room for {room}, {held} held"
                    );
                }
                let lists = all.done().unwrap();
                let held = lists.iter().map(Capped::held).sum::<u64>();
                let room = lists.iter().map(room_of).sum::<u64>();
                assert_eq!(lists.iter().map(Capped::len).sum::<usize>(), ROWS, "{what}");
                assert!(
                    room <= held + held / 32,
                    "{what}: room for {room}, {held} held"
                );
                if shape == "alike" {
                    // Rows as long as those before them take the lists they
                    // are sized for: 64 KB, eight times that and the rest.
                    let least = if tight { 5 } else { 3 };
                    assert!(lists.len() >= least, "{what}: {} lists", lists.len());
                    assert!(tight || lists.len() <= 4, "{what}: {} lists", lists.len());
                }
            }
        }
    }

    /// A row given as its text and where its cells end is the row its cells
    /// give, and counts the same in a budget.
    #[test]
    fn a_row_held_whole_is_the_row_its_cells_make() {
        let rows = [
            [Some("a"), None, Some("éé"), Some("z")],
            [None, None, None, None],
            [None, Some("one"), None, None],
            [Some("x"), Some("y"), Some("z"), Some("é")],
        ];
        let opt = Options {
            memory: Some(1 << 30),
            row_lists: true,
            ..Options::with_key(["id"])
        };
        let made = |whole: bool| {
            let room = ReportRoom::of(
                &opt,
                room::Base::default(),
                0,
                Lists::Doubling(16),
                [false; 3],
            );
            let mut list = Capped::new(10, false, ADDED, 4).within(room.as_ref());
            for row in rows {
                let text: String = row.iter().copied().flatten().collect();
                if whole {
                    let mut end = 0;
                    let ends = row.map(|cell| {
                        end += cell.map_or(0, str::len);
                        cell.map(|_| end)
                    });
                    list.hold_whole(&text, 4, ends.into_iter()).unwrap();
                } else {
                    list.hold_text(text.len(), row.into_iter()).unwrap();
                }
            }
            let counted = room.unwrap().counted()[0];
            (counted, RowList::from(list).into_cells().unwrap())
        };
        assert_eq!(made(true), made(false));
        assert_eq!(made(true).1.len(), rows.len());
    }

    /// Two lists show the same rows where every cell and every differing cell's
    /// column and sides are the same, however the rows are split among lists.
    #[test]
    fn lists_that_differ_in_a_row_do_not_show_the_same() {
        type Diff<'a> = (usize, Option<&'a str>, Option<&'a str>);
        let changed = |rows: &[(&str, &[Diff])], split: usize| {
            let lists = rows.chunks(split).map(|part| {
                let mut list = Capped::changed(3, 1);
                for (key, diffs) in part {
                    let diffs = diffs.iter().copied();
                    list.hold_changed_text([Some(*key)].into_iter(), diffs)
                        .unwrap();
                }
                list.set_total(part.len() as i64);
                list
            });
            PackedList::new(RowList::of(lists.collect()).unwrap(), Arc::default())
        };
        let added = |rows: &[[Option<&str>; 2]]| {
            let mut list = Capped::new(3, false, ADDED, 2);
            for row in rows {
                list.hold_cells(row.iter().copied()).unwrap();
            }
            list.set_total(rows.len() as i64);
            PackedList::new(list.into(), Arc::default())
        };
        let one: [Diff; 2] = [(0, Some("x"), None), (2, Some("y"), Some("z"))];
        let rows = [("a", &one[..]), ("b", &one[..1]), ("c", &one[..])];
        let list = changed(&rows, 3);
        assert!(list.shows_the_same(&changed(&rows, 1)));
        // The row past the cap is not shown, but says that there is one.
        let more = [&rows[..], &[("d", &one[..])]].concat();
        let other = [&rows[..], &[("e", &one[..1])]].concat();
        assert!(!list.shows_the_same(&changed(&more, 2)));
        assert!(changed(&other, 1).shows_the_same(&changed(&more, 2)));
        for (what, last) in [
            ("a key", ("d", &one[..])),
            ("a cell fewer", ("c", &one[..1])),
            ("a column", ("c", &[one[0], (1, one[1].1, one[1].2)][..])),
            ("a side", ("c", &[one[0], (2, one[1].1, None)][..])),
            ("the sides", ("c", &[one[0], (2, one[1].2, one[1].1)][..])),
        ] {
            let other = changed(&[rows[0], rows[1], last], 2);
            assert!(!list.shows_the_same(&other), "{what}");
        }
        assert!(!list.shows_the_same(&changed(&rows[..2], 3)));
        let row = [Some("a"), None];
        assert!(added(&[row]).shows_the_same(&added(&[row])));
        assert!(!added(&[row]).shows_the_same(&added(&[[Some("a"), Some("")]])));
        assert!(!added(&[row]).shows_the_same(&added(&[[None, Some("a")]])));
    }

    /// A list shows its cap's rows and no more: the one past the cap that it
    /// holds says only that the cap was reached.
    #[test]
    fn a_packed_list_shows_its_cap_and_no_more() {
        let mut row = Packed::new(1);
        row.push([Some("r")]).unwrap();
        for cap in [0, 1, 3, 100] {
            for pushed in [0, 1, cap, cap + 1, cap + 2, 300] {
                let mut list = Capped::new(cap, false, ADDED, 1);
                for _ in 0..pushed {
                    list.push_row(&row).unwrap();
                }
                let list = PackedList::new(list.into(), Arc::new(vec!["c".to_string()]));
                assert_eq!(list.len(), pushed.min(cap), "cap {cap}, {pushed} rows");
                assert_eq!(list.truncated(), pushed > cap, "cap {cap}, {pushed} rows");
            }
        }
    }

    /// A list holds one row past its cap and counts every row; for an
    /// export, every row.
    #[test]
    fn a_row_list_stops_one_past_its_cap_and_keeps_counting() {
        let mut row = Packed::new(1);
        row.push([Some("r")]).unwrap();
        for cap in [0, 1, 3, 4, 5, 100, 1000] {
            let mut list = Capped::new(cap, false, ADDED, 1);
            for _ in 0..1500 {
                list.push_row(&row).unwrap();
            }
            assert_eq!(list.total, 1500);
            assert_eq!(list.rows.len(), cap + 1, "cap {cap}");
            let cells = RowList::from(list).into_cells().unwrap();
            assert_eq!(cells.len(), cap + 1, "cap {cap}");
        }
        let mut list = Capped::new(3, true, ADDED, 1);
        for _ in 0..1500 {
            list.push_row(&row).unwrap();
        }
        assert_eq!((list.total, list.rows.len()), (1500, 1500));

        // The threads' lists count together, as they hold together.
        let part = |rows: usize| {
            let mut list = Capped::new(3, false, ADDED, 1);
            (0..rows).for_each(|_| list.push_row(&row).unwrap());
            list
        };
        let list = RowList::of(vec![part(1), part(0), part(2)]).unwrap();
        assert_eq!((list.total, list.len(), list.truncated()), (3, 3, false));
        assert_eq!(list.held(), part(3).held());
        let list = RowList::of(vec![part(1), part(3)]).unwrap();
        assert_eq!((list.total, list.len(), list.truncated()), (4, 4, true));
    }

    /// The room the sort asks for a lower-cased row: no character's lower
    /// case is more than half as long again in UTF-8.
    #[test]
    fn lower_case_grows_by_half_at_most() {
        for c in (0..=0x10FFFF).filter_map(char::from_u32) {
            let lower: usize = c.to_lowercase().map(char::len_utf8).sum();
            assert!(
                2 * lower <= 3 * c.len_utf8(),
                "{c:?} is {} bytes and {lower} lower-cased",
                c.len_utf8()
            );
        }
        // The bound is met, not loose: U+023A's lower case is a byte longer.
        assert_eq!("\u{23A}".to_lowercase().len(), 3);
    }

    #[test]
    fn a_row_asks_room_for_columns_read_twice_and_lower_case() {
        assert_eq!(room_halves(&[Some(0), Some(2), None], false).unwrap(), 2);
        assert_eq!(room_halves(&[Some(0), Some(2), None], true).unwrap(), 3);
        assert_eq!(room_halves(&[Some(1), Some(1), Some(0)], false).unwrap(), 4);
        assert_eq!(room_halves(&[Some(1), Some(1), Some(1)], true).unwrap(), 9);
        assert_eq!(room_halves(&[None, None], false).unwrap(), 2);
    }

    /// What the sort did before the prefix: every comparison on the cells.
    fn reference(batch: &Packed, key_size: usize) -> Vec<u32> {
        let mut order: Vec<u32> = (0..batch.len() as u32).collect();
        order.sort_by(|&x, &y| batch.key_order(x as usize, batch, y as usize, key_size));
        order
    }

    #[test]
    fn the_prefix_sort_gives_the_order_the_cells_give() {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        // Cells that share a lead, are shorter or longer than eight bytes past
        // it, hold a NUL or a high byte, repeat, or are absent.
        let pool: Vec<Option<String>> = {
            let mut v: Vec<Option<String>> = vec![None, Some(String::new())];
            for lead in ["", "ACC-0000", "ACC-0000"] {
                for tail in [
                    "",
                    "a",
                    "ab",
                    "ab\0",
                    "ab\0c",
                    "12345678",
                    "123456789",
                    "12345678z",
                    "\u{ff}\u{ff}",
                    "z",
                ] {
                    v.push(Some(format!("{lead}{tail}")));
                }
            }
            v
        };
        for key_size in 1..=3usize {
            for round in 0..40 {
                let n = 2 + (next() % 300) as usize;
                let mut batch = Packed::new(key_size + 1);
                for r in 0..n {
                    let mut cells: Vec<Option<String>> = Vec::new();
                    for _ in 0..key_size {
                        // Some rounds draw from one lead only, so the shared part is long.
                        let pick = if round % 3 == 0 {
                            2 + (next() % 10) as usize
                        } else {
                            (next() % pool.len() as u64) as usize
                        };
                        cells.push(pool[pick].clone());
                    }
                    cells.push(Some(r.to_string()));
                    batch.push(cells.iter().map(|c| c.as_deref())).unwrap();
                }
                assert_eq!(
                    sorted_order(&batch, key_size).unwrap(),
                    reference(&batch, key_size),
                    "key_size {key_size} round {round}"
                );
            }
        }
    }
}
