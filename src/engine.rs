//! The engine registry and the [`compare`] entry point.

pub(crate) mod in_order;
pub(crate) mod key_order;
pub mod native;
pub mod pqdiff;
pub(crate) mod room;
pub mod sortmerge;
pub mod turbo;

use std::fs;
use std::path::Path;
use std::time::Instant;

use chrono::{Local, SecondsFormat};

use crate::contract::{CompareResult, EngineResult, FileMeta, Meta};
use crate::error::{Error, Result};
use crate::options::{Engine, Options};

/// Runs the comparison and attaches the run's own facts to the result.
///
/// ```no_run
/// use compara::{Options, compare};
/// use std::path::Path;
///
/// let mut opt = Options::with_key(["order_id", "line_no"]);
/// opt.ignore = vec!["updated_at".to_string()];
/// let result = compare(Path::new("july.csv"), Path::new("august.csv"), &mut opt)?;
/// println!("{} rows changed", result.counts.changed);
/// # Ok::<(), compara::Error>(())
/// ```
pub fn compare(a_path: &Path, b_path: &Path, opt: &mut Options) -> Result<CompareResult> {
    let (result, _packed) = compare_inner(a_path, b_path, opt, false)?;
    Ok(result)
}

/// [`compare`], with the report's rows still packed where the engine kept them
/// that way.
///
/// The CLI writes its report from these: the payload is built straight from the
/// packed rows, so no `Vec<Vec<Cell>>` is held beside the engine's buffers. The
/// public [`compare`] decodes them into cells, as it always did.
pub fn compare_packed(
    a_path: &Path,
    b_path: &Path,
    opt: &mut Options,
) -> Result<(
    CompareResult,
    Option<crate::engine::sortmerge::PackedReport>,
)> {
    compare_inner(a_path, b_path, opt, true)
}

fn compare_inner(
    a_path: &Path,
    b_path: &Path,
    opt: &mut Options,
    want_packed: bool,
) -> Result<(
    CompareResult,
    Option<crate::engine::sortmerge::PackedReport>,
)> {
    opt.validate()?;
    for path in [a_path, b_path] {
        if !path.is_file() {
            return Err(Error::new(format!("file not found: {}", path.display())));
        }
    }

    // Only the byte-level engine reads JSON and Parquet, so an input in either
    // format decides `auto` on its own rather than being handed to a CSV
    // reader and reported as the parse error it makes of a binary footer.
    let requested = opt.engine_name()?;
    let engine = if requested == Engine::Auto
        && (turbo::only_this_engine_reads(a_path) || turbo::only_this_engine_reads(b_path))
    {
        Engine::Turbo
    } else {
        resolve_engine(requested)
    };
    let start = Instant::now();
    // Under a stated budget this call's threads take an engine's smaller
    // stack, as the command line's do under one arena: what is weighed
    // against the budget counts each thread from the budget alone, whether
    // or not this process chose its arenas.
    let _budgeted = crate::parallel::Budgeted::enter(crate::memory::stated(opt.memory).is_some());
    // The label comes back from `run` rather than being reconstructed here: a
    // Parquet pair no longer always takes the columnar path, so which reader
    // actually ran is known only where the choice was made. Saying `parquet`
    // for a run that fell through to `turbo` would claim a path it did not take.
    // The export files are held off their names until the run has its
    // answer, unless the caller holds them for outputs of its own that come
    // after: a run that fails part way leaves none of them to be read as its
    // result.
    let holding = opt.held.is_none() && opt.export_dir.is_some();
    if holding {
        opt.held = Some(std::sync::Arc::default());
    }
    let ran = run(requested, engine, a_path, b_path, opt, want_packed);
    let held = if holding { opt.held.take() } else { None };
    let (mut result, label) = ran?;
    if let Some(held) = held {
        held.land()?;
    }
    let seconds = (start.elapsed().as_millis() as f64) / 1000.0;
    let packed = result.take_packed();

    let meta = Meta {
        engine_meta: result.meta,
        a: file_meta(a_path),
        b: file_meta(b_path),
        engine: label,
        seconds,
        generated: Local::now().to_rfc3339_opts(SecondsFormat::Secs, false),
        options: opt.clone(),
    };
    Ok((
        CompareResult {
            meta,
            counts: result.counts,
            columns: result.columns,
            changed: result.changed,
            added: result.added,
            removed: result.removed,
            dup_a: result.dup_a,
            dup_b: result.dup_b,
        },
        packed,
    ))
}

/// How far a run on Parquet got, so that its failure names the stage it met:
/// a refusal met writing the export files once said "reading the Parquet
/// files", and sent whoever read it to the inputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Stage {
    /// Reading the files, and with the columnar path comparing each column
    /// as it is read.
    Reading,
    /// Both files read: the join, and with `turbo` the report's rows and the
    /// export files, which it makes as it joins.
    Comparing,
    /// Writing `--export-dir`'s files.
    Export,
    /// The report's rows.
    Report,
}

impl Stage {
    /// What a failure at this stage is said after; `pair` when both files are
    /// Parquet.
    pub(crate) fn context(self, pair: bool) -> &'static str {
        match (self, pair) {
            (Stage::Reading, true) => "reading the Parquet files: ",
            (Stage::Reading, false) => "reading the Parquet file: ",
            (Stage::Comparing, true) => "comparing the Parquet files: ",
            (Stage::Comparing, false) => "comparing the files: ",
            (Stage::Export, _) => "writing the export files: ",
            (Stage::Report, _) => "making the report: ",
        }
    }
}

/// Runs the comparison, and reports the engine label the run actually earned.
fn run(
    requested: Engine,
    engine: Engine,
    a: &Path,
    b: &Path,
    opt: &Options,
    want_packed: bool,
) -> Result<(EngineResult, String)> {
    // Parquet is not a text format and is not read as one. Two Parquet files go
    // to the columnar path, which never materialises a row: it joins on the key
    // columns and then compares whole columns as integers. `--engine turbo`
    // changes the route, because there is a second reader behind it and asking
    // for it should reach it.
    //
    // One Parquet file against a text one has no column to compare a byte
    // stream against, so that path is not available. `turbo` reads it anyway,
    // by decoding the pages into rows (`turbo/parquet.rs`); it costs what the
    // columnar path exists to avoid, and it answers the question rather than
    // refusing it.
    //
    // sortmerge and native read CSV only, so naming one of them on a Parquet
    // or JSON input is refused: taking another path instead would report an
    // answer from an engine that was not asked for.
    if matches!(requested, Engine::SortMerge | Engine::Native)
        && (turbo::only_this_engine_reads(a) || turbo::only_this_engine_reads(b))
    {
        return Err(Error::new(format!(
            "the {requested} engine reads CSV only; for Parquet or JSON use --engine auto \
             (or turbo)"
        )));
    }
    let (a_pq, b_pq) = (pqdiff::is_parquet(a), pqdiff::is_parquet(b));
    if a_pq && b_pq {
        // `requested`, not `engine`: `auto` has already been resolved to
        // `Turbo` for any Parquet input by this point, so testing the resolved
        // value here would send every pair to `turbo` and quietly retire the
        // columnar path. Only an explicit `--engine turbo` should do that.
        if requested == Engine::Turbo {
            // A damaged file is the usual reason this fails: say what was
            // being read, not that an engine broke.
            let mut stage = Stage::Reading;
            return turbo::compare_staged(a, b, opt, want_packed, &mut stage)
                .map(|r| (r, Engine::Turbo.label().to_string()))
                .map_err(|e| e.context_unless_input(stage.context(true)));
        }
        // The columnar path reads a narrow slice of Parquet on purpose -- PLAIN
        // and dictionary pages of byte arrays and word-sized types -- and
        // everything outside it used to come back as a flat refusal, from a
        // binary carrying a second reader that handles more. A real
        // file (NYC TLC trip data, zstd) was turned away by it, and naming
        // `--engine turbo` did not help because this branch ran first. So a
        // refusal on capability grounds -- and only that, never a corrupt file
        // or a missing column -- falls through to `turbo` instead.
        let mut stage = Stage::Reading;
        match pqdiff::compare_staged(a, b, opt, want_packed, &mut stage) {
            Ok(result) => return Ok((result, "parquet".to_string())),
            Err(e) if e.is_unsupported() => {
                discard_held(opt);
                let mut turbo_stage = Stage::Reading;
                return turbo::compare_staged(a, b, opt, want_packed, &mut turbo_stage)
                    .map(|r| (r, Engine::Turbo.label().to_string()))
                    .map_err(|turbo_err| {
                        // Read, and then stopped; or stopped by the input
                        // itself (a value longer than a field), which no reader
                        // takes and whose refusal says what to change: the fast
                        // path's refusal to read them is no longer what the
                        // user needs to know, and said first it buried the one
                        // that is.
                        if turbo_stage != Stage::Reading || turbo_err.is_input() {
                            return turbo_err.context_unless_input(turbo_stage.context(true));
                        }
                        // Both refusals: the first says what the fast path could
                        // not read, the second what actually stopped the run.
                        Error::new(format!(
                            "{}{e}; the slower reader, which handles more of the format, \
could not read them either: {turbo_err}",
                            stage.context(true)
                        ))
                    });
            }
            Err(e) if e.is_input() => return Err(e),
            Err(e) => return Err(Error::new(format!("{}{e}", stage.context(true)))),
        }
    }
    if a_pq || b_pq {
        let mut stage = Stage::Reading;
        return turbo::compare_staged(a, b, opt, want_packed, &mut stage)
            .map(|r| (r, Engine::Turbo.label().to_string()))
            .map_err(|e| e.context_unless_input(stage.context(false)));
    }

    // Below this, the sortmerge engine's own buffers and threads don't fit
    // and the process would abort mid-run (measured: 12 MB here, 16 MB on a
    // runner with more threads): a named sortmerge is refused up front.
    if engine == Engine::SortMerge
        && let Some(heap) = crate::memory::heap_limit().filter(|h| *h < SORTMERGE_MIN)
    {
        return Err(Error::new(format!(
            "the sortmerge engine needs about {} of heap for its batches, run buffers and \
             threads, and this process may use {} (a container limit or `ulimit -d`): \
             raise it",
            crate::source::human(SORTMERGE_MIN),
            crate::source::human(heap)
        )));
    }
    // What is mapped before `turbo` starts, under a heap limit: what it maps
    // and leaves is not room an engine it hands the pair to can have.
    let before = (requested == Engine::Auto && crate::memory::heap_limit().is_some())
        .then(crate::memory::data_in_use)
        .flatten();
    let held = || {
        before
            .zip(crate::memory::data_in_use())
            .map_or(0, |(before, now)| now.saturating_sub(before))
    };
    let result = match engine {
        Engine::Turbo => turbo::compare(a, b, opt, want_packed),
        Engine::SortMerge => sortmerge::compare(a, b, opt, want_packed),
        Engine::Native => native::compare(a, b, opt, want_packed),
        Engine::Auto => unreachable!("auto is resolved before this point"),
    };
    match result {
        // A text file `turbo` declines for what it is -- lines that end in a
        // carriage return alone -- is read by the engines built on the `csv`
        // crate, which end a row at either line ending. Under `auto` one of
        // them answers: the one that spills to disk where there is room for
        // it, since nothing here says the pair fits in memory. A named
        // `turbo` says what it met and what reads it.
        Err(e)
            if requested == Engine::Auto
                && engine == Engine::Turbo
                && e.is_unsupported()
                && !turbo::only_this_engine_reads(a)
                && !turbo::only_this_engine_reads(b) =>
        {
            let other = if sortmerge::available()
                && crate::memory::heap_limit().is_none_or(|h| h >= SORTMERGE_FLOOR)
            {
                Engine::SortMerge
            } else {
                Engine::Native
            };
            let said = [a, b].into_iter().fold(e.without_hint(), |e, path| {
                e.renamed(
                    &path.display().to_string(),
                    &crate::source::given_name(path),
                )
            });
            crate::tell!("note: {said}; comparing with the {other} engine");
            discard_held(opt);
            crate::alloc::hold_reserve();
            let result = match other {
                Engine::SortMerge => sortmerge::compare_after(a, b, opt, held(), want_packed),
                _ => native::compare(a, b, opt, want_packed),
            };
            result
                .map(|r| (r, other.label().to_string()))
                .map_err(|e| e.context_unless_input(format!("the {other} engine failed: ")))
        }
        // `turbo` holds its indexes in memory; a CSV pair whose indexes do not
        // fit what this process may have -- a container's limit, or
        // `--memory` -- is compared by the engine that sorts and spills to
        // disk instead, at a few times the time and a bounded footprint. Only
        // under `auto`: a named engine is the one that answers. And only with
        // room for that engine's own buffers -- it needs some tens of
        // megabytes whatever the input -- or it would fail where the refusal
        // said plainly what was missing.
        Err(e)
            if requested == Engine::Auto
                && engine == Engine::Turbo
                && e.is_out_of_memory()
                && crate::memory::heap_limit().is_none_or(|h| h >= SORTMERGE_FLOOR)
                && sortmerge::available()
                && !turbo::only_this_engine_reads(a)
                && !turbo::only_this_engine_reads(b) =>
        {
            crate::tell!(
                "note: {}, more than this process may use; comparing with the sortmerge \
                 engine, which spills to disk ({})",
                e.without_hint(),
                std::env::temp_dir().display()
            );
            discard_held(opt);
            crate::memory::release_free();
            crate::alloc::hold_reserve();
            sortmerge::compare_after(a, b, opt, held(), want_packed)
                .map(|r| (r, Engine::SortMerge.label().to_string()))
                .map_err(|e| e.context_unless_input("the sortmerge engine failed: "))
        }
        result => result
            .map(|r| (r, engine.label().to_string()))
            .map_err(|e| e.context_unless_input(format!("the {engine} engine failed: "))),
    }
}

/// Removes the export files an engine finished before it stopped, for the
/// engine that takes the pair over and writes them all again.
fn discard_held(opt: &Options) {
    if let Some(held) = &opt.held {
        held.discard();
    }
}

/// What one file says about itself: its columns, and its rows where the
/// format records them. `turbo` reads it, and where it declines a text file
/// for what it is (see [`Error::declined`]), `native` does.
pub fn shape(path: &Path, opt: &Options) -> Result<turbo::Shape> {
    match turbo::shape(path, opt) {
        Err(e) if e.is_unsupported() && e.is_input() => Ok(turbo::Shape {
            format: "csv",
            rows: None,
            columns: native::header(path, opt)?,
        }),
        other => other,
    }
}

/// The column names and the first `want` rows of one file, by the reader
/// [`shape`] would use.
pub fn head(path: &Path, want: usize, opt: &Options) -> Result<(Vec<String>, Vec<Vec<String>>)> {
    match turbo::head(path, want, opt) {
        Err(e) if e.is_unsupported() && e.is_input() => native::head(path, want, opt),
        other => other,
    }
}

/// The least heap a named sortmerge is started with: below it the engine's
/// threads, batches and read-ahead do not always fit. Runs there are refused
/// mid-run (exit 2), where they once ended on signal 6. On builds that start
/// it from 4 MB, every 0.5 MB from 4 to 32 MB, threads 4 and 16, three
/// rounds: the 200,000- and 2M-row pairs and one whose every key repeats were
/// refused by a named sortmerge at up to 6.5 MB and under `auto` at up to 8
/// MB, and answered at every limit from 8.5 MB. The 10M-row pair, at 4 to 12
/// MB by 2 and to 32 MB by 4, was refused by a named sortmerge at 6 MB only;
/// under `auto` at 16 threads, once in 30 runs, at 24 MB, where the build
/// before the thread stacks were made smaller was twice, at 10 and 12 MB: in
/// `turbo`'s handover, not for want of this least, and no longer since its
/// threads share one heap ([`crate::memory::one_heap_under_limit`]).
const SORTMERGE_MIN: u64 = 10 << 20;

/// The heap below which a CSV pair that does not fit `turbo` is refused
/// rather than handed to `sortmerge`. It was twice the named engine's least,
/// to leave room for the merge's read buffers, one per run and so growing
/// with the input; they are sized from the heap now, and the 2M- and 10M-row
/// pairs fall back and answer from the named engine's least up.
pub(crate) const SORTMERGE_FLOOR: u64 = SORTMERGE_MIN;

/// Turns [`Engine::Auto`] into a concrete backend.
///
/// `turbo` is preferred: it is the byte-level engine every benchmark here
/// measures, and the only one that reads Parquet and newline-delimited JSON.
pub fn resolve_engine(requested: Engine) -> Engine {
    if requested != Engine::Auto {
        return requested;
    }
    Engine::CONCRETE
        .into_iter()
        .find(|&candidate| available(candidate))
        .unwrap_or(Engine::Native)
}

/// Whether a backend can run in this build.
pub fn available(engine: Engine) -> bool {
    match engine {
        Engine::Turbo => turbo::available(),
        Engine::SortMerge => sortmerge::available(),
        Engine::Native => native::available(),
        Engine::Auto => false,
    }
}

fn file_meta(path: &Path) -> FileMeta {
    FileMeta {
        name: path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default(),
        path: fs::canonicalize(path)
            .unwrap_or_else(|_| path.to_path_buf())
            .to_string_lossy()
            .into_owned(),
        size: crate::source::input_metadata(path)
            .map(|m| m.len())
            .unwrap_or(0),
    }
}
