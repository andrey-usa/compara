//! Under a heap limit, a comparison's threads get an arena each when the
//! limit is at least twice the run's estimated need, and share one below that
//! ([`compara::memory::arenas_for`]). One arena serialises every allocation on
//! its lock, which cost a run far from its limit 1.6 to 2 times its wall time;
//! an arena each needs more room, which a run near its limit does not have.
//!
//! glibc fixes how many arenas there may be when a thread first needs one, so
//! the choice has to be made before the comparison starts its first thread.
//! `arenas_for` keeps one arena when another thread is already running, so a
//! run that reports an arena a thread made its choice on one thread.
//!
//! From the same line, its threads start as without a limit: the look at the
//! room a thread start makes near a limit ([`compara::parallel`]) is for a
//! run that may come near it.
//!
//! A stated budget (`--memory`, `COMPARA_MEMORY`) takes the same line, the
//! smaller of the two choosing where there are both.
//!
//! Linux with glibc only: elsewhere there are no arenas to choose.

#![cfg(all(target_os = "linux", target_env = "gnu"))]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

struct Fixture {
    dir: PathBuf,
}

impl Fixture {
    /// A directory of its own for the test `name` (the tests run at once in
    /// one process), with a pair of `rows`-row CSV files, a.csv and b.csv,
    /// one value in ten changed.
    fn new(name: &str, rows: usize) -> Self {
        let dir =
            std::env::temp_dir().join(format!("compara-arenas-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let (a, b) = pair(0..rows);
        std::fs::write(dir.join("a.csv"), a).expect("a.csv");
        std::fs::write(dir.join("b.csv"), b).expect("b.csv");
        Fixture { dir }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }

    /// `path` as the binary is given it.
    fn spec(&self, name: &str) -> String {
        self.path(name).to_string_lossy().into_owned()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// The A and B sides of `rows`, header first.
fn pair(rows: std::ops::Range<usize>) -> (String, String) {
    let mut a = String::from("account_id,txn_id,v\n");
    let mut b = a.clone();
    for i in rows {
        a.push_str(&format!("A{i},T{i},{i}\n"));
        b.push_str(&format!(
            "A{i},T{i},{}\n",
            if i % 10 == 0 { i + 1 } else { i }
        ));
    }
    (a, b)
}

/// What the binary estimates for `compare A B --threads 1` with no report or
/// export under a heap limit: it counts `--threads 1`, or the machine's cores
/// if more, for the report's gzip lanes.
fn estimate(a: &str, b: &str) -> Result<u64, &'static str> {
    let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
    estimate_on(cores, a, b)
}

/// [`estimate`] for a run counted at `threads`.
fn estimate_on(threads: usize, a: &str, b: &str) -> Result<u64, &'static str> {
    let outputs = compara::memory::Outputs {
        report_rows: None,
        export: false,
    };
    compara::memory::estimated_need([a, b], compara::Engine::Auto, threads, outputs)
}

/// The MB `describe()` names for `bytes`.
fn mb(bytes: u64) -> u64 {
    bytes.div_ceil(1 << 20)
}

/// The two figures in the line `said`, the limit and the need, in bytes: each
/// rounded to the unit it is printed in, one for both.
fn figures(said: &str) -> (u64, u64) {
    let words: Vec<&str> = said.split([' ', ',', ')']).collect();
    let of = |unit: &str| ["bytes", "KB", "MB"].iter().position(|u| *u == unit);
    let named: Vec<u64> = (words.windows(2))
        .filter_map(|w| Some(w[0].parse::<u64>().ok()? << (10 * of(w[1])?)))
        .collect();
    let [limit, need] = named[..] else {
        panic!("not two figures: {said}");
    };
    (limit, need)
}

/// `compare A B` under `ulimit -d KB`, with `COMPARA_PHASES` and `envs`
/// set: its exit code and the line saying which arenas it chose. The specs
/// reach the binary as they are, so a glob is the binary's to expand.
fn run(kb: u64, a: &str, b: &str, stdin: Option<&Path>, envs: &[(&str, &str)]) -> (i32, String) {
    let script = format!(
        "ulimit -c 0; ulimit -d {kb}; exec \"$0\" compare \"$1\" \"$2\" -k account_id,txn_id --threads 1"
    );
    let input = match stdin {
        Some(p) => Stdio::from(std::fs::File::open(p).expect("stdin file")),
        None => Stdio::null(),
    };
    let out = Command::new("bash")
        .arg("-c")
        .arg(&script)
        .arg(env!("CARGO_BIN_EXE_compara"))
        .arg(a)
        .arg(b)
        .env("COMPARA_PHASES", "1")
        .env_remove("COMPARA_CONTAIN")
        .env_remove("COMPARA_MAX_EXPANSION")
        .envs(envs.iter().copied())
        .stdin(input)
        .output()
        .expect("bash");
    let stderr = String::from_utf8_lossy(&out.stderr);
    let line = stderr
        .lines()
        .find(|l| l.starts_with("malloc arenas:"))
        .unwrap_or_else(|| panic!("no arenas line in: {stderr}"))
        .to_string();
    (out.status.code().unwrap_or(-1), line)
}

/// Runs `A B` at the line from which an estimate of `need` gets an arena a
/// thread, and a kilobyte under it, and checks what each chose.
fn at_and_under_the_line(a: &str, b: &str, need: u64) {
    let line = need * compara::memory::ROOM_FOR_ARENAS;

    // At the line: an arena a thread, chosen while it was the only thread.
    let (code, said) = run(line.div_ceil(1024), a, b, None, &[]);
    assert_eq!(code, 1, "{said}");
    // The figures say so themselves, and are those of the run.
    let near = |(shown_limit, shown_need): (u64, u64), limit: u64| {
        shown_limit.abs_diff(limit) < 1 << 20 && shown_need.abs_diff(need) < 1 << 20
    };
    assert!(said.contains("one a thread (heap limit "), "{said}");
    assert!(said.contains(" this run is estimated to need"), "{said}");
    let shown = figures(&said);
    assert!(near(shown, line), "{said}");
    assert!(
        shown.0 >= compara::memory::ROOM_FOR_ARENAS * shown.1,
        "{said}"
    );
    assert!(
        said.ends_with("; threads start as without a limit"),
        "{said}"
    );

    // A kilobyte under it: one shared by every thread, as a heap limit always gave.
    let (code, said) = run(line / 1024 - 1, a, b, None, &[]);
    assert_eq!(code, 1, "{said}");
    assert!(
        said.contains("one shared by every thread (heap limit"),
        "{said}"
    );
    assert!(said.contains(", under 2x the "), "{said}");
    let shown = figures(&said);
    assert!(near(shown, line), "{said}");
    assert!(
        shown.0 < compara::memory::ROOM_FOR_ARENAS * shown.1,
        "{said}"
    );
    assert!(!said.contains("threads start"), "{said}");
}

#[test]
fn a_comparison_gets_an_arena_a_thread_from_twice_its_need_and_one_below() {
    let f = Fixture::new("plain", 2000);
    let (a, b) = (f.spec("a.csv"), f.spec("b.csv"));
    let need = estimate(&a, &b).expect("an estimate for two local CSV files");
    at_and_under_the_line(&a, &b, need);

    // Standard input has no size to estimate from: one, however far the limit.
    let line = need * compara::memory::ROOM_FOR_ARENAS;
    let (code, said) = run(
        line.div_ceil(1024) * 4,
        "-",
        &b,
        Some(&f.path("a.csv")),
        &[],
    );
    assert_eq!(code, 1, "{said}");
    assert!(
        said.contains("no estimate: an input is standard input"),
        "{said}"
    );
}

/// What `estimate` reads of the text input `spec`: its rows and its bytes
/// (a compressed input's as it expands).
fn text(spec: &str) -> (u64, u64) {
    match compara::memory::input(spec) {
        Ok(compara::memory::Input::Text { rows, bytes, .. }) => (rows, bytes),
        other => panic!("{spec}: {other:?}"),
    }
}

/// A zstd pair whose frames state what they expand to is estimated from that
/// size, plus each side's decoder, so it gets an arena a thread from twice
/// that, as a plain pair does.
#[test]
fn a_zstd_pair_that_states_its_size_gets_an_arena_a_thread_from_twice_its_need() {
    // Past the 64 KiB sample: what each side expands to comes from its frame
    // header, not from decompressing all of it.
    let f = Fixture::new("zstd", 20_000);
    for side in ["a", "b"] {
        let csv = std::fs::read(f.path(&format!("{side}.csv"))).expect("csv");
        assert!(csv.len() > compara::memory::SAMPLE, "{}", csv.len());
        // One frame, written with its content size, as `zstd FILE` writes it.
        let zst = zstd::bulk::compress(&csv, 3).expect("zstd");
        assert_ne!(zst[4] & 0xe0, 0, "no content size stated");
        let spec = f.spec(&format!("{side}.csv.zst"));
        std::fs::write(&spec, zst).expect("zst");
        // The size its frame states, not the gigabyte a single compressed
        // input is bounded by when it states none.
        assert_eq!(text(&spec).1, csv.len() as u64, "{spec}");
    }
    let (a, b) = (f.spec("a.csv.zst"), f.spec("b.csv.zst"));
    let need = estimate(&a, &b).expect("an estimate for a zstd pair that states its size");
    let plain = estimate(&f.spec("a.csv"), &f.spec("b.csv")).expect("plain estimate");
    assert!(need < 1 << 30, "{need}");
    // Each side's decoder holds at least a megabyte besides its window.
    assert!(need >= plain + (2 << 20), "{need} against {plain}");
    at_and_under_the_line(&a, &b, need);
}

/// A glob of a pair's parts is estimated as the sum of its parts, so it gets
/// an arena a thread from twice that, as the pair itself does.
#[test]
fn a_glob_pair_gets_an_arena_a_thread_from_twice_its_parts_need() {
    let f = Fixture::new("glob", 2000);
    for (dir, side) in [("ga", 0), ("gb", 1)] {
        std::fs::create_dir_all(f.path(dir)).expect("part dir");
        let (mut rows, mut bytes) = (0, 0);
        for part in 0..4 {
            let (a, b) = pair(part * 500..(part + 1) * 500);
            let path = f.spec(&format!("{dir}/part-{part}.csv"));
            std::fs::write(&path, if side == 0 { a } else { b }).expect("part");
            let (r, n) = text(&path);
            (rows, bytes) = (rows + r, bytes + n);
        }
        // Every part's rows and bytes, as each alone is read.
        let glob = f.spec(&format!("{dir}/*.csv"));
        assert_eq!(text(&glob), (rows, bytes), "{glob}");
    }
    let (a, b) = (f.spec("ga/*.csv"), f.spec("gb/*.csv"));
    let need = estimate(&a, &b).expect("an estimate for a glob of four parts");
    let plain = estimate(&f.spec("a.csv"), &f.spec("b.csv")).expect("plain estimate");
    // No fewer rows than the whole file's, and no more than a header and a
    // last line more a part, on each side.
    let slack = 2 * 4 * 2 * compara::memory::need::TEXT_ROW;
    assert!(
        (plain..=plain + slack).contains(&need),
        "{need} against {plain}"
    );
    at_and_under_the_line(&a, &b, need);
}

/// A glob of more than [`compara::memory::MOST_PARTS`] parts is estimated
/// from that many of them, the rest scaled by bytes: at no fewer rows than
/// its parts, so it gets an arena a thread from twice that.
#[test]
fn a_glob_of_more_parts_than_are_read_gets_an_arena_a_thread_from_twice_its_need() {
    let f = Fixture::new("sampled", 4000);
    for (dir, side) in [("sa", 0), ("sb", 1)] {
        std::fs::create_dir_all(f.path(dir)).expect("part dir");
        let (mut rows, mut bytes, mut from) = (0, 0, 0);
        // 200 parts: one in four of 68 rows, the rest of 4.
        for part in 0..200 {
            let n = if part % 4 == 1 { 68 } else { 4 };
            let (a, b) = pair(from..from + n);
            from += n;
            let path = f.spec(&format!("{dir}/part-{part:03}.csv"));
            std::fs::write(&path, if side == 0 { a } else { b }).expect("part");
            let (r, n) = text(&path);
            (rows, bytes) = (rows + r, bytes + n);
        }
        assert_eq!(from, 4000);
        let glob = f.spec(&format!("{dir}/*.csv"));
        let (r, n) = text(&glob);
        assert_eq!(n, bytes, "{glob}");
        assert!(r >= rows, "{glob}: {r} rows against its parts' {rows}");
    }
    let (a, b) = (f.spec("sa/*.csv"), f.spec("sb/*.csv"));
    let need = estimate(&a, &b).expect("an estimate for a glob of 200 parts");
    let plain = estimate(&f.spec("a.csv"), &f.spec("b.csv")).expect("plain estimate");
    assert!(need >= plain, "{need} against {plain}");
    at_and_under_the_line(&a, &b, need);
}

/// gzip says nothing that bounds what it expands to (its size field is the
/// last member's, modulo 4 GB): a single gzip input is estimated at the most
/// it may expand to before it is refused, and a gzip part, or a single input
/// with that refusal off, gets no estimate. Either way, one arena far above
/// what the pair needs.
#[test]
fn a_gzip_input_keeps_one_arena_and_says_why() {
    use std::io::Write;
    let f = Fixture::new("gzip", 20_000);
    std::fs::create_dir_all(f.path("gz")).expect("gz dir");
    for side in ["a", "b"] {
        let csv = std::fs::read(f.path(&format!("{side}.csv"))).expect("csv");
        assert!(csv.len() > compara::memory::SAMPLE, "{}", csv.len());
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(&csv).expect("gzip");
        let gz = gz.finish().expect("gzip");
        let spec = f.spec(&format!("{side}.csv.gz"));
        std::fs::write(&spec, &gz).expect("gz");
        std::fs::write(f.path(&format!("gz/{side}.csv.gz")), &gz).expect("gz part");
        // What it may expand to before it is refused, not what its size
        // field or its own size says.
        let bound = compara::source::expansion_bound(gz.len() as u64).expect("a bound");
        assert!(bound >= 1 << 30, "{bound}");
        assert_eq!(text(&spec).1, bound, "{spec}");
    }
    let plain = estimate(&f.spec("a.csv"), &f.spec("b.csv")).expect("plain estimate");
    // Four times the plain pair's line: far from what either pair needs.
    let far = (plain * compara::memory::ROOM_FOR_ARENAS * 4).div_ceil(1024);
    let (a, b) = (f.spec("a.csv.gz"), f.spec("b.csv.gz"));

    // A single input: at least the gigabyte past which more than the
    // expansion ratio is refused, on each side.
    let need = estimate(&a, &b).expect("a bound for a single gzip input");
    assert!(need >= 2 << 30, "{need}");
    let (code, said) = run(far, &a, &b, None, &[]);
    assert_eq!(code, 1, "{said}");
    assert!(
        said.contains(&format!(
            "one shared by every thread (heap limit {} MB, under 2x the {} MB",
            (far * 1024) >> 20,
            mb(need)
        )),
        "{said}"
    );

    // With that refusal off: no bound, so no estimate.
    let (code, said) = run(far, &a, &b, None, &[("COMPARA_MAX_EXPANSION", "0")]);
    assert_eq!(code, 1, "{said}");
    assert!(
        said.ends_with("no estimate: a gzip input does not say what it expands to)"),
        "{said}"
    );

    // A part is refused past the same bound, and not estimated from it.
    let (pa, pb) = (f.spec("gz/a*.gz"), f.spec("gz/b*.gz"));
    let (code, said) = run(far, &pa, &pb, None, &[]);
    assert_eq!(code, 1, "{said}");
    assert!(
        said.ends_with("no estimate: a gzip input does not say what it expands to)"),
        "{said}"
    );
}

/// `compare A B --threads THREADS` with `args` added, under `ulimit -d KB`
/// where `kb` is given and with no heap limit at all where it is not (nor
/// the one a container would set): its exit code, the line saying which
/// arenas it chose, and all it said on standard error.
fn run_with(
    kb: Option<u64>,
    a: &str,
    b: &str,
    threads: usize,
    args: &[&str],
) -> (i32, Option<String>, String) {
    let limit = kb.map_or(String::new(), |kb| format!("ulimit -d {kb}; "));
    let script = format!(
        "ulimit -c 0; {limit}exec \"$0\" compare \"$1\" \"$2\" --threads {threads} \"${{@:3}}\""
    );
    let out = Command::new("bash")
        .arg("-c")
        .arg(&script)
        .arg(env!("CARGO_BIN_EXE_compara"))
        .arg(a)
        .arg(b)
        .args(args)
        .env("COMPARA_PHASES", "1")
        .env("COMPARA_CONTAIN", "0")
        .env_remove("COMPARA_MEMORY")
        .stdin(Stdio::null())
        .output()
        .expect("bash");
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    let line = stderr
        .lines()
        .find(|l| l.starts_with("malloc arenas:"))
        .map(str::to_string);
    (out.status.code().unwrap_or(-1), line, stderr)
}

/// A stated budget (`--memory`) takes the line a heap limit takes: an arena
/// a thread from twice the run's estimated need, one shared by every thread
/// a byte under it; and with both, the smaller of the two chooses. A budget
/// is a limit to keep to, and an arena each keeps what its heap grew to. The
/// need is `--threads`' own, whatever cores the machine has: the budget gives
/// a report its gzip lanes, so the same run chooses the same everywhere.
#[test]
fn a_stated_budget_chooses_the_arenas_as_a_heap_limit_does() {
    let f = Fixture::new("stated", 2000);
    let (a, b) = (f.spec("a.csv"), f.spec("b.csv"));
    let need = estimate_on(1, &a, &b).expect("an estimate for two local CSV files");
    let line = need * compara::memory::ROOM_FOR_ARENAS;
    let keys = ["-k", "account_id,txn_id", "--memory"];
    let with = |kb: Option<u64>, budget: u64| {
        let budget = budget.to_string();
        let mut args = keys.to_vec();
        args.push(&budget);
        let (code, said, all) = run_with(kb, &a, &b, 1, &args);
        assert_eq!(code, 1, "{all}");
        said.unwrap_or_else(|| panic!("no arenas line in: {all}"))
    };
    // The line names the budget and the need, on their sides of the line.
    let named = |said: &str, budget: u64| {
        let (shown, of) = figures(said);
        said.contains("(stated budget ")
            && shown.abs_diff(budget) < 1 << 20
            && of.abs_diff(need) < 1 << 20
            && (shown >= compara::memory::ROOM_FOR_ARENAS * of) == (budget >= line)
    };

    // At the line, by the budget alone: an arena a thread.
    let said = with(None, line);
    assert!(said.contains("one a thread ("), "{said}");
    assert!(named(&said, line), "{said}");
    // A byte under it: one, as under a heap limit that size.
    let said = with(None, line - 1);
    assert!(said.contains("one shared by every thread ("), "{said}");
    assert!(named(&said, line - 1), "{said}");
    // A budget under a heap limit far from the need chooses.
    let said = with(Some(line.div_ceil(1024) * 4), line - 1);
    assert!(said.contains("one shared by every thread ("), "{said}");
    assert!(named(&said, line - 1), "{said}");
    // A heap limit under the budget chooses.
    let said = with(Some(line / 1024 - 1), line * 4);
    assert!(
        said.contains("one shared by every thread (heap limit"),
        "{said}"
    );
}

/// Where a budget chooses one arena, a thread counts the smaller stack it
/// then runs on and no heap of its own, so the budget the columnar path
/// names for two Parquet files grows by half a megabyte a thread, not four;
/// and the budget named answers, under a heap limit of its size too.
#[test]
fn a_budget_on_one_arena_names_half_a_megabyte_a_thread() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
        .join("formats");
    let (a, b) = (
        dir.join("words_a.parquet").to_string_lossy().into_owned(),
        dir.join("words_b.parquet").to_string_lossy().into_owned(),
    );
    let named = |threads: usize| {
        let (code, said, all) = run_with(None, &a, &b, threads, &["-k", "id", "--memory", "4K"]);
        assert_eq!(code, 2, "{all}");
        assert!(
            said.is_some_and(|l| l.contains("one shared by every thread")),
            "{all}"
        );
        let mb: u64 = all
            .split("`--memory ")
            .nth(1)
            .and_then(|rest| rest.split("M`").next())
            .and_then(|n| n.parse().ok())
            .unwrap_or_else(|| panic!("no budget named: {all}"));
        mb
    };
    let (one, sixteen) = (named(1), named(16));
    // Fifteen threads more at half a megabyte, rounded up: 8 MB, where an
    // arena a thread counts 60.
    assert!(
        sixteen > one && sixteen - one <= 8,
        "{one} MB at one thread, {sixteen} at sixteen"
    );
    let budget = format!("{sixteen}M");
    let args = ["-k", "id", "--memory", budget.as_str()];
    for kb in [None, Some(sixteen << 10)] {
        let (code, said, all) = run_with(kb, &a, &b, 16, &args);
        assert!(code == 0 || code == 1, "{kb:?}: {all}");
        assert!(
            said.is_some_and(|l| l.contains("one shared by every thread")),
            "{all}"
        );
    }
}
