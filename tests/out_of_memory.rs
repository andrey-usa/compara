//! A budget that is not enough is an error, not a signal.
//!
//! The three other ports in this repository answer a memory ceiling the way they
//! answer a missing column — a line on stderr and exit 2 — and this one used to
//! answer it with `abort`, because Rust's default allocator calls
//! `handle_alloc_error` and there is no way to return from that. On the 50M-row
//! Parquet rung of the benchmark ladder that was the difference between a
//! refusal and no answer at all: C, C++ and Zig each printed what they could not
//! fit and the harness moved on, and this port died on signal 6.
//!
//! Two failures beside the abort, both worse in their way and both found by
//! walking the cap down one rung at a time:
//!
//!   * `Scope::spawn` panics when the OS will not give it a thread, which under a
//!     memory cap is exactly when it happens, because a thread's stack is a
//!     private mapping and that is what `RLIMIT_DATA` bounds. Exit 101.
//!   * printing that panic with `RUST_BACKTRACE=1` set took the backtrace lock,
//!     allocated to symbolise, failed, and reached for the same lock from the
//!     allocation error hook. The process hung, which no timeout of its own ends.
//!     It came back once, through the hook's own `RUST_BACKTRACE` branch, and
//!     showed up only on runners that export the variable -- so every run here
//!     now sets it, and the hook is expected to ignore it (see `quiet_panics`).
//!
//! So this test asserts three things about the same run: an exit code of 2, a
//! message that says what ran out, and that it finishes at all.
//!
//! Linux only, deliberately. `RLIMIT_DATA` has covered private anonymous
//! mappings since Linux 4.7, and not file-backed ones — which is what makes it
//! the right cap for a tool that maps its input: it bounds what grows with the
//! row count and leaves the mapping alone. No other platform promises that, so
//! there is nothing to assert there.

#![cfg(target_os = "linux")]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// Enough rows that the index cannot fit in a few megabytes, small enough that
/// writing it costs nothing: 120,000 rows is about 3.7 MB on disk and wants
/// somewhere over 8 MB to compare.
const ROWS: usize = 120_000;

struct Fixture {
    dir: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        // A counter and not a clock: `Instant::now().elapsed()` is zero, which
        // gave both tests in this file the same directory, and whichever
        // finished first deleted the other's files out from under it.
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!(
            "compara-oom-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).expect("temp dir");
        const HEADER: &str = "account_id,txn_id,amount,updated_at\n";
        let mut a = String::from(HEADER);
        let mut b = String::from(HEADER);
        for i in 0..ROWS {
            // A key that repeats every ten thousand rows, so there are duplicate
            // keys to count as well as distinct ones to index.
            let key = format!("a{},t{}", i % 9_999, i);
            a.push_str(&format!("{key},{}.{},2026-01-01\n", i % 977, i % 97));
            // One row in a hundred differs, so the comparison has changed cells
            // to hold and a report with something in it to write. An identical
            // pair would skip the part of the run that allocates most.
            if i % 100 == 0 {
                b.push_str(&format!("{key},{}.{},2026-02-02\n", i % 977, (i + 1) % 97));
            } else {
                b.push_str(&format!("{key},{}.{},2026-01-01\n", i % 977, i % 97));
            }
        }
        fs::write(dir.join("a.csv"), &a).expect("write a");
        fs::write(dir.join("b.csv"), &b).expect("write b");
        Fixture { dir }
    }

    fn a(&self) -> PathBuf {
        self.dir.join("a.csv")
    }

    fn b(&self) -> PathBuf {
        self.dir.join("b.csv")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// What one run under `cap_mb` megabytes of `RLIMIT_DATA` did.
struct Run {
    code: Option<i32>,
    stderr: String,
    hung: bool,
}

/// `ulimit -d` rather than `setrlimit`: this crate has no libc dependency and is
/// not about to take one for a test. The limit applies to the `exec`ed child, so
/// what it bounds is the binary under test and nothing else.
fn run_capped(cap_mb: usize, a: &Path, b: &Path, report: &Path) -> Run {
    run_script(cap_mb * 1024, a, b, &format!("-o {}", report.display()))
}

/// The same, at `cap_kb` kilobytes and with whatever output flag is given.
fn run_script(cap_kb: usize, a: &Path, b: &Path, out_flag: &str) -> Run {
    run_script_with(cap_kb, &[], a, b, out_flag)
}

/// [`run_script`] with `env` set in the child as well.
fn run_script_with(cap_kb: usize, env: &[(&str, &str)], a: &Path, b: &Path, out_flag: &str) -> Run {
    let args = format!(
        "{} {} -k account_id,txn_id {}",
        a.display(),
        b.display(),
        out_flag
    );
    run_compare(cap_kb, env, &args)
}

/// `compare` with `args` under a heap limit of `cap_kb` kilobytes.
fn run_compare(cap_kb: usize, env: &[(&str, &str)], args: &str) -> Run {
    let script = format!(
        "ulimit -d {}; exec {} compare {}",
        cap_kb,
        env!("CARGO_BIN_EXE_compara"),
        args,
    );
    let mut child = Command::new("bash")
        .arg("-c")
        .arg(&script)
        // The environment that deadlocked: set on every run rather than
        // inherited, so the test does not pass or fail with the shell it ran in.
        .env("RUST_BACKTRACE", "1")
        .env_remove("COMPARA_BACKTRACE")
        .envs(env.iter().copied())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("bash");
    // Read as it is written, not after the exit: a child whose error passes
    // what a pipe holds (64 KB) waits for room there, and read only after
    // its exit, it waited out the deadline below and read as hung.
    let mut pipe = child.stderr.take().expect("stderr");
    let reader = std::thread::spawn(move || {
        use std::io::Read;
        let mut raw = Vec::new();
        let _ = pipe.read_to_end(&mut raw);
        String::from_utf8_lossy(&raw).into_owned()
    });

    // A deadline rather than `wait`, because the failure this test exists to
    // catch included a deadlock: `wait` on a hung child is a hung test suite,
    // and a hung suite reads as an infrastructure problem rather than as this
    // bug.
    let deadline = Instant::now() + Duration::from_secs(60);
    // Most runs here end within a few milliseconds, refused or answered, so
    // the first looks come soon and the pause grows from there: a fixed 50 ms
    // made each run cost at least that, which a band of a hundred runs pays
    // a hundred times.
    let mut pause = Duration::from_millis(1);
    loop {
        match child.try_wait().expect("wait") {
            Some(status) => {
                return Run {
                    code: status.code(),
                    stderr: reader.join().unwrap_or_default(),
                    hung: false,
                };
            }
            None if Instant::now() > deadline => {
                let _ = child.kill();
                let _ = child.wait();
                let _ = reader.join();
                return Run {
                    code: None,
                    stderr: String::new(),
                    hung: true,
                };
            }
            None => {
                std::thread::sleep(pause);
                pause = (pause * 2).min(Duration::from_millis(50));
            }
        }
    }
}

#[test]
fn a_budget_that_is_not_enough_is_an_error_not_a_signal() {
    let fx = Fixture::new();
    let report = fx.dir.join("out.html");

    // Every rung from "nearly enough" down to "cannot even start" has to answer
    // the same way. One cap would not do: the old code refused at some sizes and
    // aborted at others, depending on which allocation happened to be the one
    // that crossed the line.
    for cap_mb in [8, 6, 4, 2] {
        let run = run_capped(cap_mb, &fx.a(), &fx.b(), &report);
        assert!(!run.hung, "{cap_mb} MB: the run did not finish");
        assert_eq!(
            run.code,
            Some(2),
            "{cap_mb} MB: expected exit 2, got {:?}; stderr: {}",
            run.code,
            run.stderr.trim()
        );
        assert!(
            run.stderr.contains("out of memory"),
            "{cap_mb} MB: nothing in stderr says what ran out: {}",
            run.stderr.trim()
        );
        // The refusal names the structure that did not fit, which is the answer
        // to *how much would have been enough*.
        assert!(
            run.stderr.contains("needs"),
            "{cap_mb} MB: the refusal does not say how big it was: {}",
            run.stderr.trim()
        );
    }
}

#[test]
fn the_same_files_compare_when_the_budget_is_enough() {
    // Without this the test above proves only that the invocation is broken.
    let fx = Fixture::new();
    let report = fx.dir.join("out.html");
    let run = run_capped(512, &fx.a(), &fx.b(), &report);
    assert!(!run.hung, "the unconstrained run did not finish");
    assert!(
        matches!(run.code, Some(0) | Some(1)),
        "expected an answer, got {:?}; stderr: {}",
        run.code,
        run.stderr.trim()
    );
    assert!(report.exists(), "no report was written");
}

/// Every budget from too small to enough, not five of them.
///
/// The five sampled caps above are five points on a line, and the failure this
/// file exists to catch does not live at points -- it lives in a *band*, and a
/// band moves when the port's requirement changes. It moved under this test
/// without it noticing: a change that stopped the index holding the sweep
/// chunks and the table at the same time lowered what the port needs, carried
/// the band down with it past caps this test samples, and *widened* it from
/// three rungs to six. The suite stayed green.
///
/// So this scans, and it is a ratchet rather than a guarantee. Everything the
/// port allocates itself is checked -- the index, the sections, the rows, every
/// `String` in them, and the buffers the JSON, the gzip stream and the base64
/// are written into. What is left is inside `serde_json` and the compressor
/// themselves, and at the one cap where the process is a single allocation from
/// its ceiling it is a coin flip which allocation is the one that fails: the
/// port's own, which refuses, or theirs, which cannot. Repeating the scan gives
/// one or two rungs and never the same one twice in a row.
///
/// So the number below is the count of rungs that have *ever* aborted across
/// repeats, not a per-run count, and this test's job is to notice the day there
/// are three.
#[test]
fn the_band_where_it_aborts_does_not_grow() {
    // What the port allocates itself is checked, so an abort in this range is
    // inside `serde_json` or the compressor at the cap where the process is one
    // allocation from its ceiling. One pass measures one or two; three is this
    // number so that the coin flip cannot fail a run on its own, which is the
    // failure mode a scanning test has that a sampling one does not.
    //
    // It is still a ratchet with room to catch something real: dropping the
    // index's peak, which turns graceful index refusals into report-path ones
    // over a 4 MB stretch of caps, measures six. Raising this number is a
    // decision, not a fix -- find what widened it first.
    const ALLOWED: usize = 3;

    let fx = Fixture::new();
    let mut aborted = Vec::new();
    let mut answered = 0usize;
    let mut refused = 0usize;
    let report = fx.dir.join("scan.html");
    let out_flag = format!("-o {}", report.display());

    // 512 KB steps: wide enough that the whole scan is seconds, fine enough
    // that a band has nowhere to hide -- the narrowest measured here was 1 MB.
    let mut cap_kb = 4 * 1024;
    while cap_kb <= 24 * 1024 {
        let run = run_script(cap_kb, &fx.a(), &fx.b(), &out_flag);
        assert!(!run.hung, "{cap_kb} KB: the run did not finish");
        match run.code {
            // Killed by a signal: an allocation failed and took the process.
            None => aborted.push((cap_kb, run.stderr.trim().to_string())),
            Some(2) => {
                assert!(
                    run.stderr.contains("needs"),
                    "{cap_kb} KB: the refusal does not say how big it was: {}",
                    run.stderr.trim()
                );
                refused += 1;
            }
            Some(0) | Some(1) => answered += 1,
            other => panic!(
                "{cap_kb} KB: unexpected exit {other:?}; stderr: {}",
                run.stderr.trim()
            ),
        }
        cap_kb += 512;
    }

    assert!(
        aborted.len() <= ALLOWED,
        "{} of the scanned budgets aborted instead of refusing, against {ALLOWED} allowed:\n{}",
        aborted.len(),
        aborted
            .iter()
            .map(|(kb, err)| format!("  {} KB: {err}", kb))
            .collect::<Vec<_>>()
            .join("\n")
    );

    // A scan that only ever refused, or only ever answered, is not crossing the
    // boundary and would pass on a port that had lost the ability to do either.
    assert!(refused > 0, "no cap in the range was too small to serve");
    assert!(answered > 0, "no cap in the range was enough to answer");
}

/// A CSV pair whose index does not fit the heap it may have -- a container's
/// limit, here `ulimit -d` -- is compared by the engine that spills to disk,
/// with the answer the unlimited run gives, under `--engine auto`. Named, the
/// in-memory engine refuses as before.
#[test]
fn a_csv_pair_too_big_for_the_heap_is_compared_by_spilling() {
    let dir = std::env::temp_dir().join(format!("compara-spill-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "2m", "--out-dir"])
        .arg(&dir)
        .args(["--prefix", "t"])
        .output()
        .unwrap();
    assert!(made.status.success(), "{made:?}");
    let (a, b) = (dir.join("t_a.csv"), dir.join("t_b.csv"));
    let run = |limit: Option<u64>, engine: &str| {
        let script = format!(
            "{} exec {} compare {} {} -k account_id,txn_id -i updated_at --engine {engine}",
            limit
                .map(|kb| format!("ulimit -d {kb};"))
                .unwrap_or_default(),
            env!("CARGO_BIN_EXE_compara"),
            a.display(),
            b.display(),
        );
        Command::new("bash")
            .arg("-c")
            .arg(&script)
            .output()
            .unwrap()
    };
    let counts = |o: &std::process::Output| {
        let out = String::from_utf8_lossy(&o.stdout).into_owned();
        // The counts, without the engine and its time at the end.
        out.rsplit_once(" | ")
            .map(|(c, _)| c.to_string())
            .unwrap_or(out)
    };
    // About 7 MB below the two indexes' counted need (96.9 MB with four-byte
    // offsets: 17 bytes a row and a 16 MB table a side), and far enough above
    // the sweeps' own lists that the first index's build does not run out
    // before the second sweep's count is checked: probed at 80 to 95 MB, three
    // runs each, that check refused every run; at 100 MB the pair passes it.
    const TIGHT_KB: u64 = 90 * 1024;
    let free = run(None, "auto");
    let tight = run(Some(TIGHT_KB), "auto");
    let err = String::from_utf8_lossy(&tight.stderr);
    assert_eq!(free.status.code(), tight.status.code(), "{err}");
    assert_eq!(counts(&free), counts(&tight), "{err}");
    assert!(err.contains("sortmerge"), "{err}");
    assert!(String::from_utf8_lossy(&tight.stdout).contains("sortmerge"));
    // Refused once both sweeps have counted their rows, before the second index
    // is built: the two indexes alone need about 97 MB here, from the counts.
    assert!(
        err.contains("indexing 2,000,"),
        "refused late, not after the sweep: {err}"
    );
    // A limit the indexes fit is not refused by that check: it is a lower
    // bound, and the run fails over (if at all) only where turbo really runs out.
    let roomy = run(Some(125 * 1024), "auto");
    assert!(
        !String::from_utf8_lossy(&roomy.stderr).contains("indexing"),
        "{roomy:?}"
    );
    assert_eq!(counts(&free), counts(&roomy));
    let named = run(Some(TIGHT_KB), "turbo");
    assert_eq!(named.status.code(), Some(2), "{:?}", named);
    assert!(String::from_utf8_lossy(&named.stderr).contains("out of memory"));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A named sortmerge in a heap too small for its own buffers and threads is
/// refused before it starts, not aborted mid-run (16 MB aborted on a runner
/// with more threads).
#[test]
fn a_named_sortmerge_without_room_is_refused_up_front() {
    let f = Fixture::new();
    let run = run_script(8 * 1024, &f.a(), &f.b(), "--engine sortmerge");
    assert!(!run.hung, "hung");
    assert_eq!(run.code, Some(2), "stderr: {}", run.stderr);
    assert!(
        run.stderr.contains("the sortmerge engine needs about"),
        "{}",
        run.stderr
    );
}

/// A thread wants a stack, and under a memory limit (or a container's process
/// limit) the OS may refuse one. Each engine, and the fused join, then does the
/// work on the thread it already has: the same answer, not a panic and exit 101.
/// A stack larger than the data limit makes every spawn fail, the same way on
/// every machine; the batches are small so sortmerge spills and merges.
#[test]
fn every_engine_answers_when_no_thread_can_be_had() {
    let f = Fixture::new();
    let run = |engine: &str, fused: bool, refused: bool| {
        let mut cmd = Command::new("bash");
        cmd.arg("-c").arg(format!(
            "ulimit -d {}; exec {} compare {} {} -k account_id,txn_id --threads 4 --engine {engine}",
            4 << 20,
            env!("CARGO_BIN_EXE_compara"),
            f.a().display(),
            f.b().display(),
        ));
        cmd.env("COMPARA_SORTMERGE_BATCH_BYTES", "200000")
            .env_remove("COMPARA_FUSED_JOIN")
            .env_remove("RUST_MIN_STACK");
        if fused {
            cmd.env("COMPARA_FUSED_JOIN", "1");
        }
        if refused {
            cmd.env("RUST_MIN_STACK", (8u64 << 30).to_string());
        }
        cmd.output().expect("bash")
    };
    // The counts, without the engine and its time at the end.
    let counts = |o: &std::process::Output| {
        let out = String::from_utf8_lossy(&o.stdout).into_owned();
        out.rsplit_once(" | ")
            .map(|(c, _)| c.to_string())
            .unwrap_or(out)
    };
    for (engine, fused) in [
        ("auto", false),
        ("turbo", false),
        ("turbo", true),
        ("sortmerge", false),
        ("native", false),
    ] {
        let free = run(engine, fused, false);
        let refused = run(engine, fused, true);
        let err = String::from_utf8_lossy(&refused.stderr);
        assert_eq!(free.status.code(), Some(1), "{engine} {fused}: {free:?}");
        assert_eq!(refused.status.code(), Some(1), "{engine} {fused}: {err}");
        assert_eq!(counts(&free), counts(&refused), "{engine} {fused}: {err}");
    }
}

/// A Parquet pair whose decoded columns do not fit the heap is refused, not
/// aborted on. The reader sized each column's field per row, grew each
/// column's bytes and joined the columns into one arena without the checked
/// path, and the columnar path's interned dictionaries and report lists grew
/// the same way, so between "cannot start" and "enough" most rungs ended on
/// signal 6: 200,000 rows a side, every 2 MB from 20 to 80 MB, 23 of 31 in
/// memory (`--engine turbo`) and 10 of 31 by the columnar path (`auto`).
///
/// An abort on an allocation of a few bytes, made by another thread at the
/// moment the reader took the last of the heap, is not counted here, and nor
/// is the alternate signal stack the runtime maps for every thread: both are
/// the ceiling's own coin flips, not allocations this reader makes. Anything
/// larger than the reserve covers is.
#[test]
fn a_parquet_pair_too_big_for_the_heap_is_refused_not_aborted() {
    let dir = std::env::temp_dir().join(format!("compara-oom-pq-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args([
            "--rows",
            "200k",
            "--format",
            "parquet",
            "--prefix",
            "p",
            "--out-dir",
        ])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let (a, b) = (dir.join("p_a.parquet"), dir.join("p_b.parquet"));

    // The size in "memory allocation of N bytes failed", the line the
    // allocator prints before it aborts.
    let failed = |stderr: &str| -> Option<usize> {
        let at = stderr.find("memory allocation of ")? + "memory allocation of ".len();
        stderr[at..].split(' ').next()?.parse().ok()
    };
    let (mut aborted, mut refused, mut answered) = (Vec::new(), 0, 0);
    for engine in ["turbo", "auto"] {
        for cap_mb in (20..=80).step_by(2) {
            let run = run_script(cap_mb * 1024, &a, &b, &format!("--engine {engine}"));
            assert!(!run.hung, "{engine} {cap_mb} MB: the run did not finish");
            match run.code {
                Some(0) | Some(1) => answered += 1,
                Some(2) => {
                    assert!(
                        run.stderr.contains("out of memory") && run.stderr.contains("needs"),
                        "{engine} {cap_mb} MB: a refusal that does not say what ran out: {}",
                        run.stderr.trim()
                    );
                    refused += 1;
                }
                None => {
                    if failed(&run.stderr).is_some_and(|n| n > 64 * 1024) {
                        aborted.push(format!("{engine} {cap_mb} MB: {}", run.stderr.trim()));
                    }
                }
                other => panic!(
                    "{engine} {cap_mb} MB: unexpected exit {other:?}; stderr: {}",
                    run.stderr.trim()
                ),
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        aborted.is_empty(),
        "{} runs aborted on an allocation the reader made:\n{}",
        aborted.len(),
        aborted.join("\n")
    );
    assert!(refused > 0, "no cap in the range was too small to serve");
    assert!(answered > 0, "no cap in the range was enough to answer");
}

/// A named sortmerge a few megabytes above the heap it is started with
/// (`ulimit -d`, or a container's) answers as the unlimited run does. The
/// merge's read-ahead grew each block of rows with the allocator's abort on
/// failure, and its sort grew each batch the same way, so on 200,000 rows a
/// side most limits from 24 to 30 MB ended on signal 6 ("memory allocation of
/// 884736 bytes failed"), at 4 threads and at 16. Now a block or a batch that
/// cannot grow is handed on as it is, and an empty one waits for one to come
/// back.
#[test]
fn a_named_sortmerge_near_its_floor_answers_rather_than_aborting() {
    let dir = std::env::temp_dir().join(format!("compara-oom-sm-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "200k", "--prefix", "s", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let (a, b) = (dir.join("s_a.csv"), dir.join("s_b.csv"));
    // Exit code (128 + the signal for one that killed it, as a shell says),
    // the counts (without the engine and its time) and stderr.
    let run = |limit_kb: Option<usize>, threads: usize| -> (Option<i32>, String, String) {
        let mut child = Command::new("bash")
            .arg("-c")
            .arg(format!(
                "{} exec {} compare {} {} -k account_id,txn_id -i updated_at,note \
                 --engine sortmerge --threads {threads}",
                limit_kb
                    .map(|kb| format!("ulimit -d {kb};"))
                    .unwrap_or_default(),
                env!("CARGO_BIN_EXE_compara"),
                a.display(),
                b.display(),
            ))
            .env("RUST_BACKTRACE", "1")
            .env_remove("COMPARA_BACKTRACE")
            .env_remove("COMPARA_MEMORY")
            .env_remove("COMPARA_SORTMERGE_BATCH_BYTES")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("bash");
        // A wait for room that never ends is a failure too, not a hung suite.
        let deadline = Instant::now() + Duration::from_secs(120);
        while child.try_wait().expect("wait").is_none() {
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("{limit_kb:?} KB, {threads} threads: the run did not finish");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let out = child.wait_with_output().expect("output");
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let counts = stdout
            .rsplit_once(" | ")
            .map(|(c, _)| c.to_string())
            .unwrap_or(stdout);
        use std::os::unix::process::ExitStatusExt;
        (
            out.status
                .code()
                .or_else(|| out.status.signal().map(|s| 128 + s)),
            counts,
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let (code, free, err) = run(None, 4);
    assert_eq!(code, Some(1), "{err}");
    let (mut failed, mut answered) = (Vec::new(), 0);
    // From the least the engine is started with up, past the band that aborted.
    for threads in [4, 16] {
        for mb in 10..=31 {
            let kb = mb * 1024 + 512;
            let (code, counts, err) = run(Some(kb), threads);
            match code {
                Some(1) if counts == free => answered += 1,
                // A refusal is allowed, if it says what ran out and the limit.
                Some(2) if err.contains("out of memory") && err.contains("ulimit -d") => {}
                _ => failed.push(format!(
                    "{kb} KB, {threads} threads: exit {code:?}, {counts:?}: {}",
                    err.lines().next().unwrap_or("")
                )),
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of 44 runs neither answered as the unlimited run ({free:?}) nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
    assert!(answered > 0, "no limit in the band was enough to answer");
}

/// A named sortmerge whose file spills more runs than its heap holds read
/// buffers for answers as the unlimited run does. The merge read every run
/// through a 64 KB buffer of its own, and a file spills about sixteen runs per
/// heap it is larger than, so the buffers grew with the file and not with the
/// limit: the 2M-row pair (368 MB a side) at 24 to 33 MB ended on signal 6
/// ("memory allocation of 65536 bytes failed") opening its runs. Small batches
/// give the 200,000-row pair as many runs as that pair has under such a
/// limit; now the runs are read through buffers sized to fit, and merged a
/// group at a time first when even a page each does not.
#[test]
fn a_sortmerge_with_more_runs_than_buffers_answers_rather_than_aborting() {
    let dir = std::env::temp_dir().join(format!("compara-oom-fanin-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "200k", "--prefix", "f", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let (a, b) = (dir.join("f_a.csv"), dir.join("f_b.csv"));
    // Exit code (128 + the signal for one that killed it), the counts
    // (without the engine and its time) and stderr.
    let run = |limit_kb: Option<usize>, batch: Option<&str>| {
        let mut cmd = Command::new("bash");
        cmd.arg("-c").arg(format!(
            "{} exec {} compare {} {} -k account_id,txn_id -i updated_at,note \
             --engine sortmerge --threads 4",
            limit_kb
                .map(|kb| format!("ulimit -d {kb};"))
                .unwrap_or_default(),
            env!("CARGO_BIN_EXE_compara"),
            a.display(),
            b.display(),
        ));
        cmd.env("RUST_BACKTRACE", "1")
            .env_remove("COMPARA_BACKTRACE")
            .env_remove("COMPARA_MEMORY")
            .env_remove("COMPARA_SORTMERGE_BATCH_BYTES");
        if let Some(batch) = batch {
            cmd.env("COMPARA_SORTMERGE_BATCH_BYTES", batch);
        }
        let out = cmd.output().expect("bash");
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let counts = stdout
            .rsplit_once(" | ")
            .map(|(c, _)| c.to_string())
            .unwrap_or(stdout);
        use std::os::unix::process::ExitStatusExt;
        (
            out.status
                .code()
                .or_else(|| out.status.signal().map(|s| 128 + s)),
            counts,
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let (code, free, err) = run(None, None);
    assert_eq!(code, Some(1), "{err}");
    let (mut failed, mut answered) = (Vec::new(), 0);
    for mb in [32, 36, 40] {
        let kb = mb * 1024;
        let (code, counts, err) = run(Some(kb), Some("131072"));
        match code {
            Some(1) if counts == free => answered += 1,
            // A refusal is allowed, if it says what ran out and the limit.
            Some(2) if err.contains("out of memory") && err.contains("ulimit -d") => {}
            _ => failed.push(format!(
                "{kb} KB: exit {code:?}, {counts:?}: {}",
                err.lines().next().unwrap_or("")
            )),
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of 3 runs neither answered as the unlimited run ({free:?}) nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
    assert!(answered > 0, "no limit was enough to answer");
}

/// A batch filled to the heap limit is sorted with a refusal, not an abort.
/// The sort took a scratch copy of the batch's order and the run's write
/// buffer from the allocator with no way to refuse them, and near the limit
/// one of them was the allocation the process aborted on ("memory allocation
/// of 79040 bytes failed", the 2M-row pair below 14 MB of heap). A batch that
/// may grow as far as the heap lets it reaches that at any limit: every run
/// here ended on signal 6.
#[test]
fn a_batch_sorted_at_the_heap_limit_refuses_rather_than_aborting() {
    let dir = std::env::temp_dir().join(format!("compara-oom-sort-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "200k", "--prefix", "s", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let (a, b) = (dir.join("s_a.csv"), dir.join("s_b.csv"));
    let run = |limit_kb: Option<usize>| {
        let mut cmd = Command::new("bash");
        cmd.arg("-c").arg(format!(
            "{} exec {} compare {} {} -k account_id,txn_id -i updated_at,note \
             --engine sortmerge --threads 4",
            limit_kb
                .map(|kb| format!("ulimit -d {kb};"))
                .unwrap_or_default(),
            env!("CARGO_BIN_EXE_compara"),
            a.display(),
            b.display(),
        ));
        cmd.env("RUST_BACKTRACE", "1")
            .env_remove("COMPARA_BACKTRACE")
            .env_remove("COMPARA_MEMORY")
            // A batch larger than any of these heaps: it grows until the
            // allocator says no, and is sorted there.
            .env("COMPARA_SORTMERGE_BATCH_BYTES", "1073741824");
        let out = cmd.output().expect("bash");
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let counts = stdout
            .rsplit_once(" | ")
            .map(|(c, _)| c.to_string())
            .unwrap_or(stdout);
        use std::os::unix::process::ExitStatusExt;
        (
            out.status
                .code()
                .or_else(|| out.status.signal().map(|s| 128 + s)),
            counts,
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let (code, free, err) = run(None);
    assert_eq!(code, Some(1), "{err}");
    let mut failed = Vec::new();
    for mb in [32, 40, 48] {
        let kb = mb * 1024;
        let (code, counts, err) = run(Some(kb));
        match code {
            Some(1) if counts == free => {}
            Some(2) if err.contains("out of memory") && err.contains("ulimit -d") => {}
            _ => failed.push(format!(
                "{kb} KB: exit {code:?}, {counts:?}: {}",
                err.lines().next().unwrap_or("")
            )),
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of 3 runs neither answered as the unlimited run ({free:?}) nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A refusal at the heap limit says what ran out and the limit, rather than
/// aborting while it writes that. The 20,000-row pair with a JSON summary and
/// an export runs out on a report row's or a changed cell's few dozen bytes,
/// with the reserve already spent on the small allocations before it, and the
/// refusal's own message was then the allocation that failed: from 8 to
/// 10.75 MB most runs ended on signal 6 ("memory allocation of 8 bytes
/// failed", 24 of 36).
#[test]
fn a_refusal_at_the_heap_limit_is_written_not_aborted() {
    let dir = std::env::temp_dir().join(format!("compara-oom-msg-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "20k", "--prefix", "t", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let (a, b) = (dir.join("t_a.csv"), dir.join("t_b.csv"));
    let run = |limit_kb: Option<usize>, n: usize| -> (Option<i32>, String, String) {
        let out_dir = dir.join(format!("out-{n}"));
        let _ = fs::remove_dir_all(&out_dir);
        let mut child = Command::new("bash")
            .arg("-c")
            .arg(format!(
                "{} exec {} compare {} {} -k account_id,txn_id -i updated_at \
                 --json {} --export-dir {}",
                limit_kb
                    .map(|kb| format!("ulimit -d {kb};"))
                    .unwrap_or_default(),
                env!("CARGO_BIN_EXE_compara"),
                a.display(),
                b.display(),
                dir.join(format!("s-{n}.json")).display(),
                out_dir.display(),
            ))
            .env("RUST_BACKTRACE", "1")
            .env_remove("COMPARA_BACKTRACE")
            .env_remove("COMPARA_MEMORY")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("bash");
        let deadline = Instant::now() + Duration::from_secs(60);
        while child.try_wait().expect("wait").is_none() {
            if Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("{limit_kb:?} KB: the run did not finish");
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        let out = child.wait_with_output().expect("output");
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let counts = stdout
            .rsplit_once(" | ")
            .map(|(c, _)| c.to_string())
            .unwrap_or(stdout);
        use std::os::unix::process::ExitStatusExt;
        (
            out.status
                .code()
                .or_else(|| out.status.signal().map(|s| 128 + s)),
            counts,
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let (code, free, err) = run(None, 0);
    assert_eq!(code, Some(1), "{err}");
    let mut failed = Vec::new();
    for (n, kb) in (8 * 1024..=11 * 1024 - 256).step_by(256).enumerate() {
        let (code, counts, err) = run(Some(kb), n + 1);
        match code {
            Some(1) if counts == free => {}
            Some(2) if err.contains("out of memory") && err.contains("ulimit -d") => {}
            _ => failed.push(format!(
                "{kb} KB: exit {code:?}, {counts:?}: {}",
                err.lines().next().unwrap_or("")
            )),
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of 12 runs neither answered as the unlimited run ({free:?}) nor refused naming the limit:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// `auto` under a heap limit answers wherever a named sortmerge does, at more
/// than one thread. `turbo` refuses a pair whose indexes do not fit and hands
/// it to sortmerge in the same process, and at 16 threads it had started a
/// dozen lanes first: their stacks, kept mapped by the C library for the next
/// thread, held 24 of 28 MB when sortmerge started, and the 2M-row pair was
/// refused at every limit from 24 to 32 MB ("a sorted run's buffer for the
/// merge needs 4 KB") where the named engine answered.
#[test]
fn auto_under_a_heap_limit_answers_where_a_named_sortmerge_does() {
    let dir = std::env::temp_dir().join(format!("compara-oom-auto-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "2m", "--prefix", "t", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let (a, b) = (dir.join("t_a.csv"), dir.join("t_b.csv"));
    // Exit code (128 + the signal for one that killed it), the counts
    // (without the engine and its time) and stderr.
    let run = |limit_kb: Option<usize>, engine: &str, threads: usize| {
        let out = Command::new("bash")
            .arg("-c")
            .arg(format!(
                "{} exec {} compare {} {} -k account_id,txn_id -i updated_at,note \
                 --engine {engine} --threads {threads}",
                limit_kb
                    .map(|kb| format!("ulimit -d {kb};"))
                    .unwrap_or_default(),
                env!("CARGO_BIN_EXE_compara"),
                a.display(),
                b.display(),
            ))
            .env("RUST_BACKTRACE", "1")
            .env_remove("COMPARA_BACKTRACE")
            .env_remove("COMPARA_MEMORY")
            .env_remove("COMPARA_SORTMERGE_BATCH_BYTES")
            .output()
            .expect("bash");
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let counts = stdout
            .rsplit_once(" | ")
            .map(|(c, _)| c.to_string())
            .unwrap_or(stdout);
        use std::os::unix::process::ExitStatusExt;
        (
            out.status
                .code()
                .or_else(|| out.status.signal().map(|s| 128 + s)),
            counts,
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let (code, free, err) = run(None, "sortmerge", 4);
    assert_eq!(code, Some(1), "{err}");
    let (mut failed, mut compared, mut fell_back) = (Vec::new(), 0, 0);
    for threads in [4, 16] {
        for mb in [10, 14, 20, 24, 28, 32] {
            let kb = mb * 1024;
            let (named, named_counts, _) = run(Some(kb), "sortmerge", threads);
            if named != Some(1) || named_counts != free {
                continue;
            }
            compared += 1;
            let (code, counts, err) = run(Some(kb), "auto", threads);
            fell_back += usize::from(err.contains("comparing with the sortmerge engine"));
            if code != Some(1) || counts != free {
                failed.push(format!(
                    "{kb} KB, {threads} threads: exit {code:?}, {counts:?}: {}",
                    err.lines().last().unwrap_or("")
                ));
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of {compared} runs where a named sortmerge answered did not answer under auto \
         ({free:?}):\n{}",
        failed.len(),
        failed.join("\n")
    );
    assert!(compared > 0, "a named sortmerge answered at no limit tried");
    assert!(
        fell_back > 0,
        "auto never fell back to sortmerge: {compared} runs"
    );
}

/// A file whose every key repeats is compared at the heap limit, rather than
/// aborted on its list of duplicate keys. The sortmerge engine kept the
/// `--max-rows` most repeated keys whether or not a report would show them,
/// copied every key, sorted the whole list with a scratch copy at each key
/// past the cap, and built the report's section from it at the end, none of
/// it asked for with a refusal: with 60,000 keys twice each, every run from
/// 20 to 26 MB ended on signal 6 ("memory allocation of 972778 bytes
/// failed", then of 128 bytes), above the 20 MB the engine started from then.
#[test]
fn a_file_whose_keys_all_repeat_is_compared_at_the_heap_limit() {
    let dir = std::env::temp_dir().join(format!("compara-oom-dups-{}", std::process::id()));
    let (a_path, b_path) = keys_all_repeat(&dir);
    let run = |limit_kb: Option<usize>, threads: usize| {
        sortmerge_under(limit_kb, threads, &a_path, &b_path, "")
    };
    let (code, free, err) = run(None, 4);
    assert_eq!(code, Some(1), "{err}");
    assert!(free.contains("duplicate keys A 60,000, B 0"), "{free}");
    let mut failed = Vec::new();
    for threads in [4, 16] {
        for mb in [20, 22, 24, 26] {
            let kb = mb * 1024;
            let (code, counts, err) = run(Some(kb), threads);
            match code {
                Some(1) if counts == free => {}
                Some(2) if err.contains("out of memory") && err.contains("ulimit -d") => {}
                _ => failed.push(format!(
                    "{kb} KB, {threads} threads: exit {code:?}, {counts:?}: {}",
                    err.lines().next().unwrap_or("")
                )),
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of 8 runs neither answered as the unlimited run ({free:?}) nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// Writes, in `dir`, a pair whose A side has 60,000 keys twice each and
/// whose B side has 120,000 keys once: A's paths, then B's.
fn keys_all_repeat(dir: &Path) -> (PathBuf, PathBuf) {
    fs::create_dir_all(dir).expect("temp dir");
    const HEADER: &str = "account_id,txn_id,amount,updated_at\n";
    let (mut a, mut b) = (String::from(HEADER), String::from(HEADER));
    for i in 0..120_000 {
        let k = i % 60_000;
        a.push_str(&format!("a{k},t{k},{}.{},2026-01-01\n", i % 977, i % 97));
        b.push_str(&format!("a{i},t{i},{}.{},2026-01-01\n", i % 977, i % 97));
    }
    let (a_path, b_path) = (dir.join("a.csv"), dir.join("b.csv"));
    fs::write(&a_path, a).expect("write a");
    fs::write(&b_path, b).expect("write b");
    (a_path, b_path)
}

/// A named sortmerge of `a` against `b` on `threads` threads, under
/// `ulimit -d limit_kb` if given, with `more` arguments: the exit code (128
/// plus the signal for one that ended on a signal), stdout without its
/// engine and time, and stderr.
fn sortmerge_under(
    limit_kb: Option<usize>,
    threads: usize,
    a: &Path,
    b: &Path,
    more: &str,
) -> (Option<i32>, String, String) {
    let out = Command::new("bash")
        .arg("-c")
        .arg(format!(
            "{} exec {} compare {} {} -k account_id,txn_id --engine sortmerge \
             --threads {threads} {more}",
            limit_kb
                .map(|kb| format!("ulimit -d {kb};"))
                .unwrap_or_default(),
            env!("CARGO_BIN_EXE_compara"),
            a.display(),
            b.display(),
        ))
        .env("RUST_BACKTRACE", "1")
        .env_remove("COMPARA_BACKTRACE")
        .env_remove("COMPARA_MEMORY")
        .env_remove("COMPARA_SORTMERGE_BATCH_BYTES")
        .output()
        .expect("bash");
    let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
    let counts = stdout
        .rsplit_once(" | ")
        .map(|(c, _)| c.to_string())
        .unwrap_or(stdout);
    use std::os::unix::process::ExitStatusExt;
    (
        out.status
            .code()
            .or_else(|| out.status.signal().map(|s| 128 + s)),
        counts,
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// The same pair with a report: its row lists are 50,001 rows a section at
/// the default `--max-rows`, and they were built with allocations that
/// abort. Once the duplicate-key list above refused rather than aborted,
/// every run here from 22 to 28 MB ended on signal 6 ("memory allocation of
/// 1572864 bytes failed": the added rows' list doubling past 32,768 rows),
/// and at 10 and 12 MB too with the engine starting from 10 MB. Each answers
/// now, with the counts of the unlimited run and the report written, or
/// refuses, naming the limit.
#[test]
fn a_report_of_a_file_whose_keys_all_repeat_is_written_at_the_heap_limit() {
    let dir = std::env::temp_dir().join(format!("compara-oom-dups-o-{}", std::process::id()));
    let (a_path, b_path) = keys_all_repeat(&dir);
    let report = dir.join("report.html");
    let run = |limit_kb: Option<usize>, threads: usize| {
        let _ = fs::remove_file(&report);
        let more = format!("-o {}", report.display());
        let (code, counts, err) = sortmerge_under(limit_kb, threads, &a_path, &b_path, &more);
        let written = fs::metadata(&report).is_ok_and(|m| m.len() > 0);
        (code, counts, err, written)
    };
    let (code, free, err, written) = run(None, 4);
    assert_eq!(code, Some(1), "{err}");
    assert!(written, "no report without a limit");
    assert!(free.contains("added 60,000"), "{free}");
    let mut failed = Vec::new();
    let mut tried = 0;
    for threads in [4, 16] {
        for mb in [10, 12, 22, 24, 26, 28] {
            tried += 1;
            let kb = mb * 1024;
            let (code, counts, err, written) = run(Some(kb), threads);
            match code {
                Some(1) if counts == free && written => {}
                // Refused, naming the limit: by a list, or, below the
                // engine's floor, up front.
                Some(2) if err.contains("ulimit -d") => {}
                _ => failed.push(format!(
                    "{kb} KB, {threads} threads: exit {code:?}, report {written}, {counts:?}: {}",
                    err.lines().next().unwrap_or("")
                )),
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of {tried} runs with a report neither answered as the unlimited run ({free:?}) \
         nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A pair of 120,000 rows of 17 columns, every key in both files, where each
/// B row differs from its A row in one column: A's paths, then B's.
fn every_row_changed(dir: &Path) -> (PathBuf, PathBuf) {
    fs::create_dir_all(dir).expect("temp dir");
    let mut header = String::from("account_id,txn_id");
    for j in 0..15 {
        header.push_str(&format!(",c{j}"));
    }
    header.push('\n');
    let (mut a, mut b) = (header.clone(), header);
    for i in 0..120_000 {
        let cells: Vec<String> = (0..15)
            .map(|j| format!("v{:06}{j:02}", (i * 7 + j) % 100_000))
            .collect();
        let changed = i % 15;
        a.push_str(&format!("a{i:07},t{i}"));
        b.push_str(&format!("a{i:07},t{i}"));
        for (j, cell) in cells.iter().enumerate() {
            a.push_str(&format!(",{cell}"));
            b.push_str(&format!(",{}{cell}", if j == changed { "x" } else { "" }));
        }
        a.push('\n');
        b.push('\n');
    }
    let (a_path, b_path) = (dir.join("a.csv"), dir.join("b.csv"));
    fs::write(&a_path, a).expect("write a");
    fs::write(&b_path, b).expect("write b");
    (a_path, b_path)
}

/// A report of a pair whose every row changed, at a heap limit between the
/// one it is written from and the one it was written from when the report's
/// lists were built as cells while the merge ran. The 50,001 changed rows,
/// a `String` a cell, were built beside the merge's run buffers and
/// read-ahead blocks, and once those were freed the report's payload did not
/// fit beside them: at 31 and 32 MB with 4 threads every run was refused
/// ("the report payload needs 2 MB"), and with 16 most were; the report was
/// written from 33-36 MB. Held packed while the merge runs and made into
/// cells after it, the same report is written from 29 MB.
#[test]
fn a_report_of_a_pair_whose_every_row_changed_is_written_under_the_limit() {
    let dir = std::env::temp_dir().join(format!("compara-oom-changed-o-{}", std::process::id()));
    let (a_path, b_path) = every_row_changed(&dir);
    let report = dir.join("report.html");
    let run = |limit_kb: Option<usize>, threads: usize| {
        let _ = fs::remove_file(&report);
        let more = format!("-o {}", report.display());
        let (code, counts, err) = sortmerge_under(limit_kb, threads, &a_path, &b_path, &more);
        let written = fs::metadata(&report).is_ok_and(|m| m.len() > 0);
        (code, counts, err, written)
    };
    let (code, free, err, _written) = run(None, 4);
    assert_eq!(code, Some(1), "{err}");
    assert!(free.contains("changed 120,000"), "{free}");
    let mut failed = Vec::new();
    let mut tried = 0;
    for threads in [4, 16] {
        for mb in [31, 32] {
            tried += 1;
            let (code, counts, err, written) = run(Some(mb * 1024), threads);
            if !(code == Some(1) && counts == free && written) {
                failed.push(format!(
                    "{mb} MB, {threads} threads: exit {code:?}, report {written}, {counts:?}: {}",
                    err.lines().find(|l| !l.starts_with("note")).unwrap_or("")
                ));
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of {tried} runs with a report did not answer as the unlimited run ({free:?}):\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A report of a pair whose every key repeats, at a heap limit between the one
/// the report is written from when its rows are decoded into cells and the one
/// it is written from when the payload is built straight from the packed rows.
///
/// The added and removed rows are 50,001 each, a `String` a cell: decoded, they
/// are held beside the payload's buffer, and at 60 and 64 MB every run was
/// refused ("the report payload needs 8 MB"). Built from the packed rows, the
/// same report is written from 56 MB; 72 and 76 MB leave it room under load.
#[test]
fn a_report_of_a_pair_whose_every_key_repeats_is_written_under_the_limit() {
    let dir =
        std::env::temp_dir().join(format!("compara-oom-dups-packed-o-{}", std::process::id()));
    let (a_path, b_path) = every_key_repeats(&dir);
    let report = dir.join("report.html");
    let run = |limit_kb: Option<usize>, threads: usize| {
        let _ = fs::remove_file(&report);
        let more = format!("-o {}", report.display());
        let (code, counts, err) = sortmerge_under(limit_kb, threads, &a_path, &b_path, &more);
        let written = fs::metadata(&report).is_ok_and(|m| m.len() > 0);
        (code, counts, err, written)
    };
    let (code, free, err, written) = run(None, 4);
    assert_eq!(code, Some(1), "{err}");
    assert!(written, "no report without a limit");
    assert!(free.contains("added 60,000"), "{free}");
    let mut failed = Vec::new();
    let mut tried = 0;
    for threads in [4, 16] {
        for mb in [72, 76] {
            tried += 1;
            let (code, counts, err, written) = run(Some(mb * 1024), threads);
            if !(code == Some(1) && counts == free && written) {
                failed.push(format!(
                    "{mb} MB, {threads} threads: exit {code:?}, report {written}, {counts:?}: {}",
                    err.lines().find(|l| !l.starts_with("note")).unwrap_or("")
                ));
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of {tried} runs with a report did not answer as the unlimited run ({free:?}):\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A pair whose every A key appears twice and no B key is in A: 60,000 added
/// rows, 60,000 removed, and 60,000 duplicate keys.
fn every_key_repeats(dir: &Path) -> (PathBuf, PathBuf) {
    fs::create_dir_all(dir).expect("temp dir");
    let head = "account_id,txn_id,updated_at,amount,note\n";
    let (mut a, mut b) = (head.to_string(), head.to_string());
    for i in 0..60_000 {
        let row = format!(
            "acct{i:05},txn{i:08},2026-01-{:02}T{:02}:00:00Z,amount-{},note-{}\n",
            i % 28 + 1,
            i % 24,
            i % 97,
            i % 13
        );
        a.push_str(&row);
        a.push_str(&row);
        b.push_str(&format!(
            "acct{i:05},txn{:08},2026-01-{:02}T{:02}:00:00Z,amount-{},note-{}\n",
            i + 60_000,
            i % 28 + 1,
            i % 24,
            i % 97,
            i % 13
        ));
    }
    let (a_path, b_path) = (dir.join("a.csv"), dir.join("b.csv"));
    fs::write(&a_path, a).expect("write a");
    fs::write(&b_path, b).expect("write b");
    (a_path, b_path)
}
fn with_nested_footer_field(file: &Path, depth: usize) -> Vec<u8> {
    let data = fs::read(file).expect("fixture");
    let n = data.len();
    let meta_len = u32::from_le_bytes(data[n - 8..n - 4].try_into().expect("4 bytes")) as usize;
    let meta = &data[n - 8 - meta_len..n - 8];
    assert_eq!(meta.last(), Some(&0), "a footer ends its struct");
    // The footer's own fields, then field 2000 (long form: a struct, then
    // the id zigzagged) nesting `depth` structs, closed, and the footer's end.
    let mut footer = meta[..meta.len() - 1].to_vec();
    footer.extend([0x0C, 0xA0, 0x1F]);
    footer.extend(std::iter::repeat_n(0x1C, depth));
    footer.extend(std::iter::repeat_n(0x00, depth + 2));
    let mut out = data[..n - 8 - meta_len].to_vec();
    out.extend_from_slice(&footer);
    out.extend_from_slice(&(footer.len() as u32).to_le_bytes());
    out.extend_from_slice(b"PAR1");
    out
}

/// Under a heap limit an engine's threads run on a stack of a few hundred
/// KB, not the runtime's 2 MB, and what they do must fit it with room to
/// spare. The deepest recursion an engine has is a Parquet footer's: a field
/// no reader knows is skipped one level per nested struct, 64 levels at
/// most. The deepest stacks measured besides are inflating a gzip page and
/// deflating the report. So a footer nested to the deepest any reader takes,
/// and one level past it, in gzip and snappy files, is read under a heap
/// limit on either side, by every reader, with a report written: an answer
/// or a refusal, never a stack overflow (signal 11, or the runtime's abort).
#[test]
fn the_deepest_parquet_footer_is_read_on_an_engine_s_stack_under_a_heap_limit() {
    let dir = std::env::temp_dir().join(format!("compara-oom-deep-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/formats");
    let csv = fixtures.join("b.csv");
    let made = |name: &str, from: &str, depth: usize| {
        let path = dir.join(name);
        fs::write(&path, with_nested_footer_field(&fixtures.join(from), depth)).expect("write");
        path
    };
    let run = |limit_kb: Option<usize>, a: &Path, b: &Path, engine: &str| {
        let out = Command::new("bash")
            .arg("-c")
            .arg(format!(
                "{} exec {} compare {} {} -k id --engine {engine} --threads 4 -o {}",
                limit_kb
                    .map(|kb| format!("ulimit -d {kb};"))
                    .unwrap_or_default(),
                env!("CARGO_BIN_EXE_compara"),
                a.display(),
                b.display(),
                dir.join("report.html").display(),
            ))
            .env("RUST_BACKTRACE", "1")
            .env_remove("COMPARA_BACKTRACE")
            .env_remove("COMPARA_MEMORY")
            .output()
            .expect("bash");
        let stdout = String::from_utf8_lossy(&out.stdout).into_owned();
        let counts = stdout
            .lines()
            .find(|l| l.starts_with("A "))
            .and_then(|l| l.rsplit_once(" | "))
            .map(|(c, _)| c.to_string())
            .unwrap_or_default();
        use std::os::unix::process::ExitStatusExt;
        (
            out.status
                .code()
                .or_else(|| out.status.signal().map(|s| 128 + s)),
            counts,
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let mut failed = Vec::new();
    let mut tried = 0;
    for (a_from, b_from) in [
        ("a_dict_gzip.parquet", "b_dict_snappy.parquet"),
        ("a_dict_snappy.parquet", "b_dict_snappy.parquet"),
    ] {
        for depth in [64, 65] {
            let a = made(&format!("a{depth}-{a_from}"), a_from, depth);
            let b = made(&format!("b{depth}-{b_from}"), b_from, depth);
            for (x, y) in [(&a, &b), (&a, &csv), (&csv, &b)] {
                for engine in ["auto", "turbo"] {
                    tried += 1;
                    let (free, free_counts, _) = run(None, x, y, engine);
                    let (code, counts, err) = run(Some(256 << 10), x, y, engine);
                    let fine = match (depth, code) {
                        (64, Some(0 | 1)) => free == code && counts == free_counts,
                        (65, Some(2)) => err.contains("nests deeper than any writer produces"),
                        _ => false,
                    };
                    if !fine {
                        failed.push(format!(
                            "{} against {}, depth {depth}, {engine}: exit {code:?} ({free:?} \
                             without a limit), {counts:?}: {}",
                            x.display(),
                            y.display(),
                            err.lines().last().unwrap_or("")
                        ));
                    }
                }
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of {tried} runs at a 256 MB heap limit neither answered as without one nor \
         refused the footer:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// The report's lists of rows are grown under the heap limit, with a refusal
/// where they cannot be, rather than aborted. turbo's join kept each part's
/// first `--max-rows + 1` changed and removed rows in a list grown a doubling
/// at a time with no failure path, and merged the parts' lists the same way:
/// with every row of a 150,000-row pair changed, every run from 10.75 to 11.9
/// MB of heap ended on signal 6 ("memory allocation of 524288 bytes failed",
/// the default cap's 50,001 picks doubling to room for 65,536), where the runs
/// either side refused.
#[test]
fn the_report_lists_of_a_join_refuse_at_the_heap_limit_rather_than_abort() {
    let dir = std::env::temp_dir().join(format!("compara-oom-picks-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    const HEADER: &str = "account_id,txn_id,amount,updated_at\n";
    let (mut a, mut b) = (String::from(HEADER), String::from(HEADER));
    for i in 0..150_000 {
        let key = format!("a{},t{i}", i % 9_999);
        a.push_str(&format!("{key},{}.{},2026-01-01\n", i % 977, i % 97));
        b.push_str(&format!("{key},{}.{},2026-01-01\n", i % 977, (i + 1) % 97));
    }
    let (a_path, b_path) = (dir.join("a.csv"), dir.join("b.csv"));
    fs::write(&a_path, a).expect("write a");
    fs::write(&b_path, b).expect("write b");
    let out_flag = format!(
        "--engine turbo --threads 4 -o {}",
        dir.join("r.html").display()
    );

    let mut failed = Vec::new();
    let mut lists_refused = 0;
    // 128 KB steps from where the index is refused to well past the band
    // that aborted: the lists' last doubling is half a megabyte.
    for cap_kb in (4 * 1024..=20 * 1024).step_by(128) {
        let run = run_script(cap_kb, &a_path, &b_path, &out_flag);
        match run.code {
            Some(0 | 1) => {}
            Some(2) if run.stderr.contains("out of memory") && run.stderr.contains("needs") => {
                lists_refused += usize::from(run.stderr.contains("the report's list of"));
            }
            _ => failed.push(format!(
                "{cap_kb} KB: exit {:?}{}: {}",
                run.code,
                if run.hung { " (hung)" } else { "" },
                run.stderr.trim()
            )),
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
    // A scan that never met the lists' growth tests nothing.
    assert!(
        lists_refused > 0,
        "no run was refused growing a report list"
    );
}

/// pqdiff's report of a Parquet pair is written, or refused, at a heap limit
/// rather than aborted. The report's values were a `String` a cell made with
/// no failure path, and its rows lists collected and sorted the same way: with
/// 90,000 rows removed (the report keeps 50,001, twenty columns each), every
/// run from 88 to 144 MB ended on signal 6 at 4 threads ("memory allocation of
/// 640 bytes failed", a removed row's cells; "of 10 bytes", a value once the
/// small-allocation reserve was spent on its neighbours; "of 1200024 bytes",
/// the sort's scratch copy of the rows).
#[test]
fn the_report_of_a_parquet_pair_refuses_at_the_heap_limit_rather_than_abort() {
    let dir = std::env::temp_dir().join(format!("compara-oom-pq-report-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    // B is the first 10,000 rows of A's recipe, so the rest of A's 100,000
    // are removed.
    for rows in ["100k", "10k"] {
        let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
            .args(["--rows", rows, "--format", "parquet", "--out-dir"])
            .arg(&dir)
            .output()
            .expect("gen-data");
        assert!(made.status.success(), "{made:?}");
    }
    let (a, b) = (dir.join("100k_a.parquet"), dir.join("10k_b.parquet"));
    let out_flag = format!("--threads 4 -o {}", dir.join("r.html").display());

    let mut failed = Vec::new();
    let mut report_refused = 0;
    let mut lowest_answer: Option<usize> = None;
    let scan = |caps: &mut dyn Iterator<Item = usize>,
                failed: &mut Vec<String>,
                report_refused: &mut usize,
                lowest_answer: &mut Option<usize>| {
        for cap_kb in caps {
            let run = run_script(cap_kb, &a, &b, &out_flag);
            match run.code {
                Some(0 | 1) => {
                    *lowest_answer = Some(lowest_answer.map_or(cap_kb, |low| low.min(cap_kb)));
                }
                Some(2) if run.stderr.contains("out of memory") && run.stderr.contains("needs") => {
                    *report_refused += usize::from(run.stderr.contains("report"));
                }
                _ => failed.push(format!(
                    "{} KB: exit {:?}{}: {}",
                    cap_kb,
                    run.code,
                    if run.hung { " (hung)" } else { "" },
                    run.stderr.trim()
                )),
            }
        }
    };
    // The rows are held packed, and the payload is written as it is made, so
    // the report needs only a few MB more than reading the files: the band
    // where a run is refused at the report is narrower than these steps on
    // some machines, and where it sits depends on how the threads interleave.
    scan(
        &mut (32..=96).step_by(4).map(|mb| mb * 1024),
        &mut failed,
        &mut report_refused,
        &mut lowest_answer,
    );
    // Where the steps missed it, it lies just below the lowest limit that
    // answered: looked for there in quarter-MB steps.
    if report_refused == 0
        && let Some(low) = lowest_answer
    {
        scan(
            &mut (low.saturating_sub(4096)..low).step_by(256),
            &mut failed,
            &mut report_refused,
            &mut lowest_answer,
        );
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
    // A scan that never met the report's rows tests nothing.
    assert!(report_refused > 0, "no run was refused building the report");
}

/// turbo's sweep of a 200,000-row pair at 16 threads is refused, not aborted,
/// once its chunks are in hand. The list the threads' results were collected
/// in grew as they came back, and that growth -- one entry to four, "memory
/// allocation of 1568 bytes failed" -- was the first allocation after every
/// chunk was swept: from 6,288 to 6,384 KB of heap, 8 of this scan's 12 runs
/// there ended on signal 6, and the runs either side refused.
#[test]
fn the_threads_results_of_a_sweep_refuse_at_the_heap_limit_rather_than_abort() {
    let dir = std::env::temp_dir().join(format!("compara-oom-sweep-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "200k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let (a, b) = (dir.join("200k_a.csv"), dir.join("200k_b.csv"));
    let out_flag = format!(
        "--engine turbo --threads 16 -o {}",
        dir.join("r.html").display()
    );

    let mut failed = Vec::new();
    let mut sweep_refused = 0;
    // 32 KB steps across the band, three times: where a run lands in it
    // depends on how the threads interleaved.
    for _ in 0..3 {
        for cap_kb in (6000..=7000).step_by(32) {
            let run = run_script(cap_kb, &a, &b, &out_flag);
            match run.code {
                Some(0 | 1) => {}
                Some(2) if run.stderr.contains("out of memory") && run.stderr.contains("needs") => {
                    sweep_refused += usize::from(run.stderr.contains("per row"));
                }
                _ => failed.push(format!(
                    "{cap_kb} KB: exit {:?}{}: {}",
                    run.code,
                    if run.hung { " (hung)" } else { "" },
                    run.stderr.lines().next().unwrap_or("")
                )),
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
    // A scan that never reached the sweep's own lists tests nothing.
    assert!(sweep_refused > 0, "no run was refused in the sweep");
}

/// `pqdiff`'s export files are refused, not aborted, at the heap limit. Each
/// lane encoded its block of rows into a buffer that grew by doubling with no
/// refusal, every lane at once, and for 100,000 rows removed from 200,000
/// that growth ("memory allocation of 4194304 bytes failed") ended on signal
/// 6 in about half the runs from 182 to 208 MB, nearly every one at 4
/// threads from 190 to 198.
#[test]
fn the_export_of_a_parquet_pair_refuses_at_the_heap_limit_rather_than_abort() {
    let dir = std::env::temp_dir().join(format!("compara-oom-pq-export-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    for rows in ["200k", "100k"] {
        let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
            .args(["--rows", rows, "--format", "parquet", "--out-dir"])
            .arg(&dir)
            .output()
            .expect("gen-data");
        assert!(made.status.success(), "{made:?}");
    }
    let (a, b) = (dir.join("200k_a.parquet"), dir.join("100k_b.parquet"));
    let export = dir.join("x");
    let out_flag = format!(
        "--threads 4 -o {} --export-dir {}",
        dir.join("r.html").display(),
        export.display()
    );
    export_band(&dir, &a, &b, &export, &out_flag, &[188, 192, 196, 200]);
}

/// A refusal met writing a Parquet pair's export files says so, not that the
/// files were being read: every failure `pqdiff` returned but the inputs'
/// own was said after "reading the Parquet files: ", which sent whoever read
/// it to the inputs. The limits just below the one the run answers at are
/// where the export meets the ceiling (about 40 MB of them on this pair at 4
/// threads), so the scan walks down from above them and looks at the first
/// refusals it meets.
#[test]
fn a_refusal_in_the_export_of_a_parquet_pair_names_the_export() {
    let dir = std::env::temp_dir().join(format!("compara-oom-pq-stage-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    for rows in ["200k", "100k"] {
        let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
            .args(["--rows", rows, "--format", "parquet", "--out-dir"])
            .arg(&dir)
            .output()
            .expect("gen-data");
        assert!(made.status.success(), "{made:?}");
    }
    let (a, b) = (dir.join("200k_a.parquet"), dir.join("100k_b.parquet"));
    let export = dir.join("x");
    let out_flag = format!(
        "--threads 4 -o {} --export-dir {}",
        dir.join("r.html").display(),
        export.display()
    );

    let mut failed = Vec::new();
    let mut refusals = Vec::new();
    for cap_mb in (64..=208).rev().step_by(4) {
        let _ = fs::remove_dir_all(&export);
        let run = run_script(cap_mb * 1024, &a, &b, &out_flag);
        let said = run
            .stderr
            .lines()
            .find(|l| !l.starts_with("note"))
            .unwrap_or("")
            .to_string();
        match run.code {
            Some(0 | 1) => {}
            Some(2) if said.contains("out of memory") && said.contains("needs") => {
                refusals.push(format!("{cap_mb} MB: {said}"));
                if refusals.len() == 3 {
                    break;
                }
            }
            _ => failed.push(format!(
                "{cap_mb} MB: exit {:?}{}: {said}",
                run.code,
                if run.hung { " (hung)" } else { "" },
            )),
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "runs that neither answered nor refused:\n{}",
        failed.join("\n")
    );
    let reading: Vec<&String> = refusals
        .iter()
        .filter(|r| r.contains("reading the Parquet files"))
        .collect();
    assert!(
        reading.is_empty(),
        "refusals below the answering limit said the files were being read:\n{}",
        refusals.join("\n")
    );
    assert!(
        refusals
            .iter()
            .any(|r| r.contains("writing the export files: out of memory")),
        "no run was refused in the export:\n{}",
        refusals.join("\n")
    );
}

/// The export files of a CSV pair are written at a heap limit where the run
/// aborted before. Every added and removed row's cells were copied, a
/// `String` each, before the file was written: for 90,000 rows removed from
/// 100,000, every run from 154 to 218 MB ended on signal 6 ("memory
/// allocation of 480 bytes failed"), and all of them now answer.
#[test]
fn the_export_of_a_csv_pair_is_written_at_the_heap_limit_rather_than_abort() {
    let dir = std::env::temp_dir().join(format!("compara-oom-csv-export-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    for rows in ["100k", "10k"] {
        let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
            .args(["--rows", rows, "--out-dir"])
            .arg(&dir)
            .output()
            .expect("gen-data");
        assert!(made.status.success(), "{made:?}");
    }
    let (a, b) = (dir.join("100k_a.csv"), dir.join("10k_b.csv"));
    let export = dir.join("x");
    let out_flag = format!(
        "--threads 4 -o {} --export-dir {}",
        dir.join("r.html").display(),
        export.display()
    );
    export_band(&dir, &a, &b, &export, &out_flag, &[160, 184, 208]);
}

/// The changed rows' export file is written at the heap limit, not aborted.
/// `turbo` decodes the changed rows a block at a time, and collected each
/// block's picks into a list of its own: 256 KB, past what the room held back
/// for small allocations covers. At 64 threads, on the 200,000-row pair, that
/// list ("memory allocation of 262144 bytes failed") ended on signal 6 in
/// about a quarter of the runs from 97.3 to 99.7 MB. They answer now: from
/// `turbo`'s export, or where `turbo` refuses, from `sortmerge`'s.
#[test]
fn the_changed_rows_export_is_written_at_the_heap_limit_rather_than_abort() {
    let dir =
        std::env::temp_dir().join(format!("compara-oom-changed-export-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "200k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let (a, b) = (dir.join("200k_a.csv"), dir.join("200k_b.csv"));
    let export = dir.join("x");
    let out_flag = format!(
        "--threads 64 -o {} --export-dir {}",
        dir.join("r.html").display(),
        export.display()
    );

    let mut failed = Vec::new();
    let mut exported = 0;
    // The band where the hunt saw it abort, 21 points.
    for cap_kb in (97_280..=99_840).step_by(128) {
        let _ = fs::remove_dir_all(&export);
        let run = run_script(cap_kb, &a, &b, &out_flag);
        match run.code {
            Some(0 | 1) => exported += usize::from(export.join("changed.csv").is_file()),
            Some(2) if run.stderr.contains("out of memory") && run.stderr.contains("needs") => {}
            _ => failed.push(format!(
                "{cap_kb} KB: exit {:?}{}: {}",
                run.code,
                if run.hung { " (hung)" } else { "" },
                run.stderr.lines().next().unwrap_or("")
            )),
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
    // A scan that never wrote the changed rows tests nothing.
    assert!(exported > 0, "no run wrote the changed rows");
}

/// A gzip or zstd input is expanded through buffers taken with a check. Both
/// inputs are expanded at once, B on a thread of its own, and the read buffer
/// (1 MB), the zstd decoder's own (128 KB) and the buffer the bytes are
/// expanded into (1 MB) had no failure path but the abort: the 200,000-row
/// pair, either way compressed, ended on signal 6 at every heap limit from
/// about 6.3 to 7.9 MB ("memory allocation of 1048576 bytes failed").
#[test]
fn a_compressed_input_is_expanded_at_the_heap_limit_rather_than_abort() {
    use std::io::Write;
    let dir = std::env::temp_dir().join(format!("compara-oom-compressed-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "200k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    for side in ["a", "b"] {
        let text = fs::read(dir.join(format!("200k_{side}.csv"))).expect("read");
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(&text).expect("gzip");
        fs::write(
            dir.join(format!("{side}.csv.gz")),
            gz.finish().expect("gzip"),
        )
        .expect("write");
        let zst = zstd::bulk::compress(&text, 3).expect("zstd");
        fs::write(dir.join(format!("{side}.csv.zst")), zst).expect("write");
    }
    let out_flag = format!("--threads 16 -o {}", dir.join("r.html").display());

    let mut failed = Vec::new();
    let mut runs = 0;
    for ext in ["gz", "zst"] {
        let (a, b) = (
            dir.join(format!("a.csv.{ext}")),
            dir.join(format!("b.csv.{ext}")),
        );
        // The band where both aborted, and a step past each end.
        for cap_kb in (6_016..=8_064).step_by(256) {
            runs += 1;
            let run = run_script(cap_kb, &a, &b, &out_flag);
            match run.code {
                Some(0 | 1) => {}
                Some(2) if run.stderr.contains("out of memory") => {}
                _ => failed.push(format!(
                    "{ext} at {cap_kb} KB: exit {:?}{}: {}",
                    run.code,
                    if run.hung { " (hung)" } else { "" },
                    run.stderr.lines().next().unwrap_or("")
                )),
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of {runs} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A table of gzip or zstd parts, partitioned by directory or not, a gzip
/// input expanded to a temporary file, and a gzip input on standard input
/// are compared or refused under a heap limit. Each was copied or written
/// through a buffer with no failure path but the abort: a part's gzip
/// `BufReader` (1 MB) or zstd decoder's own (128 KB), the `BufWriter` (1 MB)
/// a part with no partitions was copied through, the one a gzip input was
/// expanded to disk through, and the one standard input was spooled through.
/// At `ulimit -d` from 1 to 16 MB the 200,000-row pair, in these six shapes
/// and the same with zstd expanded to disk, ended on signal 6 ("memory
/// allocation of 1048576 bytes failed") in 336 of 2,023 runs, and the
/// 50,000-row pair here in 61 of these 150.
#[test]
fn compressed_parts_and_spooled_inputs_are_copied_at_the_heap_limit_rather_than_abort() {
    use std::io::Write;
    let dir = std::env::temp_dir().join(format!("compara-oom-gz-parts-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "50k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let gzip = |text: &[u8]| {
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(text).expect("gzip");
        gz.finish().expect("gzip")
    };
    let zstd = |text: &[u8]| zstd::bulk::compress(text, 3).expect("zstd");
    for side in ["a", "b"] {
        let text = fs::read(dir.join(format!("50k_{side}.csv"))).expect("read");
        let header = text.iter().position(|&c| c == b'\n').expect("header") + 1;
        let half = header + (text.len() - header) / 2;
        let half = half + text[half..].iter().position(|&c| c == b'\n').expect("row") + 1;
        let halves = [
            text[..half].to_vec(),
            [&text[..header], &text[half..]].concat(),
        ];
        for (ext, pack) in [("gz", &gzip as &dyn Fn(&[u8]) -> Vec<u8>), ("zst", &zstd)] {
            let part = dir.join(format!("part-{ext}-{side}/date=2026-10-01"));
            fs::create_dir_all(&part).expect("part dir");
            fs::write(part.join(format!("x.csv.{ext}")), pack(&text)).expect("write");
            let plain = dir.join(format!("plain-{ext}-{side}"));
            fs::create_dir_all(&plain).expect("plain dir");
            for (k, half) in halves.iter().enumerate() {
                fs::write(plain.join(format!("p{k}.csv.{ext}")), pack(half)).expect("write");
            }
        }
        fs::write(dir.join(format!("{side}.csv.gz")), gzip(&text)).expect("write");
    }
    let report = dir.join("r.html");
    let out_flag = format!("--threads 16 -o {}", report.display());
    let stdin_flag = format!("{out_flag} < {}", dir.join("a.csv.gz").display());
    let (a_gz, b_gz) = (dir.join("a.csv.gz"), dir.join("b.csv.gz"));
    let (part_gz, part_zst, plain_gz, plain_zst) = (
        [dir.join("part-gz-a"), dir.join("part-gz-b")],
        [dir.join("part-zst-a"), dir.join("part-zst-b")],
        [dir.join("plain-gz-a"), dir.join("plain-gz-b")],
        [dir.join("plain-zst-a"), dir.join("plain-zst-b")],
    );
    let stdin = Path::new("-");
    // What, its two sides, the child's environment, the output flag.
    type Shape<'a> = (&'a str, [&'a Path; 2], &'a [(&'a str, &'a str)], &'a str);
    let shapes: [Shape; 6] = [
        (
            "partitioned gzip parts",
            [&part_gz[0], &part_gz[1]],
            &[],
            &out_flag,
        ),
        (
            "partitioned zstd parts",
            [&part_zst[0], &part_zst[1]],
            &[],
            &out_flag,
        ),
        ("gzip parts", [&plain_gz[0], &plain_gz[1]], &[], &out_flag),
        ("zstd parts", [&plain_zst[0], &plain_zst[1]], &[], &out_flag),
        // A budget of 32 MB sends the expanded input to a temporary file past
        // its quarter, 8 MB of each side's 9 MB, and holds the pair's key
        // indexes and threads, so it is not refused before the files are read.
        (
            "gzip expanded to disk",
            [&a_gz, &b_gz],
            &[("COMPARA_MEMORY", "32M")],
            &out_flag,
        ),
        ("gzip on standard input", [stdin, &b_gz], &[], &stdin_flag),
    ];
    let mut failed = Vec::new();
    let mut runs = 0;
    for (what, [a, b], env, flag) in shapes {
        for cap_kb in (1_024..=4_096).step_by(128) {
            runs += 1;
            let run = run_script_with(cap_kb, env, a, b, flag);
            match run.code {
                Some(0 | 1) => {}
                Some(2) if run.stderr.contains("out of memory") => {}
                _ => failed.push(format!(
                    "{what} at {cap_kb} KB: exit {:?}{}: {}",
                    run.code,
                    if run.hung { " (hung)" } else { "" },
                    run.stderr
                        .lines()
                        .find(|l| !l.starts_with("note") && !l.starts_with(['A', 'B']))
                        .unwrap_or("")
                )),
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of {runs} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// Runs `a` against `b` with `out_flag` at each of `caps_mb`: every run must
/// answer, or refuse naming what needed the room, and at least one must get
/// as far as the export (written, or refused for it). Removes `dir`.
fn export_band(dir: &Path, a: &Path, b: &Path, export: &Path, out_flag: &str, caps_mb: &[usize]) {
    let mut failed = Vec::new();
    let mut exported = 0;
    for &cap_mb in caps_mb {
        let _ = fs::remove_dir_all(export);
        let run = run_script(cap_mb * 1024, a, b, out_flag);
        match run.code {
            Some(0 | 1) => exported += usize::from(export.join("removed.csv").is_file()),
            Some(2) if run.stderr.contains("out of memory") && run.stderr.contains("needs") => {
                exported += usize::from(run.stderr.contains("export"));
            }
            _ => failed.push(format!(
                "{cap_mb} MB: exit {:?}{}: {}",
                run.code,
                if run.hung { " (hung)" } else { "" },
                run.stderr
                    .lines()
                    .find(|l| !l.starts_with("note"))
                    .unwrap_or("")
            )),
        }
    }
    let _ = fs::remove_dir_all(dir);
    assert!(
        failed.is_empty(),
        "{} of {} runs neither answered nor refused:\n{}",
        failed.len(),
        caps_mb.len(),
        failed.join("\n")
    );
    // A scan that never reached the export tests nothing.
    assert!(exported > 0, "no run got as far as the export files");
}

/// `--engine native` refuses, or answers, at every heap limit below the one
/// it needs, where it aborted at all of them. No allocation of the engine's
/// was checked: its stores grew as they read, and its join copied every
/// added, removed and changed row, a `String` a cell, before the report was
/// cut to its cap. For 100,000 rows against 10,000, every run from 8 to 176
/// MB ended on signal 6 (`memory allocation of 3 bytes failed`, the removed
/// rows' copies). The export files are written from the stores.
#[test]
fn the_native_engine_refuses_at_the_heap_limit_rather_than_abort() {
    let dir = std::env::temp_dir().join(format!("compara-oom-native-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    for rows in ["100k", "10k"] {
        let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
            .args(["--rows", rows, "--out-dir"])
            .arg(&dir)
            .output()
            .expect("gen-data");
        assert!(made.status.success(), "{made:?}");
    }
    let (a, b) = (dir.join("100k_a.csv"), dir.join("10k_b.csv"));
    let export = dir.join("x");
    let out_flag = format!(
        "--engine native --threads 4 -o {} --export-dir {}",
        dir.join("r.html").display(),
        export.display()
    );
    export_band(&dir, &a, &b, &export, &out_flag, &[24, 64, 104, 176]);
}

/// A pair whose lines end in a carriage return alone, which `turbo` declines,
/// is refused or compared by `auto` under a heap limit, where it aborted at
/// every limit up to the file's size. The delimiter was sniffed from the
/// header read to a `\n`, which such a file does not have: the whole file
/// was read into memory, by `native` below the sortmerge floor (10 MB) and by
/// `sortmerge` above it ("memory allocation of 16777216 bytes failed").
#[test]
fn a_pair_whose_lines_end_in_a_carriage_return_refuses_at_the_heap_limit_rather_than_abort() {
    let dir = std::env::temp_dir().join(format!("compara-oom-cr-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "50k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let mut files = Vec::new();
    for side in ["a", "b"] {
        let text = fs::read(dir.join(format!("50k_{side}.csv"))).expect("read");
        let cr: Vec<u8> = text
            .into_iter()
            .map(|c| if c == b'\n' { b'\r' } else { c })
            .collect();
        let path = dir.join(format!("cr_{side}.csv"));
        fs::write(&path, cr).expect("write");
        files.push(path);
    }
    let report = dir.join("r.html");
    let mut failed = Vec::new();
    let mut by_native = 0;
    for cap_mb in [4, 6, 8, 12, 16, 24] {
        let run = run_script(
            cap_mb * 1024,
            &files[0],
            &files[1],
            &format!("--threads 4 -o {}", report.display()),
        );
        by_native += usize::from(run.stderr.contains("with the native engine"));
        match run.code {
            Some(0 | 1) => {}
            Some(2) if run.stderr.contains("out of memory") && run.stderr.contains("needs") => {}
            _ => failed.push(format!(
                "{cap_mb} MB: exit {:?}{}: {}",
                run.code,
                if run.hung { " (hung)" } else { "" },
                run.stderr
                    .lines()
                    .find(|l| !l.starts_with("note"))
                    .unwrap_or("")
            )),
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
    // Below the floor `auto` hands such a pair to `native`: a scan that never
    // got there tests half of what it is for.
    assert!(by_native > 0, "no run was handed to the native engine");
}

/// A table partitioned by directory whose part ends its lines in a carriage
/// return alone is compared or refused under a heap limit, where it aborted
/// at every limit from 4 to 64 MB for a part of 9 MB: the part was read to
/// a line feed it does not have, so whole, into a buffer that doubled past
/// the limit ("memory allocation of 16777216 bytes failed"). It is read a
/// line at a time, either line ending, into a buffer grown through a check.
#[test]
fn a_partitioned_part_whose_lines_end_in_a_carriage_return_is_not_read_whole() {
    let dir = std::env::temp_dir().join(format!("compara-oom-cr-part-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "50k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let mut sides = Vec::new();
    for side in ["a", "b"] {
        let text = fs::read(dir.join(format!("50k_{side}.csv"))).expect("read");
        let cr: Vec<u8> = text
            .into_iter()
            .map(|c| if c == b'\n' { b'\r' } else { c })
            .collect();
        let part = dir.join(format!("{side}/date=2026-10-01"));
        fs::create_dir_all(&part).expect("part dir");
        fs::write(part.join("x.csv"), cr).expect("write");
        sides.push(dir.join(side));
    }
    let report = dir.join("r.html");
    let mut failed = Vec::new();
    let mut answered = 0;
    for cap_mb in [4, 8, 16, 24, 40, 64] {
        let run = run_script(
            cap_mb * 1024,
            &sides[0],
            &sides[1],
            &format!("--threads 4 -o {}", report.display()),
        );
        match run.code {
            Some(0 | 1) => answered += 1,
            Some(2) if run.stderr.contains("out of memory") && run.stderr.contains("needs") => {}
            _ => failed.push(format!(
                "{cap_mb} MB: exit {:?}{}: {}",
                run.code,
                if run.hung { " (hung)" } else { "" },
                run.stderr
                    .lines()
                    .find(|l| !l.starts_with("note"))
                    .unwrap_or("")
            )),
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
    assert!(answered > 0, "no run answered");
}

/// A table partitioned by directory whose part ends its lines in a line feed
/// but holds one line longer than the heap allows is compared or refused,
/// where it aborted. Its rows joined into one line of 9 MB with no ending,
/// it aborted at every limit from 4 to 36 MB on the buffer `read_until`
/// doubled past the limit, and with the part's own column replaced by the
/// path's, at every limit to 64 MB, on the copy of the record as well. Every
/// line and every copy of one grows through a check.
#[test]
fn a_partitioned_part_whose_one_line_passes_the_heap_is_refused_not_aborted() {
    let dir = std::env::temp_dir().join(format!("compara-oom-lf-line-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "50k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let report = dir.join("r.html");
    let mut failed = Vec::new();
    // The partition column the part lacks, appended to each row, and one it
    // has (`region`), replaced in each row.
    for (table, partition) in [("appended", "date=2026-10-01"), ("replaced", "region=EU")] {
        let mut sides = Vec::new();
        for side in ["a", "b"] {
            let text = fs::read(dir.join(format!("50k_{side}.csv"))).expect("read");
            let header = text.iter().position(|&c| c == b'\n').expect("header") + 1;
            let mut one = text[..header].to_vec();
            one.extend(
                text[header..]
                    .strip_suffix(b"\n")
                    .unwrap_or(&text[header..])
                    .iter()
                    .map(|&c| if c == b'\n' { b',' } else { c }),
            );
            let part = dir.join(format!("{table}-{side}/{partition}"));
            fs::create_dir_all(&part).expect("part dir");
            fs::write(part.join("x.csv"), one).expect("write");
            sides.push(dir.join(format!("{table}-{side}")));
        }
        for cap_mb in [4, 8, 16, 24, 32] {
            let run = run_script(
                cap_mb * 1024,
                &sides[0],
                &sides[1],
                &format!("--threads 4 -o {}", report.display()),
            );
            match run.code {
                Some(0 | 1) => {}
                Some(2) if run.stderr.contains("out of memory") && run.stderr.contains("needs") => {
                }
                _ => failed.push(format!(
                    "{table}, {cap_mb} MB: exit {:?}{}: {}",
                    run.code,
                    if run.hung { " (hung)" } else { "" },
                    run.stderr
                        .lines()
                        .find(|l| !l.starts_with("note"))
                        .unwrap_or("")
                )),
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A part of a directory whose header passes its first 64 KB, or whose
/// Parquet footer says 12 MB, is compared or refused under a heap limit.
/// The header was looked for in a window as long as the part, up to 16 MB,
/// taken in one unchecked allocation (a 120 KB header took 16 MB), then
/// copied and blanked through two more; the footer was copied whole twice,
/// for the estimate and for the part. Each aborted the process before an
/// engine started: "memory allocation of 4702113 bytes failed" at 4 MB, and
/// of 12582924 bytes at every limit from 4 to 24 MB.
#[test]
fn a_part_s_long_header_or_footer_is_refused_not_aborted() {
    let dir = std::env::temp_dir().join(format!("compara-oom-part-head-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "50k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    // The last column named with 100 KB, past the first 64 KB of a part.
    let name = vec![b'n'; 100 << 10];
    let renamed = |text: &[u8]| {
        let end = text.iter().position(|&c| c == b'\n').expect("header");
        let cut = text[..end].iter().rposition(|&c| c == b',').expect("names") + 1;
        [&text[..cut], &name[..], &text[end..]].concat()
    };
    let a = renamed(&fs::read(dir.join("50k_a.csv")).expect("read"));
    let header = a.iter().position(|&c| c == b'\n').expect("header") + 1;
    let half = header + (a.len() - header) / 2;
    let half = half + a[half..].iter().position(|&c| c == b'\n').expect("row") + 1;
    let parts = dir.join("parts");
    fs::create_dir_all(&parts).expect("parts dir");
    fs::write(parts.join("p0.csv"), &a[..half]).expect("write");
    fs::write(parts.join("p1.csv"), [&a[..header], &a[half..]].concat()).expect("write");
    let b = dir.join("b.csv");
    fs::write(&b, renamed(&fs::read(dir.join("50k_b.csv")).expect("read"))).expect("write");
    // As Parquet starts and ends, with a footer length of 12 MB.
    let footer = dir.join("footer");
    fs::create_dir_all(&footer).expect("footer dir");
    let meta = 12usize << 20;
    let mut part = b"PAR1".to_vec();
    part.resize(4 + meta, 0);
    part.extend_from_slice(&(meta as u32).to_le_bytes());
    part.extend_from_slice(b"PAR1");
    fs::write(footer.join("p0.parquet"), part).expect("write");
    let report = dir.join("r.html");
    let mut failed = Vec::new();
    for (shape, side) in [("header", &parts), ("footer", &footer)] {
        for cap_mb in [4, 8, 16, 24] {
            let run = run_script(
                cap_mb * 1024,
                side,
                &b,
                &format!("--threads 4 -o {}", report.display()),
            );
            match run.code {
                Some(0 | 1) => {}
                // Out of memory, saying for what; or, given room for its
                // footer, a part that is no Parquet file.
                Some(2) if run.stderr.contains("needs") || run.stderr.contains("parquet") => {}
                _ => failed.push(format!(
                    "{shape}, {cap_mb} MB: exit {:?}{}: {}",
                    run.code,
                    if run.hung { " (hung)" } else { "" },
                    run.stderr
                        .lines()
                        .find(|l| !l.starts_with("note"))
                        .unwrap_or("")
                )),
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A plain CSV pair with one field of 6 MB, or one row of two million empty
/// fields, is compared or refused under a heap limit by the engines that read
/// through the `csv` crate, where it aborted inside its `read_record` at
/// every limit from 4 to 28 MB (6 MB field) and 4 to 64 MB (wide row): the
/// reader doubled the record's cell buffer, or its field-end buffer, past the
/// limit, with no failure path ("memory allocation of 8388608 bytes failed").
/// `turbo` refused the same pair. Each doubling is promised the room first,
/// and at 64-128 MB `sortmerge` reads both sides at once, each beside the
/// other's promises and batches.
#[test]
fn a_csv_record_of_a_few_megabytes_is_refused_not_aborted() {
    let dir = std::env::temp_dir().join(format!("compara-oom-csv-record-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "50k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let report = dir.join("r.html");
    let mut failed = Vec::new();
    for (shape, cell) in [
        (
            "long",
            [b"\"".as_slice(), &vec![b'x'; 6 << 20], b"\""].concat(),
        ),
        ("wide", vec![b','; 2 << 20]),
    ] {
        let mut sides = Vec::new();
        for side in ["a", "b"] {
            let text = fs::read(dir.join(format!("50k_{side}.csv"))).expect("read");
            let mut lines: Vec<&[u8]> = text.split(|&c| c == b'\n').collect();
            // Row 1,000's last cell is replaced.
            let row = lines[1000];
            let cut = row.iter().rposition(|&c| c == b',').expect("cells") + 1;
            let long = [&row[..cut], &cell[..]].concat();
            lines[1000] = &long;
            let path = dir.join(format!("{shape}_{side}.csv"));
            fs::write(&path, lines.join(&b'\n')).expect("write");
            sides.push(path);
        }
        for engine in ["native", "sortmerge"] {
            for cap_mb in [4, 8, 12, 16, 20, 24, 28, 64, 96, 128] {
                let run = run_script(
                    cap_mb * 1024,
                    &sides[0],
                    &sides[1],
                    &format!("--engine {engine} --threads 4 -o {}", report.display()),
                );
                match run.code {
                    Some(0 | 1) => {}
                    // Out of memory at the record, or before reading, for
                    // the room sortmerge needs to start: each says what
                    // needed the room.
                    Some(2) if run.stderr.contains("needs") => {}
                    _ => failed.push(format!(
                        "{shape}, {engine}, {cap_mb} MB: exit {:?}{}: {}",
                        run.code,
                        if run.hung { " (hung)" } else { "" },
                        run.stderr
                            .lines()
                            .find(|l| !l.starts_with("note"))
                            .unwrap_or("")
                    )),
                }
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A row of 60,000 empty fields, 60 KB, under the 64 KB up to which a
/// record is read without a look, is refused or read under a heap limit,
/// where it aborted: the reader doubled its field ends to 128, 256 and
/// 512 KB unlooked at, with no failure path ("memory allocation of 524288
/// bytes failed"), at 15 of these limits on one thread (about 4.0-4.6 and
/// 6.1-6.5 MB). The same doubling was the rare abort of
/// `a_csv_record_of_a_few_megabytes_is_refused_not_aborted` under load:
/// `sortmerge` at 24 MB, the other side's promised growth having taken the
/// room. Some limit must refuse the row itself, so that the ladder is known
/// to pass over it.
#[test]
fn a_row_of_many_empty_fields_is_refused_not_aborted() {
    let dir = std::env::temp_dir().join(format!("compara-oom-many-fields-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "10k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let text = fs::read(dir.join("10k_a.csv")).expect("read");
    let mut lines: Vec<&[u8]> = text.split(|&c| c == b'\n').collect();
    // Row 8,000's last cell is replaced, once the rows before it are held.
    let row = lines[8000];
    let cut = row.iter().rposition(|&c| c == b',').expect("cells") + 1;
    let wide = [&row[..cut], &vec![b','; 60_000][..]].concat();
    lines[8000] = &wide;
    let a = dir.join("a.csv");
    fs::write(&a, lines.join(&b'\n')).expect("write");
    let b = dir.join("10k_b.csv");
    let report = dir.join("r.html");
    let flags = format!("--engine native --threads 1 -o {}", report.display());
    let mut failed = Vec::new();
    let mut at_row = 0;
    for cap_kb in (2048..=12288).step_by(64) {
        let run = run_script(cap_kb, &a, &b, &flags);
        match run.code {
            Some(0 | 1) => {}
            Some(2) if run.stderr.contains("needs") => {
                at_row += usize::from(run.stderr.contains("a CSV record needs"));
            }
            _ => failed.push(format!(
                "{cap_kb} KB: exit {:?}{}: {}",
                run.code,
                if run.hung { " (hung)" } else { "" },
                run.stderr
                    .lines()
                    .find(|l| !l.starts_with("note"))
                    .unwrap_or("")
            )),
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
    assert!(at_row > 0, "no limit refused the row itself");
}

/// A row of two million empty fields is read under `sortmerge` at 112 and
/// 128 MB, as it is without the reader's check. Both sides double 16 MB of
/// field ends to 32 MB at once, and the room for that was counted as two
/// copies, 64 MB, so the record was refused ("a CSV record needs 32 MB"),
/// though glibc grows a buffer that large in its own mapping, in place,
/// adding 16 MB a side. A buffer in a mapping of its own is promised its
/// growth alone where the copies do not fit. The answer is checked against
/// the same run with no limit, in this process.
#[test]
fn a_wide_csv_row_is_read_where_its_buffers_grow_in_place() {
    let dir = std::env::temp_dir().join(format!("compara-oom-wide-row-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "50k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let mut sides = Vec::new();
    for side in ["a", "b"] {
        let text = fs::read(dir.join(format!("50k_{side}.csv"))).expect("read");
        let mut lines: Vec<&[u8]> = text.split(|&c| c == b'\n').collect();
        let row = lines[1000];
        let cut = row.iter().rposition(|&c| c == b',').expect("cells") + 1;
        let wide = [&row[..cut], &vec![b','; 2 << 20][..]].concat();
        lines[1000] = &wide;
        let path = dir.join(format!("wide_{side}.csv"));
        fs::write(&path, lines.join(&b'\n')).expect("write");
        sides.push(path);
    }
    let report = dir.join("r.html");
    let flags = format!("--engine sortmerge --threads 4 -o {}", report.display());
    let free = run_script(64 << 20, &sides[0], &sides[1], &flags);
    assert_eq!(free.code, Some(1), "no limit: {}", free.stderr);
    let mut failed = Vec::new();
    for cap_mb in [112, 128] {
        let run = run_script(cap_mb * 1024, &sides[0], &sides[1], &flags);
        if run.code != free.code {
            failed.push(format!(
                "{cap_mb} MB: exit {:?}{}: {}",
                run.code,
                if run.hung { " (hung)" } else { "" },
                run.stderr
                    .lines()
                    .find(|l| !l.starts_with("note"))
                    .unwrap_or("")
            ));
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs did not answer as without a limit:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A CSV pair whose header holds a column name of 6 MB, alone or beside a
/// field of 6 MB, is compared or refused under a heap limit. Each engine
/// copies the names several times (the resolved columns, the report's and the
/// export's headers), and those copies had no failure path: `turbo`, and so
/// `auto`, aborted at every limit from 4 to 24 MB and again at 48 to 80 MB,
/// in its header read, the column resolution and the report's sections, and
/// `sortmerge` at 96 and 128 MB as it packed the report's headers ("memory
/// allocation of 6291456 bytes failed"). Every such copy is checked now.
#[test]
fn a_column_name_of_a_few_megabytes_is_refused_not_aborted() {
    let dir = std::env::temp_dir().join(format!("compara-oom-long-name-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "50k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let report = dir.join("r.html");
    let mut failed = Vec::new();
    for shape in ["name", "both"] {
        let sides = long_name_pair(&dir, shape);
        for engine in ["turbo", "sortmerge", "auto"] {
            for cap_mb in [4, 12, 20, 24, 48, 64, 96, 128] {
                let run = run_script(
                    cap_mb * 1024,
                    &sides[0],
                    &sides[1],
                    &format!("--engine {engine} --threads 4 -o {}", report.display()),
                );
                match run.code {
                    Some(0 | 1) => {}
                    // Out of memory at a name, a record or the report, or
                    // before reading, for the room sortmerge needs to start:
                    // each says what needed the room.
                    Some(2) if run.stderr.contains("needs") => {}
                    _ => failed.push(format!(
                        "{shape}, {engine}, {cap_mb} MB: exit {:?}{}: {}",
                        run.code,
                        if run.hung { " (hung)" } else { "" },
                        run.stderr
                            .lines()
                            .find(|l| !l.starts_with("note"))
                            .unwrap_or("")
                    )),
                }
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// The 50k pair in `dir` (from `compara-gen-data`) with its header's last
/// name replaced by 6 MB of `n`, and for `both`, row 1,000's last cell by a
/// quoted field of 6 MB too, written as `{shape}_a.csv` and `{shape}_b.csv`.
fn long_name_pair(dir: &Path, shape: &str) -> [PathBuf; 2] {
    let name = vec![b'n'; 6 << 20];
    let field = [b"\"".as_slice(), &vec![b'x'; 6 << 20], b"\""].concat();
    ["a", "b"].map(|side| {
        let text = fs::read(dir.join(format!("50k_{side}.csv"))).expect("read");
        let mut lines: Vec<&[u8]> = text.split(|&c| c == b'\n').collect();
        let cut = |row: &[u8]| row.iter().rposition(|&c| c == b',').expect("cells") + 1;
        let header = [&lines[0][..cut(lines[0])], &name[..]].concat();
        lines[0] = &header;
        let long = [&lines[1000][..cut(lines[1000])], &field[..]].concat();
        if shape == "both" {
            lines[1000] = &long;
        }
        let path = dir.join(format!("{shape}_{side}.csv"));
        fs::write(&path, lines.join(&b'\n')).expect("write");
        path
    })
}

/// Both `sortmerge` sides read a 6 MB column name at once, and each pauses
/// 5 ms after every promise its reader keeps (the `promise-delay` feature),
/// so that mostly both have promised room for their headers before either
/// grows. The reader copies a header twice once it is read, as bytes and as
/// text; with room promised for one copy, the second aborted ("memory
/// allocation of 8388608 bytes failed"), on an ARM runner at 96 MB. Room for
/// one copy again, these 14 runs aborted 4 to 9 times in each of 10 tries
/// paused, and 0 to 4 unpaused (x86, 4 cores). A pause makes a run slower,
/// never wrong, so on a loaded runner too every run answers or is refused,
/// and none aborts or hangs. The runs share four threads, 3 s in all idle
/// and 5 s beside four busy loops.
#[cfg(feature = "promise-delay")]
#[test]
fn a_long_column_name_read_by_both_sortmerge_sides_at_once_is_not_aborted() {
    let dir =
        std::env::temp_dir().join(format!("compara-oom-names-at-once-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "50k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let pairs = ["name", "both"].map(|shape| (shape, long_name_pair(&dir, shape)));
    let runs: Vec<_> = pairs
        .iter()
        .flat_map(|(shape, sides)| {
            (80..=92)
                .step_by(2)
                .map(move |cap_mb| (*shape, sides, cap_mb))
        })
        .collect();
    let next = AtomicUsize::new(0);
    let failed: Vec<String> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    let mut failed = Vec::new();
                    while let Some(&(shape, sides, cap_mb)) =
                        runs.get(next.fetch_add(1, Ordering::Relaxed))
                    {
                        let report = dir.join(format!("{shape}-{cap_mb}.html"));
                        let run = run_script_with(
                            cap_mb * 1024,
                            &[("COMPARA_TEST_PROMISE_DELAY_MS", "5")],
                            &sides[0],
                            &sides[1],
                            &format!("--engine sortmerge --threads 4 -o {}", report.display()),
                        );
                        match run.code {
                            Some(0 | 1) => {}
                            Some(2) if run.stderr.contains("out of memory") => {}
                            _ => failed.push(format!(
                                "{shape}, {cap_mb} MB: exit {:?}{}: {}",
                                run.code,
                                if run.hung { " (hung)" } else { "" },
                                run.stderr
                                    .lines()
                                    .find(|l| !l.starts_with("note"))
                                    .unwrap_or("")
                            )),
                        }
                    }
                    failed
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().expect("worker"))
            .collect()
    });
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} of {} runs neither answered nor refused:\n{}",
        failed.len(),
        runs.len(),
        failed.join("\n")
    );
}

/// A 6 MB column name in an error, or as a JSON key, is refused or answered
/// under a heap limit, never aborted, and an error shows only its start. The
/// error that named it copied it whole: a missing key, an `-i` or `-c` name
/// in neither file, a name twice (12 MB), each aborted somewhere from 16 to
/// 64 MB. A key first met in a later object was read without a check, kept
/// by the JSON parser without one, and decoded in every row that wrote it
/// with an escape; one in the first object was spelled in every piece of
/// the file. Those aborted from 4 to 64 MB.
#[test]
fn a_long_column_name_in_an_error_or_a_later_json_key_is_not_aborted() {
    let dir = std::env::temp_dir().join(format!("compara-oom-name-shown-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "50k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let long = "n".repeat(6 << 20);
    for side in ["a", "b"] {
        let text = fs::read_to_string(dir.join(format!("50k_{side}.csv"))).expect("read");
        let mut lines: Vec<&str> = text.lines().collect();
        let names: Vec<&str> = lines[0].split(',').collect();
        // One name among the twelve an error lists, then a second of it.
        let mut early = names.clone();
        early[4] = &long;
        let mut twice = early.clone();
        twice[9] = &long;
        let rows = lines.split_off(1);
        for (stem, header) in [("early", &early), ("twice", &twice)] {
            let text = format!("{}\n{}\n", header.join(","), rows.join("\n"));
            fs::write(dir.join(format!("{stem}_{side}.csv")), text).expect("write");
        }
        // The same rows as objects, the 1,000th or the first with one more
        // key, as written and with an escape.
        let plain = format!("\"{long}\"");
        let escaped = format!("\"\\u006e{}\"", &long[1..]);
        for (stem, key, at) in [
            ("late", &plain, 1000),
            ("late_esc", &escaped, 1000),
            ("first", &plain, 0),
            ("first_esc", &escaped, 0),
        ] {
            let mut out = String::new();
            for (i, row) in rows.iter().enumerate() {
                out.push('{');
                for (n, (name, value)) in names.iter().zip(row.split(',')).enumerate() {
                    if n > 0 {
                        out.push(',');
                    }
                    out.push_str(&format!("\"{name}\":\"{value}\""));
                }
                if i == at {
                    out.push_str(&format!(",{key}:\"v\""));
                }
                out.push_str("}\n");
            }
            fs::write(dir.join(format!("{stem}_{side}.ndjson")), out).expect("write");
        }
    }
    let pair = |stem: &str, ext: &str| {
        format!(
            "{} {}",
            dir.join(format!("{stem}_a.{ext}")).display(),
            dir.join(format!("{stem}_b.{ext}")).display()
        )
    };
    let report = dir.join("r.html");
    let mut cases = Vec::new();
    for flags in ["-k nosuch", "-k txn_id -i nosuch", "-k txn_id -c nosuch"] {
        cases.push((format!("{} {flags}", pair("early", "csv")), "csv"));
    }
    cases.push((format!("{} -k txn_id", pair("twice", "csv")), "csv"));
    for stem in ["late", "late_esc", "first", "first_esc"] {
        cases.push((
            format!("{} -k txn_id -o {}", pair(stem, "ndjson"), report.display()),
            "json",
        ));
    }
    let mut failed = Vec::new();
    for (args, kind) in &cases {
        let (engines, caps): (&[&str], &[usize]) = if *kind == "csv" {
            (&["turbo", "sortmerge", "native"], &[8, 16, 24, 32, 48, 64])
        } else {
            (&["turbo"], &[4, 8, 12, 16, 32, 40, 48])
        };
        for engine in engines {
            for &cap_mb in caps {
                let run = run_compare(
                    cap_mb * 1024,
                    &[],
                    &format!("{args} --engine {engine} --threads 4"),
                );
                let said = run
                    .stderr
                    .lines()
                    .find(|l| !l.starts_with("note"))
                    .unwrap_or("");
                match run.code {
                    // An error shows a long name's start, not the name.
                    Some(0..=2) if run.stderr.len() > 4096 => failed.push(format!(
                        "{args}, {engine}, {cap_mb} MB: {} bytes of error",
                        run.stderr.len()
                    )),
                    Some(0 | 1) => {}
                    Some(2)
                        if *kind == "csv" || said.contains("needs") || said.contains("keys") => {}
                    _ => failed.push(format!(
                        "{args}, {engine}, {cap_mb} MB: exit {:?}{}: {said}",
                        run.code,
                        if run.hung { " (hung)" } else { "" },
                    )),
                }
            }
        }
    }
    // With room, each CSV case's error is the one about its names, cut short.
    for (args, kind) in &cases {
        if *kind == "csv" {
            let run = run_compare(1 << 30, &[], args);
            // Quoted where the message quotes names.
            let cut = format!("… ({} bytes)", long.len());
            let shown = [
                format!("{}{cut}", &long[..64]),
                format!("\"{}\"{cut}", &long[..64]),
            ];
            if run.code != Some(2)
                || !shown.iter().any(|s| run.stderr.contains(s))
                || run.stderr.len() > 1024
            {
                failed.push(format!(
                    "{args}, no limit: exit {:?}, {} bytes: {}",
                    run.code,
                    run.stderr.len(),
                    &run.stderr[..run.stderr.len().min(300)]
                ));
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused in a few lines:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A CSV pair with one field of 6 MB, compared by `sortmerge` near its heap
/// limit, is refused with what ran out, its size and the limit. The long row
/// is spilled with the rest and read back from its sorted run, and that read
/// grew its buffer through `read_to_end`, whose refusal is a bare
/// `io::ErrorKind::OutOfMemory`: "error: the sortmerge engine failed: out of
/// memory", with no size, no limit and nothing to do about it, at 48 to 60
/// MB in every run, and at 112 MB now and then with a 6 MB column name too.
#[test]
fn a_long_row_read_back_from_a_sorted_run_is_refused_with_its_size() {
    let dir = std::env::temp_dir().join(format!("compara-oom-run-row-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let made = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args(["--rows", "50k", "--out-dir"])
        .arg(&dir)
        .output()
        .expect("gen-data");
    assert!(made.status.success(), "{made:?}");
    let report = dir.join("r.html");
    let name = vec![b'n'; 6 << 20];
    let field = [b"\"".as_slice(), &vec![b'x'; 6 << 20], b"\""].concat();
    let mut failed = Vec::new();
    for (shape, caps_mb) in [
        ("long", &[44, 48, 52, 56, 60][..]),
        ("both", &[104, 112, 120][..]),
    ] {
        let mut sides = Vec::new();
        for side in ["a", "b"] {
            let text = fs::read(dir.join(format!("50k_{side}.csv"))).expect("read");
            let mut lines: Vec<&[u8]> = text.split(|&c| c == b'\n').collect();
            // Row 1,000's last cell is replaced, and for `both`, the
            // header's last name too.
            let cut = |row: &[u8]| row.iter().rposition(|&c| c == b',').expect("cells") + 1;
            let header = [&lines[0][..cut(lines[0])], &name[..]].concat();
            if shape == "both" {
                lines[0] = &header;
            }
            let long = [&lines[1000][..cut(lines[1000])], &field[..]].concat();
            lines[1000] = &long;
            let path = dir.join(format!("{shape}_{side}.csv"));
            fs::write(&path, lines.join(&b'\n')).expect("write");
            sides.push(path);
        }
        for &cap_mb in caps_mb {
            let run = run_script(
                cap_mb * 1024,
                &sides[0],
                &sides[1],
                &format!("--engine sortmerge --threads 4 -o {}", report.display()),
            );
            let said = run
                .stderr
                .lines()
                .find(|l| !l.starts_with("note"))
                .unwrap_or("");
            match run.code {
                Some(0 | 1) => {}
                Some(2) if said.contains(" needs ") && said.contains("this process may use") => {}
                _ => failed.push(format!(
                    "{shape}, {cap_mb} MB: exit {:?}{}: {said}",
                    run.code,
                    if run.hung { " (hung)" } else { "" },
                )),
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor said what ran out and the limit:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A CSV pair of 20,000 or 100,000 columns is compared or refused under a
/// heap limit, by every engine. What each engine keeps a column of (the
/// header's names, the sets and lookups that resolve them, the parser's map,
/// a row's fields, the tallies) grew with no failure path: at 100,000
/// columns `turbo` aborted at 4-12 MB reading the header ("memory allocation
/// of 3145728 bytes failed"), and every engine at 16-20 MB resolving the
/// columns, `native` and `sortmerge` copying the header, `auto` and
/// `sortmerge` at 40-52 MB in the merge's tallies; at 20,000, `turbo` at
/// 4 MB resolving them.
#[test]
fn a_header_of_a_hundred_thousand_columns_is_refused_not_aborted() {
    let dir = std::env::temp_dir().join(format!("compara-oom-wide-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let report = dir.join("r.html");
    let mut failed = Vec::new();
    for width in [20_000, 100_000] {
        let names: Vec<String> = (0..width).map(|i| format!("c{i}")).collect();
        let blanks = ",".repeat(width - 1);
        let mut sides = Vec::new();
        for (side, last) in [("a", "x"), ("b", "y")] {
            let mut text = format!("account_id,txn_id,{}\n", names.join(","));
            for row in 0..16 {
                let value = if row % 3 == 0 { last } else { "x" };
                text.push_str(&format!("{row},{row},{blanks}{value}\n"));
            }
            let path = dir.join(format!("w{width}_{side}.csv"));
            fs::write(&path, text).expect("write");
            sides.push(path);
        }
        for engine in ["turbo", "native", "sortmerge", "auto"] {
            for cap_mb in [4, 8, 12, 16, 20, 28, 32, 40, 48, 52] {
                let run = run_script(
                    cap_mb * 1024,
                    &sides[0],
                    &sides[1],
                    &format!("--engine {engine} --threads 4 -o {}", report.display()),
                );
                match run.code {
                    Some(0 | 1) => {}
                    // Out of memory, saying what needed the room.
                    Some(2) if run.stderr.contains("needs") => {}
                    _ => failed.push(format!(
                        "{width}, {engine}, {cap_mb} MB: exit {:?}{}: {}",
                        run.code,
                        if run.hung { " (hung)" } else { "" },
                        run.stderr
                            .lines()
                            .find(|l| !l.starts_with("note"))
                            .unwrap_or("")
                    )),
                }
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// Two JSON files of 100,000 columns, one object a line and one array on one
/// line, are compared or refused under a heap limit. Their names are most of
/// what they take, and the estimate counted none: 25 MB where a run takes 44
/// and more. At twice that its threads started as they do far from a limit,
/// with no look at the room, and at 56 to 69 MB one run in six ended in
/// "failed to allocate an alternative stack" (exit 134).
#[test]
fn a_hundred_thousand_columns_of_json_are_compared_or_refused() {
    let dir = std::env::temp_dir().join(format!("compara-oom-wjson-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let object = |row: usize, last: &str| {
        let members: Vec<String> = (0..100_000)
            .map(|c| format!("\"c{c}\":\"{}\"", if c == 99_999 { last } else { "" }))
            .collect();
        format!(
            "{{\"account_id\":\"{row}\",\"txn_id\":\"{row}\",{}}}",
            members.join(",")
        )
    };
    let side = |last: &str| -> Vec<String> { (0..16).map(|row| object(row, last)).collect() };
    let (a, b) = (side("x"), side("y"));
    let (lines, array) = (
        |s: &[String]| s.join("\n"),
        |s: &[String]| format!("[{}]", s.join(",")),
    );
    let mut failed = Vec::new();
    for (name, texts) in [
        ("w.ndjson", [lines(&a), lines(&b)]),
        ("w.json", [array(&a), array(&b)]),
    ] {
        let paths = ["a", "b"].map(|side| dir.join(format!("{side}_{name}")));
        for (path, text) in paths.iter().zip(&texts) {
            fs::write(path, text).expect("write");
        }
        let args = format!(
            "--threads 4 --max-rows 5 -o {}",
            dir.join("r.html").display()
        );
        for cap_mb in (48..76).step_by(2) {
            for _ in 0..3 {
                let run = run_script(cap_mb * 1024, &paths[0], &paths[1], &args);
                match run.code {
                    Some(0 | 1) => {}
                    // Out of memory, saying what needed the room.
                    Some(2) if run.stderr.contains("needs") => {}
                    code => failed.push(format!("{name}, {cap_mb} MB: {code:?}: {}", run.stderr)),
                }
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// The `--json` summary of a 100,000-column table is written under a heap
/// limit that used to abort it. `summary()` built a `serde_json::Value` of
/// every column's four-key map before anything was printed: at `ulimit -d`
/// 96 MB the 100,000-column pair aborted under every engine in the same
/// place ("memory allocation of 632 bytes failed", exit 134) with none of
/// the 11 MB of JSON written. The summary is now streamed from the result,
/// and the same pair answers at 96 and 128 MB under every engine.
#[test]
fn a_json_summary_of_a_hundred_thousand_columns_is_written_not_aborted() {
    let dir = std::env::temp_dir().join(format!("compara-oom-json-wide-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    let width = 100_000;
    let names: Vec<String> = (0..width).map(|i| format!("c{i}")).collect();
    let blanks = ",".repeat(width - 1);
    let mut sides = Vec::new();
    for (side, last) in [("a", "x"), ("b", "y")] {
        let mut text = format!("account_id,txn_id,{}\n", names.join(","));
        for row in 0..16 {
            let value = if row % 3 == 0 { last } else { "x" };
            text.push_str(&format!("{row},{row},{blanks}{value}\n"));
        }
        let path = dir.join(format!("w100000_{side}.csv"));
        fs::write(&path, text).expect("write");
        sides.push(path);
    }
    let summary = dir.join("s.json");
    let mut failed = Vec::new();
    for engine in ["turbo", "native", "sortmerge", "auto"] {
        for cap_mb in [96, 128] {
            let _ = fs::remove_file(&summary);
            let run = run_script(
                cap_mb * 1024,
                &sides[0],
                &sides[1],
                &format!("--engine {engine} --threads 4 --json {}", summary.display()),
            );
            let ok = match run.code {
                Some(1) => match fs::read_to_string(&summary) {
                    Ok(text) => match serde_json::from_str::<serde_json::Value>(&text) {
                        Ok(v) => {
                            let cols = v["columns"].as_array().map_or(0, Vec::len);
                            cols == width && v["counts"]["changed"].as_i64() == Some(6)
                        }
                        Err(_) => false,
                    },
                    Err(_) => false,
                },
                _ => false,
            };
            if !ok {
                failed.push(format!(
                    "{engine}, {cap_mb} MB: exit {:?}{}: {}",
                    run.code,
                    if run.hung { " (hung)" } else { "" },
                    run.stderr
                        .lines()
                        .find(|l| !l.starts_with("note"))
                        .unwrap_or("")
                ));
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither wrote the summary nor stayed inside the limit:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// Every engine compares or refuses a pair with a 1 MB value under a heap
/// limit of 2 to 16 MB: a quoted field of 1 MB, a row of a million empty
/// fields, a column name of 1 MB, and that name beside that field. The tests
/// above find the same aborts with 6 MB values over a wider band; this one
/// keeps both classes, the record and the header, under every engine in a
/// few seconds. Before records and names were checked, both classes
/// aborted here ("memory allocation of 1048576 bytes failed"): the quoted
/// field in `native` at 2-6 MB, the wide row in `native` at every limit and
/// in `sortmerge` at 12 and 16 MB, past the floor it refuses below, and the
/// name in every engine. Limits of 12 and 16 MB are here for `sortmerge`.
/// What each limited run is held to is the answer the same pair gets with
/// no limit, taken first, so a run under the limit may refuse but not answer
/// otherwise.
#[test]
fn a_value_of_a_megabyte_is_compared_or_refused_by_every_engine_at_a_few_megabytes() {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "compara-oom-mb-value-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir).expect("temp dir");
    let report = dir.join("r.html");
    let field = [b"\"".as_slice(), &vec![b'x'; 1 << 20], b"\""].concat();
    let commas = vec![b','; 1 << 20];
    let name = vec![b'n'; 1 << 20];
    let mut failed = Vec::new();
    for shape in ["long", "wide", "name", "both"] {
        let mut sides = Vec::new();
        for side in ["a", "b"] {
            let mut text = b"account_id,txn_id,amount,".to_vec();
            text.extend_from_slice(if matches!(shape, "name" | "both") {
                &name
            } else {
                b"note"
            });
            text.push(b'\n');
            for row in 0..64 {
                // One row in eight differs, so each pair has an answer to
                // keep, and row 32 holds the long value.
                let amount = if side == "b" && row % 8 == 0 { 1 } else { 0 };
                let note: &[u8] = match shape {
                    "long" | "both" if row == 32 => &field,
                    "wide" if row == 32 => &commas,
                    _ => b"x",
                };
                text.extend_from_slice(format!("a{},t{row},{amount},", row % 7).as_bytes());
                text.extend_from_slice(note);
                text.push(b'\n');
            }
            let path = dir.join(format!("{shape}_{side}.csv"));
            fs::write(&path, text).expect("write");
            sides.push(path);
        }
        for engine in ["turbo", "native", "sortmerge", "auto"] {
            let flags = format!("--engine {engine} --threads 4 -o {}", report.display());
            let free = run_script(64 << 20, &sides[0], &sides[1], &flags);
            if free.code != Some(1) {
                failed.push(format!(
                    "{shape}, {engine}, no limit: exit {:?}: {}",
                    free.code,
                    free.stderr.lines().next().unwrap_or("")
                ));
                continue;
            }
            for cap_mb in [2, 4, 6, 8, 12, 16] {
                let run = run_script(cap_mb * 1024, &sides[0], &sides[1], &flags);
                match run.code {
                    code if code == free.code => {}
                    // Out of memory, saying what needed the room.
                    Some(2) if run.stderr.contains("needs") => {}
                    _ => failed.push(format!(
                        "{shape}, {engine}, {cap_mb} MB: exit {:?}{}: {}",
                        run.code,
                        if run.hung { " (hung)" } else { "" },
                        run.stderr
                            .lines()
                            .find(|l| !l.starts_with("note"))
                            .unwrap_or("")
                    )),
                }
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(
        failed.is_empty(),
        "{} runs neither answered as without a limit nor refused:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// Under `auto`, a pair `turbo` runs out on is handed to `sortmerge`, and
/// whether that answers under a heap limit does not depend on which thread
/// freed what first. It did: the C library maps a block on its own only from
/// the size of the largest mapped block freed so far, so after `turbo` freed
/// its lists, `sortmerge`'s growing buffers of a few megabytes were stretches
/// of the shared heap or mappings of their own as the threads' frees fell.
/// This pair (4,000 rows of four 1 KB cells, every row changed, a report and
/// an export, 4 threads) needed 79.5 MB, and was still refused in about one
/// run in fifty up to 14 MB above that (7 of 60 at 86 MB); with the size
/// kept, it answers from 67.8 MB. 76 MB is 8 MB above that, and below where
/// any run answered before.
#[test]
fn a_pair_handed_to_sortmerge_answers_every_run_with_room_to_spare() {
    let dir = std::env::temp_dir().join(format!("compara-oom-edge-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    for (side, fill) in [("a", 'a'), ("b", 'b')] {
        let mut text = String::from("id,v,w,x,y\n");
        for i in 0..4_000 {
            let cell = format!("{i}{}", fill.to_string().repeat(1_000));
            text.push_str(&format!("K-{i:05},{cell},{cell},{cell},{cell}\n"));
        }
        fs::write(dir.join(format!("{side}.csv")), text).expect("write");
    }
    let mut failed = Vec::new();
    for round in 0..6 {
        let out = dir.join(format!("out{round}"));
        fs::create_dir_all(&out).expect("output dir");
        let script = format!(
            "ulimit -d {}; exec {} compare {} {} -k id --engine auto --threads 4 -o {} --export-dir {}",
            76 * 1024,
            env!("CARGO_BIN_EXE_compara"),
            dir.join("a.csv").display(),
            dir.join("b.csv").display(),
            out.join("r.html").display(),
            out.join("x").display(),
        );
        let run = Command::new("bash")
            .arg("-c")
            .arg(&script)
            .env("COMPARA_CONTAIN", "0")
            .output()
            .expect("bash");
        let err = String::from_utf8_lossy(&run.stderr);
        let handed = err.contains("comparing with the sortmerge engine");
        if run.status.code() != Some(1) || !handed {
            failed.push(format!(
                "round {round}: exit {:?}, handed to sortmerge: {handed}: {}",
                run.status.code(),
                err.lines().find(|l| l.starts_with("error")).unwrap_or("")
            ));
        }
        let _ = fs::remove_dir_all(&out);
    }
    let _ = fs::remove_dir_all(&dir);
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

/// Ten thousand names under `ignore` in a profile, or after `-i`, in the
/// order they are met: the text they are read from, the list, the copy the
/// readers look names up in, and the refusal, which repeated them all. Each
/// was taken unchecked, and the run ended on signal 6 at a heap limit the
/// same pair is compared under without them.
#[test]
fn a_long_list_of_names_is_taken_with_checks_and_refused_in_a_few_words() {
    const NAMES: usize = 10_000;
    let fx = Fixture::new();
    let pair = ["a", "b"].map(|side| {
        let path = fx.dir.join(format!("{side}.csv"));
        fs::write(&path, format!("id,v\n1,{side}\n")).expect("a file");
        path
    });
    let names = |of: &dyn Fn(usize) -> String, between: &str| {
        let names: Vec<String> = (0..NAMES).map(of).collect();
        names.join(between)
    };
    let profile = |file: &str, list: String| {
        let path = fx.dir.join(file);
        let text = format!("[profiles.p]\nkey = \"id\"\nignore = {list}\n");
        fs::write(&path, text).expect("a profile");
        vec!["--config".into(), path.display().to_string()]
    };
    let quoted = |i| format!("\"unknown_{i:05}\"");
    let cases: [(&str, Vec<String>, bool); 5] = [
        (
            "a profile's list on one line",
            profile("line.toml", format!("[{}]", names(&quoted, ", "))),
            false,
        ),
        (
            "a profile's list on many",
            profile("lines.toml", format!("[\n{},\n]", names(&quoted, ",\n"))),
            false,
        ),
        (
            "a column the files have, named again and again",
            profile("known.toml", format!("[{}]", names(&|_| "'v'".into(), ","))),
            true,
        ),
        (
            "one name as long as the file",
            profile("long.toml", format!("'{}'", "x".repeat(1_000_000))),
            false,
        ),
        (
            "a list on the command line",
            vec!["-i".into(), names(&|i| format!("u{i:05}"), ",")],
            false,
        ),
    ];
    let mut ended = Vec::new();
    for (case, args, known) in &cases {
        let by_key = args[0] == "-i";
        for kb in (2_560..=8_192).step_by(256) {
            let out = Command::new("sh")
                .arg("-c")
                .arg(format!("ulimit -d {kb}; exec \"$0\" \"$@\""))
                .arg(env!("CARGO_BIN_EXE_compara"))
                .arg("compare")
                .args(&pair)
                .args(["--threads", "1"])
                .args(if by_key { ["-k", "id"] } else { ["-p", "p"] })
                .args(args)
                .env("COMPARA_CONTAIN", "0")
                .env_remove("COMPARA_MEMORY")
                .output()
                .expect("compara runs");
            let said = String::from_utf8_lossy(&out.stderr);
            let start: String = said.chars().take(200).collect();
            match out.status.code() {
                Some(0) if *known => {}
                Some(2) if said.contains("out of memory") => {}
                Some(2) if !known && said.contains("present in neither file") => {}
                other => ended.push(format!("{case} at {kb} KB: {other:?}, {start}")),
            }
            assert!(said.len() < 2_000, "{} bytes: {start}", said.len());
        }
    }
    assert!(ended.is_empty(), "{}", ended.join("\n"));
}
