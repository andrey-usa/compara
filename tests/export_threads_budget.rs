//! An export of two Parquet files under `auto` and a stated budget, at any
//! number of threads: a refusal names a `--memory` that answers, and the run
//! that answers there holds no more than that.
//!
//! The export's files are encoded in blocks on every thread and written a
//! wave of blocks at a time. A block was 8,192 rows, so at 32 threads a wave
//! was every block of the 200,000-row pair's changed file, 65 MB that the
//! budget did not count: at the `--memory` named, the run held more than it,
//! and under a heap limit of as much it was refused. And the budget a
//! refusal named was weighed with the run's own choice of keeping the
//! compared columns for the export, not the named budget's: at 16 threads
//! `--memory 240M` named one that was refused once more.
//!
//! The threads were counted an arena each from twice what the run holds,
//! where the command line keeps one shared up to twice its estimate of the
//! run: at 16 threads, budgets from 195 to 258 MB were refused, naming 263
//! MB, though the run held 162 MB with one arena.

use std::path::{Path, PathBuf};
use std::process::Command;

use compara::gendata::{Compression, Format, generate_as};

/// A directory of its own, named for `test`, with gen-data's 200,000-row
/// Parquet files of seeds 7 (A) and 8 (B): every cell of every matched row
/// changed, 200 rows added and 200 removed.
fn pair(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "compara-export-threads-{test}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory");
    // gen-data writes a pair a seed; A is seed 7's first file, B seed 8's
    // second.
    for (seed, a, b) in [
        (7, "a.parquet", "spare_b.parquet"),
        (8, "spare_a.parquet", "b.parquet"),
    ] {
        let (a, b) = (dir.join(a), dir.join(b));
        generate_as(200_000, &a, &b, seed, Format::Parquet, Compression::None).expect("a fixture");
    }
    for spare in ["spare_a.parquet", "spare_b.parquet"] {
        std::fs::remove_file(dir.join(spare)).expect("a spare file");
    }
    dir
}

/// The exit code and standard error of `compare` on the pair, exporting into
/// `out`, on `threads` threads under `memory`.
fn run(dir: &Path, threads: &str, memory: &str) -> (i32, String) {
    let out = dir.join("out");
    let _ = std::fs::remove_dir_all(&out);
    let ran = Command::new(env!("CARGO_BIN_EXE_compara"))
        .arg("compare")
        .arg(dir.join("a.parquet"))
        .arg(dir.join("b.parquet"))
        .args([
            "-k",
            "account_id,txn_id",
            "--engine",
            "auto",
            "--export-dir",
        ])
        .arg(&out)
        .args(["--threads", threads, "--memory", memory])
        .env("COMPARA_CONTAIN", "0")
        .env_remove("COMPARA_MEMORY")
        .output()
        .expect("compara runs");
    (
        ran.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&ran.stderr).into_owned(),
    )
}

/// The `--memory` value after "give `--memory " in a refusal.
fn named_memory(said: &str) -> Option<String> {
    let at = said.find("`--memory ")? + "`--memory ".len();
    said[at..].split('`').next().map(str::to_string)
}

#[test]
fn a_parquet_export_names_a_budget_that_answers_at_any_threads() {
    let dir = pair("named");
    for threads in ["32", "16", "4", "1"] {
        // From a budget that holds nothing, and from one past the run's floor
        // that leaves out what the export's rows take where the threads are
        // counted an arena each.
        for start in ["1M", "240M"] {
            // The refusal before the reading names the floor; the one weighed
            // once every column is compared names what holds the rows too.
            let mut from = start.to_string();
            let (mut code, mut said) = run(&dir, threads, &from);
            while code == 2 && said.contains("comparing these files needs about") {
                let line = said.lines().find(|l| l.starts_with("error:")).unwrap();
                from = named_memory(line).unwrap_or_else(|| panic!("{line}"));
                (code, said) = run(&dir, threads, &from);
            }
            if code == 1 {
                continue;
            }
            let case = format!("{threads} threads from --memory {start}, at {from}");
            assert_eq!(code, 2, "{case}: {said}");
            let line = said.lines().find(|l| l.starts_with("error:")).unwrap();
            assert!(line.contains("the export's rows need"), "{case}: {line}");
            let memory = named_memory(line).unwrap_or_else(|| panic!("{case}: {line}"));
            // A library call weighs what the command line weighs.
            let mut opt = compara::options::Options::with_key(["account_id", "txn_id"]);
            opt.engine = "auto".to_string();
            opt.threads = Some(threads.parse().expect("a thread count"));
            opt.memory = compara::memory::parse_size(&from);
            opt.row_lists = false;
            opt.export_dir = Some(dir.join("out").to_string_lossy().into_owned());
            let Err(err) =
                compara::engine::compare(&dir.join("a.parquet"), &dir.join("b.parquet"), &mut opt)
            else {
                panic!("{case}: answered in a library call");
            };
            assert_eq!(format!("error: {err}"), line, "{case}");
            let (code, again) = run(&dir, threads, &memory);
            assert_eq!(code, 1, "{case}, at the named --memory {memory}: {again}");
            // Under a heap limit of the budget named, the run holds no more.
            #[cfg(target_os = "linux")]
            {
                let mb: u64 = memory.trim_end_matches('M').parse().expect("a named size");
                let _ = std::fs::remove_dir_all(dir.join("out"));
                let ran = Command::new("sh")
                    .arg("-c")
                    .arg(format!(
                        "ulimit -d {}; exec \"$0\" compare \"$1\" \"$2\" -k account_id,txn_id \
                         --engine auto --export-dir \"$3\" --threads {threads} --memory {memory}",
                        mb * 1024
                    ))
                    .arg(env!("CARGO_BIN_EXE_compara"))
                    .arg(dir.join("a.parquet"))
                    .arg(dir.join("b.parquet"))
                    .arg(dir.join("out"))
                    .env("COMPARA_CONTAIN", "0")
                    .env_remove("COMPARA_MEMORY")
                    .output()
                    .expect("compara runs");
                assert_eq!(
                    ran.status.code(),
                    Some(1),
                    "{case}, at {memory} under a heap limit of as much: {}",
                    String::from_utf8_lossy(&ran.stderr)
                );
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The library call's answer under the same options as [`run`].
fn library(dir: &Path, threads: usize, memory: &str) -> compara::Result<compara::CompareResult> {
    let mut opt = compara::options::Options::with_key(["account_id", "txn_id"]);
    opt.engine = "auto".to_string();
    opt.threads = Some(threads);
    opt.memory = compara::memory::parse_size(memory);
    opt.row_lists = false;
    opt.export_dir = Some(dir.join("out").to_string_lossy().into_owned());
    compara::engine::compare(&dir.join("a.parquet"), &dir.join("b.parquet"), &mut opt)
}

#[test]
fn a_budget_under_which_the_arenas_are_shared_counts_its_threads_so() {
    let dir = pair("shared");
    // At 16 threads the command line keeps one arena for every thread under
    // twice its estimate of the run, about 1 GB; the run holds about 162 MB.
    for memory in ["215M", "240M", "258M"] {
        let (code, said) = run(&dir, "16", memory);
        assert_eq!(code, 1, "16 threads at --memory {memory}: {said}");
        let answered = library(&dir, 16, memory);
        assert!(
            answered.is_ok(),
            "16 threads at --memory {memory}, a library call: {:?}",
            answered.err()
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}
