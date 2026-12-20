//! An export under a stated budget (`--memory`, `COMPARA_MEMORY`): the
//! refusal before the files are read names a `--memory` that answers, not one
//! the export then refuses again. Every changed row's keys, which the export
//! holds while it orders them, are not known before the join; the budget
//! named holds as many as the smaller file has rows, from counts alone, so
//! the same files, budget and threads name the same `--memory` on every
//! system. Before, the first refusal left them out, and its `--memory` was
//! refused once more for the export's rows.

use std::path::{Path, PathBuf};
use std::process::Command;

use compara::gendata::{Compression, Format, generate_as};

/// A directory of its own, with gen-data's 50,000-row pair (every row
/// changed) as CSV, newline-delimited JSON and Parquet.
fn pairs() -> PathBuf {
    let dir = std::env::temp_dir().join(format!("compara-export-budget-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory");
    for (format, ext) in [
        (Format::Csv, "csv"),
        (Format::Ndjson, "ndjson"),
        (Format::Parquet, "parquet"),
    ] {
        let (a, b) = (dir.join(format!("a.{ext}")), dir.join(format!("b.{ext}")));
        generate_as(50_000, &a, &b, 7, format, Compression::None).expect("a fixture");
    }
    dir
}

/// The exit code and standard error of `compare` on `a` and `b`, exporting
/// into `out`, with `args`.
fn run(a: &Path, b: &Path, out: &Path, args: &[&str]) -> (i32, String) {
    let _ = std::fs::remove_dir_all(out);
    let ran = Command::new(env!("CARGO_BIN_EXE_compara"))
        .arg("compare")
        .arg(a)
        .arg(b)
        .args(["-k", "account_id,txn_id", "--export-dir"])
        .arg(out)
        .args(args)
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
fn named_memory(said: &str) -> Option<&str> {
    let at = said.find("`--memory ")? + "`--memory ".len();
    said[at..].split('`').next()
}

#[test]
fn an_export_s_first_refusal_names_a_budget_that_answers() {
    let dir = pairs();
    let out = dir.join("out");
    // Two Parquet files under `auto` go to the columnar path, whose own
    // refusals are not weighed before the reading.
    let cases = [
        ("csv", "csv", "turbo"),
        ("csv", "csv", "auto"),
        ("ndjson", "ndjson", "turbo"),
        ("ndjson", "ndjson", "auto"),
        ("parquet", "parquet", "turbo"),
        ("parquet", "csv", "turbo"),
        ("csv", "parquet", "auto"),
    ];
    for (a_ext, b_ext, engine) in cases {
        let (a, b) = (
            dir.join(format!("a.{a_ext}")),
            dir.join(format!("b.{b_ext}")),
        );
        for threads in ["1", "16"] {
            let case = format!("{a_ext} against {b_ext}, {engine}, {threads} threads");
            let at = |memory: &str| {
                run(
                    &a,
                    &b,
                    &out,
                    &["--engine", engine, "--threads", threads, "--memory", memory],
                )
            };
            let (code, said) = at("1M");
            assert_eq!(code, 2, "{case}: answered under 1M: {said}");
            let line = said.lines().find(|l| l.starts_with("error:")).unwrap();
            // A library call weighs what the command line weighs.
            let mut opt = compara::options::Options::with_key(["account_id", "txn_id"]);
            opt.engine = engine.to_string();
            opt.threads = Some(threads.parse().expect("a thread count"));
            opt.memory = compara::memory::parse_size("1M");
            opt.row_lists = false;
            opt.export_dir = Some(out.to_string_lossy().into_owned());
            let Err(err) = compara::engine::compare(&a, &b, &mut opt) else {
                panic!("{case}: answered under 1M in a library call");
            };
            assert_eq!(format!("error: {err}"), line, "{case}");
            let memory = named_memory(line).unwrap_or_else(|| panic!("{case}: {line}"));
            let (code, again) = at(memory);
            assert_eq!(code, 1, "{case} at the named --memory {memory}: {again}");
            // And it says what that budget holds.
            assert!(line.contains("changed rows' keys"), "{case}: {line}");
            #[cfg(target_os = "linux")]
            {
                let mb: u64 = memory.trim_end_matches('M').parse().expect("a named size");
                let _ = std::fs::remove_dir_all(&out);
                let ran = Command::new("sh")
                    .arg("-c")
                    .arg(format!(
                        "ulimit -d {}; exec \"$0\" compare \"$1\" \"$2\" -k account_id,txn_id \
                         --export-dir \"$3\" --threads {threads} --engine {engine} \
                         --memory {memory}",
                        mb * 1024
                    ))
                    .arg(env!("CARGO_BIN_EXE_compara"))
                    .arg(&a)
                    .arg(&b)
                    .arg(&out)
                    .env("COMPARA_CONTAIN", "0")
                    .env_remove("COMPARA_MEMORY")
                    .output()
                    .expect("compara runs");
                assert_eq!(
                    ran.status.code(),
                    Some(1),
                    "{case} at {memory} under a heap limit of as much: {}",
                    String::from_utf8_lossy(&ran.stderr)
                );
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
