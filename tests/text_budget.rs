//! A stated budget (`--memory`, `COMPARA_MEMORY`) holds two text files under
//! `turbo`, and under `auto`, which gives them to it: what the run needs for
//! them -- both files' key indexes, the program's own and its threads -- is
//! weighed before they are read, from counts alone, and a pair the budget
//! cannot hold is refused, naming a `--memory` that answers. The decision is
//! the same on every system, on every run, and in a library call. Before,
//! any budget was taken and the indexes held regardless.

use std::path::{Path, PathBuf};
use std::process::Command;

use compara::gendata::{Compression, Format, generate_as};

/// A pair of `rows` rows a side in `format`, in a directory of its own.
fn pair(name: &str, rows: i64, format: Format, ext: &str) -> (PathBuf, PathBuf, PathBuf) {
    let dir =
        std::env::temp_dir().join(format!("compara-text-budget-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let (a, b) = (dir.join(format!("a.{ext}")), dir.join(format!("b.{ext}")));
    generate_as(rows, &a, &b, 7, format, Compression::None).expect("a fixture");
    (dir, a, b)
}

/// The exit code and standard error of `compare` on `a` and `b`, with `args`.
fn run(a: &Path, b: &Path, args: &[&str]) -> (i32, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_compara"))
        .arg("compare")
        .arg(a)
        .arg(b)
        .args(["-k", "account_id,txn_id"])
        .args(args)
        .env("COMPARA_CONTAIN", "0")
        .env_remove("COMPARA_MEMORY")
        .output()
        .expect("compara runs");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// The `--memory` value after "give `--memory " in a refusal.
fn named_memory(said: &str) -> Option<&str> {
    let at = said.find("`--memory ")? + "`--memory ".len();
    said[at..].split('`').next()
}

#[test]
fn a_text_pair_is_held_to_a_stated_budget_or_refused() {
    for (format, ext) in [(Format::Csv, "csv"), (Format::Ndjson, "ndjson")] {
        let (dir, a, b) = pair(&format!("held-{ext}"), 50_000, format, ext);
        for engine in ["turbo", "auto"] {
            for threads in ["1", "16"] {
                let case = format!("{ext}, {engine}, {threads} threads");
                let at = |memory: &str| {
                    run(
                        &a,
                        &b,
                        &["--engine", engine, "--threads", threads, "--memory", memory],
                    )
                };
                let (code, said) = at("1M");
                assert_eq!(code, 2, "{case}: answered under 1M: {said}");
                let line = said.lines().find(|l| l.starts_with("error:")).unwrap();
                assert!(line.contains("key indexes"), "{case}: {line}");
                // Said as what the budget asks for, not as an engine failing.
                assert!(!line.contains("engine failed"), "{case}: {line}");
                let memory = named_memory(line).unwrap_or_else(|| panic!("{case}: {line}"));
                let (code, again) = at(memory);
                assert_eq!(code, 1, "{case} at the named --memory {memory}: {again}");
                #[cfg(target_os = "linux")]
                {
                    let mb: u64 = memory.trim_end_matches('M').parse().expect("a named size");
                    let out = Command::new("sh")
                        .arg("-c")
                        .arg(format!(
                            "ulimit -d {}; exec \"$0\" compare \"$1\" \"$2\" -k \
                             account_id,txn_id --threads {threads} --engine {engine} \
                             --memory {memory}",
                            mb * 1024
                        ))
                        .arg(env!("CARGO_BIN_EXE_compara"))
                        .arg(&a)
                        .arg(&b)
                        .env("COMPARA_CONTAIN", "0")
                        .env_remove("COMPARA_MEMORY")
                        .output()
                        .expect("compara runs");
                    assert_eq!(
                        out.status.code(),
                        Some(1),
                        "{case} at {memory} under a heap limit of as much: {}",
                        String::from_utf8_lossy(&out.stderr)
                    );
                }
            }
        }
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn a_text_pair_s_refusal_is_the_same_on_every_run_and_in_a_library_call() {
    let (dir, a, b) = pair("same", 50_000, Format::Csv, "csv");
    let args = ["--engine", "turbo", "--threads", "4", "--memory", "2M"];
    let runs: Vec<(i32, String)> = (0..3).map(|_| run(&a, &b, &args)).collect();
    assert_eq!(runs[0].0, 2, "{}", runs[0].1);
    for again in &runs[1..] {
        assert_eq!(again, &runs[0]);
    }
    let line = runs[0].1.lines().find(|l| l.starts_with("error:")).unwrap();
    let memory = named_memory(line).expect("a named --memory");

    // The same budget given by the environment says how to give it there.
    let out = Command::new(env!("CARGO_BIN_EXE_compara"))
        .arg("compare")
        .arg(&a)
        .arg(&b)
        .args([
            "-k",
            "account_id,txn_id",
            "--engine",
            "turbo",
            "--threads",
            "4",
        ])
        .env("COMPARA_CONTAIN", "0")
        .env("COMPARA_MEMORY", "2M")
        .output()
        .expect("compara runs");
    let said = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{said}");
    assert!(
        said.contains(&format!("`COMPARA_MEMORY={memory}`")),
        "{said}"
    );

    // A library call weighs what the command line weighs.
    let mut opt = compara::options::Options::with_key(["account_id", "txn_id"]);
    opt.engine = "turbo".to_string();
    opt.threads = Some(4);
    opt.memory = compara::memory::parse_size("2M");
    opt.row_lists = false;
    let Err(err) = compara::engine::compare(&a, &b, &mut opt) else {
        panic!("answered under 2M in a library call");
    };
    assert_eq!(format!("error: {err}"), line);
    let _ = std::fs::remove_dir_all(&dir);
}
