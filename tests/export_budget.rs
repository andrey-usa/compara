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

/// The refusal also names what does where few rows differ, less than what
/// holds every row changed, and says for which pairs: a pair with 1 row in
/// 100 changed, added or removed answers under it, with a report too.
#[test]
fn a_refusal_names_a_smaller_budget_for_few_different_rows() {
    let dir = std::env::temp_dir().join(format!("compara-export-few-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let (a, b) = (dir.join("a.csv"), dir.join("b.csv"));
    generate_as(50_000, &a, &b, 7, Format::Csv, Compression::None).expect("a fixture");
    let pa = dir.join("a.parquet");
    let pb = dir.join("b.parquet");
    generate_as(50_000, &pa, &pb, 7, Format::Parquet, Compression::None).expect("a fixture");
    // Of every 300 rows, one is changed in its last column, one dropped, and
    // one is there again under a key of its own.
    let text = std::fs::read_to_string(&a).expect("the fixture");
    let mut few = String::with_capacity(text.len() + (1 << 16));
    for (i, line) in text.lines().enumerate() {
        match (i, i % 300) {
            (0, _) | (_, 3..) => few.push_str(line),
            (_, 0) => {
                few.push_str(line);
                few.push('x');
            }
            (_, 1) => continue,
            _ => few.push_str(&format!("{line}\nN{line}")),
        }
        few.push('\n');
    }
    std::fs::write(&b, few).expect("written");
    let (out, html) = (dir.join("out"), dir.join("r.html"));
    let html = html.to_str().expect("a UTF-8 path");
    for (a, kind) in [(&a, "csv"), (&pa, "parquet against csv")] {
        for threads in ["1", "16"] {
            for report in [&[][..], &["-o", html]] {
                let case = format!("{kind}, {threads} threads, {report:?}");
                let at = |memory: &str| {
                    let args = [
                        "--engine",
                        "turbo",
                        "--threads",
                        threads,
                        "--memory",
                        memory,
                    ];
                    run(a, &b, &out, &[&args[..], report].concat())
                };
                let (code, said) = at("1M");
                assert_eq!(code, 2, "{case}: answered under 1M: {said}");
                let every = named_memory(&said).unwrap_or_else(|| panic!("{case}: {said}"));
                let (_, rest) = said
                    .split_once(" or more, or ")
                    .unwrap_or_else(|| panic!("{case}: {said}"));
                assert!(
                    rest.contains("where at most 1 row in 100 differs"),
                    "{said}"
                );
                let few = named_memory(rest).unwrap_or_else(|| panic!("{case}: {said}"));
                let mb = |named: &str| named.trim_end_matches('M').parse::<u64>().expect("a size");
                assert!(mb(few) < mb(every), "{case}: {said}");
                let (code, again) = at(few);
                assert_eq!(code, 1, "{case} at the smaller --memory {few}: {again}");
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// An export of rows far longer than gen-data's holds no more than the budget
/// stated: a block of changed rows is cut by their text, and a row longer than
/// a block is counted. Cut by its number of cells, a block of these rows took
/// 60 MB under a 14 MB budget.
#[cfg(target_os = "linux")]
#[test]
fn an_export_of_long_rows_holds_the_budget_it_answers_under() {
    use std::io::Write as _;

    let dir = std::env::temp_dir().join(format!("compara-export-long-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let write = |name: &str, rows: usize, cells: usize, length: usize, last: char| {
        let path = dir.join(name);
        let file = std::fs::File::create(&path).expect("a fixture");
        let mut out = std::io::BufWriter::new(file);
        write!(out, "account_id,txn_id").expect("written");
        for c in 0..cells {
            write!(out, ",c{c}").expect("written");
        }
        for r in 0..rows {
            write!(out, "\n{r},{r}").expect("written");
            for _ in 0..cells {
                write!(out, ",{}{last}", "k".repeat(length)).expect("written");
            }
        }
        writeln!(out).expect("written");
        out.into_inner().expect("flushed");
        path
    };
    let out = dir.join("out");
    // Rows of 10 KB, and rows of 3 MB, each past a block.
    for (case, rows, cells, length) in [("long", 3_000, 20, 500), ("longest", 8, 3, 1_000_000)] {
        let a = write(&format!("{case}_a.csv"), rows, cells, length, 'a');
        let b = write(&format!("{case}_b.csv"), rows, cells, length, 'b');
        let (code, said) = run(&a, &b, &out, &["--engine", "turbo"]);
        assert_eq!(code, 1, "{case}: {said}");
        let want = std::fs::read(out.join("changed.csv")).expect("the export");
        for threads in ["1", "4"] {
            let case = format!("{case} rows, {threads} threads");
            // From a budget too small, the one each refusal names, until one
            // answers: a row past a block is known only once it is read.
            let mut memory = "5M".to_string();
            let args = |memory: &str| {
                [
                    "--engine",
                    "turbo",
                    "--threads",
                    threads,
                    "--memory",
                    memory,
                ]
                .map(String::from)
            };
            for _ in 0..4 {
                let args = args(&memory);
                let (code, said) = run(&a, &b, &out, &args.each_ref().map(String::as_str));
                if code == 1 {
                    break;
                }
                assert_eq!(code, 2, "{case}: {said}");
                assert!(!out.join("changed.csv").exists(), "{case}: {said}");
                memory = named_memory(&said)
                    .unwrap_or_else(|| panic!("{case}: {said}"))
                    .to_string();
            }
            let mb: u64 = memory.trim_end_matches('M').parse().expect("a named size");
            let _ = std::fs::remove_dir_all(&out);
            let ran = Command::new("sh")
                .arg("-c")
                .arg(format!("ulimit -d {}; exec \"$0\" \"$@\"", mb * 1024))
                .arg(env!("CARGO_BIN_EXE_compara"))
                .arg("compare")
                .args([&a, &b])
                .args(["-k", "account_id,txn_id", "--export-dir"])
                .arg(&out)
                .args(args(&memory))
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
            assert!(
                std::fs::read(out.join("changed.csv")).expect("the export") == want,
                "{case} at {memory}: another export than with no budget"
            );
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The first refusal of a pair of long rows names a budget that answers where
/// 1 row in 100 differs, whichever way it does, and says that the rows decide
/// once they are read; beside it a smaller one for a pair the export or the
/// report holds none or little of, which answers such a pair. Before, the
/// first counted no row the lists hold, and was refused again.
#[test]
fn a_first_refusal_counts_a_few_long_rows() {
    let dir = std::env::temp_dir().join(format!("compara-few-long-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let long = "k".repeat(1_000_000);
    // 40 rows, the 21st with another key or another cell where `how` says.
    let write = |name: &str, how: &str| {
        let mut text = String::new();
        let json = name.ends_with("ndjson");
        if !json {
            text.push_str("account_id,txn_id,v\n");
        }
        for r in 0..40 {
            let id = if r == 20 && how == "apart" { 99 } else { r };
            let cell = if r == 20 && how == "changed" {
                "z"
            } else {
                "y"
            };
            text.push_str(&if json {
                format!("{{\"account_id\":\"{id}\",\"txn_id\":\"{id}\",\"v\":\"{long}{cell}\"}}\n")
            } else {
                format!("{id},{id},{long}{cell}\n")
            });
        }
        let path = dir.join(name);
        std::fs::write(&path, text).expect("a fixture");
        path
    };
    let html = dir.join("r.html");
    let html = html.to_str().expect("a UTF-8 path");
    let out = dir.join("out");
    for ext in ["csv", "ndjson"] {
        let a = write(&format!("a.{ext}"), "same");
        let [same, changed, apart] =
            ["same", "changed", "apart"].map(|how| write(&format!("{how}.{ext}"), how));
        for threads in ["1", "4"] {
            for report in [&[][..], &["-o", html]] {
                let at = |b: &Path, memory: &str| {
                    let args = [
                        "--engine",
                        "turbo",
                        "--threads",
                        threads,
                        "--memory",
                        memory,
                    ];
                    run(&a, b, &out, &[&args[..], report].concat())
                };
                for (b, how) in [(&apart, "apart"), (&changed, "changed"), (&same, "same")] {
                    let case = format!("{ext}, {how}, {threads} threads, {report:?}");
                    let (code, said) = at(b, "1M");
                    assert_eq!(code, 2, "{case}: answered under 1M: {said}");
                    let first = named_memory(&said).unwrap_or_else(|| panic!("{case}: {said}"));
                    let (code, again) = at(b, first);
                    let want = i32::from(how != "same");
                    assert_eq!(code, want, "{case} at --memory {first}: {again}");
                    assert!(said.contains("may be refused again"), "{case}: {said}");
                    let (_, rest) = said
                        .split_once(" or more, or ")
                        .unwrap_or_else(|| panic!("{case}: {said}"));
                    let holds = if report.is_empty() {
                        assert!(rest.contains("where no row was added or removed"), "{said}");
                        how != "apart"
                    } else {
                        assert!(rest.contains("where no row differs"), "{said}");
                        how == "same"
                    };
                    if holds {
                        let smaller = named_memory(rest).expect("a second budget");
                        let (code, again) = at(b, smaller);
                        assert_eq!(code, want, "{case} at the smaller {smaller}: {again}");
                    }
                }
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Every thread that decodes rows for a list may have the longest one in its
/// buffer, so a long row among enough short ones for two threads is counted
/// there twice where the run has two, and once where it has one.
#[test]
fn a_long_row_counts_once_a_thread_that_may_decode_it() {
    const LONG: usize = 6 << 20;
    let dir = std::env::temp_dir().join(format!("compara-export-decode-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let write = |name: &str, first: usize, rows: usize, long: usize| {
        let mut text = String::from("account_id,txn_id,c\n");
        for r in first..first + rows {
            let cell = "k".repeat(if r == first + rows / 2 { long } else { 1 });
            text.push_str(&format!("{r},{r},{cell}\n"));
        }
        let path = dir.join(name);
        std::fs::write(&path, text).expect("a fixture");
        path
    };
    let a = write("a.csv", 0, 1, 1);
    let (short, long) = (write("s.csv", 1, 5_000, 1), write("l.csv", 1, 5_000, LONG));
    // The last budget the refusals name, which answers.
    let named = |b: &std::path::Path, threads: &str| -> i64 {
        let mut memory = "5M".to_string();
        for _ in 0..5 {
            let args = ["--engine", "turbo", "--threads", threads];
            let args = [&args[..], &["--memory", &memory]].concat();
            let (code, said) = run(&a, b, &dir.join("out"), &args);
            if code == 1 {
                return memory.trim_end_matches('M').parse().expect("a size");
            }
            assert_eq!(code, 2, "{said}");
            memory = named_memory(&said)
                .unwrap_or_else(|| panic!("{said}"))
                .to_string();
        }
        panic!("no budget named answers {b:?} on {threads} threads");
    };
    let more = |threads| named(&long, threads) - named(&short, threads);
    let (one, two) = (more("1"), more("2"));
    let row = (LONG >> 20) as i64;
    assert!(
        (row - 1..=row + 1).contains(&(two - one)),
        "a row of {row} MB takes {one} MB more on one thread, {two} on two"
    );
    let _ = std::fs::remove_dir_all(&dir);
}
