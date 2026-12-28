//! Output is opt-in: without -o, --json or --export-dir, `compare` prints the
//! counts and writes nothing, and `--summary` says so explicitly.
//!
//! Two things have to hold, and they pull against each other: the default run
//! must not write anything (nor collect the rows a report would embed), and
//! the counts it prints must be the ones a run with a report prints. The
//! second is the risk -- the engine skips the sections, and a section is also
//! where its dropped-row total is recorded, so a count computed from the rows
//! that survived rather than from the rows that matched would come out short
//! here and nowhere else.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use compara::gendata::{Compression, Format, generate_as};

/// A number no other fixture in this process has. The tests run as parallel
/// threads of one process, and the clock this used to take cannot tell them
/// apart: macOS reports microseconds, and two fixtures made in the same one
/// shared a directory, which the first to finish deleted under the other.
fn fixture_id() -> u32 {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

const BIN: &str = env!("CARGO_BIN_EXE_compara");

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Fixture {
        let dir = std::env::temp_dir().join(format!(
            "compara-summary-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        fs::create_dir_all(&dir).expect("a temp directory");
        // Enough rows that every section has something in it -- changed, added,
        // removed and duplicate keys -- because a section that is empty either
        // way proves nothing about skipping it.
        generate_as(
            20_000,
            &dir.join("a.csv"),
            &dir.join("b.csv"),
            7,
            Format::Csv,
            Compression::None,
        )
        .expect("the generator");
        Fixture(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Runs in `dir` so a defaulted `--out` lands there and not in the test's cwd.
fn run(dir: &Path, args: &[&str]) -> (i32, String, String) {
    let out = Command::new(BIN)
        .current_dir(dir)
        .args(args)
        .output()
        .expect("the binary");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// The counts line without its trailing `| turbo 0.123s`, which is a clock.
fn counts(stdout: &str) -> String {
    let line = stdout.lines().next().unwrap_or_default();
    match line.rfind('|') {
        Some(at) => line[..at].trim_end().to_string(),
        None => line.to_string(),
    }
}

fn files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .expect("the fixture directory")
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n != "a.csv" && n != "b.csv")
        .collect();
    names.sort();
    names
}

#[test]
fn only_an_output_flag_writes_and_the_counts_never_change() {
    let fx = Fixture::new();
    let args = ["compare", "a.csv", "b.csv", "-k", "account_id,txn_id"];

    let (plain_code, plain_out, plain_err) = run(&fx.0, &args);
    assert_eq!(plain_code, 1, "a run with differences exits 1: {plain_err}");
    assert!(
        files(&fx.0).is_empty(),
        "the default run wrote {:?}",
        files(&fx.0)
    );
    assert!(
        !plain_out.contains("Report:"),
        "no report, but it says so: {plain_out}"
    );

    let mut report_args = args.to_vec();
    report_args.extend(["-o", "r.html", "--json", "r.json"]);
    let (code, out, err) = run(&fx.0, &report_args);
    assert_eq!(code, plain_code, "-o changes the exit code: {err}");
    assert_eq!(
        files(&fx.0),
        vec!["r.html".to_string(), "r.json".to_string()]
    );
    assert!(out.contains("Report: r.html"), "{out}");
    assert_eq!(
        counts(&out),
        counts(&plain_out),
        "the run with a report counts differently"
    );
    fs::remove_file(fx.path("r.html")).expect("the report");
    fs::remove_file(fx.path("r.json")).expect("the summary");

    let mut summary_args = args.to_vec();
    summary_args.push("--summary");
    let (code, out, err) = run(&fx.0, &summary_args);
    assert_eq!(code, plain_code, "--summary changes the exit code: {err}");
    assert!(
        files(&fx.0).is_empty(),
        "--summary wrote {:?}",
        files(&fx.0)
    );
    assert_eq!(
        counts(&out),
        counts(&plain_out),
        "--summary counts differently"
    );

    // An export needs no report: the same rows, with or without -o.
    let mut export = args.to_vec();
    export.extend(["--export-dir", "x"]);
    let (code, _, err) = run(&fx.0, &export);
    assert_eq!(
        code, plain_code,
        "--export-dir changes the exit code: {err}"
    );
    let changed = fs::read_to_string(fx.path("x").join("changed.csv")).expect("changed.csv");
    assert!(
        changed.lines().count() > 1,
        "--export-dir without -o wrote no rows"
    );
    export.extend(["-o", "r.html"]);
    run(&fx.0, &export);
    let with_report = fs::read_to_string(fx.path("x").join("changed.csv")).expect("changed.csv");
    assert_eq!(changed, with_report, "-o changes what --export-dir writes");
    fs::remove_dir_all(fx.path("x")).expect("the export");
    fs::remove_file(fx.path("r.html")).expect("the report");

    // A report option without a report is a mistake, not a no-op.
    let mut no_report = args.to_vec();
    no_report.push("--no-compress");
    let (code, _, err) = run(&fx.0, &no_report);
    assert_eq!(code, 2, "--no-compress without -o was accepted");
    assert!(err.contains("add -o"), "{}", err.trim());
}

#[test]
fn summary_refuses_the_flags_that_ask_for_output() {
    let fx = Fixture::new();
    // Guessing which of the two was meant is how a report silently stops
    // appearing, so each of these is an error rather than a precedence rule.
    for flag in [
        vec!["-o", "r.html"],
        vec!["--out", "r.html"],
        vec!["--json", "r.json"],
        vec!["--export-dir", "."],
    ] {
        let mut args = vec![
            "compare",
            "a.csv",
            "b.csv",
            "-k",
            "account_id,txn_id",
            "--summary",
        ];
        args.extend(flag.iter().copied());
        let (code, _, err) = run(&fx.0, &args);
        assert_eq!(code, 2, "{flag:?} was accepted beside --summary");
        assert!(
            err.contains("--summary writes nothing"),
            "{flag:?}: {}",
            err.trim()
        );
        assert!(files(&fx.0).is_empty(), "{flag:?} wrote {:?}", files(&fx.0));
    }
}

/// Every output a run writes refuses a link at its name rather than writing
/// through it: in a shared directory a link left at `report.html` would
/// otherwise make the run overwrite the file it points to. The target is left
/// as it was and the run exits 2 saying why.
#[cfg(unix)]
#[test]
fn a_link_at_an_output_name_is_refused_and_its_target_left_alone() {
    let fx = Fixture::new();
    let target = fx.path("precious.txt");
    fs::write(&target, "keep me").expect("the target");
    fs::create_dir(fx.path("ex")).expect("the export directory");
    let base = ["compare", "a.csv", "b.csv", "-k", "account_id,txn_id"];
    for (link, flags) in [
        ("r.html", vec!["-o", "r.html"]),
        ("r.json", vec!["--json", "r.json"]),
        ("ex/added.csv", vec!["--export-dir", "ex"]),
    ] {
        std::os::unix::fs::symlink(&target, fx.path(link)).expect("the link");
        let mut args = base.to_vec();
        args.extend(&flags);
        let (code, _, err) = run(&fx.0, &args);
        assert_eq!(code, 2, "{flags:?} wrote through a link: {err}");
        assert!(err.contains("symbolic link"), "{flags:?}: {err}");
        assert_eq!(fs::read_to_string(&target).unwrap(), "keep me", "{flags:?}");
        fs::remove_file(fx.path(link)).expect("the link");
    }
}

/// An output reaches its name in one step: a second run replaces the first's
/// files and leaves nothing else beside them.
#[test]
fn outputs_replace_what_was_there_and_leave_nothing_beside_it() {
    let fx = Fixture::new();
    let mut args = vec!["compare", "a.csv", "b.csv", "-k", "account_id,txn_id"];
    args.extend(["-o", "r.html", "--json", "r.json", "--export-dir", "ex"]);
    for _ in 0..2 {
        let (code, _, err) = run(&fx.0, &args);
        assert_eq!(code, 1, "{err}");
    }
    assert_eq!(files(&fx.0), ["ex", "r.html", "r.json"]);
    let mut exported: Vec<String> = fs::read_dir(fx.path("ex"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    exported.sort();
    assert_eq!(exported, ["added.csv", "changed.csv", "removed.csv"]);
}

/// A report that cannot be written whole leaves the file at its name as it
/// was, and nothing beside it: the report is written as it is made, into a
/// file beside the name that is moved onto it only once the report is whole.
/// Here the disk takes half of it (a file size limit, past which a write fails
/// as a full disk's does).
#[cfg(unix)]
#[test]
fn a_report_the_disk_takes_only_part_of_leaves_the_file_there_as_it_was() {
    let fx = Fixture::new();
    let key = ["-k", "account_id,txn_id"];
    for plain in [false, true] {
        let mut args = vec!["compare", "a.csv", "b.csv"];
        args.extend(key);
        args.extend(["-o", "r.html", "--exit-zero"]);
        if plain {
            args.push("--no-compress");
        }
        let (code, _, err) = run(&fx.0, &args);
        assert_eq!(code, 0, "{err}");
        let whole = fs::metadata(fx.path("r.html")).unwrap().len();
        assert!(
            whole > 64 << 10,
            "a report of {whole} bytes is too small to cut"
        );
        for before in [Some(&b"the report before"[..]), None] {
            match before {
                Some(old) => fs::write(fx.path("r.html"), old).unwrap(),
                None => fs::remove_file(fx.path("r.html")).unwrap(),
            }
            let script = format!(
                "ulimit -f {}; exec {BIN} {}",
                whole / 2 / 1024,
                args.join(" ")
            );
            let out = Command::new("bash")
                .current_dir(&fx.0)
                .args(["-c", &script])
                .output()
                .expect("bash");
            let err = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(2), "{err}");
            assert!(err.contains("cannot write r.html"), "{err}");
            match before {
                Some(old) => {
                    assert_eq!(fs::read(fx.path("r.html")).unwrap(), old, "plain {plain}");
                    assert_eq!(files(&fx.0), ["r.html"], "plain {plain}");
                }
                None => assert!(files(&fx.0).is_empty(), "plain {plain}: {:?}", files(&fx.0)),
            }
        }
    }
}

/// A run that fails writing its report leaves none of its outputs: the export
/// written before the report is held off its names with it, and moved onto
/// them only once the last output is whole. Before, the export files were at
/// their names by then, and read after exit 2 they looked like the run's
/// result. Files an earlier run left at those names stay as they were.
#[cfg(unix)]
#[test]
fn a_run_that_cannot_write_its_report_leaves_no_export_behind() {
    let dir = std::env::temp_dir().join(format!(
        "compara-held-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    fs::create_dir_all(&dir).expect("a temp directory");
    let fx = Fixture(dir);
    fs::write(fx.path("a.csv"), "id,name,qty\n1,ann,5\n2,bob,7\n3,cid,9\n").unwrap();
    fs::write(fx.path("b.csv"), "id,name,qty\n1,ann,5\n2,bob,8\n4,dee,1\n").unwrap();
    let names = ["ex/added.csv", "ex/changed.csv", "ex/removed.csv", "r.json"];
    for engine in ["auto", "turbo", "sortmerge", "native"] {
        for earlier in [false, true] {
            let _ = fs::remove_dir_all(fx.path("ex"));
            let _ = fs::remove_file(fx.path("r.json"));
            if earlier {
                fs::create_dir_all(fx.path("ex")).unwrap();
                for name in names {
                    fs::write(fx.path(name), "from an earlier run\n").unwrap();
                }
            }
            // The export files and the summary are a few hundred bytes, the
            // report some kilobytes: a file size limit between them, past which
            // a write fails as a full disk's does, stops the run at the report.
            let script = format!(
                "ulimit -f 8; exec {BIN} compare a.csv b.csv -k id --engine {engine} \
                 --export-dir ex --json r.json -o r.html"
            );
            let out = Command::new("bash")
                .current_dir(&fx.0)
                .args(["-c", &script])
                .output()
                .expect("bash");
            let err = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(2), "{engine}: {err}");
            assert!(err.contains("cannot write r.html"), "{engine}: {err}");
            let mut left = files(&fx.0);
            if let Ok(exported) = fs::read_dir(fx.path("ex")) {
                left.extend(
                    exported.map(|e| format!("ex/{}", e.unwrap().file_name().to_string_lossy())),
                );
            }
            left.sort();
            if earlier {
                let mut want = vec!["ex".to_string()];
                want.extend(names.iter().map(|n| n.to_string()));
                assert_eq!(left, want, "{engine}");
                for name in names {
                    assert_eq!(
                        fs::read_to_string(fx.path(name)).unwrap(),
                        "from an earlier run\n",
                        "{engine}: {name}"
                    );
                }
            } else {
                // The export directory is made before any file is written in
                // it; it holds none of them.
                assert_eq!(left, ["ex"], "{engine}");
            }
        }
    }
}

/// Runs `args` in `dir` where no file may hold a byte, with `tmp` in it as
/// TMPDIR and `sortmerge` spilling past `batch` bytes: a file size limit, set
/// as a shell sets one, whose failed write takes the path a full disk's does
/// and needs no disk of its own, nor root. Checks that the run ends in exit 2 and
/// leaves TMPDIR empty; returns what it said.
#[cfg(unix)]
fn run_with_no_room(dir: &Path, batch: &str, args: &[&str]) -> String {
    fs::create_dir_all(dir.join("tmp")).unwrap();
    let out = Command::new("bash")
        .current_dir(dir)
        .env("TMPDIR", dir.join("tmp"))
        .env("COMPARA_SORTMERGE_BATCH_BYTES", batch)
        .args(["-c", "ulimit -f 0; exec \"$@\"", "bash", BIN])
        .args(args)
        .output()
        .expect("bash");
    let err = String::from_utf8_lossy(&out.stderr).into_owned();
    assert_eq!(out.status.code(), Some(2), "{args:?}: {err}");
    let left = files(&dir.join("tmp"));
    assert!(left.is_empty(), "{args:?} left {left:?}");
    err
}

/// An export file that finds no room is named, with its directory and what to
/// do, whichever engine writes it and wherever in the file it stops: all but
/// one path said "No space left on device" and no more.
#[cfg(unix)]
#[test]
fn an_export_that_finds_no_room_names_its_file_and_what_to_do() {
    let fx = Fixture::new();
    generate_as(
        5_000,
        &fx.path("a.parquet"),
        &fx.path("b.parquet"),
        7,
        Format::Parquet,
        Compression::None,
    )
    .expect("the generator");
    // A file of many rows, one longer than a writer's buffer: the one stops
    // while its rows are written, the other as its last ones are.
    let rows = |from: u32, n: u32| -> String {
        let row = |i: u32| format!("{i},{:0>200}\n", i * 7);
        "account_id,v\n".to_string() + &(from..from + n).map(row).collect::<String>()
    };
    for (name, from, n) in [
        ("many_a", 0, 500),
        ("many_b", 500, 500),
        ("few_a", 0, 2),
        ("few_b", 2, 2),
    ] {
        fs::write(fx.path(&format!("{name}.csv")), rows(from, n)).unwrap();
    }
    let both = "account_id,txn_id";
    for (a, b, key, engines) in [
        ("a.csv", "b.csv", both, &["auto", "sortmerge", "native"][..]),
        ("a.parquet", "b.parquet", both, &["auto", "turbo"]),
        (
            "many_a.csv",
            "many_b.csv",
            "account_id",
            &["auto", "native"],
        ),
        ("few_a.csv", "few_b.csv", "account_id", &["auto", "native"]),
    ] {
        for engine in engines {
            let args = [
                "compare",
                a,
                b,
                "-k",
                key,
                "--engine",
                engine,
                "--export-dir",
                "ex",
            ];
            let err = run_with_no_room(&fx.0, "1000000000", &args);
            assert_eq!(
                err.matches("cannot write").count(),
                1,
                "{engine} {a}: {err}"
            );
            for said in [
                "cannot write ex/",
                ".csv: File too large",
                LIFT,
                "name a place",
            ] {
                assert!(err.contains(said), "{engine} {a}, no {said:?}: {err}");
            }
            assert!(!err.contains(" free"), "{engine} {a}: {err}");
            assert!(files(&fx.path("ex")).is_empty(), "{engine} {a}");
        }
    }
    for (flag, name) in [("-o", "r.html"), ("--json", "r.json")] {
        let args = ["compare", "a.csv", "b.csv", "-k", both, flag, name];
        let err = run_with_no_room(&fx.0, "1000000000", &args);
        let named = format!("cannot write {name}: File too large");
        for said in [&named, LIFT, "name a place"] {
            assert!(err.contains(said), "{flag}, no {said:?}: {err}");
        }
        assert!(!err.contains(" free"), "{flag}: {err}");
        assert!(!fx.path(name).exists(), "{flag}");
    }
}

/// What to do about a file size limit, which every message of a write that
/// met one says: a larger disk does not lift it, nor does free room.
#[cfg(unix)]
const LIFT: &str = "raise the file size limit (`ulimit -f`)";

/// What a run writes to TMPDIR and finds no room for is said as that, with
/// the directory and what to do, and TMPDIR is left empty: the runs
/// `sortmerge` spills, and the outputs bound for object storage or made whole
/// before standard output gets any.
#[cfg(unix)]
#[test]
fn a_temporary_directory_with_no_room_is_named_with_what_to_do() {
    let fx = Fixture::new();
    let tmp = fx.path("tmp");
    for (more, what) in [
        (
            &["--engine", "sortmerge"][..],
            "the sorted runs of both files",
        ),
        (&["-o", "-", "--memory", "2G"], "the report"),
        (&["-o", "s3://bucket/r.html"], "the report"),
        (&["--json", "s3://bucket/r.json"], "summary"),
        (
            &["--export-dir", "s3://bucket/ex"],
            ".csv, on its way to object storage",
        ),
    ] {
        let mut args = vec!["compare", "a.csv", "b.csv", "-k", "account_id,txn_id"];
        args.extend(more);
        let err = run_with_no_room(&fx.0, "65536", &args);
        let place = format!("in the temporary directory {} (TMPDIR)", tmp.display());
        for said in ["no room for ", what, &place, LIFT, "set TMPDIR to a disk"] {
            assert!(err.contains(said), "{more:?}, no {said:?}: {err}");
        }
        assert!(!err.contains(" free"), "{more:?}: {err}");
    }
}

/// What standard input holds is kept in TMPDIR. A file size limit that stops
/// it there is said as that, with what to do, and not as an input that cannot
/// be read; so is one that stops what a compressed input expands to, which is
/// held in memory first on Linux.
#[cfg(unix)]
#[test]
fn standard_input_that_finds_no_room_names_where_it_is_kept_and_what_to_do() {
    use std::io::Write;
    let fx = Fixture::new();
    fs::create_dir_all(fx.path("tmp")).unwrap();
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    gz.write_all(&"id,v\n1,1\n".repeat(100_000).into_bytes())
        .unwrap();
    fs::write(fx.path("small.csv.gz"), gz.finish().unwrap()).unwrap();
    // 128 KB at most in one file, in the blocks of 512 or 1,024 bytes a shell
    // counts in: more than small.csv.gz, less than a.csv and what the other
    // expands to.
    let limited = |args: &str, input: &str| {
        let line = format!("ulimit -f 128; exec \"$0\" {args} < {input}");
        let out = Command::new("bash")
            .current_dir(&fx.0)
            .env("TMPDIR", fx.path("tmp"))
            .args(["-c", &line, BIN])
            .output()
            .expect("bash");
        let err = String::from_utf8_lossy(&out.stderr).into_owned();
        assert_eq!(out.status.code(), Some(2), "{args}: {err}");
        assert_eq!(err.lines().count(), 1, "{args}: {err}");
        let left = files(&fx.path("tmp"));
        assert!(left.is_empty(), "{args} left {left:?}");
        err
    };
    let place = format!(
        "error: standard input: no room in the temporary directory {} (TMPDIR)",
        fx.path("tmp").display()
    );
    for args in [
        "compare - b.csv -k account_id,txn_id",
        "columns -",
        "head -",
    ] {
        let err = limited(args, "a.csv");
        for said in [&place, LIFT, "set TMPDIR to a disk"] {
            assert!(err.contains(said), "{args}, no {said:?}: {err}");
        }
    }
    let err = limited("columns -", "small.csv.gz");
    assert!(err.contains(LIFT), "{err}");
    assert!(!err.contains("does not gzip-decompress"), "{err}");
}

/// Every command says in one line that standard output takes nothing, and
/// ends in exit 2 as it does for any output it cannot write: it was told as
/// an internal error, exit 101. Linux alone has a device that is always full.
#[cfg(target_os = "linux")]
#[test]
fn a_full_standard_output_is_said_by_every_command() {
    let fx = Fixture::new();
    let full = || {
        fs::OpenOptions::new()
            .write(true)
            .open("/dev/full")
            .unwrap()
    };
    let compare = "compare a.csv b.csv -k account_id,txn_id";
    let with_files = format!("{compare} -o r.html --json r.json");
    for line in [
        "--help",
        "version",
        "env",
        "skill",
        "compare --help",
        "columns --help",
        "head --help",
        "columns a.csv",
        "head a.csv",
        "head a.csv --csv",
        compare,
        &with_files,
    ] {
        let mut command = Command::new(BIN);
        command.current_dir(&fx.0).args(line.split(' '));
        let out = command.stdout(full()).output().expect("the binary");
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{line}: {err}");
        assert_eq!(err.lines().count(), 1, "{line}: {err}");
        assert!(
            err.starts_with("error: cannot write to standard output: No space left on device")
                && err.contains("send it somewhere else"),
            "{line}: {err}"
        );
        // The files of a comparison are on their names by then.
        assert_eq!(
            err.contains("the files asked for are written"),
            line == with_files,
            "{line}: {err}"
        );
        // `> log 2>&1` on a full disk: nothing can be said, the exit code is.
        let status = command.stderr(full()).status().expect("the binary");
        assert_eq!(status.code(), Some(2), "{line}");
    }
    assert_eq!(files(&fx.0), ["r.html", "r.json"]);
}

/// A standard error that takes nothing loses what is said there and no more:
/// a run ends in the exit code it has with an open one, its answer the same.
/// It was an internal error, exit 101, of an answer already written. Linux
/// alone has a device that is always full.
#[cfg(target_os = "linux")]
#[test]
fn a_full_standard_error_changes_no_answer_and_no_exit_code() {
    let fx = Fixture::new();
    let a = fs::read_to_string(fx.path("a.csv")).unwrap();
    // A column only one side has, for the note that it is not compared.
    let wider: String = a.lines().map(|l| format!("{l},x\n")).collect();
    fs::write(fx.path("wider.csv"), wider).unwrap();
    let key = "-k account_id,txn_id";
    // Each line, what it says there, and its exit code.
    for (line, said, code) in [
        ("", "usage: compara", 2),
        ("nonsense", "unknown command", 2),
        ("columns a.csv", "columns (row count", 0),
        ("columns none.csv", "error: ", 2),
        ("head a.csv --delimiter ;", "note: --delimiter", 0),
        ("head a.csv --encoding latin-1", "note: ", 0),
        (&format!("compare a.csv b.csv {key} --json -"), "matched", 1),
        (
            &format!("compare a.csv b.csv {key} -o - --no-compress"),
            "Report: ",
            1,
        ),
        (
            &format!("compare a.csv b.csv {key} --engine native --encoding latin-1"),
            "note: every engine",
            1,
        ),
        (
            &format!("compare a.csv b.csv {key} --engine sortmerge"),
            "note: every engine",
            1,
        ),
        (
            &format!("compare a.csv wider.csv {key}"),
            "only in B, not compared: x",
            0,
        ),
        (
            &format!("compare a.csv b.csv {key} --fail-on-dups"),
            "exit 3",
            3,
        ),
        (
            &format!("compare a.csv wider.csv {key} --fail-on-columns"),
            "exit 4",
            4,
        ),
    ] {
        // `COMPARA_PHASES` for the engines' own lines too.
        let command = |phases: bool| {
            let mut command = Command::new(BIN);
            command.current_dir(&fx.0).args(line.split_whitespace());
            if phases {
                command.env("COMPARA_PHASES", "1");
            }
            command
        };
        for phases in [false, true] {
            let open = command(phases).output().expect("the binary");
            let err = String::from_utf8_lossy(&open.stderr);
            assert!(err.contains(said), "{line}, no {said:?}: {err}");
            assert_eq!(open.status.code(), Some(code), "{line}: {err}");
            let full = fs::OpenOptions::new()
                .write(true)
                .open("/dev/full")
                .unwrap();
            let full = command(phases).stderr(full).output().expect("the binary");
            assert_eq!(full.status.code(), Some(code), "{line}, phases {phases}");
            let [open, full] = [open, full].map(|o| String::from_utf8(o.stdout).unwrap());
            assert_eq!(untimed(&full), untimed(&open), "{line}, phases {phases}");
        }
    }
}

/// `stdout` without what a run's clock puts there: the seconds of the counts
/// line, of the summary and of the report.
#[cfg(target_os = "linux")]
fn untimed(stdout: &str) -> Vec<String> {
    let clock = |line: &&str| !["seconds", "generated"].iter().any(|w| line.contains(w));
    let line = |l: &str| match l.starts_with("A ") {
        true => counts(l),
        false => l.to_string(),
    };
    stdout.lines().filter(clock).map(line).collect()
}

/// A closed pipe ends a command quietly, on its signal: `head big.csv | head
/// -1` is no error.
#[cfg(unix)]
#[test]
fn a_closed_pipe_ends_a_command_quietly() {
    let fx = Fixture::new();
    for command in ["head a.csv -n 20000", "head a.csv -n 20000 --csv"] {
        let line = format!("\"$0\" {command} | head -1 > first; echo ${{PIPESTATUS[0]}}");
        let out = Command::new("bash")
            .current_dir(&fx.0)
            .args(["-c", &line, BIN])
            .output()
            .expect("bash");
        assert_eq!(String::from_utf8_lossy(&out.stderr), "", "{command}");
        // 128 and SIGPIPE's number.
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "141");
        let first = fs::read_to_string(fx.path("first")).unwrap();
        assert!(first.starts_with("account_id"), "{command}: {first:?}");
    }
}

/// A summary that standard output does not take is said as that. Linux alone
/// has a device that is always full.
#[cfg(target_os = "linux")]
#[test]
fn a_summary_standard_output_has_no_room_for_says_so() {
    let fx = Fixture::new();
    let out = Command::new(BIN)
        .current_dir(&fx.0)
        .args(["compare", "a.csv", "b.csv", "-k", "account_id,txn_id"])
        .args(["--json", "-"])
        .stdout(
            fs::OpenOptions::new()
                .write(true)
                .open("/dev/full")
                .unwrap(),
        )
        .output()
        .expect("the binary");
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{err}");
    assert!(
        err.contains("cannot write the summary to standard output: No space left on device"),
        "{err}"
    );
}

/// `-o -` puts the report on standard output and the counts on standard
/// error, as `--json -` does for the summary; both at once is refused.
#[test]
fn the_report_can_go_to_standard_output() {
    let fx = Fixture::new();
    let args = ["compare", "a.csv", "b.csv", "-k", "account_id,txn_id"];
    let (_, plain_out, _) = run(&fx.0, &args);
    let mut to_stdout = args.to_vec();
    to_stdout.extend(["-o", "-"]);
    let (code, out, err) = run(&fx.0, &to_stdout);
    assert_eq!(code, 1, "{err}");
    assert!(
        out.starts_with("<!doctype html>"),
        "{}",
        &out[..out.len().min(80)]
    );
    assert!(out.trim_end().ends_with("</html>"));
    assert_eq!(counts(&err), counts(&plain_out), "the counts moved: {err}");
    assert!(err.contains("Report: standard output"), "{err}");
    assert!(files(&fx.0).is_empty(), "wrote {:?}", files(&fx.0));

    to_stdout.extend(["--json", "-"]);
    let (code, _, err) = run(&fx.0, &to_stdout);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("standard output"), "{err}");
}

/// An output that names an input is refused before anything is read, however
/// it is spelled: the input would be replaced by the report.
#[test]
fn an_output_that_names_an_input_is_refused() {
    let fx = Fixture::new();
    let before = fs::read(fx.path("a.csv")).unwrap();
    fs::create_dir(fx.path("ex")).unwrap();
    fs::copy(fx.path("b.csv"), fx.path("ex/added.csv")).unwrap();
    let a_abs = fx.path("a.csv").to_string_lossy().into_owned();
    for (inputs, flags) in [
        (["a.csv", "b.csv"], vec!["-o", "a.csv"]),
        (["a.csv", "b.csv"], vec!["-o", a_abs.as_str()]),
        (["a.csv", "b.csv"], vec!["--json", "./a.csv"]),
        (["a.csv", "ex/added.csv"], vec!["--export-dir", "ex"]),
    ] {
        let mut args = vec!["compare", inputs[0], inputs[1], "-k", "account_id,txn_id"];
        args.extend(&flags);
        let (code, _, err) = run(&fx.0, &args);
        assert_eq!(code, 2, "{flags:?}: {err}");
        assert!(err.contains("over input"), "{flags:?}: {err}");
    }
    assert_eq!(fs::read(fx.path("a.csv")).unwrap(), before, "A was changed");
    #[cfg(unix)]
    {
        fs::hard_link(fx.path("a.csv"), fx.path("same.html")).unwrap();
        let (code, _, err) = run(
            &fx.0,
            &[
                "compare",
                "a.csv",
                "b.csv",
                "-k",
                "account_id,txn_id",
                "-o",
                "same.html",
            ],
        );
        assert_eq!(code, 2, "a hard link to A: {err}");
        assert_eq!(fs::read(fx.path("a.csv")).unwrap(), before, "A was changed");
    }
}

/// A link at the export directory's own name is refused too: the files
/// would land wherever it points.
#[cfg(unix)]
#[test]
fn a_link_at_the_export_directory_is_refused() {
    let fx = Fixture::new();
    fs::create_dir(fx.path("elsewhere")).unwrap();
    std::os::unix::fs::symlink(fx.path("elsewhere"), fx.path("ex")).unwrap();
    let (code, _, err) = run(
        &fx.0,
        &[
            "compare",
            "a.csv",
            "b.csv",
            "-k",
            "account_id,txn_id",
            "--export-dir",
            "ex",
        ],
    );
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("symbolic link"), "{err}");
    assert_eq!(fs::read_dir(fx.path("elsewhere")).unwrap().count(), 0);
}

/// A directory or a glob given as an input is its files read as one table, so
/// an output inside the directory, or one the glob matches, names an input as
/// surely as a path does: it is refused before anything is read. A name the
/// directory read passes over (starting with `.` or `_`) is not an input.
#[test]
fn an_output_inside_an_input_directory_or_glob_is_refused() {
    let fx = Fixture::new();
    fs::create_dir_all(fx.path("da/sub")).unwrap();
    fs::copy(fx.path("a.csv"), fx.path("da/one.csv")).unwrap();
    let before = fs::read(fx.path("da/one.csv")).unwrap();
    let key = ["-k", "account_id,txn_id"];
    for (input, flags) in [
        ("da", vec!["-o", "da/report.html"]),
        ("da", vec!["--json", "da/sub/s.json"]),
        ("da", vec!["--export-dir", "da"]),
        ("da/*.csv", vec!["-o", "da/one.csv"]),
        ("da/**/*.json", vec!["--json", "./da/sub/s.json"]),
    ] {
        let mut args = vec!["compare", input, "b.csv"];
        args.extend(key);
        args.extend(&flags);
        let (code, _, err) = run(&fx.0, &args);
        assert_eq!(code, 2, "{input} {flags:?}: {err}");
        assert!(err.contains("over input"), "{input} {flags:?}: {err}");
    }
    assert_eq!(fs::read(fx.path("da/one.csv")).unwrap(), before);
    assert_eq!(files(&fx.0), ["da"], "something was written");
    // Passed over by the directory read, so not an input.
    let mut args = vec!["compare", "da", "b.csv"];
    args.extend(key);
    args.extend(["-o", "da/_report.html"]);
    let (code, _, err) = run(&fx.0, &args);
    assert_eq!(code, 1, "{err}");
}

/// A file the user may write at a name that takes no replacement is written
/// in place, as before outputs landed in one step: in a sticky shared
/// directory (`/tmp`, a group's project directory) another user's file can
/// be written but not replaced, and a file mounted at the name (`docker -v
/// ./report.html:/out/report.html`) cannot be renamed over. Setting up a file
/// of another user needs root; the run is then made as another user, whom the
/// sticky bit binds. Elsewhere there is nothing to show.
#[cfg(unix)]
#[test]
fn a_file_the_directory_will_not_let_be_replaced_is_written_in_place() {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::os::unix::process::CommandExt;
    const NOBODY: u32 = 65534;
    let fx = Fixture::new();
    let shared = fx.path("shared");
    fs::create_dir(&shared).unwrap();
    let theirs = [shared.join("r.html"), shared.join("r.json")];
    for file in &theirs {
        fs::write(file, b"another user's file").unwrap();
        fs::set_permissions(file, fs::Permissions::from_mode(0o666)).unwrap();
    }
    fs::set_permissions(&shared, fs::Permissions::from_mode(0o1777)).unwrap();
    if std::os::unix::fs::chown(&theirs[0], Some(0), Some(0)).is_err() {
        return;
    }
    let inodes: Vec<u64> = theirs
        .iter()
        .map(|f| fs::metadata(f).unwrap().ino())
        .collect();
    let out = Command::new(BIN)
        .current_dir(&fx.0)
        .gid(NOBODY)
        .uid(NOBODY)
        .args(["compare", "a.csv", "b.csv", "-k", "account_id,txn_id"])
        .args(["-o", "shared/r.html", "--json", "shared/r.json"])
        .output()
        .expect("the binary");
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(1), "{err}");
    for (file, ino) in theirs.iter().zip(inodes) {
        let meta = fs::metadata(file).unwrap();
        assert_eq!(
            (meta.ino(), meta.uid()),
            (ino, 0),
            "{} was replaced",
            file.display()
        );
        assert_ne!(fs::read(file).unwrap(), b"another user's file");
    }
    assert_eq!(files(&shared), ["r.html", "r.json"]);
}

/// `NUL` is Windows' `/dev/null`: a device in every directory, in any case.
/// Outputs sent there are thrown away and the run succeeds, as on Unix; no
/// temporary is made beside it, nor a file by that name.
#[cfg(windows)]
#[test]
fn outputs_sent_to_nul_are_discarded() {
    let fx = Fixture::new();
    fs::create_dir(fx.path("sub")).unwrap();
    for flags in [
        ["-o", "NUL", "--json", "NUL"],
        ["-o", "nul", "--json", "sub\\NUL"],
    ] {
        let mut args = vec!["compare", "a.csv", "b.csv", "-k", "account_id,txn_id"];
        args.extend(flags);
        let (code, out, err) = run(&fx.0, &args);
        assert_eq!(code, 1, "{flags:?}: {err}");
        assert!(out.contains("Report:"), "{out}");
        assert_eq!(files(&fx.0), ["sub"], "{flags:?}");
        assert_eq!(files(&fx.path("sub")), Vec::<String>::new(), "{flags:?}");
    }
}

/// An output another program has open: replaced when that program lets it be
/// (as Rust's and most programs' handles do, sharing delete), and otherwise
/// left as it was, with an error that says why and what to do.
#[cfg(windows)]
#[test]
fn an_output_another_program_holds_open() {
    use std::os::windows::fs::OpenOptionsExt;
    const READ: u32 = 1; // FILE_SHARE_READ
    const WRITE: u32 = 2; // FILE_SHARE_WRITE
    const DELETE: u32 = 4; // FILE_SHARE_DELETE
    let fx = Fixture::new();
    let args = [
        "compare",
        "a.csv",
        "b.csv",
        "-k",
        "account_id,txn_id",
        "-o",
        "r.html",
    ];
    // (what the holder shares, whether the run can replace the file, what
    // the error says when it cannot)
    for (share, replaced, says) in [
        (READ | WRITE | DELETE, true, ""),
        (READ, false, "another program has it open"),
        (READ | WRITE, false, "another program may have it open"),
    ] {
        fs::write(fx.path("r.html"), b"the old report").unwrap();
        let holder = fs::OpenOptions::new()
            .read(true)
            .share_mode(share)
            .open(fx.path("r.html"))
            .unwrap();
        let (code, _, err) = run(&fx.0, &args);
        drop(holder);
        let now = fs::read(fx.path("r.html")).unwrap();
        if replaced {
            assert_eq!(code, 1, "share {share}: {err}");
            assert!(now.starts_with(b"<!doctype html>"), "share {share}");
        } else {
            assert_eq!(code, 2, "share {share}: {err}");
            assert!(err.contains(says), "share {share}: {err}");
            assert!(err.contains("r.html"), "share {share}: {err}");
            assert_eq!(now, b"the old report", "share {share}");
        }
        assert_eq!(files(&fx.0), ["r.html"], "share {share}: left beside it");
    }
}

/// The read-only attribute is Windows' write protection: the file is not
/// replaced, though a rename could, and the error says how to go on.
#[cfg(windows)]
#[test]
fn a_read_only_output_is_not_replaced() {
    let fx = Fixture::new();
    let dest = fx.path("r.json");
    fs::write(&dest, b"{}").unwrap();
    let mut perm = fs::metadata(&dest).unwrap().permissions();
    perm.set_readonly(true);
    fs::set_permissions(&dest, perm.clone()).unwrap();
    let args = [
        "compare",
        "a.csv",
        "b.csv",
        "-k",
        "account_id,txn_id",
        "--json",
        "r.json",
    ];
    let (code, _, err) = run(&fx.0, &args);
    let (kept, still_read_only) = (
        fs::read(&dest).unwrap(),
        fs::metadata(&dest).unwrap().permissions().readonly(),
    );
    #[allow(clippy::permissions_set_readonly_false)]
    perm.set_readonly(false);
    fs::set_permissions(&dest, perm).unwrap();
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("write-protected"), "{err}");
    assert_eq!(kept, b"{}");
    assert!(still_read_only);
    assert_eq!(files(&fx.0), ["r.json"]);
}

// The three refusals below use an input that is not there, so a run that read
// its inputs before it checked the output would fail on the input, not on the
// output: the output message appearing at all proves the probe ran first.

/// An output another program holds open without sharing write is refused
/// before any input is read, with the write-time message and the name.
#[cfg(windows)]
#[test]
fn a_held_open_output_is_refused_before_any_input_is_read() {
    use std::os::windows::fs::OpenOptionsExt;
    const READ: u32 = 1; // FILE_SHARE_READ, no write, no delete
    let fx = Fixture::new();
    fs::write(fx.path("r.html"), b"the old report").unwrap();
    let holder = fs::OpenOptions::new()
        .read(true)
        .share_mode(READ)
        .open(fx.path("r.html"))
        .unwrap();
    let args = [
        "compare",
        "missing.csv",
        "b.csv",
        "-k",
        "account_id,txn_id",
        "-o",
        "r.html",
    ];
    let (code, _, err) = run(&fx.0, &args);
    drop(holder);
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("another program has it open"), "{err}");
    assert!(err.contains("r.html"), "{err}");
    assert_eq!(fs::read(fx.path("r.html")).unwrap(), b"the old report");
}

/// A read-only output is refused before any input is read, with the
/// write-time message and the name.
#[cfg(windows)]
#[test]
fn a_read_only_output_is_refused_before_any_input_is_read() {
    let fx = Fixture::new();
    let dest = fx.path("r.json");
    fs::write(&dest, b"{}").unwrap();
    let mut perm = fs::metadata(&dest).unwrap().permissions();
    perm.set_readonly(true);
    fs::set_permissions(&dest, perm.clone()).unwrap();
    let args = [
        "compare",
        "missing.csv",
        "b.csv",
        "-k",
        "account_id,txn_id",
        "--json",
        "r.json",
    ];
    let (code, _, err) = run(&fx.0, &args);
    let kept = fs::read(&dest).unwrap();
    #[allow(clippy::permissions_set_readonly_false)]
    perm.set_readonly(false);
    fs::set_permissions(&dest, perm).unwrap();
    assert_eq!(code, 2, "{err}");
    assert!(err.contains("write-protected"), "{err}");
    assert!(err.contains("r.json"), "{err}");
    assert_eq!(kept, b"{}");
}

/// A name in a directory that takes no new file, with no file there yet, is
/// refused before any input is read: nothing can be made beside it and there
/// is nothing to write in place.
#[cfg(unix)]
#[test]
fn an_output_in_a_directory_that_takes_no_new_file_is_refused_before_any_input() {
    use std::os::unix::fs::PermissionsExt;
    let fx = Fixture::new();
    let dir = fx.path("locked");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
    // A user the modes do not bind (root) may add to it: nothing to show.
    let binds = fs::write(dir.join("probe"), b"").is_err();
    let args = [
        "compare",
        "missing.csv",
        "b.csv",
        "-k",
        "account_id,txn_id",
        "-o",
        "locked/r.html",
    ];
    let (code, _, err) = run(&fx.0, &args);
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
    if binds {
        assert_eq!(code, 2, "{err}");
        assert!(err.contains("must be writable"), "{err}");
        assert!(err.contains("r.html"), "{err}");
        assert_eq!(
            fs::read_dir(&dir).unwrap().count(),
            0,
            "the probe left a file behind"
        );
    }
    fs::remove_dir_all(dir).unwrap();
}

/// A pair refused for its other side says so at once, whatever standard input
/// is at: a pipe that says nothing more was waited for as long as it stayed
/// open, and one that goes on was kept in TMPDIR to its end, or to the disk's.
#[test]
fn a_refusal_does_not_wait_for_standard_input_to_end() {
    use std::io::Write;
    use std::process::Stdio;
    use std::time::{Duration, Instant};
    let fx = Fixture::new();
    let tmp = fx.path("tmp");
    fs::create_dir_all(&tmp).unwrap();
    // Windows has no wait for a pipe's next bytes that can be given up.
    let pipes = if cfg!(unix) {
        &["silent", "endless"][..]
    } else {
        &["endless"]
    };
    for pipe in pipes {
        for sides in [["-", "none.csv"], ["none.csv", "-"]] {
            let mut child = Command::new(BIN)
                .current_dir(&fx.0)
                .arg("compare")
                .args(sides)
                .args(["-k", "id"])
                .envs(["TMPDIR", "TMP", "TEMP"].map(|name| (name, &tmp)))
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .expect("the binary");
            let mut stdin = child.stdin.take().unwrap();
            // The refusal can come first, and then nobody reads this.
            let _ = stdin.write_all(b"id,v\n1,2\n");
            let started = Instant::now();
            let mut ended = false;
            while !ended && started.elapsed() < Duration::from_secs(20) {
                // 4 MB every 10 ms at most: a run that does not stop reading
                // is not given a disk's worth of them. A write that fails
                // found the run ended.
                if *pipe == "endless" {
                    let _ = stdin.write_all(&b"1,2\n".repeat(1 << 20));
                }
                std::thread::sleep(Duration::from_millis(10));
                ended = child.try_wait().unwrap().is_some();
            }
            let _ = child.kill();
            drop(stdin);
            let out = child.wait_with_output().unwrap();
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(ended, "{pipe}, {sides:?}: still reading after 20 s: {err}");
            assert_eq!(out.status.code(), Some(2), "{pipe}, {sides:?}: {err}");
            assert_eq!(err.trim(), "error: file not found: none.csv", "{pipe}");
            assert!(files(&tmp).is_empty(), "{pipe}, {sides:?}: {err}");
        }
    }
}
