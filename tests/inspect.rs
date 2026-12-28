//! `compara columns` and `compara head`: looking at one file rather than two.
//!
//! The gate that matters is cross-format agreement. The same rows written as
//! CSV, as ndjson and as Parquet must preview identically, because the preview
//! goes through the engine's own parsers -- a quoted CSV field is unquoted here
//! exactly as the comparison would unquote it. A preview that disagreed with
//! the comparison would be worse than none.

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
    /// One pair in every format, from this crate's own generator.
    fn new(rows: i64) -> Fixture {
        let dir = std::env::temp_dir().join(format!(
            "compara-inspect-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        std::fs::create_dir_all(&dir).expect("a temp directory");
        for (format, ext) in [
            (Format::Csv, "csv"),
            (Format::Tsv, "tsv"),
            (Format::Ndjson, "ndjson"),
            (Format::Parquet, "parquet"),
        ] {
            generate_as(
                rows,
                &dir.join(format!("a.{ext}")),
                &dir.join(format!("b.{ext}")),
                7,
                format,
                Compression::None,
            )
            .expect("the generator");
        }
        Fixture(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run(args: &[&str], file: &Path) -> (i32, String, String) {
    let out = Command::new(BIN)
        .args(args)
        .arg(file)
        .output()
        .expect("compara runs");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn columns_agree_across_the_formats() {
    let f = Fixture::new(2_000);
    let mut seen: Vec<(String, Vec<String>)> = Vec::new();
    for ext in ["csv", "tsv", "ndjson", "parquet"] {
        let (code, stdout, stderr) = run(&["columns"], &f.path(&format!("a.{ext}")));
        assert_eq!(code, 0, "{ext}: {stderr}");
        let names: Vec<String> = stdout.lines().map(|l| l.to_string()).collect();
        assert_eq!(names.len(), 20, "{ext} should list 20 columns: {stdout}");
        assert_eq!(names[0], "account_id", "{ext}");
        assert_eq!(names[1], "txn_id", "{ext}");
        seen.push((ext.to_string(), names));
    }
    let (_, first) = &seen[0];
    for (ext, names) in &seen[1..] {
        assert_eq!(names, first, "{ext} lists different columns than csv");
    }
}

/// The names go to stdout on their own so `columns f | paste -sd,` builds a
/// `--key`; the summary goes to stderr.
#[test]
fn columns_keeps_the_summary_off_stdout() {
    let f = Fixture::new(2_000);
    let (code, stdout, stderr) = run(&["columns"], &f.path("a.parquet"));
    assert_eq!(code, 0);
    assert!(
        !stdout.contains("columns,"),
        "stdout is names only: {stdout}"
    );
    assert!(
        stderr.contains("parquet"),
        "the summary names the format: {stderr}"
    );
    assert!(
        stderr.contains("20 columns"),
        "and the column count: {stderr}"
    );
    // Parquet states its rows in the footer, so no read is needed for them.
    // 2,000 rows plus the one duplicate the recipe adds at this size.
    assert!(stderr.contains("2,001 rows"), "{stderr}");
}

/// A text format cannot state a row count without being read end to end, and
/// `columns` is not the command that should pay for that.
#[test]
fn columns_does_not_claim_a_row_count_it_would_have_to_read_for() {
    let f = Fixture::new(2_000);
    let (_, _, stderr) = run(&["columns"], &f.path("a.csv"));
    assert!(stderr.contains("row count needs a full read"), "{stderr}");
}

/// One column, one row and one file are not said as many are.
#[test]
fn one_of_a_thing_is_counted_as_one() {
    let f = Fixture::new(1);
    let one = f.path("one.csv");
    std::fs::write(&one, "id\n1\n").unwrap();
    let said = run(&["columns"], &one).2;
    assert!(said.contains("csv: 1 column ("), "{said}");
    for (folder, files, want) in [
        ("p1", 1, "1 CSV file read ("),
        ("p2", 2, "2 CSV files read as one ("),
    ] {
        let folder = f.path(folder);
        std::fs::create_dir(&folder).unwrap();
        for n in 0..files {
            std::fs::write(folder.join(format!("{n}.csv")), format!("id\n{n}\n")).unwrap();
        }
        let folder = folder.to_str().unwrap();
        let said = run(&["compare", folder, folder, "-k"], Path::new("id")).2;
        assert!(said.contains(want), "{said}");
    }
}

#[test]
fn head_previews_the_same_rows_from_every_format() {
    let f = Fixture::new(2_000);
    let csv = run(&["head", "-n", "5", "--csv"], &f.path("a.csv"));
    assert_eq!(csv.0, 0, "{}", csv.2);
    for ext in ["tsv", "ndjson", "parquet"] {
        let other = run(&["head", "-n", "5", "--csv"], &f.path(&format!("a.{ext}")));
        assert_eq!(other.0, 0, "{ext}: {}", other.2);
        assert_eq!(
            other.1, csv.1,
            "{ext} previews different rows than csv does"
        );
    }
    // Header plus five rows.
    assert_eq!(csv.1.lines().count(), 6, "{}", csv.1);
}

#[test]
fn head_defaults_to_ten_rows() {
    let f = Fixture::new(2_000);
    let (code, stdout, stderr) = run(&["head", "--csv"], &f.path("a.csv"));
    assert_eq!(code, 0, "{stderr}");
    assert_eq!(stdout.lines().count(), 11, "header plus ten: {stdout}");
}

/// Asking for more rows than the file holds is not an error; it is the file.
#[test]
fn head_stops_at_the_end_of_a_short_file() {
    let f = Fixture::new(2_000);
    let (code, stdout, _) = run(&["head", "-n", "100000", "--csv"], &f.path("a.parquet"));
    assert_eq!(code, 0);
    // 2,000 rows plus the one duplicate the recipe adds at this size, and a header.
    assert_eq!(
        stdout.lines().count(),
        2_001 + 1,
        "{}",
        stdout.lines().count()
    );
}

#[test]
fn the_aligned_table_is_the_default_and_carries_a_rule() {
    let f = Fixture::new(2_000);
    let (code, stdout, _) = run(&["head", "-n", "2"], &f.path("a.csv"));
    assert_eq!(code, 0);
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines.len(), 4, "header, rule, two rows: {stdout}");
    assert!(lines[0].starts_with("account_id"), "{stdout}");
    assert!(lines[1].starts_with("---"), "{stdout}");
}

/// Any number of rows may be asked for, of any format: room is taken for the
/// rows there are. A text file's list was sized for the number, so 10^15 ended
/// the run on a signal and the largest there is in an internal error.
#[test]
fn head_takes_any_row_count() {
    let f = Fixture::new(10);
    for ext in ["csv", "tsv", "ndjson", "parquet"] {
        let file = f.path(&format!("a.{ext}"));
        let whole = run(&["head", "-n", "100", "--csv"], &file);
        assert_eq!(whole.0, 0, "{ext}: {}", whole.2);
        for rows in ["999999999999999", "18446744073709551615"] {
            let many = run(&["head", "-n", rows, "--csv"], &file);
            assert_eq!(many, whole, "{ext} -n {rows}");
        }
    }
}

/// The table to the byte: a cell of 32 characters whole and one of 33 cut to
/// 31 and a marker, a line break or a tab as its escape, columns as wide as
/// their widest cell in characters, no spaces at the end of a line; and the
/// same cells as CSV, quoted where they need it.
#[test]
fn a_preview_is_laid_out_to_the_byte() {
    let f = Fixture::new(1);
    let (whole, long) = ("x".repeat(32), "é".repeat(33));
    let file = f.path("cells.csv");
    let text = format!("id,text,last\n1,{whole},\n2,{long},  \n3,\"a\nb\tc\",\"q\"\"q\"\n,, \n");
    std::fs::write(&file, &text).expect("a fixture");
    let (code, table, stderr) = run(&["head"], &file);
    assert_eq!(code, 0, "{stderr}");
    let wide = |s: &str| format!("{s:<32}");
    let lines = [
        format!("id  {}  last", wide("text")),
        format!("--  {}  ----", "-".repeat(32)),
        format!("1   {whole}"),
        format!("2   {}…", "é".repeat(31)),
        format!("3   {}  q\"q", wide("a\\nb\\tc")),
        String::new(),
    ];
    assert_eq!(table, lines.map(|line| line + "\n").concat());
    let (code, csv, stderr) = run(&["head", "--csv"], &file);
    assert_eq!((code, csv), (0, text), "{stderr}");
}

#[test]
fn a_bad_row_count_is_an_error() {
    let f = Fixture::new(2_000);
    let (code, _, stderr) = run(&["head", "-n", "many"], &f.path("a.csv"));
    assert_eq!(code, 2);
    assert!(stderr.contains("--rows must be a whole number"), "{stderr}");
}

/// A typo in an option used to take the file after it as its value and fail
/// with "needs a value", or quietly do nothing.
#[test]
fn an_option_compara_does_not_have_is_named() {
    let f = Fixture::new(10);
    for (args, said) in [
        (vec!["head", "--bogus"], "unknown option: --bogus"),
        (
            vec!["columns", "--delimeter", ";"],
            "unknown option: --delimeter",
        ),
        (vec!["compare", "-x"], "unknown option: -x"),
        (vec!["head", "--rows-max=3"], "unknown option: --rows-max"),
    ] {
        let (code, _, stderr) = run(&args, &f.path("a.csv"));
        assert_eq!(code, 2, "{args:?}: {stderr}");
        assert!(stderr.contains(said), "{args:?}: {stderr}");
    }
    let (code, _, stderr) = run(&["head", "-n", "3", "--delimiter=,"], &f.path("a.csv"));
    assert_eq!(code, 0, "{stderr}");
}

/// `compara skill` prints the agent skill this build carries: its front
/// matter names it, and every option it tells an agent to use is one that
/// `compara --help` lists.
#[test]
fn the_skill_is_printed_and_names_only_real_options() {
    let out = Command::new(BIN).arg("skill").output().expect("runs");
    assert_eq!(out.status.code(), Some(0));
    let skill = String::from_utf8_lossy(&out.stdout);
    assert!(skill.starts_with("---\nname: compara\n"), "{skill}");
    let help = Command::new(BIN).arg("--help").output().expect("runs");
    let help = String::from_utf8_lossy(&help.stdout);
    for word in skill.split(|c: char| !(c.is_ascii_alphanumeric() || c == '-')) {
        if word.starts_with("--") && word.as_bytes().get(2).is_some_and(u8::is_ascii_alphabetic) {
            assert!(
                help.contains(word),
                "the skill names {word}, which --help does not list"
            );
        }
    }
}

/// A command compara doesn't have is named in one line with the ones it
/// does, not followed by sixty lines of usage; a file given where the command
/// goes gets the line that compares it.
#[test]
fn an_unknown_command_lists_the_commands() {
    let out = Command::new(BIN).arg("diff").output().expect("runs");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains("unknown command \"diff\""), "{stderr}");
    assert!(
        stderr.contains("compare, columns, head, env, skill and version"),
        "{stderr}"
    );
    assert_eq!(stderr.lines().count(), 1, "{stderr}");
    let out = Command::new(BIN)
        .args(["a.csv", "b.csv"])
        .output()
        .expect("runs");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("compara compare a.csv B -k KEY"),
        "{stderr}"
    );
}

/// A URL given where the command goes is named without its credentials, as
/// every other message names one: the line can land in a shared CI log.
#[test]
fn an_unknown_command_names_a_url_without_its_credentials() {
    for (given, shown) in [
        (
            "https://alice:SECRET@h.example/a.csv",
            "https://…@h.example/a.csv",
        ),
        (
            "https://h.example/a.csv?X-Amz-Credential=AKIA&X-Amz-Signature=SECRET",
            "https://h.example/a.csv?…",
        ),
        (
            "https://h.example/c/a.csv?sv=1&sig=SECRET",
            "https://h.example/c/a.csv?…",
        ),
    ] {
        let out = Command::new(BIN)
            .args([given, "b.csv", "-k", "id"])
            .output()
            .expect("runs");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(2), "{stderr}");
        assert!(!stderr.contains("SECRET"), "{stderr}");
        assert!(!stderr.contains("AKIA"), "{stderr}");
        assert!(
            stderr.contains(&format!("unknown command \"{shown}\"")),
            "{stderr}"
        );
        assert!(
            stderr.contains(&format!("compara compare {shown} B -k KEY")),
            "{stderr}"
        );
    }
}

/// Standard input and a compressed file are named as the user gave them,
/// not as the temporary copy compara read; a forced delimiter that isn't in
/// the header says so.
#[test]
fn inputs_are_named_as_given() {
    use std::io::Write;
    let f = Fixture::new(10);
    let mut child = Command::new(BIN)
        .args([
            "compare",
            "-",
            f.path("a.csv").to_str().unwrap(),
            "-k",
            "id",
        ])
        .stdin(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("runs");
    drop(child.stdin.take());
    let out = child.wait_with_output().expect("runs");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("standard input is empty"), "{stderr}");
    assert!(!stderr.contains("compara-"), "a temporary path: {stderr}");

    let gz = f.path("empty.csv.gz");
    let mut enc = flate2::write::GzEncoder::new(
        std::fs::File::create(&gz).unwrap(),
        flate2::Compression::default(),
    );
    enc.write_all(b"").unwrap();
    enc.finish().unwrap();
    let (code, _, stderr) = run(&["columns"], &gz);
    assert_eq!(code, 2, "{stderr}");
    assert!(stderr.contains("empty.csv.gz is empty"), "{stderr}");

    let (code, _, stderr) = run(&["head", "--delimiter", ";"], &f.path("a.csv"));
    assert_eq!(code, 0, "{stderr}");
    assert!(stderr.contains("--delimiter ';' is not in"), "{stderr}");
}

/// A file whose lines end in a carriage return alone is looked at by the
/// reader that takes it, and compared by an engine that reads it, with a
/// note that names the input as it was given.
#[test]
fn a_file_of_carriage_return_lines_is_read() {
    use std::io::Write;
    let f = Fixture::new(1);
    let cr = f.path("mac.csv");
    std::fs::write(&cr, "id,v\r1,a\r2,b\r").unwrap();
    let lf = f.path("unix.csv");
    std::fs::write(&lf, "id,v\n1,a\n2,B\n").unwrap();

    let (code, stdout, stderr) = run(&["columns"], &cr);
    assert_eq!((code, stdout.as_str()), (0, "id\nv\n"), "{stderr}");
    let (code, stdout, stderr) = run(&["head", "--csv"], &cr);
    assert_eq!((code, stdout.as_str()), (0, "id,v\n1,a\n2,b\n"), "{stderr}");

    let mut child = Command::new(BIN)
        .args(["compare", "-", lf.to_str().unwrap(), "-k", "id"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("runs");
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"id,v\r1,a\r2,b\r")
        .unwrap();
    let out = child.wait_with_output().expect("runs");
    let (stdout, stderr) = (
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stdout.starts_with("A 2 rows | B 2 rows | matched 2 (changed 1)"),
        "{stdout}"
    );
    assert!(
        stderr.contains("note: standard input ends its lines with a carriage return alone"),
        "{stderr}"
    );
    assert!(!stderr.contains("compara-"), "a temporary path: {stderr}");
}

/// `compara` with these arguments: its exit code, stdout and stderr.
fn cli(args: &[&str]) -> (i32, String, String) {
    let out = Command::new(BIN).args(args).output().expect("compara runs");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// An option given more than once is not half ignored. The first value was
/// the whole answer: `-k id -k v` compared on `id` alone, and a second `-o`
/// was a report nobody wrote.
#[test]
fn an_option_given_twice_adds_up_or_is_refused() {
    let f = Fixture::new(1);
    let (a, b) = (f.path("x.csv"), f.path("y.csv"));
    std::fs::write(&a, "id,v,w\n1,a,x\n2,b,y\n3,c,z\n").unwrap();
    std::fs::write(&b, "id,v,w\n1,a,x\n2,B,Y\n4,d,z\n").unwrap();
    let (a, b) = (a.to_str().unwrap(), b.to_str().unwrap());
    let counts = |args: &[&str]| {
        let (code, stdout, stderr) = cli(&[&["compare", a, b], args].concat());
        assert!(code == 0 || code == 1, "{args:?}: {stderr}");
        stdout
            .split(" | engine")
            .next()
            .unwrap_or_default()
            .to_string()
    };

    // A list adds up, in either spelling.
    assert_eq!(counts(&["-k", "id", "-k", "v"]), counts(&["-k", "id,v"]));
    assert_ne!(counts(&["-k", "id", "-k", "v"]), counts(&["-k", "id"]));
    assert_eq!(
        counts(&["-k", "id", "-i", "v", "--ignore=w"]),
        counts(&["-k", "id", "-i", "v,w"])
    );
    assert!(counts(&["-k", "id", "-i", "v", "--ignore=w"]).contains("(changed 0)"));

    // One value, given as two: refused, and by the option's name.
    let out = f.path("r.html");
    let (code, _, stderr) = cli(&[
        "compare",
        a,
        b,
        "-k",
        "id",
        "-o",
        "one.html",
        "--out",
        out.to_str().unwrap(),
    ]);
    assert_eq!(code, 2, "{stderr}");
    assert!(
        stderr.contains("--out is given twice, as one.html and as"),
        "{stderr}"
    );
    assert!(!out.exists(), "nothing is written by a refused run");
    let (code, _, stderr) = cli(&[
        "compare",
        a,
        b,
        "-k",
        "id",
        "--max-rows",
        "5",
        "--max-rows=50",
    ]);
    assert_eq!(code, 2, "{stderr}");
    assert!(
        stderr.contains("--max-rows is given twice, as 5 and as 50"),
        "{stderr}"
    );
    // The same value twice is one value.
    assert_eq!(
        counts(&["-k", "id", "--threads", "2", "--threads", "2"]),
        counts(&["-k", "id"])
    );
}

/// `--delimiter` is one character, and a tab can be typed.
#[test]
fn a_tab_delimiter_can_be_named() {
    let f = Fixture::new(5);
    let (a, b) = (f.path("a.tsv"), f.path("b.tsv"));
    let (a, b) = (a.to_str().unwrap(), b.to_str().unwrap());
    let plain = cli(&[
        "compare",
        a,
        b,
        "-k",
        "account_id,txn_id",
        "-i",
        "updated_at",
    ]);
    for tab in ["\\t", "tab", "TAB", "\t"] {
        let named = cli(&[
            "compare",
            a,
            b,
            "-k",
            "account_id,txn_id",
            "-i",
            "updated_at",
            "--delimiter",
            tab,
        ]);
        assert_eq!(named.0, plain.0, "{tab:?}: {}", named.2);
        assert_eq!(
            named.1.split(" | engine").next(),
            plain.1.split(" | engine").next(),
            "{tab:?}"
        );
        assert!(!named.2.contains("is not in"), "{tab:?}: {}", named.2);
    }
    let (code, _, stderr) = cli(&["compare", a, b, "-k", "account_id", "--delimiter", ";;"]);
    assert_eq!(code, 2);
    assert!(
        stderr.contains("--delimiter must be one character"),
        "{stderr}"
    );
    let (code, _, stderr) = cli(&["compare", a, b, "-k", "account_id", "--delimiter", "\""]);
    assert_eq!(code, 2);
    assert!(
        stderr.contains("cannot be a quote or a line break"),
        "{stderr}"
    );
}

/// The elapsed time is always written to the millisecond: a run under one
/// printed `0s`.
#[test]
fn the_time_is_written_to_the_millisecond() {
    let f = Fixture::new(3);
    let a = f.path("a.csv");
    let (code, stdout, stderr) = cli(&[
        "compare",
        a.to_str().unwrap(),
        a.to_str().unwrap(),
        "-k",
        "account_id,txn_id",
    ]);
    assert_eq!(code, 0, "{stderr}");
    let time = stdout.trim_end().rsplit(", ").next().unwrap_or_default();
    let digits = time.strip_suffix('s').and_then(|t| t.split_once('.'));
    assert!(
        matches!(digits, Some((whole, ms)) if !whole.is_empty() && ms.len() == 3),
        "{stdout}"
    );
}

/// A file's text is text: a control character in a name or a value is shown as
/// its escape, where a terminal would clear the screen or change its colours.
/// What a program reads has it as it is.
#[test]
fn a_file_s_control_characters_do_not_reach_the_terminal() {
    let f = Fixture::new(1);
    let (a, b) = (f.path("esc_a.ndjson"), f.path("esc_b.ndjson"));
    let row = |name: &str| format!("{{\"id\":1,\"{name}\":\"x\\u001b[31m\\u009b\\n\"}}\n");
    std::fs::write(&a, row("\\u001b[2Jv")).unwrap();
    std::fs::write(&b, row("\\u001b[2Jw")).unwrap();
    let (a, b) = (a.to_str().unwrap(), b.to_str().unwrap());

    let (code, stdout, stderr) = cli(&["head", a]);
    assert_eq!((code, stderr.as_str()), (0, ""));
    assert_eq!(
        stdout,
        "id  \\u{1b}[2Jv\n--  -------------------\n1   x\\u{1b}[31m\\u{9b}\\n\n"
    );
    let (_, _, stderr) = cli(&["compare", a, b, "-k", "id"]);
    assert_eq!(
        stderr,
        "note: column only in A, not compared: \\u{1b}[2Jv\n\
         note: column only in B, not compared: \\u{1b}[2Jw\n"
    );
    let (_, stdout, _) = cli(&["head", a, "--csv"]);
    assert_eq!(stdout, "id,\u{1b}[2Jv\n1,\"x\u{1b}[31m\u{9b}\n\"\n");
    let (_, stdout, _) = cli(&["columns", a]);
    assert_eq!(stdout, "id\n\u{1b}[2Jv\n");
}

/// A column only one file has is not compared, and the counts cannot show
/// it: a note says so, after them. A target that had lost a column compared
/// as identical to its source, exit 0, with nothing on the terminal.
#[test]
fn a_column_only_one_file_has_is_named_in_a_note() {
    let f = Fixture::new(1);
    let (a, b) = (f.path("wide.csv"), f.path("narrow.csv"));
    std::fs::write(&a, "id,v,w,x\n1,a,p,q\n2,b,r,s\n").unwrap();
    std::fs::write(&b, "id,v,y\n1,a,z\n2,b,z\n").unwrap();
    let (a, b) = (a.to_str().unwrap(), b.to_str().unwrap());

    let (code, stdout, stderr) = cli(&["compare", a, b, "-k", "id"]);
    assert_eq!(code, 0, "the columns both have are the same: {stderr}");
    assert!(stdout.contains("matched 2 (changed 0)"), "{stdout}");
    assert_eq!(
        stderr,
        "note: columns only in A, not compared: w, x\nnote: column only in B, not compared: y\n"
    );
    // The summary on standard output stays one document; the note follows
    // the counts on standard error.
    let (_, stdout, stderr) = cli(&["compare", a, b, "-k", "id", "--json", "-"]);
    assert!(stdout.trim_start().starts_with('{'), "{stdout}");
    assert!(
        stderr.ends_with("note: column only in B, not compared: y\n"),
        "{stderr}"
    );

    // A column the options leave out is known to whoever wrote them.
    let (_, _, stderr) = cli(&["compare", a, b, "-k", "id", "-i", "w,x,y"]);
    assert_eq!(stderr, "");
    let (_, _, stderr) = cli(&["compare", a, b, "-k", "id", "-i", "y"]);
    assert_eq!(stderr, "note: columns only in A, not compared: w, x\n");
    let (_, _, stderr) = cli(&["compare", a, b, "-k", "id", "-c", "v"]);
    assert_eq!(stderr, "");
    // Two files of the same columns: nothing to say.
    let (_, _, stderr) = cli(&["compare", a, a, "-k", "id"]);
    assert_eq!(stderr, "");
}

/// `--fail-on-columns` makes of that note an exit code, and names itself:
/// whichever file has the column, whether rows differ or not, by every engine.
/// It says nothing of a column the options leave out.
#[test]
fn a_column_only_one_file_has_can_fail_the_run() {
    let f = Fixture::new(1);
    let write = |name: &str, text: &str| {
        let path = f.path(name);
        std::fs::write(&path, text).unwrap();
        path.to_str().unwrap().to_string()
    };
    let wide = write("wide.csv", "id,v,w\n1,a,p\n2,b,q\n");
    let narrow = write("narrow.csv", "id,v\n1,a\n2,b\n");
    let differs = write("differs.csv", "id,v\n1,a\n3,b\n");
    let twice = write("twice.csv", "id,v\n1,a\n1,a\n2,b\n");
    let said = "exit 4 (--fail-on-columns): the files don't have the same columns\n";
    for engine in ["auto", "turbo", "sortmerge", "native"] {
        let run = |a: &str, b: &str, more: &[&str]| {
            let args = ["compare", a, b, "-k", "id", "--engine", engine];
            let (code, stdout, stderr) = cli(&[&args[..], more].concat());
            assert!(stdout.contains(" rows | "), "{stdout}{stderr}");
            // Not the one on naming an engine.
            let lines = stderr.split_inclusive('\n');
            let lines = lines.filter(|line| !line.starts_with("note: every engine"));
            (code, lines.collect::<String>())
        };
        let flag = "--fail-on-columns";
        for (a, b, side) in [
            (&wide, &narrow, "A"),
            (&narrow, &wide, "B"),
            (&wide, &differs, "A"),
        ] {
            let note = format!("note: column only in {side}, not compared: w\n");
            for more in [&[flag][..], &[flag, "--exit-zero"], &[flag, "-i", "v"]] {
                assert_eq!(run(a, b, more), (4, format!("{note}{said}")), "{engine}");
            }
            assert_eq!(run(a, b, &["--exit-zero"]), (0, note), "{engine}");
        }
        for (b, more, code) in [
            (&narrow, &["-i", "w"][..], 0),
            (&differs, &["-i", "w"], 1),
            (&narrow, &["-c", "v"], 0),
            (&wide, &[], 0),
        ] {
            let more = [&[flag], more].concat();
            assert_eq!(run(&wide, b, &more), (code, String::new()), "{engine}");
        }
        // A repeated key that has to fail the run too comes first.
        let (code, stderr) = run(&wide, &twice, &[flag, "--fail-on-dups"]);
        assert_eq!(code, 3, "{engine}: {stderr}");
        assert!(!stderr.contains("exit 4"), "{engine}: {stderr}");
    }
}

/// Two files that write their keys in ways of their own read as all rows
/// new: the note says that a key goes by its text. Not where a key matches, or
/// a file has no rows.
#[test]
fn a_pair_with_no_key_in_common_is_told_that_keys_match_by_their_text() {
    let f = Fixture::new(1);
    let write = |name: &str, text: &str| {
        let path = f.path(name);
        std::fs::write(&path, text).unwrap();
        path.to_str().unwrap().to_string()
    };
    let a = write("a.csv", "at,v\n2026-09-01T10:00:00,1\n");
    let b = write("b.csv", "at,v\n2026-09-01 10:00:00,1\n");
    let both = write(
        "both.csv",
        "at,v\n2026-09-01 10:00:00,1\n2026-09-01T10:00:00,1\n",
    );
    let none = write("none.csv", "at,v\n");
    for engine in ["auto", "turbo"] {
        let cli = |a: &str, b: &str| cli(&["compare", a, b, "-k", "at", "--engine", engine]);
        let (code, stdout, stderr) = cli(&a, &b);
        assert_eq!(code, 1, "{stderr}");
        assert!(stdout.contains("matched 0 (changed 0)"), "{stdout}");
        assert_eq!(
            stderr,
            "note: no key of A is in B. Keys match by their text: `compara head FILE` shows how a \
             file has them\n"
        );
        for (a, b) in [(&a, &both), (&both, &b), (&a, &none), (&none, &b)] {
            assert_eq!(cli(a, b).2, "", "{engine}: {a} against {b}");
        }
    }
}

/// `--fail-on-dups` names itself when it sets the exit code.
#[test]
fn exit_3_says_it_came_from_fail_on_dups() {
    let f = Fixture::new(10);
    let one = f.path("one.csv");
    std::fs::write(&one, "id,name\n1,x\n").unwrap();
    let dups = f.path("dups.csv");
    std::fs::write(&dups, "id,name\n1,x\n1,y\n").unwrap();
    let out = Command::new(BIN)
        .args([
            "compare",
            one.to_str().unwrap(),
            dups.to_str().unwrap(),
            "-k",
            "id",
            "--fail-on-dups",
        ])
        .output()
        .expect("runs");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(3), "{stderr}");
    assert!(
        stderr.contains("exit 3 (--fail-on-dups): duplicate keys, A 0, B 1"),
        "{stderr}"
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("duplicate keys A 0, B 1"), "{stdout}");
}

/// An empty file and a binary one are said as what they are, by every
/// command and engine. A binary file used to be read as a CSV with one
/// strange column, and the error blamed the key.
#[test]
fn an_empty_or_binary_file_is_named_as_such() {
    let f = Fixture::new(10);
    let empty = f.path("empty.csv");
    std::fs::write(&empty, b"").unwrap();
    let binary = f.path("bad.bin");
    // Bytes like a compressed or executable file's: control bytes throughout.
    let bytes: Vec<u8> = (0..4000u32)
        .map(|i| (i.wrapping_mul(2654435761) >> 13) as u8)
        .collect();
    std::fs::write(&binary, bytes).unwrap();
    let a = f.path("a.csv");
    for (file, said) in [(&empty, "is empty"), (&binary, "binary data")] {
        for engine in ["turbo", "native", "sortmerge"] {
            let (code, _, stderr) = run(
                &[
                    "compare",
                    a.to_str().unwrap(),
                    "-k",
                    "id",
                    "--engine",
                    engine,
                ],
                file,
            );
            assert_eq!(code, 2, "{engine}: {stderr}");
            assert!(stderr.contains(said), "{engine}: {stderr}");
            assert!(!stderr.contains("key column"), "{engine}: {stderr}");
        }
        for cmd in ["columns", "head"] {
            let (code, stdout, stderr) = run(&[cmd], file);
            assert_eq!(code, 2, "{cmd}: {stderr}");
            assert!(stderr.contains(said), "{cmd}: {stderr}");
            assert!(stdout.is_empty(), "{cmd} printed {stdout:?}");
        }
    }
}

#[test]
fn both_commands_need_a_file() {
    let out = Command::new(BIN).arg("columns").output().expect("runs");
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("columns needs a file"));
    let out = Command::new(BIN).arg("head").output().expect("runs");
    assert_eq!(out.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&out.stderr).contains("head needs a file"));
    // And one file only: a second was passed over without a word.
    for command in ["columns", "head"] {
        let (code, stdout, stderr) = cli(&[command, "a.csv", "b.csv"]);
        assert_eq!((code, stdout.as_str()), (2, ""), "{stderr}");
        assert!(
            stderr.contains(&format!(
                "{command} looks at one file, and was given 2: a.csv, b.csv"
            )),
            "{stderr}"
        );
    }
}

/// `--delimiter '\t'` and `--delimiter tab` are a tab, and a longer value is
/// refused: its first character used to be taken, so `\t` read every row as
/// one column split on a backslash that was not there.
#[test]
fn a_tab_delimiter_can_be_named_and_a_long_one_is_refused() {
    let f = Fixture::new(10);
    let (_, plain, _) = run(&["head", "-n", "3"], &f.path("a.tsv"));
    for tab in ["\\t", "tab", "TAB", "\t"] {
        let (code, stdout, stderr) =
            run(&["head", "-n", "3", "--delimiter", tab], &f.path("a.tsv"));
        assert_eq!(code, 0, "{tab:?}: {stderr}");
        assert_eq!(stdout, plain, "{tab:?}");
        assert!(!stderr.contains("is not in"), "{tab:?}: {stderr}");
    }
    // A quote is refused before anything is read: no note about the file
    // comes ahead of the error.
    let (code, _, stderr) = run(&["head", "--delimiter", "\""], &f.path("a.csv"));
    assert_eq!(code, 2, "{stderr}");
    assert!(
        stderr.starts_with("error: --delimiter cannot be a quote"),
        "{stderr}"
    );
    for command in ["head", "columns"] {
        let (code, _, stderr) = run(&[command, "--delimiter", ",;"], &f.path("a.csv"));
        assert_eq!(code, 2, "{stderr}");
        assert!(
            stderr.contains("--delimiter must be one character, got \",;\""),
            "{stderr}"
        );
    }
}

/// A line break inside a value does not break `head`'s table: each row stays
/// one line, the break shown as its escape, and `--csv` keeps the value.
#[test]
fn head_keeps_a_row_with_a_line_break_on_one_line() {
    let f = Fixture::new(1);
    let path = f.path("breaks.csv");
    std::fs::write(&path, "id,note\n1,\"two\nlines\"\n2,\"a\tb\"\n3,plain\n").unwrap();
    let (code, stdout, stderr) = run(&["head"], &path);
    assert_eq!(code, 0, "{stderr}");
    assert_eq!(
        stdout,
        "id  note\n--  ----------\n1   two\\nlines\n2   a\\tb\n3   plain\n"
    );
    let (_, csv, _) = run(&["head", "--csv"], &path);
    assert!(csv.contains("\"two\nlines\""), "{csv}");
}

/// `columns` lists a JSON file's columns as `compare` finds them, the keys of
/// every object; `head` lists those of the rows it shows, and reads no more.
#[test]
fn columns_of_a_json_file_are_every_object_s_keys() {
    let f = Fixture::new(1);
    let path = f.path("later.ndjson");
    std::fs::write(
        &path,
        "{\"id\":1}\n{\"id\":2,\"v\":\"x\"}\n{\"w\":3,\"id\":3}\n",
    )
    .unwrap();
    let (code, stdout, stderr) = run(&["columns"], &path);
    assert_eq!(code, 0, "{stderr}");
    assert_eq!(stdout, "id\nv\nw\n");
    let (_, one, _) = run(&["head", "-n", "1", "--csv"], &path);
    assert_eq!(one, "id\n1\n");
    let (_, two, _) = run(&["head", "-n", "2", "--csv"], &path);
    assert_eq!(two, "id,v\n1,\n2,x\n");
}

/// A key is a column with its colon and a value, in the first object as in
/// the later ones, as it is a member to the row parser: one with no value
/// (`"zz":}`, `"q":,`) is passed over. Before, each named a column that was
/// empty in every row. One with no colon breaks its object, which the row
/// parser read only as far as the break: the file is refused.
#[test]
fn a_json_key_with_no_value_names_no_column() {
    let f = Fixture::new(1);
    let path = f.path("valueless.ndjson");
    std::fs::write(
        &path,
        "{\"id\":\"1\",\"q\":,\"p\":\"v\"}\n{\"id\":\"2\",\"b\":\"x\"\"zz\":}\n{\"id\":\"3\",\"y\": }\n",
    )
    .unwrap();
    let (code, stdout, stderr) = run(&["columns"], &path);
    assert_eq!(code, 0, "{stderr}");
    assert_eq!(stdout, "id\np\nb\n");
    let (_, rows, _) = run(&["head", "--csv"], &path);
    assert_eq!(rows, "id,p,b\n1,v,\n2,,x\n3,,\n");
    let broken = f.path("colonless.ndjson");
    std::fs::write(
        &broken,
        "{\"id\":\"1\",\"p\":\"v\"}\n{\"id\":\"2\",\"r\"}\n",
    )
    .unwrap();
    let (code, _, stderr) = run(&["columns"], &broken);
    assert_eq!(code, 2, "{stderr}");
    assert!(stderr.contains("line 2 (\"}\") is not JSON"), "{stderr}");
}

/// A later object's name written with an escape is the name its escapes
/// spell, never the first object's name at that place that merely looks the
/// same as written: `a\\\\b` as written spells `a\\b`, a column of its own
/// beside the first object's `a\b`.
#[test]
fn an_escaped_name_is_not_taken_for_the_first_objects_name_at_its_place() {
    let dir = std::env::temp_dir().join(format!(
        "compara-inspect-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let file = dir.join("names.json");
    std::fs::write(
        &file,
        "{\"id\":1,\"a\\\\\\\\b\":1}\n{\"id\":2,\"a\\\\b\":5}\n",
    )
    .expect("the file");
    let (code, stdout, stderr) = run(&["columns"], &file);
    std::fs::remove_dir_all(&dir).ok();
    assert_eq!(code, 0, "{stderr}");
    let names: Vec<&str> = stdout.lines().collect();
    assert_eq!(names, ["id", "a\\\\b", "a\\b"], "{stdout}");
}
