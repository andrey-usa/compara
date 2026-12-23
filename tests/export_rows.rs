//! `turbo`'s added.csv and removed.csv, whose rows the threads format
//! together, are the files one `csv::Writer` makes of the same rows: every
//! row, in key order, quoted alike, at any number of threads, under a stated
//! budget and without one.

use std::path::{Path, PathBuf};
use std::process::Command;

/// Rows a side of the pair whose files take many runs a thread.
const MANY: usize = 40_000;

type Row = [String; 4];

const HEADER: [&str; 4] = ["id", "name", "note", "n"];

/// Row `i`: its key out of the file's order, and every kind of value the
/// writer quotes or leaves as it is, a few far longer than a run's share.
fn row(i: usize) -> Row {
    let mixed = (i as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let name = [
        "plain",
        "",
        "a,b",
        "say \"so\"",
        "two\nlines",
        "cr\r\nlf",
        "caf\u{e9}",
        " spaces ",
        "\"",
        "'",
    ][mixed as usize % 10];
    let long = if i % 9_001 == 5 {
        300_000
    } else {
        (mixed >> 32) as usize % 120
    };
    let text = if i.is_multiple_of(3) { "x,\"" } else { "abc" };
    [
        format!("k{:08}", mixed >> 40),
        name.to_string(),
        text.repeat(long / 3),
        i.to_string(),
    ]
}

/// The rows as the export has them: in key order, by the csv crate's writer.
fn written(rows: &[Row]) -> Vec<u8> {
    let mut rows = rows.to_vec();
    rows.sort();
    let mut out = csv::Writer::from_writer(Vec::new());
    out.write_record(HEADER).expect("a header");
    for row in &rows {
        out.write_record(row).expect("a row");
    }
    out.into_inner().expect("written")
}

fn as_csv(path: &Path, rows: &[Row]) {
    let mut out = csv::Writer::from_path(path).expect("a file");
    out.write_record(HEADER).expect("a header");
    for row in rows {
        out.write_record(row).expect("a row");
    }
    out.flush().expect("written");
}

fn as_ndjson(path: &Path, rows: &[Row]) {
    let mut text = String::new();
    for row in rows {
        let cells: Vec<String> = HEADER
            .iter()
            .zip(row)
            .map(|(name, value)| {
                format!("{name:?}:{}", serde_json::to_string(value).expect("text"))
            })
            .collect();
        text.push_str(&format!("{{{}}}\n", cells.join(",")));
    }
    std::fs::write(path, text).expect("a file");
}

/// Exports `a` against `b` and holds both files to what the rows only one of
/// them has are written as.
fn exports(dir: &Path, [a, b]: [&str; 2], removed: &[Row], added: &[Row], args: &[&str]) {
    let out: PathBuf = dir.join("out");
    let _ = std::fs::remove_dir_all(&out);
    let ran = Command::new(env!("CARGO_BIN_EXE_compara"))
        .arg("compare")
        .args([dir.join(a), dir.join(b)])
        .args(["-k", "id", "--engine", "turbo", "--export-dir"])
        .arg(&out)
        .args(args)
        .env("COMPARA_CONTAIN", "0")
        .env_remove("COMPARA_MEMORY")
        .output()
        .expect("compara runs");
    let said = String::from_utf8_lossy(&ran.stderr);
    let same = removed.is_empty() && added.is_empty();
    assert_eq!(
        ran.status.code(),
        Some(i32::from(!same)),
        "{a} {b} {args:?}: {said}"
    );
    for (name, rows) in [("added.csv", added), ("removed.csv", removed)] {
        let got = std::fs::read(out.join(name)).expect("an export file");
        // Not `assert_eq!`: a difference would print megabytes.
        assert!(
            got == written(rows),
            "{name} of {a} against {b} {args:?} differs"
        );
    }
}

#[test]
fn added_and_removed_rows_are_written_as_one_writer_writes_them() {
    let dir = std::env::temp_dir().join(format!("compara-export-rows-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let rows: Vec<Row> = (0..2 * MANY).map(row).collect();
    // A thousand rows are in both files.
    let (a, b) = (&rows[..MANY + 500], &rows[MANY - 500..]);
    let (removed, added) = (&rows[..MANY - 500], &rows[MANY + 500..]);
    as_csv(&dir.join("a.csv"), a);
    as_csv(&dir.join("b.csv"), b);
    as_csv(&dir.join("none.csv"), &[]);
    as_ndjson(&dir.join("a.ndjson"), a);
    as_ndjson(&dir.join("b.ndjson"), b);
    for threads in ["1", "4", "16"] {
        let args = ["--threads", threads];
        exports(&dir, ["a.csv", "b.csv"], removed, added, &args);
        exports(&dir, ["a.ndjson", "b.ndjson"], removed, added, &args);
        let stated = ["--threads", threads, "--memory", "200M"];
        exports(&dir, ["a.csv", "b.csv"], removed, added, &stated);
        // One file with no rows, either way round, and neither file with any
        // of its own.
        exports(&dir, ["a.csv", "none.csv"], a, &[], &args);
        exports(&dir, ["none.csv", "b.csv"], &[], b, &args);
        exports(&dir, ["a.csv", "a.csv"], &[], &[], &args);
    }
    let _ = std::fs::remove_dir_all(&dir);
}
