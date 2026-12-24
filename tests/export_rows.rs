//! `turbo`'s added.csv and removed.csv, whose rows the threads format
//! together, are the files one `csv::Writer` makes of the same rows: every
//! row, in key order, quoted alike, at any number of threads, under a stated
//! budget and without one, whatever the keys and the order the files have them
//! in.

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

/// Under `--trim` a cell is written without the spaces around it, and none of
/// them goes to the cell beside it.
#[test]
fn a_trimmed_row_is_written_without_the_spaces_between_its_cells() {
    let dir = std::env::temp_dir().join(format!("compara-export-trim-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let trimmed: Vec<Row> = (0..200)
        .map(|i| row(i).map(|cell| cell.trim().to_string()))
        .collect();
    let spaced: Vec<Row> = (0..200)
        .map(|i| {
            let mut left = i;
            row(i).map(|cell| {
                left += 1;
                format!("{}{cell}{}", " ".repeat(left % 3), " ".repeat(left % 4))
            })
        })
        .collect();
    let (a, b) = (&spaced[..100], &spaced[100..]);
    as_csv(&dir.join("a.csv"), a);
    as_csv(&dir.join("b.csv"), b);
    as_ndjson(&dir.join("a.ndjson"), a);
    as_ndjson(&dir.join("b.ndjson"), b);
    for pair in [["a.csv", "b.csv"], ["a.ndjson", "b.ndjson"]] {
        exports(&dir, pair, &trimmed[..100], &trimmed[100..], &["--trim"]);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Keys of two columns: a region of a few, or none, that thousands of rows
/// share, and an account whose start its region's share, equal for the first
/// bytes past it, of any length, or none.
fn two_keys(i: usize) -> [String; 2] {
    let region = ["north", "", "south", "south-east", "n"][i % 5];
    let mixed = (i as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 40;
    let account = match i % 7 {
        0 if i < 35 => String::new(),
        0..=3 => format!("https://example.com/{region}/accounts/{mixed:09}"),
        4 => format!("{mixed}"),
        5 => format!("{}{mixed:x}", "0".repeat(i % 60)),
        _ => format!("same-same-same-{}", i / 7),
    };
    [region.to_string(), account]
}

/// A report's data.
fn payload(html: &str) -> serde_json::Value {
    let open = "<script id=\"payload\" type=\"application/json\">";
    let from = html.find(open).expect("a plain payload") + open.len();
    let to = from + html[from..].find("</script>").expect("its end");
    serde_json::from_str(&html[from..to]).expect("JSON")
}

#[test]
fn rows_are_in_the_order_of_their_whole_keys() {
    let dir = std::env::temp_dir().join(format!("compara-export-keys-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let header = ["region", "account", "n"];
    let mut rows: Vec<[String; 3]> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for i in 0..30_000 {
        let [region, account] = two_keys(i);
        if seen.insert([region.clone(), account.clone()]) {
            rows.push([region, account, i.to_string()]);
        }
    }
    // An empty cell is no value, and sorts after every one.
    let key = |row: &[String; 3]| {
        let cell = |i: usize| (row[i].is_empty(), row[i].clone());
        (cell(0), cell(1))
    };
    let file = |rows: &[[String; 3]]| {
        let mut out = csv::Writer::from_writer(Vec::new());
        out.write_record(header).expect("a header");
        rows.iter()
            .for_each(|row| out.write_record(row).expect("a row"));
        out.into_inner().expect("written")
    };
    let mut sorted = rows.clone();
    sorted.sort_by_key(key);
    let want = file(&sorted);
    let mut reversed = sorted.clone();
    reversed.reverse();
    std::fs::write(dir.join("none.csv"), file(&[])).expect("a file");
    for (given, rows) in [
        ("made", &rows),
        ("sorted", &sorted),
        ("reversed", &reversed),
    ] {
        std::fs::write(dir.join("rows.csv"), file(rows)).expect("a file");
        for threads in ["1", "4", "16"] {
            for (pair, name) in [
                (["rows.csv", "none.csv"], "removed"),
                (["none.csv", "rows.csv"], "added"),
            ] {
                let out = dir.join("out");
                let _ = std::fs::remove_dir_all(&out);
                let html = dir.join("out.html");
                let ran = Command::new(env!("CARGO_BIN_EXE_compara"))
                    .arg("compare")
                    .args(pair.map(|side| dir.join(side)))
                    .args(["-k", "region,account", "--engine", "turbo"])
                    .args(["--threads", threads, "--max-rows", "20000", "--export-dir"])
                    .arg(&out)
                    .args(["--no-compress", "-o"])
                    .arg(&html)
                    .env("COMPARA_CONTAIN", "0")
                    .env_remove("COMPARA_MEMORY")
                    .output()
                    .expect("compara runs");
                let said = String::from_utf8_lossy(&ran.stderr);
                assert_eq!(ran.status.code(), Some(1), "{given} {threads}: {said}");
                let got = std::fs::read(out.join(format!("{name}.csv"))).expect("the file");
                assert!(
                    got == want,
                    "{name}.csv, {given}, {threads} threads, differs"
                );
                // The report lists the first of the same rows.
                let report = payload(&std::fs::read_to_string(&html).expect("the report"));
                let listed = report[name]["rows"].as_array().expect("rows");
                assert_eq!(listed.len(), sorted.len().min(20_000));
                for (got, want) in listed.iter().zip(&sorted) {
                    let cells = got.as_array().expect("a row").iter();
                    let got: Vec<&str> = cells.map(|c| c.as_str().unwrap_or("")).collect();
                    assert_eq!(got, want, "{name}, {given}, {threads} threads");
                }
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}
