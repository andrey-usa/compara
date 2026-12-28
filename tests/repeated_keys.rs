//! The rows of a key that a file has more than once, compared as a group: in
//! any order, one to one, whatever engine reads them and from whatever format.
//!
//! `scripts/check_groups.py` holds the same against a model over random files.
//! Here is what a user meets: the line, the exit code, the JSON summary, the
//! report, and a key that every row has.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use compara::contract::CompareResult;
use compara::engine::compare;
use compara::gendata::parquet::{Compression, Writer};
use compara::options::{Engine, Options};
use serde_json::{Value, json};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir =
            std::env::temp_dir().join(format!("compara-repeated-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("a temp directory");
        Scratch(dir)
    }

    fn path(&self, name: &str) -> String {
        self.0.join(name).to_string_lossy().into_owned()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

const COLUMNS: [&str; 3] = ["id", "name", "v"];

#[derive(Clone, Copy, Debug, PartialEq)]
enum Format {
    Csv,
    Ndjson,
    ParquetDictionary,
    ParquetPlain,
}

const FORMATS: [Format; 4] = [
    Format::Csv,
    Format::Ndjson,
    Format::ParquetDictionary,
    Format::ParquetPlain,
];

fn write(path: &str, rows: &[[&str; 3]], format: Format) {
    let text = match format {
        Format::Csv => rows.iter().fold(COLUMNS.join(",") + "\n", |text, row| {
            text + &row.join(",") + "\n"
        }),
        Format::Ndjson => rows.iter().fold(String::new(), |text, [id, name, v]| {
            text + &json!({"id": id, "name": name, "v": v}).to_string() + "\n"
        }),
        Format::ParquetDictionary | Format::ParquetPlain => {
            let path = Path::new(path);
            let mut w = Writer::create(path, &COLUMNS, Compression::None, 1024).expect("a file");
            if format == Format::ParquetPlain {
                w = w.with_dictionary_limit(0);
            }
            for row in rows {
                w.write_row(row.iter().copied()).expect("a row");
            }
            w.finish().expect("the footer");
            return;
        }
    };
    fs::write(path, text).expect("a file");
}

fn run(a: &str, b: &str, engine: Engine) -> CompareResult {
    let mut opt = Options::with_key(["id"]);
    opt.engine = engine.label().to_string();
    compare(Path::new(a), Path::new(b), &mut opt).unwrap_or_else(|e| panic!("{engine}: {e}"))
}

/// Rows of a key in A and in B, and the cells shown where they differ, each as
/// its column, A's value and B's: `None` where the two are the same rows.
type Case<'c> = (&'c [[&'c str; 3]], &'c [[&'c str; 3]], Option<Value>);

#[test]
fn rows_of_a_repeated_key_pair_off_in_any_order() {
    let cases: [Case; 7] = [
        // A later row differs.
        (
            &[["1", "a", "1"], ["1", "b", "2"]],
            &[["1", "a", "1"], ["1", "b", "3"]],
            Some(json!([[1, "2", "3"]])),
        ),
        // A row that only one file has. B has no row left, and shows its first.
        (
            &[["1", "a", "1"], ["1", "b", "2"]],
            &[["1", "a", "1"]],
            Some(json!([[0, "b", "a"], [1, "2", "1"]])),
        ),
        (
            &[["1", "a", "1"]],
            &[["1", "a", "1"], ["1", "zzz", "999"]],
            Some(json!([[0, "a", "zzz"], [1, "1", "999"]])),
        ),
        // The same rows in another order.
        (
            &[["1", "a", "1"], ["1", "b", "2"]],
            &[["1", "b", "2"], ["1", "a", "1"]],
            None,
        ),
        // The same row once more: a difference with no cell to show.
        (
            &[["1", "a", "1"], ["1", "a", "1"]],
            &[["1", "a", "1"]],
            Some(json!([])),
        ),
        // As many rows, and each of B's is in A, but not as often.
        (
            &[["1", "a", "1"], ["1", "a", "1"], ["1", "b", "2"]],
            &[["1", "b", "2"], ["1", "a", "1"], ["1", "b", "2"]],
            Some(json!([[0, "a", "b"], [1, "1", "2"]])),
        ),
        // Of the rows left, each file's first.
        (
            &[["1", "a", "1"], ["1", "c", "4"], ["1", "b", "2"]],
            &[["1", "b", "2"], ["1", "d", "4"], ["1", "e", "5"]],
            Some(json!([[0, "a", "d"], [1, "1", "4"]])),
        ),
    ];
    let scratch = Scratch::new("cases");
    // A key that both files have once, on each side of the one that repeats.
    let [before, after] = [["0", "x", "7"], ["2", "y", "8"]];
    for (n, (a, b, shown)) in cases.iter().enumerate() {
        let of = |rows: &[[&'static str; 3]]| [&[before], rows, &[after]].concat();
        for (from, to) in FORMATS.iter().flat_map(|x| FORMATS.map(|y| (*x, y))) {
            let [pa, pb] = [("a", from), ("b", to)]
                .map(|(side, format)| scratch.path(&format!("{n}{side}-{format:?}")));
            write(&pa, &of(a), from);
            write(&pb, &of(b), to);
            let text = (from, to) == (Format::Csv, Format::Csv);
            let engines: &[Engine] = if text {
                &[Engine::Turbo, Engine::Native, Engine::SortMerge]
            } else {
                &[Engine::Turbo]
            };
            for engine in [&[Engine::Auto], engines].concat() {
                let got = run(&pa, &pb, engine);
                let what = format!("case {n}, {from:?} against {to:?}, {engine}");
                let differs = i64::from(shown.is_some());
                let c = &got.counts;
                assert_eq!((c.matched, c.added, c.removed), (3, 0, 0), "{what}");
                assert_eq!((c.changed, c.unchanged), (differs, 3 - differs), "{what}");
                assert_eq!(c.changed_dup_keys, differs, "{what}");
                assert_eq!(got.identical(), shown.is_none(), "{what}");
                let changed = json!(got.changed)["rows"].clone();
                let want = shown.iter().map(|cells| json!(["1", cells])).collect();
                assert_eq!(changed, Value::Array(want), "{what}");
            }
        }
    }
}

/// `compara compare A B -k id` with `args`: the exit code and what it printed.
fn compara(a: &str, b: &str, args: &[&str]) -> (i32, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args(["compare", a, b, "-k", "id"])
        .args(args)
        .output()
        .expect("compara runs");
    let text = [out.stdout, out.stderr].concat();
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&text).into_owned(),
    )
}

#[test]
fn a_run_says_that_the_rows_of_a_repeated_key_differ() {
    let scratch = Scratch::new("said");
    let [a, b, turned, page, json] =
        ["a.csv", "b.csv", "turned.csv", "r.html", "s.json"].map(|name| scratch.path(name));
    let once = ["2", "y", "8"];
    let rows = [["1", "a", "1"], ["1", "a", "1"], ["1", "b", "2"], once];
    write(&a, &rows, Format::Csv);
    write(&b, &rows[1..], Format::Csv);
    write(&turned, &[rows[3], rows[2], rows[0], rows[1]], Format::Csv);

    let (code, said) = compara(&a, &b, &["-o", &page, "--no-compress", "--json", &json]);
    assert_eq!(code, 1, "{said}");
    let line = "| matched 2 (changed 1, 1 of them a repeated key) | added 0 | removed 0 |";
    assert!(said.contains(line), "{said}");
    let summary: Value = serde_json::from_str(&fs::read_to_string(&json).unwrap()).unwrap();
    assert_eq!(summary["counts"]["changed_dup_keys"], 1);
    // No cell differs, so the page has to say in words what does.
    let page = fs::read_to_string(&page).expect("the report");
    assert!(page.contains(r#""rows":[["1",[]]]"#));
    assert!(page.contains("One file has more rows with this key"));

    // In another order nothing differs, and the line is as it always was.
    let (code, said) = compara(&a, &turned, &[]);
    assert_eq!(code, 0, "{said}");
    assert!(said.contains("| matched 2 (changed 0) |"), "{said}");
    let (code, said) = compara(&a, &turned, &["--fail-on-dups"]);
    assert_eq!(code, 3, "{said}");
}

/// One key that every row has is one group of the whole file, which is where
/// the rows of a group cost the most. Under a heap limit and under `--memory`
/// each run answers as a free one does, or refuses and names the limit.
///
/// Linux only, as `tests/out_of_memory.rs` says.
#[test]
#[cfg(target_os = "linux")]
fn one_key_in_every_row_is_answered_or_refused_at_a_limit() {
    const ROWS: usize = 40_000;
    let scratch = Scratch::new("limit");
    let cells: Vec<[String; 2]> = (0..ROWS)
        .map(|i| [format!("name {}", i % 977), i.to_string()])
        .collect();
    let mut a: Vec<[&str; 3]> = cells.iter().map(|[n, v]| ["k", n, v]).collect();
    // Prime to the count, so that B has every row once, far from its place.
    let mut b: Vec<_> = (0..ROWS).map(|i| a[i * 7919 % ROWS]).collect();
    b[ROWS / 2][2] = "-1";
    a.push(["l", "once", "0"]);
    b.push(["l", "once", "0"]);

    let mut wrong = Vec::new();
    for format in [Format::Csv, Format::Ndjson, Format::ParquetPlain] {
        let [pa, pb] = ["a", "b"].map(|side| scratch.path(&format!("{side}-{format:?}")));
        write(&pa, &a, format);
        write(&pb, &b, format);
        let limits = [4, 8, 12, 16, 20, 24, 32, 48, 96]
            .map(|mb| (format!("ulimit -d {}; ", mb * 1024), String::new()));
        let budgets = [2, 4, 6, 8, 12, 16, 32].map(|mb| (String::new(), format!("--memory {mb}M")));
        for (named, runs) in [("out of memory", &limits[..]), ("--memory", &budgets[..])] {
            let (mut answered, mut refused) = (0, 0);
            for (limit, budget) in runs {
                let line = format!(
                    "{limit}exec {} compare {pa} {pb} -k id --threads 4 {budget}",
                    env!("CARGO_BIN_EXE_compara"),
                );
                let out = Command::new("bash")
                    .args(["-c", &line])
                    .output()
                    .expect("bash");
                let text =
                    [out.stdout, out.stderr].map(|t| String::from_utf8_lossy(&t).into_owned());
                match out.status.code() {
                    Some(1)
                        if text[0].contains("matched 2 (changed 1, 1 of them a repeated key)") =>
                    {
                        answered += 1;
                    }
                    Some(2) if text[1].contains(named) => refused += 1,
                    code => wrong.push(format!("{format:?} {limit}{budget}: {code:?} {text:?}")),
                }
            }
            assert!(
                answered > 0 && refused > 0,
                "{format:?}, {named}: {answered} answered, {refused} refused, so no limit was near"
            );
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
