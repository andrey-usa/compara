//! `--trim`, `--ignore-case` and `--tolerance`, held to a plain reading of
//! what they say, in every format and by every engine.
//!
//! The engines compare and hash a value by its bytes under these options too.
//! The reading here goes character by character, so the two share no code: a
//! byte that is no UTF-8 is one of its own, neither a space nor a letter, and
//! differs from every other byte.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};

use compara::contract::CompareResult;
use compara::engine::compare;
use compara::gendata::parquet::{Compression, Writer};
use compara::options::Options;

/// A character, or a byte that is part of none.
type Unit = Result<char, u8>;

/// Values that the options read as one another or do not: spaces in and
/// outside ASCII, letters whose case leaves ASCII (the Kelvin sign is a `k`)
/// or changes their length, numbers a tolerance apart and further, values
/// longer than a word, and at the end bytes that are no UTF-8.
const VALUES: [&[u8]; 34] = [
    b"",
    b" ",
    b"a",
    b"A",
    b" a",
    b"a\t",
    "\u{3000}a".as_bytes(),
    "\u{a0}A\u{2003}".as_bytes(),
    b"k",
    "\u{212a}".as_bytes(),
    "\u{e9}".as_bytes(),
    "\u{c9} ".as_bytes(),
    "\u{130}".as_bytes(),
    "i\u{307}".as_bytes(),
    b"1",
    b"1.0",
    b" 1e0",
    b"1.0004",
    b"1.01",
    b"nan",
    b"NaN",
    b"ACC-00001 of a branch",
    b"acc-00001 of a branch",
    b"acc-00002 of a branch",
    BROKEN[0],
    BROKEN[1],
    BROKEN[2],
    BROKEN[3],
    BROKEN[4],
    BROKEN[5],
    BROKEN[6],
    BROKEN[7],
    BROKEN[8],
    BROKEN[9],
];

/// None has a comma, a quote or a line ending, which a CSV would have to quote.
const BROKEN: [&[u8]; 10] = [
    b"Caf\xe9",
    b"Caf\xe8",
    b"caf\xe9",
    b"Caf\xe9 ",
    b"\xc9",
    b"\xe9",
    b"1\xe9",
    b"1\xe8",
    b"\xe3\x80",
    b"a longer value of Caf\xe9",
];

fn read(v: &[u8], opt: &Options) -> Vec<Unit> {
    let mut units: Vec<Unit> = Vec::new();
    for chunk in v.utf8_chunks() {
        units.extend(chunk.valid().chars().map(Ok));
        units.extend(chunk.invalid().iter().map(|&b| Err(b)));
    }
    if opt.trim {
        let kept = |u: &Unit| !u.is_ok_and(char::is_whitespace);
        let to = units.iter().rposition(kept).map_or(0, |last| last + 1);
        units.truncate(to);
        let from = units.iter().position(kept).unwrap_or(0);
        units.drain(..from);
    }
    if opt.ignore_case {
        let lower = |u: Unit| match u {
            Ok(c) => c.to_lowercase().map(Ok).collect(),
            Err(_) => vec![u],
        };
        units = units.into_iter().flat_map(lower).collect();
    }
    units
}

fn differ(x: &[u8], y: &[u8], opt: &Options) -> bool {
    let (x, y) = (read(x, opt), read(y, opt));
    let number = |units: &[Unit]| {
        let text: String = units.iter().copied().collect::<Result<_, u8>>().ok()?;
        let n: f64 = text.trim().parse().ok()?;
        n.is_finite().then_some(n)
    };
    match (number(&x), number(&y)) {
        (Some(x), Some(y)) if opt.tolerance > 0.0 => (x - y).abs() > opt.tolerance,
        _ => x != y,
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Format {
    Csv,
    Ndjson,
    ParquetDictionary,
    ParquetPlain,
}

/// A table of two columns, `k` and `v`.
fn write(dir: &Path, name: &str, rows: &[[&[u8]; 2]], format: Format) -> PathBuf {
    let join = |parts: [&[u8]; 5]| parts.concat();
    match format {
        Format::Csv => {
            let path = dir.join(format!("{name}.csv"));
            let lines = rows.iter().map(|[k, v]| join([b"", k, b",", v, b"\n"]));
            fs::write(
                &path,
                [b"k,v\n".to_vec(), lines.collect::<Vec<_>>().concat()].concat(),
            )
            .expect("write");
            path
        }
        Format::Ndjson => {
            let path = dir.join(format!("{name}.ndjson"));
            let lines = rows
                .iter()
                // A tab is written as JSON has to have it.
                .map(|row| row.map(|v| v.to_vec()).map(|v| escaped(&v)))
                .map(|[k, v]| join([br#"{"k":""#, &k, br#"","v":""#, &v, b"\"}\n"]));
            fs::write(&path, lines.collect::<Vec<_>>().concat()).expect("write");
            path
        }
        Format::ParquetDictionary | Format::ParquetPlain => {
            let path = dir.join(format!("{name}-{format:?}.parquet"));
            let mut w =
                Writer::create(&path, &["k", "v"], Compression::None, 1024).expect("create");
            if format == Format::ParquetPlain {
                w = w.with_dictionary_limit(0);
            }
            // The writer takes text: a value that is none is written as text
            // of its length, and put in its place after.
            let stand_ins: Vec<String> = (0..BROKEN.len())
                .map(|i| {
                    ["q", "r", "s", "t", "u", "v", "w", "x", "y", "z"][i].repeat(BROKEN[i].len())
                })
                .collect();
            for row in rows {
                let cells = row.map(|v| match BROKEN.iter().position(|b| *b == v) {
                    Some(i) => stand_ins[i].as_str(),
                    None => std::str::from_utf8(v).expect("listed in BROKEN"),
                });
                w.write_row(cells.into_iter()).expect("write");
            }
            w.finish().expect("finish");
            let mut file = fs::read(&path).expect("read");
            for (stand_in, value) in stand_ins.iter().zip(BROKEN) {
                // As a page has it: the length in four bytes, then the value.
                let stored = |v: &[u8]| [&(v.len() as u32).to_le_bytes(), v].concat();
                let (from, to) = (stored(stand_in.as_bytes()), stored(value));
                let mut at = 0;
                while let Some(i) = file[at..].windows(from.len()).position(|w| w == from) {
                    file[at + i..][..to.len()].copy_from_slice(&to);
                    at += i + to.len();
                }
            }
            fs::write(&path, file).expect("write");
            path
        }
    }
}

fn escaped(v: &[u8]) -> Vec<u8> {
    let tab = |&b: &u8| if b == b'\t' { b"\\t".to_vec() } else { vec![b] };
    v.iter().flat_map(tab).collect()
}

fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("compara-options-{name}-{}", std::process::id()));
    fs::create_dir_all(&dir).expect("temp dir");
    dir
}

fn run(a: &Path, b: &Path, opt: &Options, engine: &str) -> CompareResult {
    let mut opt = opt.clone();
    opt.engine = engine.into();
    compare(a, b, &mut opt)
        .unwrap_or_else(|e| panic!("{} with {}, {engine}: {e}", a.display(), b.display()))
}

/// Every pair of formats, under every set of the options, with the engines
/// that read it. The two that read UTF-8 alone get no other value.
fn each_way(mut check: impl FnMut(Format, Format, &Options, &[&str], bool)) {
    use Format::{Csv, Ndjson, ParquetDictionary, ParquetPlain};
    for (a, b) in [
        (Csv, Csv),
        (Ndjson, Ndjson),
        (ParquetDictionary, ParquetDictionary),
        (ParquetPlain, ParquetPlain),
        (ParquetDictionary, ParquetPlain),
        (Csv, Ndjson),
        (Ndjson, ParquetDictionary),
        (ParquetPlain, Csv),
    ] {
        for options in 0..8 {
            let mut opt = Options::with_key(["k"]);
            opt.trim = options & 1 != 0;
            opt.ignore_case = options & 2 != 0;
            opt.tolerance = if options & 4 != 0 { 0.001 } else { 0.0 };
            check(a, b, &opt, &["auto", "turbo"], true);
            if (a, b) == (Csv, Csv) {
                check(a, b, &opt, &["native", "sortmerge"], false);
            }
        }
    }
}

fn values(broken: bool) -> Vec<&'static [u8]> {
    let kept = |v: &&[u8]| broken || !BROKEN.contains(v);
    VALUES.into_iter().filter(kept).collect()
}

fn said(a: Format, b: Format, opt: &Options, engine: &str) -> String {
    let Options {
        trim,
        ignore_case,
        tolerance,
        ..
    } = opt;
    format!(
        "{a:?} with {b:?} by {engine}, trim {trim}, ignore case {ignore_case}, tolerance {tolerance}"
    )
}

/// Each value against each other one, as a cell: a row is changed, blanked or
/// filled exactly where the reading says so. Bytes that are no UTF-8 were all
/// read as U+FFFD under an option, so `Caf\xE9` and `Caf\xE8` were no change.
#[test]
fn a_cell_changes_where_the_options_leave_two_values() {
    let dir = scratch("cells");
    each_way(|a, b, opt, engines, broken| {
        let values = values(broken);
        let n = values.len();
        let ids: Vec<String> = (0..n * n).map(|i| format!("id{i}")).collect();
        let side = |pick: fn(usize, usize) -> usize| -> Vec<[&[u8]; 2]> {
            let row = |i: usize| [ids[i].as_bytes(), values[pick(i, n)]];
            (0..n * n).map(row).collect()
        };
        let (left, right) = (side(|i, n| i / n), side(|i, n| i % n));
        let pair = (write(&dir, "a", &left, a), write(&dir, "b", &right, b));
        let mut want = HashSet::new();
        let (mut blanked, mut filled) = (0, 0);
        for ([id, x], [_, y]) in left.iter().zip(&right) {
            if differ(x, y, opt) {
                want.insert(String::from_utf8_lossy(id).into_owned());
                blanked += u64::from(read(y, opt).is_empty());
                filled += u64::from(read(x, opt).is_empty());
            }
        }
        for engine in engines {
            let mut opt = opt.clone();
            opt.max_rows = n * n;
            let got = run(&pair.0, &pair.1, &opt, engine);
            let what = said(a, b, &opt, engine);
            let changed: HashSet<String> = got
                .changed
                .rows
                .iter()
                .map(|row| row[0].value().expect("a key").to_string())
                .collect();
            let wrong: Vec<_> = changed
                .symmetric_difference(&want)
                .map(|id| id[2..].parse::<usize>().unwrap())
                .map(|i| {
                    (
                        values[i / n].escape_ascii().to_string(),
                        values[i % n].escape_ascii().to_string(),
                    )
                })
                .collect();
            assert!(
                wrong.is_empty(),
                "{what}: {} wrong, {:?}",
                wrong.len(),
                &wrong[..wrong.len().min(5)]
            );
            let column = &got.columns[0];
            assert_eq!(
                (
                    column.changed as usize,
                    column.blanked as u64,
                    column.filled as u64
                ),
                (want.len(), blanked, filled),
                "{what}"
            );
        }
    });
    let _ = fs::remove_dir_all(&dir);
}

/// As a key: two rows match, and one file repeats a key, exactly where the
/// reading leaves one value. A tolerance is not asked of a key.
#[test]
fn a_key_matches_where_the_options_leave_one_value() {
    let dir = scratch("keys");
    each_way(|a, b, opt, engines, broken| {
        // Half of the values are in both files, a quarter in each alone.
        let values = values(broken);
        let of = |sides: [usize; 3]| -> Vec<[&[u8]; 2]> {
            let kept = values
                .iter()
                .enumerate()
                .filter(|(i, _)| sides.contains(&(i % 4)));
            kept.map(|(_, v)| [*v, b"x".as_slice()]).collect()
        };
        let (left, mut right) = (of([0, 1, 2]), of([1, 2, 3]));
        right.reverse();
        let pair = (write(&dir, "a", &left, a), write(&dir, "b", &right, b));
        let count = |rows: &[[&[u8]; 2]]| {
            let mut keys: HashMap<Vec<Unit>, usize> = HashMap::new();
            for [k, _] in rows {
                *keys.entry(read(k, opt)).or_default() += 1;
            }
            keys
        };
        let (in_a, in_b) = (count(&left), count(&right));
        let matched = in_a.keys().filter(|k| in_b.contains_key(*k)).count();
        // Every value is the same, so a key differs where one file has it
        // more often.
        let both = in_a.iter().filter_map(|(k, n)| Some((n, in_b.get(k)?)));
        let changed = both.filter(|(n, m)| n != m).count();
        let repeated = |keys: &HashMap<_, usize>| keys.values().filter(|n| **n > 1).count();
        let want = (
            matched,
            in_b.len() - matched,
            in_a.len() - matched,
            repeated(&in_a),
            repeated(&in_b),
            changed,
            changed,
        );
        for engine in engines {
            let n = run(&pair.0, &pair.1, opt, engine).counts;
            let got = [
                n.matched,
                n.added,
                n.removed,
                n.a_dup_keys,
                n.b_dup_keys,
                n.changed,
                n.changed_dup_keys,
            ];
            let got = got.map(|n| n as usize);
            assert_eq!(got, <[usize; 7]>::from(want), "{}", said(a, b, opt, engine));
        }
    });
    let _ = fs::remove_dir_all(&dir);
}

/// A CSV or Parquet cell that holds the JSON of a nested value is read as
/// JSON before its case is dropped: read after, the letter that an escape such
/// as `\u00C9` names kept its capital, and a cell that `json.dumps` wrote was a
/// change from the value it was written from.
#[test]
fn a_nested_values_json_is_read_before_its_case_is_dropped() {
    let dir = scratch("nested");
    let a = dir.join("a.ndjson");
    fs::write(&a, "{\"k\":\"1\",\"v\":{\"City\":\"\u{c9}vora\"}}\n").expect("write");
    let cell = br#"{"city": "\u00C9VORA"}"#;
    let csv = dir.join("b.csv");
    let quoted = String::from_utf8_lossy(cell).replace('"', "\"\"");
    fs::write(&csv, format!("k,v\n1,\"{quoted}\"\n")).expect("write");
    let parquet = write(&dir, "b", &[[b"1", cell]], Format::ParquetDictionary);
    let mut opt = Options::with_key(["k"]);
    opt.ignore_case = true;
    for b in [&csv, &parquet] {
        for engine in ["auto", "turbo"] {
            for (x, y) in [(&a, b), (b, &a)] {
                assert_eq!(
                    run(x, y, &opt, engine).counts.changed,
                    0,
                    "{} {}",
                    x.display(),
                    y.display()
                );
                let mut plain = opt.clone();
                plain.ignore_case = false;
                assert_eq!(run(x, y, &plain, engine).counts.changed, 1);
            }
        }
    }
    let _ = fs::remove_dir_all(&dir);
}

/// Two cells spelled alike are told equal before either is read, and only
/// where both are read the same way: `[1, 2]` as an array is `[1,2]`, and as a
/// string it is its six characters.
#[test]
fn an_array_and_a_string_spelled_alike_are_two_values() {
    let dir = scratch("spelled");
    let (a, b) = (dir.join("a.ndjson"), dir.join("b.ndjson"));
    let rows = |quote: &str| -> String {
        let row = |(id, v)| format!("{{\"k\":\"{id}\",\"v\":{quote}{v}{quote}}}\n");
        [(1, "[1, 2]"), (2, "[1,2]"), (3, "[ ]")].map(row).concat()
    };
    fs::write(&a, rows("")).expect("write");
    fs::write(&b, rows("\"")).expect("write");
    for options in 0..8 {
        let mut opt = Options::with_key(["k"]);
        opt.trim = options & 1 != 0;
        opt.ignore_case = options & 2 != 0;
        opt.tolerance = if options & 4 != 0 { 0.001 } else { 0.0 };
        for engine in ["auto", "turbo"] {
            let what = said(Format::Ndjson, Format::Ndjson, &opt, engine);
            assert_eq!(run(&a, &b, &opt, engine).counts.changed, 2, "{what}");
            assert_eq!(run(&a, &a, &opt, engine).counts.changed, 0, "{what}");
        }
    }
    let _ = fs::remove_dir_all(&dir);
}
