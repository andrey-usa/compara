//! A side made of several files -- a directory, or a glob -- is read as the
//! files one after another: the answer is the one the concatenated file gives,
//! in every format, and the files that cannot be one table are refused with
//! the file and the difference named.

use std::path::{Path, PathBuf};
use std::process::Command;

use compara::gendata::parquet::{Compression, Writer};

struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch(tag: &str) -> Dir {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let dir = std::env::temp_dir().join(format!(
        "compara-many-{tag}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    Dir(dir)
}

fn generate(dir: &Path, prefix: &str, rows: &str, seed: &str, extra: &[&str]) {
    let out = Command::new(env!("CARGO_BIN_EXE_compara-gen-data"))
        .args([
            "--rows",
            rows,
            "--seed",
            seed,
            "--prefix",
            prefix,
            "--out-dir",
        ])
        .arg(dir)
        .args(extra)
        .output()
        .unwrap();
    assert!(out.status.success(), "{out:?}");
}

/// Exit code, stderr, and the summary without its run facts.
fn compare(a: &str, b: &str, args: &[&str]) -> (i32, String, String) {
    compare_under(None, a, b, args)
}

/// [`compare`], under `ulimit -d KB` when `kb` is given (with no core file).
fn compare_under(kb: Option<u64>, a: &str, b: &str, args: &[&str]) -> (i32, String, String) {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let json = std::env::temp_dir().join(format!(
        "compara-many-summary-{}-{}.json",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_file(&json);
    let mut cmd = match kb {
        None => Command::new(env!("CARGO_BIN_EXE_compara")),
        Some(kb) => {
            let mut c = Command::new("bash");
            c.arg("-c")
                .arg(format!("ulimit -c 0; ulimit -d {kb}; exec \"$0\" \"$@\""))
                .arg(env!("CARGO_BIN_EXE_compara"))
                .env_remove("COMPARA_CONTAIN");
            c
        }
    };
    let out = cmd
        .args(["compare", a, b])
        .args(args)
        .arg("--json")
        .arg(&json)
        .output()
        .unwrap();
    let summary = std::fs::read_to_string(&json)
        .ok()
        .map(|t| {
            let mut v: serde_json::Value = serde_json::from_str(&t).unwrap();
            v.as_object_mut().unwrap().remove("meta");
            v.to_string()
        })
        .unwrap_or_default();
    let _ = std::fs::remove_file(&json);
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        summary,
    )
}

const KEY: [&str; 4] = ["-k", "account_id,txn_id", "-i", "updated_at"];

/// The text of `files` as one CSV: the first header, every row.
fn concatenated(files: &[PathBuf], to: &Path) {
    let mut out = String::new();
    for (i, f) in files.iter().enumerate() {
        let text = std::fs::read_to_string(f).unwrap();
        let body = if i == 0 {
            &text[..]
        } else {
            &text[text.find('\n').unwrap() + 1..]
        };
        out.push_str(body);
    }
    std::fs::write(to, out).unwrap();
}

/// Two seeds, so the parts repeat keys across files: which occurrence comes
/// first depends on the order the parts are read in, and is checked here.
#[test]
fn a_directory_or_a_glob_is_its_files_in_path_order() {
    let d = scratch("order");
    let gen_dir = d.0.join("gen");
    for (p, rows, seed) in [("p", "20k", "1"), ("q", "7k", "2"), ("r", "3k", "3")] {
        for fmt in ["csv", "parquet", "ndjson"] {
            let extra: &[&str] = match fmt {
                "parquet" => &[
                    "--format",
                    "parquet",
                    "--compression",
                    "zstd",
                    "--row-group-size",
                    "1000",
                ],
                "ndjson" => &["--format", "ndjson"],
                _ => &[],
            };
            generate(&gen_dir, p, rows, seed, extra);
        }
    }
    // A/<date>/part-N.<fmt> (not `date=`: no partition column here), the
    // parts out of name order on disk, a Spark marker and a checksum file
    // beside them.
    for side in ["a", "b"] {
        for fmt in ["csv", "parquet", "ndjson"] {
            let root = d.0.join(format!("{fmt}-{side}"));
            for (dir, p) in [
                ("2026-10-02", "q"),
                ("2026-10-01", "p"),
                ("2026-10-03", "r"),
            ] {
                std::fs::create_dir_all(root.join(dir)).unwrap();
                std::fs::copy(
                    gen_dir.join(format!("{p}_{side}.{fmt}")),
                    root.join(dir).join(format!("part-0.{fmt}")),
                )
                .unwrap();
            }
            std::fs::write(root.join("_SUCCESS"), "").unwrap();
            std::fs::write(root.join("2026-10-01").join(".part-0.crc"), "junk").unwrap();
        }
        let parts: Vec<PathBuf> = ["p", "q", "r"]
            .iter()
            .map(|p| gen_dir.join(format!("{p}_{side}.csv")))
            .collect();
        concatenated(&parts, &d.0.join(format!("all_{side}.csv")));
    }
    let path = |s: String| d.0.join(s).to_string_lossy().into_owned();
    let want = compare(&path("all_a.csv".into()), &path("all_b.csv".into()), &KEY);
    assert_eq!(want.0, 1, "{}", want.1);
    for fmt in ["csv", "parquet", "ndjson"] {
        let got = compare(&path(format!("{fmt}-a")), &path(format!("{fmt}-b")), &KEY);
        assert_eq!((got.0, &got.2), (want.0, &want.2), "{fmt}: {}", got.1);
        assert!(got.1.contains("3 "), "{fmt}: {}", got.1);
    }
    // Globs, a different format on each side, `**` and a class.
    let got = compare(
        &path("parquet-a/2026-10-0[1-3]/*.parquet".into()),
        &path("ndjson-b/**/part-?.ndjson".into()),
        &KEY,
    );
    assert_eq!((got.0, &got.2), (want.0, &want.2), "glob: {}", got.1);
    // The parquet engine and turbo read the joined Parquet file alike.
    let got = compare(
        &path("parquet-a".into()),
        &path("parquet-b".into()),
        &[&KEY[..], &["--engine", "turbo"]].concat(),
    );
    assert_eq!((got.0, &got.2), (want.0, &want.2), "turbo: {}", got.1);
    // `columns` and `head` read a directory too.
    let out = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args(["columns", &path("parquet-a".into())])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success() && text.contains("account_id"),
        "{out:?}"
    );
}

fn format_fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/formats")
        .join(name)
}

/// `files` as the parts of one table, `part=0/`, `part=1/` and on, so the same
/// rows in two of them have keys of their own.
fn parts(root: PathBuf, files: &[&str]) -> String {
    for (i, name) in files.iter().enumerate() {
        let dir = root.join(format!("part={i}"));
        std::fs::create_dir_all(&dir).unwrap();
        let ext = name.rsplit_once('.').unwrap().1;
        std::fs::copy(format_fixture(name), dir.join(format!("p.{ext}"))).unwrap();
    }
    root.to_string_lossy().into_owned()
}

/// The files of one side may differ in page compression, as those of a table
/// a writer compacted do: `auto` reads them on the columnar path, whatever the
/// codecs and their order, with `turbo`'s answer and the text files'. Any two
/// that differed were an error. `mix_*` are written by DuckDB, dictionary and
/// plain pages of text and of words; the others by pyarrow, text alone.
#[test]
fn files_of_one_side_may_differ_in_page_compression() {
    let d = scratch("codecs");
    let mut made = 0;
    let mut side = |files: &[&str]| {
        made += 1;
        parts(d.0.join(made.to_string()), files)
    };
    /// One table in several codecs, what it is compared with, and the two of
    /// them as text where there is that.
    struct Set {
        names: &'static [&'static str],
        b: &'static str,
        text: Option<[&'static str; 2]>,
    }
    let sets = [
        Set {
            names: &[
                "mix_none.parquet",
                "mix_snappy.parquet",
                "mix_gzip.parquet",
                "mix_zstd.parquet",
            ],
            b: "mix_b.parquet",
            text: None,
        },
        Set {
            names: &[
                "a_plain_none.parquet",
                "a_dict_snappy.parquet",
                "a_dict_gzip.parquet",
                "a_plain_zstd.parquet",
                "a_plain_lz4.parquet",
            ],
            b: "b_dict_snappy.parquet",
            text: Some(["a.csv", "b.csv"]),
        },
    ];
    let key = ["-k", "part,id"];
    for Set { names, b, text } in sets {
        // Every pair in both orders, and all of them at once, which four
        // threads read in runs of files that differ.
        let mut cases: Vec<Vec<&str>> = names
            .iter()
            .flat_map(|x| names.iter().map(|y| vec![*x, *y]))
            .collect();
        cases.push(names.to_vec());
        for files in cases {
            let a = side(&files);
            let b = side(&vec![b; files.len()]);
            let want = compare(&a, &b, &[&key[..], &["--engine", "turbo"]].concat());
            assert_eq!(want.0, 1, "{files:?} by turbo: {}", want.1);
            if let Some([x, y]) = text {
                let (x, y) = (side(&vec![x; files.len()]), side(&vec![y; files.len()]));
                let got = compare(&x, &y, &key);
                assert_eq!((got.0, &got.2), (want.0, &want.2), "{files:?} as text");
            }
            for threads in ["1", "4"] {
                for (x, y) in [(&a, &b), (&b, &a)] {
                    let args = [&key[..], &["--threads", threads]].concat();
                    let got = compare(x, y, &args);
                    assert_eq!(got.0, 1, "{files:?}, {threads} threads: {}", got.1);
                    if x == &a {
                        assert_eq!(got.2, want.2, "{files:?}, {threads} threads");
                    }
                }
            }
            let out = Command::new(env!("CARGO_BIN_EXE_compara"))
                .args(["compare", &a, &b, "--summary"])
                .args(key)
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&out.stdout);
            assert!(said.contains("engine parquet"), "{files:?}: {said}");
        }
    }
}

/// The files of one side may be by writers that say different things of the
/// same type: fastparquet gives its integers a `type_length`, which the format
/// has for fixed-length values alone, and Polars gives them none. A directory
/// of both was refused, `id` being "stored as another type" in the second.
#[test]
fn files_of_one_side_may_differ_in_what_a_type_length_says_of_an_integer() {
    let d = scratch("type-length");
    let (fast, polars) = ("cut_fastparquet.parquet", "cut_polars.parquet");
    let a = parts(d.0.join("a"), &[fast, polars]);
    let b = parts(d.0.join("b"), &[polars, fast]);
    for engine in ["auto", "turbo"] {
        let got = compare(&a, &b, &["-k", "part,id", "--engine", engine]);
        assert_eq!(got.0, 0, "{engine}: {}", got.1);
        assert!(got.2.contains("\"matched\":278"), "{engine}: {}", got.2);
    }
}

/// The files of one side may store a column in one type and mean different
/// things by it: milliseconds in one and microseconds in the next, decimals of
/// another scale, a number where the other has a date. Each is read by its own
/// schema, as it is alone. A later one was read by the first one's, so its rows
/// were others and nothing said so.
#[test]
fn files_of_one_side_are_each_read_by_their_own_types() {
    let d = scratch("kinds");
    let text = std::fs::read_to_string(format_fixture("kinds.csv")).unwrap();
    let mut rows = text.lines();
    let header = rows.next().unwrap();
    let rows: Vec<&str> = rows.collect();
    let columns = "at,moment,price,cost,clock,day,count,code,half,total,seen";
    let same = |a: &str, b: &str, args: &[&str]| {
        let got = compare(a, b, args);
        assert_eq!(got.0, 0, "{a} {b} {args:?}: {} {}", got.1, got.2);
        assert!(got.2.contains("\"matched\":12"), "{args:?}: {}", got.2);
        got.1
    };
    // Three files as one table, the third the first again, and their rows as
    // text; then the table the other way round.
    let sides = [[1, 2, 1], [2, 1, 2]].map(|order| {
        let flat = d.0.join(format!("flat-{}.csv", order[0]));
        let mut text = format!("{header},part\n");
        for (part, n) in order.iter().enumerate() {
            for row in &rows[(n - 1) * 4..n * 4] {
                text += &format!("{row},{part}\n");
            }
        }
        std::fs::write(&flat, &text).unwrap();
        let flat = flat.to_string_lossy().into_owned();
        let names = order.map(|n| format!("kinds_{n}.parquet"));
        let side = parts(d.0.join(&names[0]), &names.each_ref().map(String::as_str));
        for engine in ["auto", "turbo"] {
            // Every column by its value, and as the key, which goes by its text.
            for column in ["id"].into_iter().chain(columns.split(',')) {
                let key = format!("part,{column}");
                same(&side, &flat, &["-k", &key, "--engine", engine]);
            }
            // A value is the same in another spelling, whichever file has it.
            let other = text.replace("T03:", " 03:").replace(",1.5,", ",1.50,");
            let spelled = format!("{flat}.csv");
            std::fs::write(&spelled, other.replace("123.45", "0123.45")).unwrap();
            same(&side, &spelled, &["-k", "part,id", "--engine", engine]);
        }
        (side, flat)
    });
    // The columnar path leaves a pair to `turbo` for such a column alone, and
    // only where it is compared: `id`, text in one file and bytes in the
    // other, reads the same.
    let [(a, flat), (b, _)] = &sides;
    for (more, engine) in [(&[][..], "turbo"), (&["-i", columns][..], "parquet")] {
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .args(["compare", a, b, "--summary", "-k", "part,id"])
            .args(more)
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&out.stdout);
        assert!(said.contains(&format!("engine {engine}")), "{said}");
    }
    // As the files a Delta table's log names.
    let log = Path::new(a).join("_delta_log");
    std::fs::create_dir_all(&log).unwrap();
    let mut said = String::from(concat!(
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
        "{\"metaData\":{\"id\":\"t\",\"partitionColumns\":[\"part\"],\"configuration\":{}}}\n",
    ));
    for part in 0..3 {
        said += &format!("{{\"add\":{{\"path\":\"part={part}/p.parquet\",\"size\":1}}}}\n");
    }
    std::fs::write(log.join("00000000000000000000.json"), said).unwrap();
    let said = same(a, flat, &["-k", "part,id"]);
    assert!(said.contains("Delta version 0"), "{said}");
    // A column that the directories name has their value, whatever a file
    // means by its own.
    let day = header.split(',').position(|c| c == "day").unwrap();
    let mut text = format!("{header}\n");
    for (i, n) in [1, 2, 1].into_iter().enumerate() {
        let dir = d.0.join(format!("by-day/day={i}"));
        std::fs::create_dir_all(&dir).unwrap();
        let file = format_fixture(&format!("kinds_{n}.parquet"));
        std::fs::copy(file, dir.join("p.parquet")).unwrap();
        for row in &rows[(n - 1) * 4..n * 4] {
            let mut cells: Vec<&str> = row.split(',').collect();
            let own = i.to_string();
            cells[day] = &own;
            text += &(cells.join(",") + "\n");
        }
    }
    let flat = d.0.join("by-day.csv");
    std::fs::write(&flat, text).unwrap();
    let side = d.0.join("by-day");
    same(
        &side.to_string_lossy(),
        &flat.to_string_lossy(),
        &["-k", "day,id"],
    );
}

/// A cell is compared by what its own file stores, not by what another file of
/// the side has in the column. Bytes are text where the next file has numbers,
/// so `0` for `00` is a change, and it was missed; a time is a time where the
/// next file has whole numbers, so a space for its `T` is none, and it was
/// reported. The counts, the report and the export say the same.
#[test]
fn a_cell_goes_by_what_its_own_file_stores() {
    let d = scratch("own-kinds");
    let text = std::fs::read_to_string(format_fixture("kinds.csv")).unwrap();
    let mut rows = text.lines().map(|row| row.split(',').collect::<Vec<_>>());
    let header = rows.next().unwrap();
    let rows: Vec<_> = rows.collect();
    let run = |a: &str, b: &str, args: &[&str]| {
        let out = d.0.join("out");
        let _ = std::fs::remove_dir_all(&out);
        let html = d.0.join("out.html");
        let ran = Command::new(env!("CARGO_BIN_EXE_compara"))
            .args(["compare", a, b, "-k", "part,id", "--no-compress", "-o"])
            .arg(&html)
            .arg("--export-dir")
            .arg(&out)
            .args(args)
            .output()
            .unwrap();
        let html = std::fs::read_to_string(&html).unwrap();
        let open = "<script id=\"payload\" type=\"application/json\">";
        let data = html.split_once(open).unwrap().1;
        let data = data.split_once("</script>").unwrap().0;
        let report: serde_json::Value = serde_json::from_str(data).unwrap();
        let exported = std::fs::read_to_string(out.join("changed.csv")).unwrap();
        (ran.status.code(), report, exported)
    };
    for order in [[1, 2, 1], [2, 1, 2]] {
        let names = order.map(|n| format!("kinds_{n}.parquet"));
        let side = parts(d.0.join(&names[0]), &names.each_ref().map(String::as_str));
        // Every value in another spelling. The first three of a file's bytes
        // are other bytes that way.
        let (mut flat, mut want) = (format!("{},part\n", header.join(",")), Vec::new());
        for (part, n) in order.into_iter().enumerate() {
            let bytes = ["half", "total"][n - 1];
            for (i, row) in rows[(n - 1) * 4..n * 4].iter().enumerate() {
                for (cell, name) in row.iter().zip(&header) {
                    flat += &match *name {
                        name if name == bytes && i == 3 => cell.to_string(),
                        name if name == bytes => {
                            let other = &cell[1..];
                            want.push((part.to_string(), row[0], name, *cell, other));
                            other.to_string()
                        }
                        "half" | "total" => format!("0{cell}"),
                        "seen" if n == 2 => format!("0{cell}"),
                        _ => cell.replace('T', " "),
                    };
                    flat.push(',');
                }
                flat += &format!("{part}\n");
            }
        }
        let file = d.0.join("flat.csv");
        std::fs::write(&file, flat).unwrap();
        let file = file.to_string_lossy();
        for (engine, threads) in [("auto", "1"), ("auto", "4"), ("turbo", "1"), ("turbo", "4")] {
            let how = ["--engine", engine, "--threads", threads];
            for (more, swapped) in [
                (&[][..], false),
                (&[], true),
                (&["--trim"], false),
                (&["--ignore-case"], true),
                (&["--ignore-case"], false),
            ] {
                let args = [&how[..], more].concat();
                let (a, b) = if swapped {
                    (&*file, &*side)
                } else {
                    (&*side, &*file)
                };
                let (code, report, exported) = run(a, b, &args);
                let what = format!("{order:?} {args:?} {swapped}");
                assert_eq!(code, Some(1), "{what}");
                let compared = report["meta"]["compared"].as_array().unwrap();
                let at = |name: &str| compared.iter().position(|c| c == name).unwrap();
                let changed: Vec<_> = (want.iter())
                    .map(|(part, id, name, ours, theirs)| {
                        let (x, y) = if swapped {
                            (theirs, ours)
                        } else {
                            (ours, theirs)
                        };
                        serde_json::json!([part, id, [[at(name), x, y]]])
                    })
                    .collect();
                assert_eq!(
                    report["changed"]["rows"],
                    serde_json::json!(changed),
                    "{what}"
                );
                for column in report["columns"].as_array().unwrap() {
                    let there = want.iter().filter(|w| column["name"] == w.2).count();
                    assert_eq!(column["changed"], there, "{what}: {column}");
                }
                let keys = (want.iter()).map(|w| format!("{},{},", w.0, w.1));
                assert_eq!(exported.lines().count(), want.len() + 1, "{what}");
                for (row, key) in exported.lines().skip(1).zip(keys) {
                    assert!(row.starts_with(&key), "{what}: {row}");
                }
            }
            // Under a tolerance, text that reads as a number is one.
            let args = [&how[..], &["--tolerance", "0.001"]].concat();
            let (code, report, _) = run(&side, &file, &args);
            assert_eq!(code, Some(0), "{order:?} {args:?}: {}", report["columns"]);
        }
    }
}

/// The summary of two sides that differ.
fn summary(a: &str, b: &str, args: &[&str]) -> serde_json::Value {
    let (code, stderr, summary) = compare(a, b, args);
    assert_eq!(code, 1, "{a} {b} {args:?}: {stderr}");
    serde_json::from_str(&summary).unwrap()
}

/// Where a column means different things in the files of a side, a cell with no
/// value is still counted on the side that has none.
#[test]
fn a_cell_of_no_value_is_counted_on_its_own_side_whatever_the_file_stores() {
    let d = scratch("own-nulls");
    let side = parts(d.0.join("side"), &["kinds_1.parquet", "kinds_2.parquet"]);
    let text = std::fs::read_to_string(format_fixture("kinds.csv")).unwrap();
    let total = text.lines().next().unwrap().split(',');
    let total = total.clone().position(|name| name == "total").unwrap();
    let mut flat = String::new();
    for row in text.lines() {
        let mut cells: Vec<_> = row.split(',').collect();
        if ["a1", "b1", "b2"].contains(&cells[0]) {
            cells[total] = "";
        }
        flat += &format!("{}\n", cells.join(","));
    }
    let file = d.0.join("flat.csv");
    std::fs::write(&file, flat).unwrap();
    let file = file.to_string_lossy();
    for (engine, threads) in [("auto", "1"), ("auto", "4"), ("turbo", "1"), ("turbo", "4")] {
        for (a, b, blanked, filled) in [(&*side, &*file, 3, 0), (&*file, &*side, 0, 3)] {
            let args = ["-k", "id", "--engine", engine, "--threads", threads];
            let got = summary(a, b, &args);
            assert_eq!(got["counts"]["changed"], 3, "{engine} {threads} {a}");
            for column in got["columns"].as_array().unwrap() {
                let want = if column["name"] == "total" {
                    [3, blanked, filled]
                } else {
                    [0; 3]
                };
                let of = ["changed", "blanked", "filled"].map(|n| column[n].as_i64().unwrap());
                assert_eq!(of, want, "{engine} {threads} {a}: {column}");
            }
        }
    }
}

/// Two sides of such files: a cell of each goes by its own file, not by the
/// first one of its side. Digits stored as text are other text when they are
/// written another way, where the first file's decimals would call them equal.
#[test]
fn two_sides_of_unlike_files_each_go_by_their_own() {
    let d = scratch("own-both");
    let one = parts(d.0.join("one"), &["kinds_1.parquet", "kinds_2.parquet"]);
    for (i, order) in [
        ["kinds_1.parquet", "kinds_3.parquet"],
        ["kinds_3.parquet", "kinds_1.parquet"],
    ]
    .iter()
    .enumerate()
    {
        let other = parts(d.0.join(format!("other-{i}")), order);
        for (engine, threads) in [("auto", "1"), ("auto", "4"), ("turbo", "1"), ("turbo", "4")] {
            for (a, b) in [(&one, &other), (&other, &one)] {
                let args = [
                    "-k",
                    "id",
                    "-i",
                    "part",
                    "--engine",
                    engine,
                    "--threads",
                    threads,
                ];
                let got = summary(a, b, &args);
                let what = format!("{order:?} {engine} {threads} {a}");
                assert_eq!(got["counts"]["matched"], 8, "{what}");
                assert_eq!(got["counts"]["changed"], 4, "{what}");
                for column in got["columns"].as_array().unwrap() {
                    let want = if column["name"] == "total" { 4 } else { 0 };
                    assert_eq!(column["changed"], want, "{what}: {column}");
                }
            }
        }
    }
}

/// The files of one side may store a column in other types: whole numbers that
/// became floats with their first null, a wider number, a column with no value
/// yet, a time as INT96, text. Each is read by its own; the later one was
/// refused, "stored as another type". Only the names of the columns have to
/// agree, not their order either.
#[test]
fn files_of_one_side_may_store_a_column_in_other_types() {
    let d = scratch("stores");
    let text = std::fs::read_to_string(format_fixture("stores.csv")).unwrap();
    let mut rows = text.lines();
    let header = rows.next().unwrap();
    let rows: Vec<&str> = rows.collect();
    let columns: Vec<&str> = header.split(',').collect();
    let ways = [("auto", "1"), ("auto", "4"), ("turbo", "1"), ("turbo", "4")];
    // The rows of files `order` as text, each with `last` of its place.
    let flat =
        |name: &str, order: &[usize], last: &str, cell: &dyn Fn(usize, &str, &str) -> String| {
            let mut out = format!("{header},{last}\n");
            for (part, &n) in order.iter().enumerate() {
                for row in &rows[(n - 1) * 4..n * 4] {
                    let cells = row
                        .split(',')
                        .zip(&columns)
                        .map(|(c, name)| cell(n, name, c));
                    out += &format!("{},{part}\n", cells.collect::<Vec<_>>().join(","));
                }
            }
            let path = d.0.join(name);
            std::fs::write(&path, out).unwrap();
            path.to_string_lossy().into_owned()
        };
    let same = |a: &str, b: &str, args: &[&str]| {
        let got = compare(a, b, args);
        assert_eq!(got.0, 0, "{a} {b} {args:?}: {} {}", got.1, got.2);
        assert!(got.2.contains("\"matched\":12"), "{args:?}: {}", got.2);
    };
    let as_is = |_: usize, _: &str, c: &str| c.to_string();
    let orders = [[1, 2, 3], [3, 2, 1], [2, 1, 3], [2, 3, 2]];
    let sides = orders.map(|order| {
        let name = order.map(|n| n.to_string()).concat();
        let files = order.map(|n| format!("stores_{n}.parquet"));
        let side = parts(d.0.join(&name), &files.each_ref().map(String::as_str));
        let text = flat(&format!("{name}.csv"), &order, "part", &as_is);
        // A value of a type is the same in another spelling, and text is not.
        let spelled = flat(
            &format!("{name}-spelled.csv"),
            &order,
            "part",
            &|n, name, c| match (n, name) {
                _ if c.is_empty() => String::new(),
                (1 | 2, "ratio") | (3, "whole") => format!("{c}0"),
                (2, "id" | "there" | "whole") | (3, "id" | "there" | "empty") => format!("{c}.0"),
                (1 | 2, "when") => c.replace('T', " "),
                (3, "ratio") => c[1..].to_string(),
                _ => c.to_string(),
            },
        );
        let other_text = 4 * order.iter().filter(|&&n| n == 3).count() as i64;
        for (engine, threads) in ways {
            let how = ["--engine", engine, "--threads", threads, "-k"];
            same(&side, &text, &[&how[..], &["part,i"]].concat());
            // In a key a column goes by its text.
            for column in &columns {
                let key = format!("part,i,{column}");
                let key = if *column == "i" { "part,i" } else { &key };
                same(&side, &text, &[&how[..], &[key]].concat());
            }
            for (a, b) in [(&side, &spelled), (&spelled, &side)] {
                let got = summary(a, b, &[&how[..], &["part,i"]].concat());
                assert_eq!(got["counts"]["changed"], other_text, "{engine}: {a}");
                for column in got["columns"].as_array().unwrap() {
                    let want = if column["name"] == "ratio" {
                        other_text
                    } else {
                        0
                    };
                    assert_eq!(column["changed"], want, "{engine}: {a}: {column}");
                }
            }
        }
        (side, text)
    });
    // With its columns in the opposite order too, a file's types are still its
    // own, be it the first of the side or a later one.
    for order in [["1", "2_turned", "3"], ["3_turned", "1", "2_turned"]] {
        let files = order.map(|n| format!("stores_{n}.parquet"));
        let side = parts(
            d.0.join(order.concat()),
            &files.each_ref().map(String::as_str),
        );
        let rows = order.map(|n| n[..1].parse().unwrap());
        let text = flat(&format!("{}.csv", order.concat()), &rows, "part", &as_is);
        for (engine, threads) in ways {
            for column in &columns {
                let key = format!("part,i,{column}");
                let key = if *column == "i" { "part,i" } else { &key };
                same(
                    &side,
                    &text,
                    &["--engine", engine, "--threads", threads, "-k", key],
                );
            }
        }
    }
    // Required in one file and nullable in the next is one type: the columnar
    // path reads it, and sees the nulls of each file. Every pair of orders, by
    // it and by `turbo` and as text.
    for (a, a_text) in &sides {
        for (b, b_text) in &sides {
            let args = ["-k", "part,i", "-c", "there,name"];
            let want = compare(a_text, b_text, &args);
            for (engine, threads) in ways {
                let how = ["--engine", engine, "--threads", threads];
                let got = compare(a, b, &[&args[..], &how].concat());
                assert_eq!((got.0, &got.2), (want.0, &want.2), "{a} {b} {how:?}");
            }
            let out = Command::new(env!("CARGO_BIN_EXE_compara"))
                .args(["compare", a, b, "--summary"])
                .args(args)
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&out.stdout);
            assert!(said.contains("engine parquet"), "{a} {b}: {said}");
        }
    }
    // A column that the directories name has their value, whatever type each
    // file has it in.
    for (part, n) in [1, 2, 3].into_iter().enumerate() {
        let dir = d.0.join(format!("by-whole/whole={part}"));
        std::fs::create_dir_all(&dir).unwrap();
        let file = format_fixture(&format!("stores_{n}.parquet"));
        std::fs::copy(file, dir.join("p.parquet")).unwrap();
    }
    let side = d.0.join("by-whole").to_string_lossy().into_owned();
    let named = flat(
        "by-whole.csv",
        &[1, 2, 3],
        "part",
        &|n, name, c| match name {
            "whole" => (n - 1).to_string(),
            _ => c.to_string(),
        },
    );
    for engine in ["auto", "turbo"] {
        same(
            &side,
            &named,
            &["-k", "whole,i", "-i", "part", "--engine", engine],
        );
    }
}

/// A file with a schema and no row group, as Spark writes for a partition with
/// no rows, is a part of no rows wherever it stands. Its columns had no type to
/// go by, and the directory was refused: "id stored as another type".
#[test]
fn a_parquet_part_without_a_row_group_is_a_part_of_no_rows() {
    let d = scratch("no-groups");
    let write = |path: &Path, rows: std::ops::Range<u32>| {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut w = Writer::create(path, &["id", "v"], Compression::None, 100).unwrap();
        for i in rows {
            w.write_row([i.to_string().as_str(), "x"].into_iter())
                .unwrap();
        }
        w.finish().unwrap();
    };
    write(&d.0.join("whole.parquet"), 0..20);
    let whole = d.0.join("whole.parquet").to_string_lossy().into_owned();
    for (name, parts) in [
        ("first", &[0..0, 0..20][..]),
        ("last", &[0..20, 0..0]),
        ("between", &[0..10, 0..0, 10..20]),
        ("around", &[0..0, 0..20, 0..0]),
    ] {
        for (i, rows) in parts.iter().enumerate() {
            write(&d.0.join(name).join(format!("{i}.parquet")), rows.clone());
        }
        let side = d.0.join(name).to_string_lossy().into_owned();
        for engine in ["auto", "turbo"] {
            let got = compare(&side, &whole, &["-k", "id", "--engine", engine]);
            assert_eq!(got.0, 0, "{name}, {engine}: {}", got.1);
            assert!(got.2.contains("\"matched\":20"), "{name}: {}", got.2);
        }
    }
}

/// Compressed parts, parts without a last newline, CRLF and a byte-order
/// mark: one table all the same.
#[test]
fn compressed_and_untidy_parts_join_cleanly() {
    let d = scratch("untidy");
    let side = d.0.join("a");
    std::fs::create_dir_all(&side).unwrap();
    std::fs::write(side.join("1.csv"), "id,v\r\n1,a\r\n2,b").unwrap();
    std::fs::write(side.join("2.csv"), "\u{feff}id,v\n3,c").unwrap();
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    std::io::Write::write_all(&mut gz, b"id,v\n4,d\n5,e\n").unwrap();
    std::fs::write(side.join("3.csv.gz"), gz.finish().unwrap()).unwrap();
    std::fs::write(
        side.join("4.csv.zst"),
        zstd::encode_all(&b"id,v\n6,f\n"[..], 3).unwrap(),
    )
    .unwrap();
    std::fs::write(side.join("5.csv"), "id,v\n").unwrap(); // a header and nothing else
    std::fs::write(d.0.join("b.csv"), "id,v\n1,a\n2,b\n3,c\n4,d\n5,e\n6,f\n").unwrap();
    let got = compare(
        &side.to_string_lossy(),
        &d.0.join("b.csv").to_string_lossy(),
        &["-k", "id"],
    );
    assert_eq!(got.0, 0, "{}", got.1);
    assert!(got.2.contains("\"a_rows\":6"), "{}", got.2);
}

/// One program writes names in quotes and another does not.
#[test]
fn parts_whose_headers_differ_in_their_quotes_alone_are_one_table() {
    let d = scratch("header-quotes");
    let plain = "id,a b,\"x,y\"\n1,p,q\n";
    let quoted = "\"id\",\"a b\",\"x,y\"\n\"2\",\"r\",s\n";
    for tab in [false, true] {
        // A tab stands where a comma did, but for the comma in a name.
        let with = |text: &str| match tab {
            true => text
                .replace("x,y", "x|y")
                .replace(',', "\t")
                .replace('|', ","),
            false => text.to_string(),
        };
        let ext = ["csv", "tsv"][usize::from(tab)];
        let one = d.0.join(format!("one.{ext}"));
        std::fs::write(&one, with("id,a b,\"x,y\"\n1,p,q\n2,r,s\n")).unwrap();
        for (n, parts) in [[plain, quoted], [quoted, plain]].iter().enumerate() {
            for gz in [false, true] {
                let dir = d.0.join(format!("{ext}-{n}-{gz}"));
                std::fs::create_dir_all(&dir).unwrap();
                for (i, part) in parts.iter().enumerate() {
                    let text = with(part);
                    if gz {
                        let file = std::fs::File::create(dir.join(format!("{i}.{ext}.gz")));
                        let mut out =
                            flate2::write::GzEncoder::new(file.unwrap(), Default::default());
                        std::io::Write::write_all(&mut out, text.as_bytes()).unwrap();
                        out.finish().unwrap();
                    } else {
                        std::fs::write(dir.join(format!("{i}.{ext}")), text).unwrap();
                    }
                }
                for engine in ["auto", "turbo", "sortmerge", "native"] {
                    let args = ["-k", "id", "--engine", engine];
                    let got = compare(&dir.to_string_lossy(), &one.to_string_lossy(), &args);
                    let what = format!("{} {engine}: {}", dir.display(), got.1);
                    assert_eq!(got.0, 0, "{what}");
                    assert!(got.2.contains("\"matched\":2"), "{what}: {}", got.2);
                }
            }
        }
    }
}

#[test]
fn parts_that_are_not_one_table_are_refused_by_name() {
    let d = scratch("refused");
    let w = |p: &str, text: &str| {
        let path = d.0.join(p);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    };
    w("one.csv", "id,v\n1,a\n");
    w("header/1.csv", "id,v\n1,a\n");
    w("header/2.csv", "id,w\n2,b\n");
    w("mixed/1.csv", "id,v\n1,a\n");
    w("mixed/2.ndjson", "{\"id\":2,\"v\":\"b\"}\n");
    // A Delta table inside the directory named, not the directory itself.
    w("lake/orders/part-0.parquet", "x");
    w("lake/orders/_delta_log/00000000000000000000.json", "{}");
    w("iceberg/data/0.parquet", "x");
    w("iceberg/metadata/v1.metadata.json", "{}");
    std::fs::create_dir_all(d.0.join("empty")).unwrap();
    w("empty/_SUCCESS", "");
    let one = d.0.join("one.csv").to_string_lossy().into_owned();
    // Quotes around names do not hide another name, order or delimiter.
    for (n, header) in ["\"id\",\"w\"", "\"v\",\"id\"", "\"id\";\"v\""]
        .iter()
        .enumerate()
    {
        w(&format!("quoted{n}/1.csv"), "id,v\n1,a\n");
        w(&format!("quoted{n}/2.csv"), &format!("{header}\n2,b\n"));
    }
    for (side, says) in [
        ("quoted0", "has the header `\"id\",\"w\"` where"),
        ("quoted1", "has the header `\"v\",\"id\"` where"),
        ("quoted2", "has the header `\"id\";\"v\"` where"),
        ("header", "has the header `id,w` where"),
        ("mixed", "must be of one format"),
        ("lake", "holds a Delta table at orders/"),
        ("iceberg", "is an Iceberg table"),
        ("empty", "no files in"),
        ("nothing/*.csv", "no files match"),
    ] {
        let got = compare(&d.0.join(side).to_string_lossy(), &one, &["-k", "id"]);
        assert_eq!(got.0, 2, "{side}: {}", got.1);
        assert!(got.1.contains(says), "{side}: {}", got.1);
    }

    // Parquet parts must agree on their columns; the error names the column.
    let pq = |p: &str, names: &[&str], rows: &[&[&str]]| {
        let path = d.0.join(p);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut w = Writer::create(&path, names, Compression::None, 100).unwrap();
        for r in rows {
            w.write_row(r.iter().copied()).unwrap();
        }
        w.finish().unwrap();
    };
    pq("pq/1.parquet", &["id", "v"], &[&["1", "a"]]);
    pq("pq/2.parquet", &["id", "w"], &[&["2", "b"]]);
    let got = compare(&d.0.join("pq").to_string_lossy(), &one, &["-k", "id"]);
    assert_eq!(got.0, 2, "{}", got.1);
    assert!(got.1.contains("has w instead of v"), "{}", got.1);
    // Of many names the first twelve, whole or not, and never as they are.
    let wide: Vec<String> = (0..500).map(|i| format!("\u{1b}[2J{i}")).collect();
    let wide: Vec<&str> = ["id"]
        .into_iter()
        .chain(wide.iter().map(String::as_str))
        .collect();
    pq("wide/1.parquet", &["id", "v"], &[&["1", "a"]]);
    pq("wide/2.parquet", &wide, &[&vec!["2"; 501]]);
    let got = compare(&d.0.join("wide").to_string_lossy(), &one, &["-k", "id"]);
    assert_eq!(got.0, 2, "{}", got.1);
    let says = "\\u{1b}[2J11, … (500 in all) instead of v;";
    assert!(got.1.contains(says), "{}", got.1);
    assert!(!got.1.contains('\u{1b}'), "{:?}", got.1);
    pq("same/1.parquet", &["id", "v"], &[&["1", "a"], &["2", "b"]]);
    pq("same/2.parquet", &["id", "v"], &[&["3", "c"]]);
    let got = compare(&d.0.join("same").to_string_lossy(), &one, &["-k", "id"]);
    assert_eq!(got.0, 1, "{}", got.1);
    assert!(got.2.contains("\"a_rows\":3"), "{}", got.2);
    // A later file is held to what a file alone is: one that repeats a column
    // was read by the first one's word that it has a value a row.
    let later = d.0.join("same/2.parquet");
    let mut bytes = std::fs::read(&later).unwrap();
    let required = b"\x25\x00\x18\x01v";
    let at = bytes.windows(5).rposition(|w| w == required).unwrap() + 1;
    bytes[at] = 4;
    std::fs::write(&later, bytes).unwrap();
    let got = compare(&d.0.join("same").to_string_lossy(), &one, &["-k", "id"]);
    assert_eq!(got.0, 2, "{}", got.1);
    let says = "2.parquet: this Parquet file repeats v;";
    assert!(got.1.contains(says), "{}", got.1);
    // Of two columns of one name, no name says which is which.
    for (dir, names) in [("twice", ["v", "id", "v"]), ("once", ["id", "v", "x"])] {
        let names = if dir == "once" { &names[..2] } else { &names };
        pq(
            &format!("{dir}/1.parquet"),
            &["id", "v", "v"],
            &[&["1", "a", "b"]],
        );
        pq(
            &format!("{dir}/2.parquet"),
            names,
            &[&vec!["2"; names.len()]],
        );
        let got = compare(&d.0.join(dir).to_string_lossy(), &one, &["-k", "id"]);
        assert_eq!(got.0, 2, "{dir}: {}", got.1);
        let says = "2.parquet has its columns in another way, several of them called v;";
        assert!(got.1.contains(says), "{dir}: {}", got.1);
    }
}

/// The Parquet files of a side may have their columns in any order: each is
/// matched by its name, as DuckDB, Polars and pyarrow match it. They were
/// refused. A column that the path has too is the path's, wherever a file has
/// it, and one of another type in each file is read by that file's.
#[test]
fn parquet_files_with_their_columns_in_another_order_are_one_table() {
    let d = scratch("orders");
    let names = ["id", "v", "day", "w"];
    let mut flat = String::from("day,id,v,w\n");
    for (part, order) in [
        [0, 1, 2, 3],
        [3, 1, 0, 2],
        [2, 3, 1, 0],
        [0, 1, 2, 3],
        [3, 1, 0, 2],
    ]
    .iter()
    .enumerate()
    {
        let dir = d.0.join(format!("a/day={part}"));
        std::fs::create_dir_all(&dir).unwrap();
        let columns: Vec<&str> = order.iter().map(|&c| names[c]).collect();
        // Several row groups a file.
        let mut out =
            Writer::create(&dir.join("0.parquet"), &columns, Compression::Zstd, 7).unwrap();
        for row in 0..20 {
            let id = part * 100 + row;
            let cells = [
                id.to_string(),
                format!("v{id}"),
                "own".into(),
                format!("w{row}"),
            ];
            out.write_row(order.iter().map(|&c| cells[c].as_str()))
                .unwrap();
            flat.push_str(&format!("{part},{id},v{id},w{row}\n"));
        }
        out.finish().unwrap();
    }
    let (a, b) = (d.0.join("a"), d.0.join("b.csv"));
    std::fs::write(&b, &flat).unwrap();
    let (a, b) = (a.to_string_lossy(), b.to_string_lossy());
    for engine in ["auto", "turbo"] {
        for key in ["id", "day,id", "w,day"] {
            let got = compare(&a, &b, &["-k", key, "--engine", engine]);
            assert_eq!(got.0, 0, "{engine}, {key}: {}", got.1);
            assert!(
                got.2.contains("\"matched\":100"),
                "{engine}, {key}: {}",
                got.2
            );
        }
        // Against files of one order, which the columnar path reads too.
        let got = compare(
            &a,
            &format!("{a}/day=0"),
            &["-k", "id", "-i", "day", "--engine", engine],
        );
        assert!(got.2.contains("\"matched\":20"), "{engine}: {}", got.2);
        assert!(got.2.contains("\"changed\":0"), "{engine}: {}", got.2);
    }
}

/// A pretty-printed JSON part (`jq .`) puts an object inside an array on a
/// line of its own, and a line that opened with a brace was taken for a row:
/// the partition values went into those objects too, so a partitioned table
/// and the flat file holding the same rows and columns disagreed on every row
/// with such an array. Several objects on a line got the values in the first
/// alone. Only a row's own object gets them now, in every layout.
#[test]
fn partition_values_go_into_a_json_row_and_nowhere_inside_it() {
    let d = scratch("json-partitions");
    let rows = |day: u32| -> Vec<String> {
        (0..6)
            .map(|i| {
                let id = day * 10 + i;
                format!(
                    "{{\"id\":{id},\"tags\":[{{\"t\":{i}}},{{\"t\":\"x}}{{\"}}],\"v\":{}}}",
                    i % 3
                )
            })
            .collect()
    };
    let pretty = |row: &str| {
        let v: serde_json::Value = serde_json::from_str(row).unwrap();
        serde_json::to_string_pretty(&v).unwrap()
    };
    let mut flat = String::new();
    for day in [1u32, 2] {
        for row in rows(day) {
            flat.push_str(&format!("{},\"day\":\"{day}\"}}\n", &row[..row.len() - 1]));
        }
        let lines = rows(day);
        for (layout, text) in [
            (
                "pretty",
                lines.iter().map(|r| pretty(r) + "\n").collect::<String>(),
            ),
            ("packed", lines.join(" ") + "\n"),
            ("ndjson", lines.join("\n") + "\n"),
        ] {
            let dir = d.0.join(layout).join(format!("day={day}"));
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("part-0.json"), text).unwrap();
        }
    }
    let flat_path = d.0.join("flat.ndjson");
    std::fs::write(&flat_path, flat).unwrap();
    let flat_path = flat_path.to_string_lossy().into_owned();
    let key = ["-k", "id,day"];
    for layout in ["pretty", "packed", "ndjson"] {
        let got = compare(&d.0.join(layout).to_string_lossy(), &flat_path, &key);
        assert_eq!(got.0, 0, "{layout}: {}", got.1);
        assert!(got.2.contains("\"matched\":12"), "{layout}: {}", got.2);
        assert!(got.2.contains("\"changed\":0"), "{layout}: {}", got.2);
    }
}

/// A partition column the rows hold too takes the path's value in every row,
/// as DuckDB reads a Hive table of CSV, JSON or Parquet parts and Polars one
/// of Parquet parts. compara kept the part's own value, and a JSON part
/// decided by its first row for all of them: the path's value overwrote a
/// later row's own where the first row had none, and a later row without
/// one got nothing where the first row had one. Every format, either first
/// row, is now the flat file with the path's value.
#[test]
fn a_partition_column_the_rows_hold_too_takes_the_path_value() {
    let d = scratch("own-partition");
    // 250 rows a part, so the Parquet parts have several row groups.
    let ids = |day: u32| (0..250u32).map(move |i| day * 1000 + i);
    let own = |id: u32| match id % 3 {
        0 => None,
        1 => Some(String::new()),
        _ => Some(format!("own{id}")),
    };
    let mut flat = String::from("id,v,day\n");
    for day in [1u32, 2] {
        let dir = |fmt: &str| {
            let dir = d.0.join(fmt).join(format!("day={day}"));
            std::fs::create_dir_all(&dir).unwrap();
            dir
        };
        let (mut csv, mut lacks, mut has) =
            (String::from("id,day,v\n"), String::new(), String::new());
        let mut w = Writer::create(
            &dir("parquet").join("part-0.parquet"),
            &["id", "day", "v"],
            Compression::None,
            100,
        )
        .unwrap();
        for id in ids(day) {
            let v = format!("v{id}");
            flat.push_str(&format!("{id},{v},{day}\n"));
            let mine = own(id).unwrap_or_default();
            csv.push_str(&format!("{id},{mine},{v}\n"));
            w.write_row([id.to_string().as_str(), mine.as_str(), v.as_str()].into_iter())
                .unwrap();
            // The first row decides nothing: one part's first row lacks the
            // column, the other's has it.
            let member = |first_has: bool| match own(id) {
                Some(m) => format!("{{\"id\":{id},\"day\":\"{m}\",\"v\":\"{v}\"}}\n"),
                None if first_has && id % 1000 == 0 => {
                    format!("{{\"id\":{id},\"day\":\"x\",\"v\":\"{v}\"}}\n")
                }
                None => format!("{{\"id\":{id},\"v\":\"{v}\"}}\n"),
            };
            lacks.push_str(&member(false));
            has.push_str(&member(true));
        }
        w.finish().unwrap();
        std::fs::write(dir("csv").join("part-0.csv"), csv).unwrap();
        std::fs::write(dir("lacks").join("part-0.json"), lacks).unwrap();
        std::fs::write(dir("has").join("part-0.json"), has).unwrap();
    }
    let flat_path = d.0.join("flat.csv");
    std::fs::write(&flat_path, flat).unwrap();
    let flat_path = flat_path.to_string_lossy().into_owned();
    for layout in ["csv", "parquet", "lacks", "has"] {
        let got = compare(
            &d.0.join(layout).to_string_lossy(),
            &flat_path,
            &["-k", "id,day"],
        );
        assert_eq!(got.0, 0, "{layout}: {}", got.1);
        assert!(got.2.contains("\"matched\":500"), "{layout}: {}", got.2);
        assert!(got.2.contains("\"changed\":0"), "{layout}: {}", got.2);
    }
}

/// A JSON part that ends inside a row -- a brace missing, a string left open
/// -- is refused with the part and the line the row opens on. The row never
/// closed, so it and the rows after it were given no partition values, and
/// the reader of the parts joined found the fault in a later part, quoting
/// a line with a value the copy had added.
#[test]
fn a_json_part_that_ends_inside_a_row_is_refused_with_its_line() {
    let d = scratch("unclosed-part");
    for (part, text) in [
        (
            "brace",
            "{\"id\":0}\n{\"id\":1,\"v\":{\"a\":1}\n{\"id\":2}\n",
        ),
        ("string", "{\"id\":0}\n{\"id\":1,\"v\":\"ab}\n"),
    ] {
        for day in [1, 2] {
            let dir = d.0.join(part).join(format!("day={day}"));
            std::fs::create_dir_all(&dir).unwrap();
            let text = if day == 1 { text } else { "{\"id\":9}\n" };
            std::fs::write(dir.join("part-0.json"), text).unwrap();
        }
        let side = d.0.join(part).to_string_lossy().into_owned();
        let got = compare(&side, &side, &["-k", "id"]);
        assert_eq!(got.0, 2, "{part}: {}", got.1);
        // The part is named by its path as the system spells it: `\` between
        // the directories on Windows.
        let part_0 = std::path::Path::new("day=1").join("part-0.json");
        let line = format!("{}: line 2 (\"{{\\\"id\\\":1,", part_0.display());
        assert!(
            got.1.contains(&line) && got.1.contains("opens a row that the part ends inside"),
            "{part}: {}",
            got.1
        );
    }
}

/// A reader error in an unpartitioned directory of JSON parts names a line of
/// the joined file, which can be in a later part than the one at fault. The
/// error names the part and the line within that part.
#[test]
fn a_json_error_in_a_later_part_names_the_part_and_its_line() {
    let d = scratch("joined-line");
    let dir = d.0.join("parts");
    std::fs::create_dir_all(&dir).unwrap();
    let part = |n: usize| dir.join(format!("part-{n}.json"));
    std::fs::write(part(0), "{\"id\":0,\"v\":\"a\"}\n{\"id\":1,\"v\":\"b\"}\n").unwrap();
    // The second part's second row is not a JSON object: the fault is here, on
    // line 4 of the joined file but line 2 of this part.
    std::fs::write(part(1), "{\"id\":2,\"v\":\"c\"}\noops\n").unwrap();
    std::fs::write(part(2), "{\"id\":4,\"v\":\"e\"}\n").unwrap();
    let side = dir.to_string_lossy().into_owned();
    let got = compare(&side, &side, &["-k", "id"]);
    assert_eq!(got.0, 2, "{}", got.1);
    // The part is named by its path as the system spells it: `\` between
    // the directories on Windows.
    let line = format!(
        "line 2 of {} (\"oops\") is not a JSON object",
        part(1).display()
    );
    assert!(got.1.contains(&line), "{}", got.1);
}

/// The same for parts whose lines end in a carriage return alone, and for
/// such a file on its own: the line named is the one the row is on, its
/// lines counted as their carriage returns end them. Counting line feeds
/// alone, the bad row on the third line of the second part was said to be on
/// its first, in a directory and in a partitioned table alike, and on the
/// first line of the file the parts make.
#[test]
fn a_json_error_in_a_part_of_carriage_returns_names_its_line() {
    let d = scratch("cr-line");
    let rows = |from: usize, bad: bool| {
        let mut text = String::new();
        for id in from..from + 4 {
            if bad && id == from + 2 {
                text.push_str("oops\r");
            } else {
                text.push_str(&format!("{{\"id\":{id},\"v\":\"x\"}}\r"));
            }
        }
        text
    };
    let one = d.0.join("one.json");
    std::fs::write(&one, rows(0, false) + &rows(4, true)).unwrap();
    let flat = d.0.join("flat");
    std::fs::create_dir_all(&flat).unwrap();
    std::fs::write(flat.join("part-0.json"), rows(0, false)).unwrap();
    std::fs::write(flat.join("part-1.json"), rows(4, true)).unwrap();
    let table = d.0.join("table");
    for (n, day) in ["1", "2"].iter().enumerate() {
        let dir = table.join(format!("day={day}"));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("x.json"), rows(4 * n, n == 1)).unwrap();
    }
    let at = |path: &Path| format!("line 3 of {} (\"oops\")", path.display());
    for (side, line) in [
        (&one, "line 7 (\"oops\")".to_string()),
        (&flat, at(&flat.join("part-1.json"))),
        (&table, at(&table.join("day=2").join("x.json"))),
    ] {
        let side = side.to_string_lossy().into_owned();
        let got = compare(&side, &side, &["-k", "id"]);
        assert_eq!(got.0, 2, "{}", got.1);
        assert!(got.1.contains(&line), "{line}: {}", got.1);
    }
}

/// `name=value` directories are columns: keyed on one, rows that repeat a key
/// in different partitions are different rows, and the answer is the one a
/// flat file holding the column gives -- for Parquet, CSV and JSON parts,
/// with either Parquet reader.
#[test]
fn partition_directories_are_columns() {
    let d = scratch("partitions");
    let gen_dir = d.0.join("gen");
    for (p, rows, seed) in [("p", "20k", "1"), ("q", "8k", "2")] {
        for extra in [
            &[][..],
            &["--format", "parquet"][..],
            &["--format", "ndjson"][..],
        ] {
            generate(&gen_dir, p, rows, seed, extra);
        }
    }
    for side in ["a", "b"] {
        for fmt in ["csv", "parquet", "ndjson"] {
            for (date, p) in [("2026-10-01", "p"), ("2026-10-02", "q")] {
                let dir = d.0.join(format!("{fmt}-{side}/date={date}/zone=eu%2Fwest"));
                std::fs::create_dir_all(&dir).unwrap();
                std::fs::copy(
                    gen_dir.join(format!("{p}_{side}.{fmt}")),
                    dir.join(format!("part-0.{fmt}")),
                )
                .unwrap();
            }
        }
        // The flat equivalent: every row with its date and zone.
        let mut flat = String::new();
        for (date, p) in [("2026-10-01", "p"), ("2026-10-02", "q")] {
            let text = std::fs::read_to_string(gen_dir.join(format!("{p}_{side}.csv"))).unwrap();
            let mut lines = text.lines();
            let header = lines.next().unwrap();
            if flat.is_empty() {
                flat.push_str(&format!("{header},date,zone\n"));
            }
            for l in lines {
                flat.push_str(&format!("{l},{date},eu/west\n"));
            }
        }
        std::fs::write(d.0.join(format!("flat_{side}.csv")), flat).unwrap();
    }
    let path = |s: &str| d.0.join(s).to_string_lossy().into_owned();
    let key = ["-k", "date,zone,account_id,txn_id", "-i", "updated_at"];
    let want = compare(&path("flat_a.csv"), &path("flat_b.csv"), &key);
    assert_eq!(want.0, 1, "{}", want.1);
    assert!(want.2.contains("\"a_dup_keys\":"), "{}", want.2);
    for (a, b, extra) in [
        ("csv-a", "csv-b", &[][..]),
        ("parquet-a", "parquet-b", &[][..]),
        ("parquet-a", "parquet-b", &["--engine", "turbo"][..]),
        ("ndjson-a", "ndjson-b", &[][..]),
        ("parquet-a", "flat_b.csv", &[][..]),
        ("ndjson-a", "csv-b", &[][..]),
    ] {
        let args = [&key[..], extra].concat();
        let got = compare(&path(a), &path(b), &args);
        assert_eq!(
            (got.0, &got.2),
            (want.0, &want.2),
            "{a} {b} {extra:?}: {}",
            got.1
        );
        assert!(
            got.1.contains("partitioned by date, zone"),
            "{a}: {}",
            got.1
        );
    }
}

/// Two parts alike to the byte whose lines end in a carriage return alone
/// are both read, as their copies with line feeds are. No header was found
/// in such a part, so the whole first part was taken for its header, the
/// second matched it, and was blanked out as a repeated header: the side
/// was its first part alone, 3,001 rows for 6,002 and 1 duplicated key for
/// 3,000, and the run said nothing (exit 0).
#[test]
fn two_parts_alike_whose_lines_end_in_a_carriage_return_are_both_read() {
    let d = scratch("cr-twins");
    let gen_dir = d.0.join("gen");
    generate(&gen_dir, "p", "3k", "1", &[]);
    let lf = std::fs::read(gen_dir.join("p_a.csv")).unwrap();
    let cr: Vec<u8> = lf
        .iter()
        .map(|&c| if c == b'\n' { b'\r' } else { c })
        .collect();
    for (ending, text) in [("lf", &lf), ("cr", &cr)] {
        let dir = d.0.join(format!("twins-{ending}"));
        std::fs::create_dir_all(&dir).unwrap();
        for part in ["part-0.csv", "part-1.csv"] {
            std::fs::write(dir.join(part), text).unwrap();
        }
    }
    let one = gen_dir.join("p_a.csv").to_string_lossy().into_owned();
    let path = |s: &str| d.0.join(s).to_string_lossy().into_owned();
    let want = compare(&path("twins-lf"), &one, &KEY);
    // Every row is in A twice and in B once.
    assert_eq!(want.0, 1, "{}", want.1);
    let rows = |summary: &str| -> u64 {
        let v: serde_json::Value = serde_json::from_str(summary).unwrap();
        v["counts"]["a_rows"].as_u64().unwrap()
    };
    let lines = lf.iter().filter(|&&c| c == b'\n').count() as u64 - 1;
    assert_eq!(rows(&want.2), 2 * lines, "{}", want.2);
    let got = compare(&path("twins-cr"), &one, &KEY);
    assert_eq!(rows(&got.2), 2 * lines, "{}", got.1);
    assert_eq!((got.0, &got.2), (want.0, &want.2), "{}", got.1);
}

/// Parts whose lines end in a carriage return alone, the classic Mac line
/// ending, answer as their copies with line feeds do: a glob of them, and a
/// table partitioned by directory, whose partition value every row gets. A
/// quoted cell may hold a carriage return of its own. Such a part's header
/// was not found, so a second part was refused for a header unlike the
/// first; a partitioned part was read as one line, its partition value
/// after its last row only. A side whose parts end their lines unalike is
/// refused, naming both.
#[test]
fn parts_whose_lines_end_in_a_carriage_return_answer_as_line_feeds_do() {
    let d = scratch("cr");
    let gen_dir = d.0.join("gen");
    for (p, rows, seed) in [("p", "5k", "1"), ("q", "3k", "2")] {
        generate(&gen_dir, p, rows, seed, &[]);
    }
    let cr = |text: &[u8]| -> Vec<u8> {
        text.iter()
            .map(|&c| if c == b'\n' { b'\r' } else { c })
            .collect()
    };
    for side in ["a", "b"] {
        for (date, p) in [("2026-10-01", "p"), ("2026-10-02", "q")] {
            let lf = std::fs::read(gen_dir.join(format!("{p}_{side}.csv"))).unwrap();
            for (ending, text) in [("lf", lf.clone()), ("cr", cr(&lf))] {
                for dir in [
                    d.0.join(format!("glob-{ending}-{side}")),
                    d.0.join(format!("part-{ending}-{side}/date={date}")),
                ] {
                    std::fs::create_dir_all(&dir).unwrap();
                    std::fs::write(dir.join(format!("{p}.csv")), &text).unwrap();
                }
            }
        }
    }
    let path = |s: &str| d.0.join(s).to_string_lossy().into_owned();
    let by_date = ["-k", "date,account_id,txn_id", "-i", "updated_at"];
    for (layout, key) in [("glob", &KEY[..]), ("part", &by_date[..])] {
        let want = compare(
            &path(&format!("{layout}-lf-a")),
            &path(&format!("{layout}-lf-b")),
            key,
        );
        assert_eq!(want.0, 1, "{layout}: {}", want.1);
        let got = compare(
            &path(&format!("{layout}-cr-a")),
            &path(&format!("{layout}-cr-b")),
            key,
        );
        assert_eq!((got.0, &got.2), (want.0, &want.2), "{layout}: {}", got.1);
    }

    // A quoted cell holding a carriage return, against the same rows with
    // line feeds and one more.
    for (side, text) in [
        ("a", "id,v\r1,\"x\ry\"\r2,b\r"),
        ("b", "id,v\n1,\"x\ry\"\n2,b\n3,c\n"),
    ] {
        let dir = d.0.join(format!("quoted-{side}/date=2026-10-01"));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("x.csv"), text).unwrap();
    }
    let got = compare(&path("quoted-a"), &path("quoted-b"), &["-k", "date,id"]);
    assert_eq!(got.0, 1, "{}", got.1);
    for count in [
        "\"a_rows\":2",
        "\"added\":1",
        "\"changed\":0",
        "\"removed\":0",
    ] {
        assert!(got.2.contains(count), "{count}: {}", got.2);
    }

    // One part of line feeds, one of carriage returns.
    let mixed = d.0.join("mixed");
    std::fs::create_dir_all(&mixed).unwrap();
    std::fs::copy(d.0.join("glob-lf-a/p.csv"), mixed.join("p.csv")).unwrap();
    std::fs::copy(d.0.join("glob-cr-a/q.csv"), mixed.join("q.csv")).unwrap();
    let got = compare(&path("mixed"), &path("glob-lf-b"), &KEY);
    assert_eq!(got.0, 2, "{}", got.1);
    assert!(
        got.1
            .contains("q.csv ends its lines with a carriage return alone but")
            && got.1.contains("p.csv with a line feed"),
        "{}",
        got.1
    );
}

/// A directory's parts are joined with every header after the first blanked
/// to newlines, and turbo sized each chunk's lists from the newlines of a
/// sample: where small parts crowded it, the blanked headers counted as rows.
/// 500 parts of 20,000 rows, the first 250 one row each: at four threads
/// turbo was refused under `ulimit -d` 48 MB where the same rows as one file
/// answer under 8. Under 32 MB the directory answers as the file does.
#[cfg(unix)]
#[test]
fn many_small_parts_are_compared_by_turbo_in_the_heap_their_rows_take() {
    let d = scratch("small-parts");
    generate(&d.0, "p", "20k", "1", &[]);
    let args = [
        "-k",
        "account_id,txn_id",
        "--engine",
        "turbo",
        "--threads",
        "4",
    ];
    for side in ["a", "b"] {
        let text = std::fs::read_to_string(d.0.join(format!("p_{side}.csv"))).unwrap();
        let (header, body) = text.split_at(text.find('\n').unwrap() + 1);
        let rows: Vec<&str> = body.split_inclusive('\n').collect();
        let dir = d.0.join(side);
        std::fs::create_dir_all(&dir).unwrap();
        // 250 parts of one row, then the rest in 250 parts as even as they go.
        let (ones, rest) = rows.split_at(250);
        let mut parts: Vec<&[&str]> = ones.chunks(1).collect();
        parts.extend((0..250).map(|i| &rest[i * rest.len() / 250..(i + 1) * rest.len() / 250]));
        for (i, part) in parts.iter().enumerate() {
            std::fs::write(
                dir.join(format!("part-{i:04}.csv")),
                header.to_string() + &part.concat(),
            )
            .unwrap();
        }
    }
    let path = |p: PathBuf| p.to_string_lossy().into_owned();
    let file = compare_under(
        Some(32 << 10),
        &path(d.0.join("p_a.csv")),
        &path(d.0.join("p_b.csv")),
        &args,
    );
    assert_eq!(file.0, 1, "{}", file.1);
    let dir = compare_under(
        Some(32 << 10),
        &path(d.0.join("a")),
        &path(d.0.join("b")),
        &args,
    );
    assert_eq!((dir.0, &dir.2), (1, &file.2), "{}", dir.1);
}

/// The footers of a table's Parquet files become one, which grows with the
/// files: one that does not fit under a heap limit is refused, by name. It grew
/// unchecked, and 2,000 files of 28 rows ended the run with signal 6 at every
/// limit from 9 to 18 MB.
#[cfg(target_os = "linux")]
#[test]
fn parquet_files_whose_joined_footer_does_not_fit_are_refused() {
    let d = scratch("joined-footer");
    generate(&d.0, "p", "28", "1", &["--format", "parquet"]);
    for part in 0..1500 {
        for table in ["plain", "by-day"] {
            let dir = match table {
                "plain" => d.0.join(table),
                _ => d.0.join(table).join(format!("day={part}")),
            };
            std::fs::create_dir_all(&dir).unwrap();
            let file = dir.join(format!("{part}.parquet"));
            std::fs::hard_link(d.0.join("p_a.parquet"), file).unwrap();
        }
    }
    let ends = |table: &str| {
        let path = d.0.join(table).to_string_lossy().into_owned();
        let mut footers = 0;
        // Under a lower limit the list of the files is refused first, and
        // under a higher one what the engine takes.
        for mb in [6, 7, 8, 9, 10, 11, 12, 14, 16, 18, 64] {
            let (code, err, _) = compare_under(Some(mb << 10), &path, &path, &KEY);
            let refused = code == 2 && err.contains("out of memory");
            assert!(
                code == 0 || (mb < 64 && refused),
                "{table}, {mb} MB: {code} {err}"
            );
            footers += usize::from(err.contains("the joined parquet footer"));
        }
        assert!(footers > 0, "{table}");
    };
    std::thread::scope(|s| {
        s.spawn(|| ends("plain"));
        s.spawn(|| ends("by-day"));
    });
}

/// `--exit-zero`: differences are reported and the process still succeeds,
/// for a scheduled job; an error is still an error.
#[test]
fn exit_zero_reports_differences_without_failing() {
    let d = scratch("exit-zero");
    std::fs::write(d.0.join("a.csv"), "id,v\n1,a\n2,b\n").unwrap();
    std::fs::write(d.0.join("b.csv"), "id,v\n1,a\n2,c\n").unwrap();
    let a = d.0.join("a.csv").to_string_lossy().into_owned();
    let b = d.0.join("b.csv").to_string_lossy().into_owned();
    let got = compare(&a, &b, &["-k", "id"]);
    assert_eq!(got.0, 1, "{}", got.1);
    let got = compare(&a, &b, &["-k", "id", "--exit-zero"]);
    assert_eq!(got.0, 0, "{}", got.1);
    assert!(got.2.contains("\"changed\":1"), "{}", got.2);
    let got = compare(&a, &b, &["-k", "nope", "--exit-zero"]);
    assert_eq!(got.0, 2, "{}", got.1);
}

/// A Delta table is the files its log says, at the latest version or at
/// `@vN`: a version compares like the directory of just its files, and what
/// the log cannot vouch for is refused.
#[test]
fn delta_tables_are_read_at_a_version() {
    let d = scratch("delta");
    let gen_dir = d.0.join("gen");
    for (p, rows, seed) in [("p", "20k", "1"), ("q", "8k", "2"), ("r", "5k", "3")] {
        generate(&gen_dir, p, rows, seed, &["--format", "parquet"]);
    }
    let t = d.0.join("t");
    let place = |root: &Path, date: &str, file: &str, p: &str| {
        let dir = root.join(format!("date={date}"));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::copy(gen_dir.join(format!("{p}_a.parquet")), dir.join(file)).unwrap();
    };
    place(&t, "2026-10-01", "part-0.parquet", "p");
    place(&t, "2026-10-02", "part-0.parquet", "q");
    place(&t, "2026-10-03", "part 0.parquet", "r");
    // Version 0 adds days 1 and 2; version 1 removes day 2 and adds day 3.
    let log = t.join("_delta_log");
    std::fs::create_dir_all(&log).unwrap();
    std::fs::write(
        log.join("00000000000000000000.json"),
        concat!(
            "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n",
            "{\"metaData\":{\"id\":\"t\",\"partitionColumns\":[\"date\"],\"configuration\":{}}}\n",
            "{\"add\":{\"path\":\"date=2026-10-01/part-0.parquet\",\"size\":1,\"dataChange\":true}}\n",
            "{\"add\":{\"path\":\"date=2026-10-02/part-0.parquet\",\"size\":1,\"dataChange\":true}}\n",
        ),
    )
    .unwrap();
    std::fs::write(
        log.join("00000000000000000001.json"),
        concat!(
            "{\"remove\":{\"path\":\"date=2026-10-02/part-0.parquet\",\"dataChange\":true}}\n",
            "{\"add\":{\"path\":\"date=2026-10-03/part%200.parquet\",\"size\":1,\"dataChange\":true}}\n",
        ),
    )
    .unwrap();
    // The same versions as plain directories.
    let v0 = d.0.join("v0");
    place(&v0, "2026-10-01", "part-0.parquet", "p");
    place(&v0, "2026-10-02", "part-0.parquet", "q");
    let v1 = d.0.join("v1");
    place(&v1, "2026-10-01", "part-0.parquet", "p");
    place(&v1, "2026-10-03", "part 0.parquet", "r");
    let path = |p: &Path| p.to_string_lossy().into_owned();
    let key = ["-k", "date,account_id,txn_id"];
    let t_s = path(&t);
    for (a, b) in [
        (format!("{t_s}@v0"), path(&v0)),
        (t_s.clone(), path(&v1)),
        (format!("{t_s}@v1"), path(&v1)),
    ] {
        let got = compare(&a, &b, &key);
        assert_eq!(got.0, 0, "{a} vs {b}: {}", got.1);
    }
    let got = compare(&format!("{t_s}@v0"), &t_s, &key);
    assert_eq!(got.0, 1, "{}", got.1);
    assert!(
        got.2.contains("\"added\":5000") && got.2.contains("\"removed\":8000"),
        "{}",
        got.2
    );
    assert!(
        got.1.contains("Delta version 0") && got.1.contains("Delta version 1"),
        "{}",
        got.1
    );
    // A version that is not there, and a file the log names that is gone.
    let got = compare(&format!("{t_s}@v7"), &t_s, &key);
    assert!(got.0 == 2 && got.1.contains("latest is 1"), "{}", got.1);
    std::fs::remove_file(t.join("date=2026-10-02/part-0.parquet")).unwrap();
    let got = compare(&format!("{t_s}@v0"), &t_s, &key);
    assert!(got.0 == 2 && got.1.contains("no longer there"), "{}", got.1);
    // Deletion vectors are refused, not read as if the rows were there.
    std::fs::write(
        log.join("00000000000000000002.json"),
        "{\"add\":{\"path\":\"date=2026-10-01/part-0.parquet\",\"deletionVector\":{\"storageType\":\"u\",\"pathOrInlineDv\":\"x\",\"sizeInBytes\":1,\"cardinality\":1}}}\n",
    )
    .unwrap();
    let got = compare(&t_s, &path(&v1), &key);
    assert!(
        got.0 == 2 && got.1.contains("deletion vectors"),
        "{}",
        got.1
    );
}

/// A directory as deep as the walk goes is read, one level deeper is refused
/// with the limit named, on either side; a walk that recursed once a level
/// spent the stack of the thread it ran on.
#[test]
fn a_tree_deeper_than_the_walk_goes_is_refused_on_either_side() {
    let d = scratch("deep");
    let one = d.0.join("one.csv");
    std::fs::write(&one, "id,v\n1,2\n").unwrap();
    let path = |p: &Path| p.to_string_lossy().into_owned();
    for (levels, read) in [(128, true), (129, false), (400, false)] {
        let root = d.0.join(format!("t{levels}"));
        let mut leaf = root.clone();
        for _ in 0..levels {
            leaf.push("d");
        }
        std::fs::create_dir_all(&leaf).unwrap();
        std::fs::write(leaf.join("x.csv"), "id,v\n1,2\n").unwrap();
        for (a, b) in [(path(&root), path(&one)), (path(&one), path(&root))] {
            let got = compare(&a, &b, &["-k", "id"]);
            if read {
                assert_eq!(got.0, 0, "{levels} levels: {}", got.1);
            } else {
                assert!(
                    got.0 == 2 && got.1.contains("nest deeper than 128 levels"),
                    "{levels} levels: {}",
                    got.1
                );
            }
        }
    }
}

/// A link back up the tree is refused rather than read over and over: one
/// link to its own directory read the files 41 times (until the system's
/// limit on links followed), two of them never finished. A link elsewhere is
/// still followed.
#[cfg(unix)]
#[test]
fn a_symlink_back_up_the_tree_is_refused_and_one_across_it_followed() {
    use std::os::unix::fs::symlink;
    let d = scratch("links");
    let one = d.0.join("one.csv");
    std::fs::write(&one, "id,v\n1,2\n").unwrap();
    let path = |p: &Path| p.to_string_lossy().into_owned();
    let tree = |name: &str| {
        let root = d.0.join(name);
        std::fs::create_dir_all(root.join("a")).unwrap();
        std::fs::create_dir_all(root.join("b")).unwrap();
        std::fs::write(root.join("a/x.csv"), "id,v\n1,2\n").unwrap();
        root
    };
    let itself = tree("itself");
    symlink(".", itself.join("a/s1")).unwrap();
    symlink(".", itself.join("a/s2")).unwrap();
    let up = tree("up");
    symlink("..", up.join("b/up")).unwrap();
    // a/to-b -> b, b/to-a -> a: no link names its own ancestor on disk, but
    // following them goes round for ever.
    let cycle = tree("cycle");
    symlink("../b", cycle.join("a/to-b")).unwrap();
    symlink("../a", cycle.join("b/to-a")).unwrap();
    for root in [&itself, &up, &cycle] {
        for (a, b) in [(path(root), path(&one)), (path(&one), path(root))] {
            let got = compare(&a, &b, &["-k", "id"]);
            assert!(
                got.0 == 2 && got.1.contains("links back to a directory that holds it"),
                "{a} {b}: {}",
                got.1
            );
        }
    }
    // A link to a directory beside it is read like a copy of it.
    let across = tree("across");
    symlink("../a", across.join("b/copy")).unwrap();
    let got = compare(&path(&across), &path(&one), &["-k", "id"]);
    assert!(got.0 < 2 && got.1.contains("2 CSV files"), "{}", got.1);
}

/// Exit code and stderr of a comparison that must end within `limit`.
fn compare_within(a: &str, b: &str, args: &[&str], limit: std::time::Duration) -> (i32, String) {
    use std::process::Stdio;
    let mut child = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args(["compare", a, b])
        .args(args)
        .arg("--summary")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let started = std::time::Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if started.elapsed() > limit {
            let _ = child.kill();
            let _ = child.wait();
            panic!("compare {a} {b} was still running after {limit:?}");
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    };
    let mut stderr = String::new();
    std::io::Read::read_to_string(&mut child.stderr.take().unwrap(), &mut stderr).unwrap();
    (status.code().unwrap_or(-1), stderr)
}

/// A pattern with many stars against a long name: trying every way to split
/// the name among the stars did not finish (ten stars, sixty characters).
#[test]
fn a_glob_with_many_stars_answers_at_once() {
    let d = scratch("stars");
    let one = d.0.join("one.csv");
    std::fs::write(&one, "id,v\n1,2\n").unwrap();
    std::fs::create_dir_all(d.0.join("g")).unwrap();
    std::fs::write(
        d.0.join("g").join(format!("{}.csv", "a".repeat(56))),
        "id,v\n1,2\n",
    )
    .unwrap();
    let one = one.to_string_lossy().into_owned();
    let limit = std::time::Duration::from_secs(10);
    let stars = |last: &str| format!("{}/g/{}*{last}*", d.0.display(), "*a".repeat(10));
    let got = compare_within(&stars("b"), &one, &["-k", "id"], limit);
    assert!(got.0 == 2 && got.1.contains("no files match"), "{}", got.1);
    let got = compare_within(&stars("a"), &one, &["-k", "id"], limit);
    assert!(
        got.0 == 0 && got.1.contains("1 CSV file read ("),
        "{}",
        got.1
    );
}

/// Directories that each hold two links to the next, with no loop: the last
/// is reached by 2^depth paths, and at 24 levels the walk did not finish. A
/// directory more links reach than the bound is refused; up to it, each
/// link is read like a copy.
#[cfg(unix)]
#[test]
fn links_that_multiply_the_paths_to_a_directory_are_refused() {
    use std::os::unix::fs::symlink;
    let d = scratch("fanout");
    let one = d.0.join("one.csv");
    std::fs::write(&one, "id,v\n1,2\n").unwrap();
    let path = |p: &Path| p.to_string_lossy().into_owned();
    let limit = std::time::Duration::from_secs(10);
    let fan = d.0.join("fan");
    let levels: Vec<PathBuf> = (0..=24).map(|i| fan.join(format!("l{i}"))).collect();
    for (i, level) in levels.iter().enumerate() {
        std::fs::create_dir_all(level).unwrap();
        if i + 1 < levels.len() {
            for s in ["s1", "s2"] {
                symlink(format!("../l{}", i + 1), level.join(s)).unwrap();
            }
        }
    }
    std::fs::write(levels[24].join("x.csv"), "id,v\n1,2\n").unwrap();
    for (a, b) in [
        (path(&levels[0]), path(&one)),
        (path(&one), path(&levels[0])),
    ] {
        let got = compare_within(&a, &b, &["-k", "id"], limit);
        assert!(
            got.0 == 2 && got.1.contains("by 16 other paths through links"),
            "{}",
            got.1
        );
    }
    // Sixteen links to a directory beside them: seventeen copies of its file.
    let copies = d.0.join("copies");
    std::fs::create_dir_all(copies.join("data")).unwrap();
    std::fs::write(copies.join("data/x.csv"), "id,v\n1,2\n").unwrap();
    for i in 1..=16 {
        symlink("data", copies.join(format!("l{i:02}"))).unwrap();
    }
    let got = compare_within(&path(&copies), &path(&one), &["-k", "id"], limit);
    assert!(got.0 < 2 && got.1.contains("17 CSV files"), "{}", got.1);
    // A partition directory linked as two partitions gives its rows under
    // both values, as two copies would.
    let parts = d.0.join("parts");
    std::fs::create_dir_all(&parts).unwrap();
    for region in ["eu", "us"] {
        symlink("../copies/data", parts.join(format!("region={region}"))).unwrap();
    }
    let both = d.0.join("both.csv");
    std::fs::write(&both, "id,v,region\n1,2,eu\n1,2,us\n").unwrap();
    let got = compare_within(&path(&parts), &path(&both), &["-k", "id,region"], limit);
    assert_eq!(got.0, 0, "{}", got.1);
    symlink("data", copies.join("l17")).unwrap();
    let got = compare_within(&path(&copies), &path(&one), &["-k", "id"], limit);
    assert!(
        got.0 == 2 && got.1.contains("by 16 other paths through links"),
        "{}",
        got.1
    );
}

/// A directory link: a junction on Windows (no privilege needed, so it runs
/// under the runner's rights), a symlink elsewhere.
#[cfg(windows)]
fn link_dir(link: &Path, target: &Path) {
    let out = Command::new("cmd")
        .args(["/c", "mklink", "/J"])
        .arg(link)
        .arg(target)
        .output()
        .unwrap();
    assert!(out.status.success(), "mklink /J {link:?}: {out:?}");
}

#[cfg(unix)]
fn link_dir(link: &Path, target: &Path) {
    std::os::unix::fs::symlink(target, link).unwrap();
}

/// A glob is not refused for links under a directory its pattern can never
/// reach. `g/*/*.csv` with 17 links to one empty directory under `g/other`
/// answered exit 0 before the link bound, exit 2 after it (the walk was not
/// pruned by the pattern); the walk now descends only where the pattern can
/// still match, so the empty links are never followed. A pattern that does
/// reach the links is still refused past the bound.
#[test]
fn a_glob_is_pruned_by_the_pattern() {
    let d = scratch("prune");
    let one = d.0.join("one.csv");
    std::fs::write(&one, "id,v\n1,2\n").unwrap();
    let fwd = |p: &Path| p.to_string_lossy().replace('\\', "/");
    let g = d.0.join("g");
    let empty = d.0.join("emptyd");
    std::fs::create_dir_all(&empty).unwrap();
    std::fs::create_dir_all(g.join("other")).unwrap();
    for i in 1..=17 {
        link_dir(&g.join("other").join(format!("l{i}")), &empty);
    }
    std::fs::create_dir_all(g.join("want")).unwrap();
    std::fs::write(g.join("want").join("a.csv"), "id,v\n1,2\n").unwrap();
    let one = fwd(&one);
    let got = compare(&format!("{}/g/*/*.csv", fwd(&d.0)), &one, &["-k", "id"]);
    assert!(
        got.0 == 0 && got.1.contains("1 CSV file read ("),
        "{}",
        got.1
    );
    // Reaching the links, the bound still refuses.
    let got = compare(
        &format!("{}/g/other/*/*.csv", fwd(&d.0)),
        &one,
        &["-k", "id"],
    );
    assert!(
        got.0 == 2 && got.1.contains("by 16 other paths through links"),
        "{}",
        got.1
    );
}

/// A walk that lists too many entries through links is refused, where the
/// per-directory bound alone still listed 201,700 copies: 16 links to each of
/// six nested directories, a hundred files in the last. An honest layout
/// under the budget is read, not refused.
#[test]
fn a_walk_that_lists_too_much_through_links_is_refused() {
    let d = scratch("linkbudget");
    let one = d.0.join("one.csv");
    std::fs::write(&one, "id,v\n1,2\n").unwrap();
    let path = |p: &Path| p.to_string_lossy().into_owned();
    let limit = std::time::Duration::from_secs(30);
    let r = d.0.join("r");
    std::fs::create_dir_all(&r).unwrap();
    // Built with `push`, so the separator is the platform's own: a `/` in a
    // junction target would be read by mklink as a switch.
    let mut levels: Vec<PathBuf> = Vec::new();
    let mut cur = r.clone();
    for i in 1..=6 {
        cur.push(format!("d{i}"));
        levels.push(cur.clone());
    }
    for lv in &levels {
        std::fs::create_dir_all(lv).unwrap();
    }
    for i in 0..100 {
        std::fs::write(
            levels[5].join(format!("f{i}.csv")),
            format!("id,v\n{i},2\n"),
        )
        .unwrap();
    }
    for (k, lv) in levels.iter().enumerate() {
        for j in 0..16 {
            link_dir(&r.join(format!("l{k}_{j}")), lv);
        }
    }
    let got = compare_within(&path(&r), &path(&one), &["-k", "id"], limit);
    assert!(
        got.0 == 2 && got.1.contains("directory entries through links"),
        "{}",
        got.1
    );
    // An honest layout: two links to a data directory of fifty files.
    let h = d.0.join("honest");
    let data = h.join("data");
    std::fs::create_dir_all(&data).unwrap();
    for i in 0..50 {
        std::fs::write(data.join(format!("f{i}.csv")), format!("id,v\n{i},2\n")).unwrap();
    }
    for name in ["eu", "us"] {
        link_dir(&h.join(name), &data);
    }
    let got = compare_within(&path(&h), &path(&one), &["-k", "id"], limit);
    assert!(got.0 < 2 && got.1.contains("150 CSV files"), "{}", got.1);
}
