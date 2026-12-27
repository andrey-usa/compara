//! CSV rows with fewer or more fields than their header.
//!
//! A value past the header's last column is compared with nothing, so a change
//! there went unreported: `1,Smith, Ann,10` against `1,Smith, Ann,99` was the
//! same row. Such a row is refused, by every engine with the same words, unless
//! `allow_extra_fields` says to read it as it was. A field that is missing, and
//! an empty one a separator at the end of a row makes, lose nothing.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use compara::contract::{CompareResult, Uneven};
use compara::engine::compare;
use compara::options::Options;

const ENGINES: [&str; 4] = ["auto", "turbo", "sortmerge", "native"];

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let dir =
            std::env::temp_dir().join(format!("compara-uneven-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("temp dir");
        Dir(dir)
    }

    fn file(&self, name: &str, text: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::create_dir_all(path.parent().expect("a parent")).expect("dir");
        fs::write(&path, text).expect("write");
        path
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn run(
    a: &Path,
    b: &Path,
    engine: &str,
    threads: usize,
    allow: bool,
) -> compara::Result<CompareResult> {
    let mut opt = Options::with_key(["id"]);
    opt.engine = engine.to_string();
    opt.threads = Some(threads);
    opt.allow_extra_fields = allow;
    compare(a, b, &mut opt)
}

/// `rows` rows of three columns, row `bad` (from 1) being `row`.
fn table(rows: usize, bad: usize, row: &str, end: &str, last: bool) -> String {
    let mut text = format!("id,name,v{end}");
    for i in 1..=rows {
        if i == bad {
            text += row;
        } else {
            text += &format!("{i},name {i},{}", i * 7);
        }
        text += end;
    }
    if !last {
        text.truncate(text.len() - end.len());
    }
    text
}

#[test]
fn a_row_with_a_value_past_the_last_column_is_refused_by_its_line() {
    let dir = Dir::new("refused");
    let good = dir.file("good.csv", &table(3000, 0, "", "\n", true));
    for (n, (row, fields)) in [
        ("BAD,Smith, Ann,10", "1 field"),
        ("BAD,Smith, Ann,10,x", "2 fields"),
        ("BAD,Smith, Ann,10,", "2 fields"),
        ("BAD,\"Smith, Ann\",10,\"\",\" \"", "2 fields"),
        ("BAD,5\" nail, 3 inches,10", "1 field"),
    ]
    .into_iter()
    .enumerate()
    {
        for bad in [1, 1500, 3000] {
            for (end, last) in [("\n", true), ("\r\n", true), ("\n", false)] {
                let row = row.replace("BAD", &bad.to_string());
                let file = dir.file(&format!("bad{n}.csv"), &table(3000, bad, &row, end, last));
                for engine in ENGINES {
                    for threads in [1, 4] {
                        for (a, b) in [(&file, &good), (&good, &file)] {
                            let what = format!("{row:?} at {bad}, {engine}, {threads} threads");
                            let e = run(a, b, engine, threads, false).expect_err(&what);
                            let said = e.to_string();
                            let want = format!(
                                "{}: line {} has {fields} more than the header,",
                                file.display(),
                                bad + 1
                            );
                            assert!(said.starts_with(&want), "{what}: {said}");
                            assert!(e.is_input(), "{what}");
                        }
                    }
                }
            }
        }
    }
}

/// The first such row is named, whichever thread meets one first, and blank
/// lines and rows of two lines are counted as lines.
#[test]
fn the_first_of_many_bad_rows_is_named_by_its_line_in_the_file() {
    let dir = Dir::new("first");
    let mut text = "\u{feff}id,name,v\n\n\n1,\"two\nlines\",3\n\n".to_string();
    for i in 2..5000 {
        text += &format!("{i},a,b,c\n");
    }
    let file = dir.file("a.csv", &text);
    for engine in ENGINES {
        let e = run(&file, &file, engine, 4, false).expect_err(engine);
        assert!(
            e.to_string().contains("a.csv: line 7 has 1 field more"),
            "{engine}: {e}"
        );
    }
}

#[test]
fn rows_that_lose_nothing_are_read_and_the_short_ones_counted() {
    let dir = Dir::new("read");
    let a = dir.file("a.csv", "id,name,v\n1,x,5,\n2,y\n3,z,7,,\"\",\n4\n5,w,9\n");
    let b = dir.file("b.csv", "id,name,v\n1,x,5\n2,y,\n3,z,7\n4,,\n5,w,9\n");
    for engine in ENGINES {
        let r = run(&a, &b, engine, 1, false).expect(engine);
        assert!(r.identical(), "{engine}: {:?}", r.counts);
        let meta = r.meta.engine_meta;
        assert_eq!(meta.a_uneven, Uneven { short: 2, long: 0 }, "{engine}");
        assert_eq!(meta.b_uneven, Uneven::default(), "{engine}");
    }
}

#[test]
fn allowed_the_extra_values_are_left_out_and_their_rows_counted() {
    let dir = Dir::new("allowed");
    let a = dir.file("a.csv", "id,name,v\n1,Smith, Ann,10\n2,y,5\n3,z,7,\n");
    let b = dir.file("b.csv", "id,name,v\n1,Smith, Ann,99\n2,y,6\n3,z,7,x,y\n");
    for engine in ENGINES {
        let r = run(&a, &b, engine, 1, true).expect(engine);
        assert_eq!(r.counts.changed, 1, "{engine}");
        let meta = r.meta.engine_meta;
        assert_eq!(meta.a_uneven, Uneven { short: 0, long: 1 }, "{engine}");
        assert_eq!(meta.b_uneven, Uneven { short: 0, long: 2 }, "{engine}");
    }
}

/// Against a file of another format, whose rows are joined another way.
#[test]
fn a_file_of_another_format_beside_it_changes_nothing() {
    let dir = Dir::new("formats");
    let json: String = [("1", "x", "5"), ("2", "y", ""), ("3", "z", "7")]
        .map(|(id, name, v)| format!("{{\"id\":\"{id}\",\"name\":\"{name}\",\"v\":\"{v}\"}}\n"))
        .concat();
    let b = dir.file("b.ndjson", &json);
    let short = dir.file("short.csv", "id,name,v\n1,x,5\n2,y\n3,z,7,,\n");
    let long = dir.file("long.csv", "id,name,v\n1,x,5\n2,y,,\n3,z,7,,8\n");
    for engine in ["auto", "turbo"] {
        for threads in [1, 4] {
            let r = run(&short, &b, engine, threads, false).expect(engine);
            assert!(r.identical(), "{engine}: {:?}", r.counts);
            assert_eq!(r.meta.engine_meta.a_uneven, Uneven { short: 1, long: 0 });
            for (x, y) in [(&long, &b), (&b, &long)] {
                let e = run(x, y, engine, threads, false).expect_err(engine);
                let want = "long.csv: line 4 has 2 fields more than the header";
                assert!(e.to_string().contains(want), "{engine}: {e}");
            }
            let r = run(&b, &long, engine, threads, true).expect(engine);
            assert!(r.identical(), "{engine}: {:?}", r.counts);
            assert_eq!(r.meta.engine_meta.b_uneven, Uneven { short: 0, long: 1 });
        }
    }
}

fn cli(args: &[&str]) -> (Option<i32>, String, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_compara"))
        .args(args)
        .output()
        .expect("run compara");
    let text = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
    (out.status.code(), text(&out.stdout), text(&out.stderr))
}

#[test]
fn the_command_names_the_file_of_a_folder_and_says_what_it_let_through() {
    let dir = Dir::new("cli");
    let (a, b) = (dir.0.join("a"), dir.0.join("b"));
    for side in ["a", "b"] {
        dir.file(&format!("{side}/p1.csv"), "id,name,v\n1,x,5\n2,y,6\n");
        dir.file(
            &format!("{side}/p2.csv"),
            "id,name,v\n3,z,7\n\n4,Smith, Ann,8\n5,w\n",
        );
    }
    let (a, b) = (a.to_str().expect("path"), b.to_str().expect("path"));
    let (code, _, err) = cli(&["compare", a, b, "-k", "id"]);
    assert_eq!(code, Some(2), "{err}");
    let part = format!("line 4 of {}", Path::new(a).join("p2.csv").display());
    assert!(err.contains(&part), "{err}");
    assert!(err.contains("--allow-extra-fields"), "{err}");

    let (code, out, err) = cli(&[
        "compare",
        a,
        b,
        "-k",
        "id",
        "--allow-extra-fields",
        "--json",
        "-",
    ]);
    assert_eq!(code, Some(0), "{err}");
    for side in ["A", "B"] {
        assert!(
            err.contains(&format!(
                "note: 1 row of {side} has fewer fields than its header"
            )),
            "{err}"
        );
        assert!(
            err.contains(&format!(
                "note: 1 row of {side} has more fields than its header"
            )),
            "{err}"
        );
    }
    let json: serde_json::Value = serde_json::from_str(&out).expect("JSON");
    for name in ["a_short_rows", "a_long_rows", "b_short_rows", "b_long_rows"] {
        assert_eq!(json["meta"][name], 1, "{name}");
    }
    assert_eq!(json["meta"]["options"]["allow_extra_fields"], true);
}

/// The values of `day=…/` stand in their column whatever the row, where a
/// short row had them in the one it lacked, and a row with a separator at its
/// end, or any row between two lone quotes, had none.
#[test]
fn a_folder_of_partitions_gives_every_row_its_values() {
    let dir = Dir::new("parts");
    let rows = "id,name,v\n1,x,5\n2,y\n3,z,7,\n4,5\" nail,8\n5,w,9\n6,7\" pipe,1\n";
    let whole: String =
        "id,name,v,day\n1,x,5,D\n2,y,,D\n3,z,7,D\n4,5\" nail,8,D\n5,w,9,D\n6,7\" pipe,1,D\n"
            .replace("D", "2026-10-01");
    dir.file("a/day=2026-10-01/p.csv", rows);
    let (a, b) = (dir.0.join("a"), dir.file("b.csv", &whole));
    for engine in ENGINES {
        let args = [
            "compare",
            a.to_str().expect("path"),
            b.to_str().expect("path"),
            "-k",
            "id,day",
            "--engine",
            engine,
        ];
        let (code, out, err) = cli(&args);
        assert_eq!(code, Some(0), "{engine}: {out}{err}");
        assert!(out.contains("matched 6 (changed 0)"), "{engine}: {out}");
        assert!(
            err.contains("note: 1 row of A has fewer fields than its header"),
            "{engine}: {err}"
        );
    }
}

/// A file of a folder that has the partition's column itself keeps the one: a
/// byte order mark before its name hid it, and it was given twice, with the
/// next file refused for the columns it had.
#[test]
fn a_partition_column_after_a_byte_order_mark_is_found() {
    let dir = Dir::new("mark");
    dir.file("a/day=1/p.csv", "\u{feff}day,id,v\nx,1,5\n");
    dir.file("a/day=2/p.csv", "day,id,v\nx,2,6\n");
    let b = dir.file("b.csv", "day,id,v\n1,1,5\n2,2,6\n");
    let a = dir.0.join("a");
    for engine in ENGINES {
        let args = [
            "compare",
            a.to_str().expect("path"),
            b.to_str().expect("path"),
            "-k",
            "id",
            "--engine",
            engine,
        ];
        let (code, out, err) = cli(&args);
        assert_eq!(code, Some(0), "{engine}: {out}{err}");
        assert!(!err.contains("only in"), "{engine}: {err}");
    }
}

/// The partition's value in place of one of three lines leaves the lines after
/// it where the file has them.
#[test]
fn a_line_is_named_as_the_file_has_it_after_a_value_of_many_lines_is_replaced() {
    let dir = Dir::new("lines");
    for (name, end) in [("lf", "\n"), ("crlf", "\r\n")] {
        let text = ["day,id,v", "\"one", "two", "three\",1,5", "x,2,6,7"].join(end) + end;
        dir.file(&format!("{name}/day=1/p.csv"), &text);
        dir.file(
            &format!("{name}/day=2/p.csv"),
            &format!("day,id,v{end}x,3,6{end}"),
        );
        let a = dir.0.join(name);
        let a = a.to_str().expect("path");
        for engine in ENGINES {
            let (code, _, err) = cli(&["compare", a, a, "-k", "id", "--engine", engine]);
            assert_eq!(code, Some(2), "{name}, {engine}: {err}");
            let part = Path::new(a).join("day=1").join("p.csv");
            let want = format!("line 5 of {} has 1 field more", part.display());
            assert!(err.contains(&want), "{name}, {engine}: {err}");
        }
    }
}

/// A name of two lines is one name to the join as it is to the reader. Its
/// first line was taken for the header, so each row had the partition's value
/// before its own last ones.
#[test]
fn a_partition_beside_a_name_of_two_lines_leaves_every_value_in_its_column() {
    let dir = Dir::new("name-lines");
    for (name, end) in [("lf", "\n"), ("crlf", "\r\n")] {
        let text = |rows: &[&str]| rows.join(end) + end;
        let header = "id,\"unit\nprice\",qty";
        dir.file(
            &format!("{name}/p=1/f.csv"),
            &text(&[header, "1,x,5", "2,z"]),
        );
        dir.file(&format!("{name}/p=2/f.csv"), &text(&[header, "3,y,7"]));
        let whole = text(&[&format!("{header},p"), "1,x,5,1", "2,z,,1", "3,y,8,2"]);
        let b = dir.file(&format!("{name}.csv"), &whole);
        let a = dir.0.join(name);
        for engine in ENGINES {
            let (code, out, err) = cli(&[
                "compare",
                a.to_str().expect("path"),
                b.to_str().expect("path"),
                "-k",
                "id,p",
                "--engine",
                engine,
                "--json",
                "-",
            ]);
            assert_eq!(code, Some(1), "{name}, {engine}: {err}");
            let json: serde_json::Value = serde_json::from_str(&out).expect("json");
            assert_eq!(json["counts"]["matched"], 3, "{name}, {engine}: {out}");
            assert_eq!(json["counts"]["changed"], 1, "{name}, {engine}: {out}");
            assert!(!err.contains("only in"), "{name}, {engine}: {err}");
        }
    }
}

/// The files of a folder are joined by the delimiter `--delimiter` gives. It
/// was detected all the same, so a comma in a name was where the partition's
/// value went into a row.
#[test]
fn a_folder_is_joined_by_the_delimiter_given() {
    let dir = Dir::new("given");
    let flat = "id~last, first~price\n1~Smith, Ann~10\n2~Lee~7\n3~Poe, Edgar, A.\n";
    let part = dir.file("a/day=1/f.csv", flat);
    let mut whole = flat.replace("price\n", "price~day\n");
    for (row, with) in [("10\n", "10~1\n"), ("7\n", "7~1\n"), ("A.\n", "A.~~1\n")] {
        whole = whole.replace(row, with);
    }
    let whole = dir.file("whole.csv", &whole);
    let (a, part) = (dir.0.join("a"), part);
    let path = |p: &Path| p.to_str().expect("path").to_string();
    for engine in ENGINES {
        for (b, key, only) in [(&whole, "id,day", ""), (&part, "id", "only in A")] {
            let (a, b) = (path(&a), path(b));
            let args = ["compare", &a, &b, "-k", key, "--delimiter", "~"];
            let (code, out, err) = cli(&[&args[..], &["--engine", engine]].concat());
            assert_eq!(code, Some(0), "{engine}, {b}: {out}{err}");
            assert!(out.contains("matched 3 (changed 0)"), "{engine}: {out}");
            assert!(
                err.contains("1 row of A has fewer fields than its header"),
                "{engine}: {err}"
            );
            assert_eq!(err.contains("only in"), !only.is_empty(), "{engine}: {err}");
            assert!(err.contains(only), "{engine}: {err}");
        }
    }
    // `head` and `columns` open the folder too.
    let (_, out, err) = cli(&["columns", &path(&a), "--delimiter", "~"]);
    assert_eq!(out, "id\nlast, first\nprice\nday\n", "{err}");
    let (_, out, err) = cli(&["head", &path(&a), "--delimiter", "~", "--csv"]);
    assert!(out.contains("\n3,\"Poe, Edgar, A.\",,1\n"), "{out}{err}");
}

/// Whether two headers name the same columns is told by the delimiter given: by
/// a comma the names here are `a` and `b~c` in both.
#[test]
fn headers_alike_by_another_delimiter_than_the_one_given_are_not_one() {
    let dir = Dir::new("alike");
    dir.file("a/1.csv", "a,\"b~c\"\n1~2\n");
    dir.file("a/2.csv", "a,b~c\n3~4\n");
    let a = dir.0.join("a");
    let a = a.to_str().expect("path");
    let (code, _, err) = cli(&["compare", a, a, "-k", "b", "--delimiter", "~"]);
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("must have the same columns"), "{err}");
}

/// A quote inside a name opens nothing: `5" pipe` had the rows after it for
/// the rest of the header, so two files alike in it were refused, or were read
/// without the rows it took.
#[test]
fn files_with_a_quote_inside_a_name_are_one_table() {
    let dir = Dir::new("inch");
    dir.file("a/1.csv", "id,5\" pipe\n1,a\n2,b\n");
    dir.file("a/2.csv", "id,5\" pipe\n3,c\n4,d\n");
    dir.file("rows/1.csv", "id,5\" pipe\n1,\"a\"\n2,b\n");
    dir.file("rows/2.csv", "id,5\" pipe\n1,\"a\"\n4,d\n");
    for (name, whole) in [
        ("a", "id,5\" pipe\n1,a\n2,b\n3,c\n4,d\n"),
        ("rows", "id,5\" pipe\n1,a\n2,b\n1,a\n4,d\n"),
    ] {
        let a = dir.0.join(name);
        let b = dir.file(&format!("{name}.csv"), whole);
        for engine in ENGINES {
            let (code, out, err) = cli(&[
                "compare",
                a.to_str().expect("path"),
                b.to_str().expect("path"),
                "-k",
                "id",
                "--engine",
                engine,
            ]);
            assert_eq!(code, Some(0), "{name}, {engine}: {out}{err}");
            assert!(out.starts_with("A 4 rows | B 4 rows"), "{name}: {out}");
        }
    }
}

/// A folder is read as its file is alone, whatever the names in the header
/// hold: line feeds, carriage returns, quotes, and delimiters in other numbers
/// than the one that separates them, so that each part of the header tells of
/// another one. The columns of the file alone are the reference, and the rows.
#[test]
fn a_folder_has_the_columns_and_rows_its_file_has_alone() {
    let dir = Dir::new("alone");
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let mut below = |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % n as u64) as usize
    };
    let bits = [
        "a", "b", ",", ";", "|", ",,", ";;", "\r", "\n", "\r\n", "\"\"", " ",
    ];
    let columns = |path: &Path| {
        let mut opt = Options::with_key(["id"]);
        opt.validate().expect("options");
        let shape = compara::engine::shape(path, &opt);
        shape.map(|shape| shape.columns).map_err(|e| e.to_string())
    };
    let (mut read, mut returns, mut all_header) = (0, 0, 0);
    for case in 0..1500 {
        let by = [",", ";", "|", "\t"][below(4)];
        let end = ["\n", "\r\n", "\r"][below(5) % 3];
        let mut names: Vec<String> = (0..1 + below(3))
            .map(|n| {
                let inside: String = (0..below(5)).map(|_| bits[below(bits.len())]).collect();
                match below(4) {
                    0 => format!("n{n}"),
                    1 => format!("{n}\" pipe"),
                    _ => format!("\"{n}{inside}\""),
                }
            })
            .collect();
        names.insert(below(names.len() + 1), "id".to_string());
        let header = names.join(by);
        let mut rows = |from: usize| -> String {
            (from..from + 2)
                .map(|k| {
                    let row: Vec<String> = names
                        .iter()
                        .map(|name| match name.as_str() {
                            "id" => format!("k{k}"),
                            _ => format!("v{}", below(3)),
                        })
                        .collect();
                    row.join(by) + end
                })
                .collect()
        };
        let (one, two) = (rows(1), rows(3));
        let part = dir.file("plain/1.csv", &format!("{header}{end}{one}"));
        dir.file("plain/2.csv", &format!("{header}{end}{two}"));
        dir.file("parts/p=7/1.csv", &format!("{header}{end}{one}"));
        let flat = dir.file("flat.csv", &format!("{header}{end}{one}{two}"));
        let alone = columns(&part);
        let shown = format!("case {case}: {header:?} {end:?}");
        // A header read by another delimiter than it was written with can have
        // a name twice, which no reader takes, or no `id`.
        let Ok(alone) = alone else { continue };
        let want = compara::source::Want::all();
        let open = |name: &str| {
            let path = dir.0.join(name);
            compara::source::Source::open(path.to_str().expect("path"), &want)
        };
        let parts = match open("parts") {
            Ok(parts) => parts,
            // By a delimiter detected that is not the one written, a quote can
            // open a name that no quote closes: alone, the file is a header
            // with the rows in its last name.
            Err(e) => {
                assert!(e.to_string().contains("is never closed"), "{shown}: {e}");
                let last = alone.last().expect("a column");
                assert!(last.contains("k1") || last.contains("v"), "{shown}: {last}");
                assert!(open("plain").is_err(), "{shown}");
                all_header += 1;
                continue;
            }
        };
        let mut with = alone.clone();
        with.push("p".to_string());
        assert_eq!(columns(parts.path()), Ok(with), "{shown}");
        let plain = open("plain").unwrap_or_else(|e| panic!("{shown}: {e}"));
        assert_eq!(columns(plain.path()), Ok(alone.clone()), "{shown}");
        if !alone.iter().any(|name| name == "id") {
            continue;
        }
        let answer = run(plain.path(), &flat, "auto", 1, true);
        // Two names alike are refused as the file's would be.
        let Ok(answer) = answer else {
            run(&flat, &flat, "auto", 1, true).expect_err(&shown);
            continue;
        };
        let counts = &answer.counts;
        assert_eq!(
            (counts.matched, counts.changed, counts.added, counts.removed),
            (4, 0, 0, 0),
            "{shown}"
        );
        read += 1;
        returns += usize::from(end != "\r" && header.replace("\r\n", "").contains('\r'));
    }
    assert!(
        read > 900 && returns > 100 && all_header < 200,
        "{read} read, {returns} with a carriage return in a name, {all_header} all header"
    );
}

/// A header whose quote is never closed takes every row of its file: a folder
/// of such files is refused, and not read as one of no rows.
#[test]
fn a_file_that_is_all_header_is_refused_in_a_folder() {
    let dir = Dir::new("all-header");
    for name in [
        "plain/1.csv",
        "plain/2.csv",
        "parts/p=1/1.csv",
        "parts/p=2/1.csv",
    ] {
        dir.file(name, "id,\"v\n1,2\n");
    }
    for name in ["plain", "parts"] {
        let a = dir.0.join(name);
        let a = a.to_str().expect("path");
        let (code, _, err) = cli(&["compare", a, a, "-k", "id"]);
        assert_eq!(code, Some(2), "{name}: {err}");
        assert!(
            err.contains("a quote in its header is never closed"),
            "{err}"
        );
    }
}

/// What the first 16 MB do not tell of a header is not guessed: they were
/// taken for it, and a second file lost its rows in them.
#[test]
fn a_header_the_window_does_not_tell_takes_no_rows() {
    // Rows of 38 bytes, past the 16 MB of a file.
    const ROWS: usize = (17 << 20) / 38;
    let dir = Dir::new("window");
    let rows = |from: usize, end: &str| -> String {
        let row = |k: usize| format!("{k:08},abcdefghijklmnopqrstuvwxyz;b{end}");
        (from..from + ROWS).map(row).collect()
    };
    // By a semicolon the quote is open to the end; no line feed tells that the
    // delimiter is a comma, and the rows do.
    let header = "id,\"x;\"";
    let (one, two) = (rows(0, "\r"), rows(1_000_000, "\r"));
    let more = "2,b\r3,c\r";
    for (name, second, extra) in [("unlike", &two, ""), ("alike", &one, more)] {
        for part in ["plain", "parts"] {
            let at = |n: usize| match part {
                "plain" => format!("{name}/plain/{n}.csv"),
                _ => format!("{name}/parts/p={n}/f.csv"),
            };
            dir.file(&at(1), &format!("{header}\r{one}"));
            dir.file(&at(2), &format!("{header}\r{second}{extra}"));
            let a = dir.0.join(name).join(part);
            let a = a.to_str().expect("path");
            let (code, out, err) = cli(&["head", a, "-n", "2000000", "--csv"]);
            assert_eq!(code, Some(0), "{a}: {err}");
            let want = 1 + 2 * ROWS + extra.len() / 4;
            assert_eq!(out.lines().count(), want, "{a}");
        }
    }
    // An open quote, and a name longer than the window, in two files.
    let open = format!("id,\"v\n{}", rows(0, "\n"));
    let long = format!("id,{}\n1,2\n", "v".repeat(17 << 20));
    for (name, text) in [("open", open), ("long", long)] {
        dir.file(&format!("{name}/1.csv"), &text);
        dir.file(&format!("{name}/2.csv"), &text);
        let a = dir.0.join(name);
        let a = a.to_str().expect("path");
        let (code, _, err) = cli(&["compare", a, a, "-k", "id"]);
        assert_eq!(code, Some(2), "{name}: {err}");
        assert!(
            err.contains("its header does not end within 16 MB"),
            "{err}"
        );
    }
}

/// The rows of a file whose lines end in a carriage return alone come before
/// its first line feed, up to which the delimiter was looked for: one that they
/// tipped it to opened a quote inside a name, and the file was refused by the
/// default engine and in a folder.
#[test]
fn rows_have_no_say_in_the_delimiter() {
    let dir = Dir::new("rows-tip");
    let one = dir.file("a/1.csv", "id,\"x;\"\r1,a;b;c;d\r");
    let same = dir.file("one.csv", "id,\"x;\"\n1,a;b;c;d\n");
    dir.file("a/2.csv", "id,\"x;\"\r2,e\r");
    let both = dir.file("both.csv", "id,\"x;\"\n1,a;b;c;d\n2,e\n");
    dir.file("p/p=1/1.csv", "id,\"x;\"\r1,a;b;c;d\r");
    let part = dir.file("part.csv", "id,\"x;\",p\n1,a;b;c;d,1\n");
    // Closed in a row, by which the partition's value went into the row's.
    let row = "1,\"a;b;c\nd\"";
    let closed = dir.file("closed.csv", &format!("id,\"x;\"\r{row}\r2,e\r"));
    let as_one = dir.file("as-one.csv", &format!("id,\"x;\"\n{row}\n2,e\n"));
    dir.file("c/p=1/1.csv", &format!("id,\"x;\"\r{row}\r2,e\r"));
    let in_part = dir.file("in-part.csv", &format!("id,\"x;\",p\n{row},1\n2,e,1\n"));
    let folder = |name: &str| dir.0.join(name);
    for (a, b) in [
        (one, same),
        (folder("a"), both),
        (folder("p"), part),
        (closed, as_one),
        (folder("c"), in_part),
    ] {
        let (a, b) = (a.to_str().expect("path"), b.to_str().expect("path"));
        for engine in ENGINES.into_iter().filter(|&e| e != "turbo") {
            let (code, out, err) = cli(&["compare", a, b, "-k", "id", "--engine", engine]);
            assert_eq!(code, Some(0), "{a}, {engine}: {out}{err}");
            assert!(out.contains("(changed 0)"), "{a}, {engine}: {out}");
            assert!(!err.contains("only in"), "{a}, {engine}: {err}");
        }
        let (code, _, err) = cli(&["compare", a, b, "-k", "id", "--engine", "turbo"]);
        assert_eq!(code, Some(2), "{a}: {err}");
        assert!(err.contains("with a carriage return alone"), "{a}: {err}");
        let ((_, shown, _), (_, want, _)) =
            (cli(&["head", a, "--csv"]), cli(&["head", b, "--csv"]));
        assert_eq!(shown, want, "{a}");
    }
}

/// A delimiter inside a quoted name is part of it: counted, it made a comma of
/// the semicolon here. And `native` and `sortmerge` looked for the delimiter to
/// the first carriage return, one inside a name too.
#[test]
fn a_delimiter_inside_a_name_is_not_counted() {
    let dir = Dir::new("in-names");
    for (at, (header, rows, columns)) in [
        (
            "id;\"v, x\";\"y, z\"",
            "1;2,3;4\n4;5;6\n",
            "id\nv, x\ny, z\n",
        ),
        ("id;\"a,b,c\rd\";v", "1;2;3\n4;5;6\n", "id\na,b,c\rd\nv\n"),
        ("id\t\"a;b;c\"", "1\t2\n4\t5\n", "id\na;b;c\n"),
    ]
    .into_iter()
    .enumerate()
    {
        let one = dir.file(&format!("{at}.csv"), &format!("{header}\n{rows}"));
        let (first, second) = rows.split_at(rows.find('\n').expect("a row") + 1);
        dir.file(&format!("plain{at}/1.csv"), &format!("{header}\n{first}"));
        dir.file(&format!("plain{at}/2.csv"), &format!("{header}\n{second}"));
        dir.file(
            &format!("parts{at}/p=1/1.csv"),
            &format!("{header}\n{rows}"),
        );
        for (a, more) in [
            (one, ""),
            (dir.0.join(format!("plain{at}")), ""),
            (dir.0.join(format!("parts{at}")), "p\n"),
        ] {
            let a = a.to_str().expect("path");
            let (_, out, err) = cli(&["columns", a]);
            assert_eq!(out, format!("{columns}{more}"), "{err}");
            for engine in ENGINES {
                let args = ["compare", a, a, "-k", "id", "--engine", engine];
                let (code, out, err) = cli(&args);
                assert_eq!(code, Some(0), "{a}, {engine}: {out}{err}");
                assert!(out.contains("matched 2 (changed 0)"), "{engine}: {out}");
            }
        }
    }
}

/// A header with a quote inside a name does not tell its delimiter, and the text
/// around it does: of a folder the first file's, for every file and for the
/// engine that reads them as one.
#[test]
fn a_folder_is_read_by_the_delimiter_of_its_first_file() {
    let dir = Dir::new("of-the-first");
    let (header, tips) = ("id,5\" pipe,\"x;\"", "2,g,a;b;c;d;e;f;g;h;i;j;k\r");
    dir.file("plain/1.csv", &format!("{header}\r1,e,f\r"));
    // The same names, the first in quotes.
    let other = header.replace("id", "\"id\"");
    dir.file("plain/2.csv", &format!("{other}\r{tips}"));
    dir.file("parts/p=1/1.csv", &format!("{header}\r1,e,f\r"));
    dir.file("parts/p=2/1.csv", &format!("{header}\r{tips}"));
    // By the first carriage return it would be a comma.
    let header = "id;5\" pipe;\"a,b,c\rd\";v";
    dir.file("inside/1.csv", &format!("{header}\n1;2;3;4\n2;2;3;4\n"));
    // The partition's own name has as many as the header.
    dir.file("named/a,b,c=1/1.csv", "id;5\" pipe\n1;2\n2;3\n");
    for (name, columns, turbo) in [
        ("plain", "id\n5\" pipe\nx;\n", false),
        ("parts", "id\n5\" pipe\nx;\np\n", false),
        ("inside", "id\n5\" pipe\na,b,c\rd\nv\n", true),
        ("named", "id\n5\" pipe\na,b,c\n", true),
    ] {
        let a = dir.0.join(name);
        let a = a.to_str().expect("path");
        let (_, out, err) = cli(&["columns", a]);
        assert_eq!(out, columns, "{err}");
        for engine in ENGINES.into_iter().filter(|&e| e != "turbo" || turbo) {
            let (code, out, err) = cli(&["compare", a, a, "-k", "id", "--engine", engine]);
            assert_eq!(code, Some(0), "{name}, {engine}: {out}{err}");
            assert!(out.contains("matched 2 (changed 0)"), "{engine}: {out}");
        }
    }
}

/// Where the delimiter detected leaves the header open, the refusal names the
/// option that reads the folder.
#[test]
fn a_header_open_by_the_delimiter_detected_alone_is_read_by_the_one_given() {
    let dir = Dir::new("tipped");
    dir.file("a/1.csv", "id,x;y;\"z\n1,a\n");
    dir.file("a/2.csv", "id,x;y;\"z\n2,e\n");
    let b = dir.file("b.csv", "id,x;y;\"z\n1,a\n2,e\n");
    let (a, b) = (dir.0.join("a"), b);
    let (a, b) = (a.to_str().expect("path"), b.to_str().expect("path"));
    let args = ["compare", a, b, "-k", "id", "--engine", "native"];
    let (code, _, err) = cli(&args);
    assert_eq!(code, Some(2), "{err}");
    assert!(
        err.contains("is not ';', give it with --delimiter"),
        "{err}"
    );
    let (code, out, err) = cli(&[&args[..], &["--delimiter", ","]].concat());
    assert_eq!(code, Some(0), "{out}{err}");
    assert!(out.contains("matched 2 (changed 0)"), "{out}");
}

/// A part that is its header alone, with no line ending, ends no line another
/// way than the parts before it: it was refused as one of line feeds.
#[test]
fn a_part_that_is_a_header_with_no_line_ending_adds_nothing() {
    let dir = Dir::new("header-alone");
    for (name, end) in [("lf", "\n"), ("crlf", "\r\n"), ("cr", "\r")] {
        for (at, part) in [
            ("plain", ["1", "2", "3"]),
            ("parts", ["p=1/f", "p=2/f", "p=3/f"]),
        ] {
            let name = format!("{name}-{at}");
            for (part, text) in part.iter().zip([
                format!("id,v{end}1,a{end}"),
                "id,v".to_string(),
                format!("id,v{end}2,b{end}"),
            ]) {
                dir.file(&format!("{name}/{part}.csv"), &text);
            }
            let a = dir.0.join(&name);
            let a = a.to_str().expect("path");
            for engine in ENGINES.into_iter().filter(|&e| e != "turbo" || end != "\r") {
                let (code, out, err) = cli(&["compare", a, a, "-k", "id", "--engine", engine]);
                assert_eq!(code, Some(0), "{name}, {engine}: {out}{err}");
                assert!(out.contains("A 2 rows | B 2 rows"), "{name}: {out}");
            }
        }
    }
}

/// The parts of a table whose header is the first one's to the byte are read as
/// it was, whatever their rows hold, beside a partition as in a plain folder:
/// one was refused for a header that its rows, by the delimiter they tipped it
/// to, left open, or for line ends that were a line feed inside a value.
#[test]
fn a_part_with_the_first_ones_header_is_read_as_the_first_one() {
    let dir = Dir::new("met");
    let rows = [
        ("a-tipped", "id,\"x;\"", "2,a;b;c;d", "2,a;b;c;d"),
        (
            "a-line-feed",
            "id,\"x;\"",
            "2,\"a;b;c\nd\"",
            "2,\"a;b;c\nd\"",
        ),
        ("two-lines", "id,\"x;\ny\"", "2,a;b;c;d", "2,a;b;c;d"),
        ("a-return-in-it", "id,\"x;\ry\"", "2,a;b;c;d", "2,a;b;c;d"),
        (
            "the-partitions-own",
            "p,id,\"x;\"",
            "9,2,a;b;c;d",
            "2,2,a;b;c;d",
        ),
    ];
    for ((name, header, row, whole), mark) in rows.iter().flat_map(|r| [(r, ""), (r, "\u{feff}")]) {
        let has = header.starts_with("p,");
        let name = format!("{name}{}", mark.len());
        let first = if has { "8,1,e" } else { "1,e" };
        dir.file(
            &format!("{name}/p=1/f.csv"),
            &format!("{header}\r{first}\r"),
        );
        dir.file(
            &format!("{name}/p=2/f.csv"),
            &format!("{mark}{header}\r{row}\r"),
        );
        // No row, with a line end and without one.
        dir.file(&format!("{name}/p=3/f.csv"), &format!("{header}\r"));
        dir.file(&format!("{name}/p=4/f.csv"), header);
        let b = if has {
            format!("{header}\n1,1,e\n{whole}\n")
        } else {
            format!("{header},p\n1,e,1\n{whole},2\n")
        };
        let b = dir.file(&format!("{name}.csv"), &b);
        let a = dir.0.join(&name);
        for engine in ENGINES.into_iter().filter(|&e| e != "turbo") {
            let (a, b) = (a.to_str().expect("path"), b.to_str().expect("path"));
            let args = ["compare", a, b, "-k", "id", "--engine", engine];
            let (code, out, err) = cli(&args);
            assert_eq!(code, Some(0), "{name}, {engine}: {out}{err}");
            assert!(out.contains("matched 2 (changed 0)"), "{engine}: {out}");
            assert!(!err.contains("only in"), "{name}, {engine}: {err}");
        }
    }
}

/// A header whose quote is never closed is not held whole while its end is
/// looked for, nor walked again for each of its lines.
#[test]
fn a_header_that_does_not_end_is_refused_in_time() {
    let dir = Dir::new("no-end");
    let mut text = String::from("id,\"v\n");
    for (name, line) in [("lf", "1,abcdefghij\n"), ("cr", "1,a\r")] {
        text.truncate(6);
        text += &line.repeat((20 << 20) / line.len());
        dir.file(&format!("{name}/p=1/f.csv"), &text);
        let a = dir.0.join(name);
        let a = a.to_str().expect("path");
        let from = std::time::Instant::now();
        let (code, _, err) = cli(&["compare", a, a, "-k", "id"]);
        assert_eq!(code, Some(2), "{name}: {err}");
        assert!(err.contains("its header"), "{name}: {err}");
        assert!(
            from.elapsed().as_secs() < 30,
            "{name}: {:?}",
            from.elapsed()
        );
    }
}
