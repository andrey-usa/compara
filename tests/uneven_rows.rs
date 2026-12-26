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
