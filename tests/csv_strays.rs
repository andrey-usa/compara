//! A quote that is never closed, and a carriage return that ends no line.
//!
//! Both moved rows without a word: `1,"x` made one value of every row after it
//! ("A 1 row" of a file of two, exit 0 against itself), and `1,a\r,c` was the
//! row `1,a,c` to one engine and two rows to the others. Each is refused, by
//! every engine with the same words, with the line and the part it is in.

use std::fs;
use std::path::{Path, PathBuf};

use compara::contract::CompareResult;
use compara::engine::{compare, head};
use compara::options::Options;
use compara::source::{Source, Want};

const ENGINES: [&str; 4] = ["auto", "turbo", "sortmerge", "native"];
const OPEN: &str = "opens a quote that is never closed";
const ALONE: &str = "has a carriage return outside quotes with no line feed after it";

struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Dir {
        let dir =
            std::env::temp_dir().join(format!("compara-strays-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("temp dir");
        Dir(dir)
    }

    fn file(&self, name: &str, text: &str) -> PathBuf {
        // A piece at a time, so that the path is written as the system does.
        let path = name
            .split('/')
            .fold(self.0.clone(), |at, piece| at.join(piece));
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

/// `a` against `b`, each a file or a folder of parts, as the command reads them.
fn run(a: &Path, b: &Path, engine: &str, threads: usize) -> Result<CompareResult, String> {
    let open = |path: &Path| Source::open(path.to_str().expect("a path"), &Want::all());
    let (a, b) = (open(a).map_err(said)?, open(b).map_err(said)?);
    let mut opt = Options::with_key(["id"]);
    opt.engine = engine.to_string();
    opt.threads = Some(threads);
    opt.delimiter = Some(',');
    compare(a.path(), b.path(), &mut opt).map_err(|e| said(b.explain(a.explain(e))))
}

fn said(e: compara::Error) -> String {
    e.to_string()
}

#[test]
fn each_is_refused_with_its_line_by_every_engine() {
    let dir = Dir::new("lines");
    let sound = dir.file("sound.csv", "id,v,w\n1,a,b\n2,c,d\n");
    for (name, text, line, what) in [
        ("a quote", "id,v,w\n1,\"a,b\n2,c,d\n", 2, OPEN),
        ("in the last value", "id,v,w\n1,a,b\n2,c,\"d\n", 3, OPEN),
        ("no line feed after", "id,v,w\n1,a,b\n2,c,\"d", 3, OPEN),
        ("and nothing else", "id,v,w\n1,a,b\n2,c,\"", 3, OPEN),
        (
            "a doubled quote last",
            "id,v,w\n1,a,b\n2,c,\"d\"\"",
            3,
            OPEN,
        ),
        (
            "past a line break",
            "id,v,w\n1,\"a\nb\",\"c\n2,c,d\n",
            3,
            OPEN,
        ),
        ("in the key", "id,v,w\n1,a,b\n\"2,c,d\n", 3, OPEN),
        ("in the header", "id,v,\"w\n1,a,b\n2,c,d\n", 1, OPEN),
        ("before a delimiter", "id,v,w\n1,a\r,b\n2,c,d\n", 2, ALONE),
        ("in a value", "id,v,w\n1,a,b\n2,c\rc,d\n", 3, ALONE),
        ("at a value's start", "id,v,w\n1,\ra,b\n2,c,d\n", 2, ALONE),
        ("at a row's start", "id,v,w\n1,a,b\n\r2,c,d\n", 3, ALONE),
        (
            "on an empty line",
            "id,v,w\n1,a,b\n\n\r\r\n2,c,d\n",
            4,
            ALONE,
        ),
        (
            "two at a row's end",
            "id,v,w\r\n1,a,b\r\r\n2,c,d\r\n",
            2,
            ALONE,
        ),
        ("two at the end", "id,v,w\n1,a,b\n2,c,d\r\r", 3, ALONE),
        ("after a quote", "id,v,w\n1,\"a\"\r,b\n2,c,d\n", 2, ALONE),
        ("the first of both", "id,v,w\n1,a\r,\"b\n2,c,d\n", 2, ALONE),
        (
            "the first of two",
            "id,v,w\n1,\"a\"\r,\"\n\"\rb\n2,c,d\n",
            2,
            ALONE,
        ),
        (
            "before a last return",
            "id,v,w\n1,a,b\n2,c,\"d\n\r",
            3,
            OPEN,
        ),
    ] {
        let bad = dir.file("bad.csv", text);
        for (engine, threads) in ENGINES.iter().flat_map(|e| [(*e, 1), (*e, 3)]) {
            for (a, b) in [(&bad, &sound), (&sound, &bad), (&bad, &bad)] {
                let e = run(a, b, engine, threads).expect_err(name);
                let want = format!("{}: line {line} {what}", bad.display());
                assert!(e.starts_with(&want), "{name}, {engine}: {e}");
            }
        }
    }
}

/// A preview shows no row that a comparison would refuse, and says why in the
/// same words; one that stops before the fault shows its rows.
#[test]
fn a_preview_refuses_what_a_comparison_does() {
    let dir = Dir::new("preview");
    let rows = |path: &Path, want: usize| -> Result<Vec<Vec<String>>, String> {
        let source = Source::open(path.to_str().expect("a path"), &Want::all()).map_err(said)?;
        head(source.path(), want, &Options::with_key(["id"]))
            .map(|(_, rows)| rows)
            .map_err(|e| said(source.explain(e)))
    };
    for (text, line, what) in [
        ("id,v\n1,a\n2,\"b\n3,c\n", 3, OPEN),
        ("id,v\n1,a\n2,b\rb\n3,c\n", 3, ALONE),
        ("id,v\n1,a\n2,\"b\n\r", 3, OPEN),
    ] {
        let bad = dir.file("bad.csv", text);
        assert_eq!(rows(&bad, 1), Ok(vec![vec!["1".into(), "a".into()]]));
        for want in [2, 10] {
            let e = rows(&bad, want).expect_err(text);
            let want = format!("{}: line {line} {what}", bad.display());
            assert!(e.starts_with(&want), "{text}: {e}");
        }
    }
    dir.file("parts/1.csv", "id,v\n1,a\n2,\"b\n");
    dir.file("parts/2.csv", "id,v\n3,\"c\"\n");
    let e = rows(&dir.0.join("parts"), 10).expect_err("a part left open");
    assert!(
        e.contains("line 3 of ") && e.contains(&format!("1.csv {OPEN}")),
        "{e}"
    );
    let sound = dir.file("sound.csv", "id,v\r\n1,\"a\rb\"\r\n2,c\r");
    let shown = rows(&sound, 10).expect("sound");
    assert_eq!(shown, [["1", "a\rb"], ["2", "c"]]);
    let sound = dir.file("sound.csv", "id,v\n1,a\n\r");
    assert_eq!(rows(&sound, 10).expect("sound"), [["1", "a"]]);
}

/// What is no fault, though it looks like one, reads as it did.
#[test]
fn what_is_closed_or_ends_a_line_is_read() {
    let dir = Dir::new("sound");
    let plain = dir.file("plain.csv", "id,v\n1,a\n2,b\n");
    for (name, text, changed) in [
        ("line feeds after returns", "id,v\r\n1,a\r\n2,b\r\n", 0),
        ("a return last", "id,v\r\n1,a\r\n2,b\r", 0),
        ("a last line that is a return", "id,v\n1,a\n2,b\n\r", 0),
        (
            "and one after such lines",
            "id,v\r\n1,a\r\n2,b\r\n\r\n\r",
            0,
        ),
        ("returns alone, all of them", "id,v\r1,a\r2,b\r", 0),
        ("a header of two returns", "id,v\r\r\n1,a\r\r\n2,b\r\r\n", 0),
        ("quoted, closed last", "id,v\n1,a\n2,\"b\"", 0),
        ("a return in quotes", "id,v\n1,\"a\r\"\n2,b\n", 1),
        ("returns and a line feed", "id,v\n1,\"\r\ra\r\n\"\n2,b\n", 1),
        ("a quote within a value", "id,v\n1,a\"\n2,b\n", 1),
        ("a doubled quote last", "id,v\n1,a\n2,\"b\"\"\"", 1),
    ] {
        let file = dir.file("file.csv", text);
        for engine in ENGINES {
            // Lines that end in a carriage return alone are not turbo's.
            let alone = text.starts_with("id,v\r") && !text.starts_with("id,v\r\n");
            if alone && engine == "turbo" {
                continue;
            }
            let answer = run(&file, &plain, engine, 1).unwrap_or_else(|e| panic!("{name}: {e}"));
            let c = &answer.counts;
            let got = (c.matched, c.changed, c.added, c.removed);
            assert_eq!(got, (2, changed, 0, 0), "{name}, {engine}");
        }
    }
}

/// The next part's first quote would close one left open, and the rows between
/// would be a value: so the part it is in is named, whatever comes after.
#[test]
fn a_part_ends_what_is_opened_in_it() {
    let dir = Dir::new("parts");
    let sound = dir.file("sound/1.csv", "id,v\n1,a\n");
    let sound = sound.parent().expect("a folder").to_path_buf();
    let after = [
        "id,v\n4,d\n",
        "id,v\n4,\"d\"\n",
        "id,v\n\"4\",d\n",
        "\"id\",v\n4,d",
        "id,v\n4,\"d\"\n5,e\n6,f\n",
    ];
    for (n, (text, line, what)) in [
        ("id,v\n2,b\n3,\"c\n", 3, OPEN),
        ("id,v\n2,b\n3,\"c", 3, OPEN),
        ("id,v\n2,b\n\n3,\"c\n\n\n", 4, OPEN),
        ("id,v\n2,b\r,\n3,c", 2, ALONE),
        ("id,v\n2,b\n3,c\r\r", 3, ALONE),
    ]
    .iter()
    .enumerate()
    {
        for (m, after) in after.iter().enumerate() {
            for values in ["", "p=1/"] {
                let name = format!("{n}-{m}-{}", values.len());
                dir.file(&format!("{name}/{values}1.csv"), "id,v\n1,\"a\"\n");
                let bad = dir.file(&format!("{name}/{values}2.csv"), text);
                dir.file(&format!("{name}/{values}3.csv"), after);
                for engine in ENGINES {
                    let e = run(&dir.0.join(&name), &sound, engine, 2).expect_err(&name);
                    let want = format!("line {line} of {} {what}", bad.display());
                    assert!(e.contains(&want), "{text:?}, {after:?}, {engine}: {e}");
                }
            }
        }
    }
    // The last part ends where the file does.
    dir.file("last/1.csv", "id,v\n1,a\n");
    let bad = dir.file("last/2.csv", "id,v\n2,b\n3,\"c\n4,d\n");
    for engine in ENGINES {
        let e = run(&dir.0.join("last"), &sound, engine, 2).expect_err("the last part");
        let want = format!("line 3 of {} {OPEN}", bad.display());
        assert!(e.contains(&want), "{engine}: {e}");
    }
    // Parts that are sound are read as they were, with blank lines and
    // returns where they end, and headers blanked to line feeds between them.
    dir.file("read/1.csv", "\"id\",v\r\n1,\"a\"\r\n\r\n\r");
    dir.file("read/2.csv", "id,v\r\n");
    dir.file("read/3.csv", "id,v\r\n\r\n2,b\r");
    dir.file("read/4.csv", "id,\"v\"\r\n3,\"c\"\"\"");
    let one = dir.file("one.csv", "id,v\n1,a\n2,b\n3,\"c\"\"\"\n");
    for engine in ENGINES {
        let counts = run(&dir.0.join("read"), &one, engine, 2)
            .expect("sound")
            .counts;
        assert_eq!((counts.matched, counts.changed), (3, 0), "{engine}");
        assert_eq!((counts.added, counts.removed), (0, 0), "{engine}");
    }
}

/// The first fault of `text`, whose header ends in a line feed and which is
/// walked here a character at a time: its line, and what is said of it.
fn fault(text: &str) -> Option<(usize, &'static str)> {
    let (mut line, mut opened) = (1, 0);
    // At a value's start, in one without quotes, in quotes, after them.
    let mut place = 's';
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        let after = chars.peek();
        if place != 'q' && c == '\r' && after.is_some_and(|&c| c != '\n') {
            return Some((line, ALONE));
        }
        place = match (place, c) {
            ('q', '"') => 'e',
            ('q', _) | ('e', '"') => 'q',
            ('s', '"') => {
                opened = line;
                'q'
            }
            (_, ',' | '\n' | '\r') => 's',
            _ => 'p',
        };
        line += usize::from(c == '\n');
    }
    (place == 'q').then_some((opened, OPEN))
}

/// Faults at and beside the edges of the blocks the engines read by, and of
/// the ranges turbo's threads take, in files of a few hundred kilobytes.
#[test]
fn a_fault_is_found_wherever_a_block_ends() {
    let dir = Dir::new("edges");
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut below = |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % n as u64) as usize
    };
    let (mut faults, mut sound) = (0, 0);
    for case in 0..160 {
        let end = ["\n", "\r\n"][below(2)];
        let mut text = format!("id,v,w{end}");
        let rows = [40, 900, 9000][below(9) / 4];
        for i in 0..rows {
            let v = match below(12) {
                0 => "\"a\r\"".to_string(),
                1 => format!("\"{}\n,\"\"\"", "b\r".repeat(below(40))),
                2 => "c\"c".to_string(),
                3 if below(20) == 0 => format!("\"{}\"", "\r".repeat(below(9000))),
                n => "d".repeat(n * n / 3),
            };
            text += &format!("{i},{v},{}{end}", i * 7);
        }
        if case % 4 != 0 {
            let step = [8192, 8192, 65536, 65536, 1 << 20][below(5)];
            let edges = (text.len() / step).max(1);
            let at = (step * (1 + below(edges)) + below(5)).saturating_sub(2);
            let at = at.clamp(7 + end.len(), text.len());
            text.insert_str(at, ["\r", "\r", "\"", ",\"", "\r\n\r"][below(5)]);
        }
        let file = dir.file("file.csv", &text);
        let want = fault(&text);
        for engine in ["turbo", "sortmerge", "native"] {
            let got = run(&file, &file, engine, 1 + below(4));
            match (&got, want) {
                (Err(e), Some((line, what))) => {
                    let want = format!("{}: line {line} {what}", file.display());
                    // Text after the quote that is one too many can be fields
                    // too many, in a row before the one the walk ends in.
                    let fields = e.contains("than the header");
                    assert!(e.starts_with(&want) || fields, "case {case}, {engine}: {e}");
                }
                (Err(e), None) => {
                    assert!(e.contains("than the header"), "case {case}, {engine}: {e}");
                }
                (Ok(answer), None) => {
                    assert_eq!(answer.counts.changed, 0, "case {case}, {engine}");
                }
                (Ok(_), Some(want)) => panic!("case {case}, {engine}: read, with {want:?}"),
            }
        }
        *if want.is_some() {
            &mut faults
        } else {
            &mut sound
        } += 1;
    }
    assert!(faults > 45 && sound > 40, "{faults} faults, {sound} sound");
}

/// What the reader of `sortmerge` and `native` keeps from one block to the
/// next: that the header may be over with the block's last byte, a carriage
/// return, and that a record has only had empty lines so far.
#[test]
fn what_a_block_leaves_open_is_told_by_the_next() {
    let dir = Dir::new("blocks");
    for block in [8192, 65536] {
        for len in block - 2..=block + 2 {
            let name = "v".repeat(len - "id,\r".len());
            for (end, engines) in [("\r", &ENGINES[2..]), ("\r\n", &ENGINES[..])] {
                let file = dir.file("file.csv", &format!("id,{name}{end}1,a{end}2,b{end}"));
                for engine in engines {
                    let answer = run(&file, &file, engine, 1).expect("sound");
                    assert_eq!(answer.counts.matched, 2, "{len}, {end:?}, {engine}");
                }
            }
        }
    }
    for blank in [100, 8190, 20_000, 200_000] {
        let text = format!("id,v\n1,a\n{}\r2,b\n3,c\n", "\n".repeat(blank));
        let file = dir.file("file.csv", &text);
        for engine in ENGINES {
            let e = run(&file, &file, engine, 1).expect_err("a return before a row");
            let want = format!("{}: line {} {ALONE}", file.display(), blank + 3);
            assert!(e.starts_with(&want), "{engine}: {e}");
        }
    }
}
