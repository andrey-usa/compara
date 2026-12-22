//! Writing a report (`-o`) holds what a stated budget (`--memory`) counts for
//! it, whatever the length of the rows.
//!
//! A row was written with room for the most its JSON can be asked for at
//! once, six times its text: a changed row with one cell of 4 MB took 48 MB
//! beside the 8 MB its list holds, and was answered at 64 MB under a budget
//! of 44.
#![cfg(target_os = "linux")]

use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::{Value, json};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "compara-report-writer-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a temp directory");
        Scratch(dir)
    }

    fn path(&self, name: &str) -> String {
        self.0.join(name).to_string_lossy().into_owned()
    }

    /// The pair `name`, its sides' text given by `side`.
    fn pair(&self, name: &str, side: impl Fn(char) -> String) -> [String; 2] {
        ['a', 'b'].map(|last| {
            let path = self.path(&format!("{name}-{last}.csv"));
            std::fs::write(&path, side(last)).expect("a fixture");
            path
        })
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `compara compare` of a pair on `id`, under no limit but what `args` state.
fn compare([a, b]: [&String; 2], args: &[&str]) -> Command {
    let mut compara = Command::new(env!("CARGO_BIN_EXE_compara"));
    compara
        .args(["compare", a, b, "-k", "id"])
        .args(args)
        .env("COMPARA_CONTAIN", "0")
        .env_remove("COMPARA_MEMORY");
    compara
}

/// The exit code, what was said, and the most kilobytes of data mappings
/// (`VmData`) seen while it ran.
///
/// While the kernel moves a block that grows, it counts the block at its old
/// place and at its new one, which no limit counts and `VmPeak` does not keep
/// (`move_vma`): a size over the last `VmPeak` read was such a moment, and is
/// left out.
fn watched([a, b]: &[String; 2], args: &[&str]) -> (i32, String, u64) {
    let mut child = compare([a, b], args)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("compara runs");
    let status = format!("/proc/{}/status", child.id());
    let (mut seen, mut peak) = (Vec::new(), 0);
    while child.try_wait().expect("a child").is_none() {
        let text = std::fs::read_to_string(&status).unwrap_or_default();
        let kilobytes = |name: &str| -> Option<u64> {
            let line = text.lines().find(|l| l.starts_with(name))?;
            line.split_whitespace().nth(1)?.parse().ok()
        };
        if let (Some(size), Some(data), Some(most)) = (
            kilobytes("VmSize:"),
            kilobytes("VmData:"),
            kilobytes("VmPeak:"),
        ) {
            seen.push((size, data));
            peak = most;
        }
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
    let held = seen.iter().filter(|(size, _)| *size <= peak);
    let out = child.wait_with_output().expect("its output");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        held.map(|(_, data)| *data).max().unwrap_or(0),
    )
}

/// `held`, or while that is over `most`, the least of up to four runs more:
/// a block may also be moved where `VmPeak` has seen as much mapped before,
/// a moment one run in 25 or so shows, and what a run holds is in each.
fn least_held(held: u64, most: u64, again: impl Fn() -> (i32, String, u64)) -> u64 {
    (0..4).fold(held, |held, _| {
        if held <= most {
            return held;
        }
        let (code, said, more) = again();
        assert_eq!(code, 1, "{said}");
        held.min(more)
    })
}

/// The first budget a refusal names, in megabytes.
fn named(said: &str) -> Option<u64> {
    let at = said.find("`--memory ")? + "`--memory ".len();
    said[at..].split('M').next()?.parse().ok()
}

/// The payload of the report at `path`, as a browser reads it.
fn payload(path: &str, compressed: bool) -> Value {
    shown_in(
        &std::fs::read_to_string(path).expect("the report"),
        compressed,
    )
}

/// The payload of the report `page`.
fn shown_in(page: &str, compressed: bool) -> Value {
    let open = page.find("id=\"payload\"").expect("the payload");
    let from = open + page[open..].find('>').expect("its element") + 1;
    let to = from + page[from..].find("</script>").expect("its end");
    let text = page[from..to].trim();
    if !compressed {
        return serde_json::from_str(text).expect("JSON");
    }
    let gzip = BASE64.decode(text).expect("base64");
    let mut json = String::new();
    flate2::read::GzDecoder::new(&gzip[..])
        .read_to_string(&mut json)
        .expect("gzip");
    serde_json::from_str(&json).expect("JSON")
}

/// From a budget too small, the budget each refusal names, until one answers:
/// what the run then holds is within it, and within each a little under it
/// that answers too, and the report shows every cell.
#[test]
fn a_report_of_long_rows_holds_the_budget_it_answers_under() {
    let scratch = Scratch::new("long");
    let report = scratch.path("r.html");
    let mut over = Vec::new();
    for (rows, cells, length) in [
        (1, 1, 4_000_000),
        (1, 1, 8_000_000),
        (3, 1, 8_000_000),
        (1, 40, 100_000),
    ] {
        let cell = |last: char| format!("{last}{}", "x".repeat(length));
        let pair = scratch.pair("long", |last| {
            let mut text = String::from("id");
            (0..cells).for_each(|c| text.push_str(&format!(",c{c}")));
            for r in 0..100 {
                let cell = if r < rows { cell(last) } else { last.into() };
                text.push_str(&format!("\n{r:03}{}", format!(",{cell}").repeat(cells)));
            }
            text + "\n"
        });
        for (engine, threads) in [
            ("turbo", "1"),
            ("turbo", "4"),
            ("sortmerge", "1"),
            ("sortmerge", "4"),
        ] {
            let case = format!("{rows} rows of {cells} x {length} bytes, {engine} t{threads}");
            // What a run under `memory` megabytes said, if it was refused.
            let mut refused = |memory: u64| {
                let given = format!("{memory}M");
                let args = ["--engine", engine, "--threads", threads, "-o", &report];
                let args = [&args[..], &["--memory", &given]].concat();
                let (code, said, held) = watched(&pair, &args);
                if code == 2 {
                    return Some(said);
                }
                assert_eq!(code, 1, "{case}: {said}");
                let held = least_held(held, memory * 1024, || watched(&pair, &args));
                if held > memory * 1024 {
                    over.push(format!("{case}: --memory {memory}M, held {held} KB"));
                }
                None
            };
            let mut memory = 2;
            for tries in 0.. {
                let Some(said) = refused(memory) else { break };
                assert!(tries < 5, "{case}: {said}");
                let next = named(&said).unwrap_or_else(|| panic!("{case}: {said}"));
                assert!(next > memory, "{case}: refused at {memory}M: {said}");
                memory = next;
            }
            let shown = payload(&report, true);
            let changed = shown["changed"]["rows"].as_array().expect("rows");
            assert_eq!(changed.len(), 100, "{case}");
            for (r, row) in changed.iter().enumerate() {
                let [a, b] = ['a', 'b'].map(|s| if r < rows { cell(s) } else { s.into() });
                let diffs: Vec<Value> = (0..cells).map(|c| json!([c, a, b])).collect();
                assert!(*row == json!([format!("{r:03}"), diffs]), "{case}: row {r}");
            }
            for less in 1..=5 {
                refused(memory - less);
            }
        }
    }
    assert!(
        over.is_empty(),
        "answered over budget:\n{}",
        over.join("\n")
    );
}

/// A long cell is written in pieces: the text is the same whatever stands
/// where one ends, in a changed, an added and a removed row, compressed or
/// not, from packed rows and, with an export beside it, from cells.
#[test]
fn a_long_cell_of_any_text_reaches_the_report_whole() {
    let scratch = Scratch::new("text");
    let report = scratch.path("r.html");
    // Characters of one to four bytes, escaped and not, each text a byte
    // longer than the last before them, so the pieces end anywhere in it.
    let odd = "\"\\\n\u{1}é漢🦀<!--</script>' ";
    let texts: Vec<String> = (0..12)
        .map(|n| "x".repeat(n) + &odd.repeat(4_000 + n))
        .chain([
            "\u{1}".repeat(300_000),
            "\"".repeat(8_192),
            "🦀".repeat(70_000),
        ])
        .collect();
    let quoted = |text: &str| format!("\"{}\"", text.replace('"', "\"\""));
    let pair = scratch.pair("text", |last| {
        let mut out = String::from("id,v,w\n");
        for (r, text) in texts.iter().enumerate() {
            let changed = quoted(&format!("{text}{last}"));
            out.push_str(&format!("K{r:02},{changed},same\n"));
            out.push_str(&format!("{last}{r:02},{},\n", quoted(text)));
        }
        out
    });
    let export = scratch.path("x");
    for engine in ["turbo", "sortmerge"] {
        for more in [
            &[][..],
            &["--no-compress"],
            &["--threads", "1"],
            &["--export-dir", &export],
        ] {
            let case = format!("{engine} {more:?}");
            let args = [&["--engine", engine, "-o", &report], more].concat();
            let (code, said, _) = watched(&pair, &args);
            assert_eq!(code, 1, "{case}: {said}");
            let shown = payload(&report, !more.contains(&"--no-compress"));
            for (r, text) in texts.iter().enumerate() {
                let sides = ['a', 'b'].map(|s| format!("{text}{s}"));
                let want = json!([format!("K{r:02}"), [[0, sides[0], sides[1]]]]);
                assert!(shown["changed"]["rows"][r] == want, "{case}: changed {r}");
                for (list, side) in [("removed", 'a'), ("added", 'b')] {
                    let want = json!([format!("{side}{r:02}"), text, null]);
                    assert!(shown[list]["rows"][r] == want, "{case}: {list} {r}");
                }
            }
        }
    }
    assert!(Path::new(&export).join("changed.csv").exists());
}

/// A refusal names a budget over the one it refuses: one that gives each
/// thread an arena of its own could be refused where a smaller one, with an
/// arena they share, answers, and was told to give that one "or more".
#[test]
fn a_refused_report_names_a_larger_budget() {
    let scratch = Scratch::new("named");
    let report = scratch.path("r.html");
    let columns = 20_000;
    // Where the budgets refused so stand, over the first that answers.
    for (engine, rows, past) in [("turbo", 60, 8..=13), ("sortmerge", 300, 2..=4)] {
        let pair = scratch.pair("named", |last| {
            let mut text = String::from("id");
            (0..columns).for_each(|c| text.push_str(&format!(",column_{c}")));
            for r in 0..rows {
                text.push_str(&format!("\n{r}{}", format!(",{last}").repeat(columns)));
            }
            text + "\n"
        });
        let run = |memory: u64| {
            let given = format!("{memory}M");
            let args = ["--engine", engine, "--threads", "4", "-o", &report];
            watched(&pair, &[&args[..], &["--memory", &given]].concat())
        };
        // The budget a refusal of `memory` names, over it, or 0 for an answer.
        let named = |memory: u64| {
            let (code, said, _) = run(memory);
            if code != 2 {
                assert_eq!(code, 1, "{engine} at {memory}M: {said}");
                return 0;
            }
            let next = named(&said).unwrap_or_else(|| panic!("{engine}: {said}"));
            assert!(next > memory, "{engine}: refused at {memory}M: {said}");
            next
        };
        let mut first = 2;
        for tries in 0.. {
            let next = named(first);
            if next == 0 {
                break;
            }
            assert!(tries < 6, "{engine}: refused at {first}M");
            first = next;
        }
        let mut answers = Vec::new();
        for memory in past.map(|past| first + past) {
            let next = named(memory);
            if next > 0 && !answers.contains(&next) {
                assert_eq!(named(next), 0, "{engine}: {next}M, named at {memory}M");
                answers.push(next);
            }
        }
    }
}

/// 2,200 changed rows of 4 KB of text gzip takes little off: a page of 18 MB,
/// a little over a size a buffer that doubles as it fills stops at, so a run
/// that keeps the page in memory holds 32 MB for it.
fn random_text(scratch: &Scratch) -> [String; 2] {
    scratch.pair("random", |last| {
        let mut at = 0x9e37_79b9_7f4a_7c15_u64 ^ u64::from(u32::from(last));
        let mut out = String::from("id,v\n");
        for r in 0..2_200 {
            out.push_str(&format!("{r:05},"));
            for _ in 0..4_096 {
                at ^= at << 13;
                at ^= at >> 7;
                at ^= at << 17;
                out.push(char::from(b'0' + (at >> 32) as u8 % 64));
            }
            out.push('\n');
        }
        out.replace([';', '<'], "z")
    })
}

/// A report that cannot be taken back once some of it is out -- on standard
/// output, or at a name written in place -- is made whole first, and what
/// holds it is not the memory a budget was stated for: such a run answers
/// under the budget a report in a file does, and holds it.
#[test]
fn a_report_made_whole_first_holds_the_budget() {
    let scratch = Scratch::new("whole");
    let file = scratch.path("r.html");
    let pair = random_text(&scratch);
    let mut over = Vec::new();
    for (engine, threads) in [
        ("turbo", "1"),
        ("turbo", "4"),
        ("sortmerge", "1"),
        ("sortmerge", "4"),
    ] {
        let to = |dest: &str, memory: u64| {
            let given = format!("{memory}M");
            let args = ["--engine", engine, "--threads", threads, "-o", dest];
            watched(&pair, &[&args[..], &["--memory", &given]].concat())
        };
        let mut memory = 8;
        for tries in 0.. {
            let (code, said, _) = to(&file, memory);
            if code == 1 {
                break;
            }
            assert!(tries < 6, "{engine} t{threads} at {memory}M: {said}");
            memory = named(&said).unwrap_or_else(|| panic!("{engine} t{threads}: {said}"));
        }
        for dest in [&file, "-", "/dev/null"] {
            let case = format!("-o {dest}, {engine} t{threads}, --memory {memory}M");
            let (code, said, held) = to(dest, memory);
            assert_eq!(code, 1, "{case}: {said}");
            let held = least_held(held, memory * 1024, || to(dest, memory));
            if held > memory * 1024 {
                over.push(format!("{case}: held {held} KB"));
            }
        }
    }
    assert!(
        over.is_empty(),
        "answered over budget:\n{}",
        over.join("\n")
    );
}

/// The report on standard output under a budget is the one a file gets; its
/// temporary file goes with the run. Where there can be none, the run is
/// refused before the files are compared, and one without a budget needs none.
#[test]
fn a_budgeted_report_on_standard_output_goes_through_a_temporary_file() {
    let scratch = Scratch::new("stdout");
    let file = scratch.path("r.html");
    let [a, b] = &random_text(&scratch);
    let temp = scratch.path("tmp");
    std::fs::create_dir(&temp).expect("a temporary directory");
    let run = |dest: &str, tmpdir: &str, more: &[&str]| {
        let out = compare([a, b], &[&["-o", dest], more].concat())
            .env("TMPDIR", tmpdir)
            .output()
            .expect("compara runs");
        let said = String::from_utf8_lossy(&out.stderr).into_owned();
        (out.status.code(), out.stdout, said)
    };
    let budget = ["--memory", "400M"];
    let (code, _, said) = run(&file, &temp, &budget);
    assert_eq!(code, Some(1), "{said}");
    let want = payload(&file, true);
    let gone = scratch.path("gone");
    for (tmpdir, more) in [(&temp, &budget[..]), (&temp, &[]), (&gone, &[])] {
        let (code, page, said) = run("-", tmpdir, more);
        assert_eq!(code, Some(1), "{more:?}: {said}");
        let page = String::from_utf8(page).expect("UTF-8");
        assert!(page.starts_with("<!doctype html>") && page.trim_end().ends_with("</html>"));
        let shown = shown_in(&page, true);
        for part in ["counts", "columns", "changed", "added", "removed"] {
            assert!(shown[part] == want[part], "{more:?}: {part}");
        }
        let kilobytes = format!(
            "Report: standard output ({:.0} KB)",
            page.len() as f64 / 1024.0
        );
        assert!(said.contains(&kilobytes), "{more:?}: {said}");
    }
    let left = std::fs::read_dir(&temp).expect("the directory").count();
    assert_eq!(left, 0, "files left in TMPDIR");

    let (code, page, said) = run("-", &gone, &budget);
    assert_eq!(code, Some(2), "{said}");
    assert!(page.is_empty());
    assert!(said.contains("TMPDIR") && said.contains("-o -"), "{said}");
}
