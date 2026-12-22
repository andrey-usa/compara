//! Under a stated budget (`--memory`) `turbo` holds the budget it answers
//! under with keys that repeat and with wide tables, and refuses the budget it
//! cannot hold with one it can.
//!
//! The values of the keys a report lists as repeated, and the names of the
//! files' columns, were in no count: 200,000 repeated keys a side were
//! answered at 73 MB under a budget of 33, and 20,000 columns at 14 MB under
//! one of 5.
#![cfg(target_os = "linux")]

use std::path::PathBuf;
use std::process::{Command, Stdio};

use serde_json::Value;

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "compara-turbo-budget-{name}-{}",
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
            let path = self.path(&format!("{name}-{last}"));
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
fn compare([a, b]: &[String; 2], args: &[String], env: Option<&str>) -> Command {
    let mut compara = Command::new(env!("CARGO_BIN_EXE_compara"));
    compara
        .args(["compare", a, b, "-k", "id"])
        .args(args)
        .env("COMPARA_CONTAIN", "0")
        .env_remove("COMPARA_MEMORY")
        .env_remove("COMPARA_FUSED_JOIN")
        .env_remove("COMPARA_PARALLEL_INSERT");
    if let Some(set) = env {
        compara.env(set, "1");
    }
    compara
}

/// The exit code, what was said, and the most kilobytes of data mappings
/// (`VmData`) seen while it ran.
///
/// While the kernel moves a block that grows, it counts the block at its old
/// place and at its new one, which no limit counts and `VmPeak` does not keep
/// (`move_vma`): a size over the last `VmPeak` read was such a moment, and is
/// left out.
fn watched(mut command: Command) -> (i32, String, u64) {
    let mut child = command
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
    let most = held.map(|(_, data)| *data).max().unwrap_or(0);
    let out = child.wait_with_output().expect("its output");
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    (out.status.code().unwrap_or(-1), said, most)
}

/// The first budget a refusal names, in megabytes.
fn named(said: &str) -> Option<u64> {
    let at = said.find("`--memory ")? + "`--memory ".len();
    said[at..].split('M').next()?.parse().ok()
}

/// From a budget too small, the budget each refusal names, until one answers,
/// and then each a little under it: every budget that is answered under is
/// held. Answers a line for each that was not.
///
/// `VmPeak` may have seen as much mapped before a block is moved, a moment one
/// run in 25 or so shows, so what a run holds is the least of a few.
fn climbed(case: &str, pair: &[String; 2], args: &[String], env: Option<&str>) -> Vec<String> {
    let mut over = Vec::new();
    // Whether `memory` megabytes answer; if not, what was said.
    let mut refused = |memory: u64| {
        let args = [args, &["--memory".into(), format!("{memory}M")]].concat();
        let (code, said, mut held) = watched(compare(pair, &args, env));
        if code == 2 {
            return Some(said);
        }
        assert!(code == 0 || code == 1, "{case} at {memory}M: {said}");
        for _ in 0..4 {
            if held > memory * 1024 {
                held = held.min(watched(compare(pair, &args, env)).2);
            }
        }
        if held > memory * 1024 {
            over.push(format!("{case}: --memory {memory}M, held {held} KB"));
        }
        None
    };
    let mut memory = 2;
    for tries in 0.. {
        let Some(said) = refused(memory) else { break };
        assert!(tries < 4, "{case}: {said}");
        let next = named(&said).unwrap_or_else(|| panic!("{case}: {said}"));
        assert!(next > memory, "{case}: refused at {memory}M: {said}");
        memory = next;
    }
    (1..=3).for_each(|less| drop(refused(memory - less)));
    over
}

/// What the report at `path` shows, but for how it was made.
fn shown(path: &str) -> [Value; 6] {
    let page = std::fs::read_to_string(path).expect("the report");
    let open = page.find("id=\"payload\"").expect("the payload");
    let from = open + page[open..].find('>').expect("its element") + 1;
    let to = from + page[from..].find("</script>").expect("its end");
    let payload: Value = serde_json::from_str(page[from..to].trim()).expect("JSON");
    ["counts", "changed", "added", "removed", "dup_a", "dup_b"].map(|part| payload[part].clone())
}

/// Every key repeats, long keys, short ones and keys of an absent cell, more
/// of them than the report lists: on the ordinary join, on the one inside the
/// sweep and with the parallel insertion.
#[test]
fn a_report_of_repeated_keys_holds_the_budget_it_answers_under() {
    let scratch = Scratch::new("dups");
    let (report, free) = (scratch.path("r.html"), scratch.path("free.html"));
    let mut over = Vec::new();
    for (keys, length) in [(60_000, 8), (20_000, 200)] {
        let pair = scratch.pair("dups", |last| {
            let mut text = String::from("id,v\n");
            for row in 0..2 * keys {
                // Out of order, and one key in three rows more than the rest.
                let key = row * 7_919 % keys;
                text.push_str(&format!("{key:0length$},{row}{last}\n"));
                if row < keys && key % 1_000 == 3 {
                    text.push_str(&format!("{key:0length$},{row}\n"));
                }
            }
            text + ",none\n,none\n"
        });
        let args = |threads: &str, dest: &str| {
            ["--threads", threads, "--no-compress", "-o", dest].map(String::from)
        };
        let (code, said, _) = watched(compare(&pair, &args("4", &free), None));
        assert_eq!(code, 1, "{said}");
        let want = shown(&free);
        let listed = want[4]["rows"].as_array().expect("rows").len();
        assert_eq!(listed, 50_000.min(keys + 1));
        for (threads, env) in [
            ("1", None),
            ("4", None),
            ("4", Some("COMPARA_FUSED_JOIN")),
            ("4", Some("COMPARA_PARALLEL_INSERT")),
        ] {
            let case = format!("{keys} keys of {length} bytes, t{threads} {env:?}");
            over.extend(climbed(&case, &pair, &args(threads, &report), env));
            assert!(shown(&report) == want, "{case}: another report");
        }
    }
    assert!(
        over.is_empty(),
        "answered over budget:\n{}",
        over.join("\n")
    );
}

/// Wide tables: their columns' names are most of what is held.
#[test]
fn a_wide_table_holds_the_budget_it_answers_under() {
    let scratch = Scratch::new("wide");
    let mut over = Vec::new();
    // Columns, the bytes of a name, rows, and whether the other file has them.
    for (json, columns, length, rows, both) in [
        (false, 20_000, 12, 1, true),
        (false, 20_000, 60, 1, false),
        (true, 5_000, 12, 300, true),
    ] {
        let pair = scratch.pair("wide", |last| {
            let of = if both { 'c' } else { last };
            let names = (0..columns).map(|c| format!("{of}{c:0width$}", width = length - 1));
            let names: Vec<String> = names.collect();
            let row = |r: usize| {
                if json {
                    let cells = names.iter().map(|name| format!(",\"{name}\":\"{last}\""));
                    format!("{{\"id\":{r}{}}}\n", cells.collect::<String>())
                } else {
                    format!("{r}{}\n", format!(",{last}").repeat(columns))
                }
            };
            let head = if json {
                String::new()
            } else {
                format!("id,{}\n", names.join(","))
            };
            head + &(0..rows).map(row).collect::<String>()
        });
        for threads in ["1", "4", "16"] {
            let case = format!(
                "{rows} rows of {columns} names of {length} bytes, JSON {json}, t{threads}"
            );
            let args = ["--threads", threads].map(String::from);
            over.extend(climbed(&case, &pair, &args, None));
        }
    }
    assert!(
        over.is_empty(),
        "answered over budget:\n{}",
        over.join("\n")
    );
}
