//! Under a stated budget (`--memory`) `sortmerge` holds the budget it answers
//! under, whatever the length of the rows, and refuses the budget it cannot
//! hold with one it can.
//!
//! What it reads ahead of its merge, and the rows its sorted runs hold at
//! their heads, were counted in rows. Rows of 10 KB took 264 MB of
//! read-ahead under an 8 MB budget at four threads.
#![cfg(target_os = "linux")]

use std::io::{BufWriter, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "compara-sortmerge-budget-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a temp directory");
        Scratch(dir)
    }

    /// A pair of `rows` rows of `cells` cells of `length` bytes, out of key
    /// order, each cell different in its last byte, with lines ending in `end`.
    fn pair(&self, rows: usize, cells: usize, length: usize, end: &str) -> [PathBuf; 2] {
        ['a', 'b'].map(|last| {
            let path = self.0.join(format!("{last}-{rows}-{length}.csv"));
            let file = std::fs::File::create(&path).expect("a fixture");
            let mut out = BufWriter::new(file);
            write!(out, "id").expect("written");
            for c in 0..cells {
                write!(out, ",c{c}").expect("written");
            }
            for r in 0..rows {
                write!(out, "{end}{}", r * 7919 % rows).expect("written");
                for _ in 0..cells {
                    write!(out, ",{}{last}", "k".repeat(length)).expect("written");
                }
            }
            write!(out, "{end}").expect("written");
            out.into_inner().expect("flushed");
            path
        })
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn compara([a, b]: &[PathBuf; 2], args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_compara"));
    command
        .arg("compare")
        .args([a, b])
        .args(["-k", "id"])
        .args(args)
        .env("COMPARA_CONTAIN", "0")
        .env_remove("COMPARA_MEMORY");
    command
}

/// The exit code, the summary, what was said, and the most kilobytes of data
/// mappings (`VmData`) seen while it ran.
///
/// While the kernel moves a block that grows, it counts the block at its old
/// place and at its new one, which no limit counts and `VmPeak` does not keep
/// (`move_vma`): a size over the last `VmPeak` read was such a moment, and is
/// left out.
fn watched(mut command: Command) -> (i32, String, String, u64) {
    let mut child = command
        .stdout(Stdio::piped())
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
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        most,
    )
}

/// `held`, or while that is over `most`, the least of up to four runs more:
/// a block may also be moved where `VmPeak` has seen as much mapped before,
/// a moment one run in 25 or so shows, and what a run holds is in each.
fn least_held(held: u64, most: u64, again: impl Fn() -> Command) -> u64 {
    (0..4).fold(held, |held, _| {
        if held <= most {
            return held;
        }
        let (code, _, said, more) = watched(again());
        assert_eq!(code, 1, "{said}");
        held.min(more)
    })
}

/// The first budget a refusal names.
fn named_memory(said: &str) -> Option<String> {
    let at = said.find("`--memory ")? + "`--memory ".len();
    Some(said[at..].split('`').next()?.to_string())
}

/// The summary's counts, without the engine and the time.
fn counts(summary: &str) -> String {
    let line = summary.lines().find(|l| l.contains("matched"));
    let line = line.unwrap_or_default();
    line.split("| engine").next().unwrap_or(line).to_string()
}

fn exported(dir: &Path) -> Vec<u8> {
    std::fs::read(dir.join("changed.csv")).expect("the export")
}

/// From a budget too small, the budget each refusal names, until one answers:
/// what the run then holds is within it, and it answers under a heap limit
/// there too, with the counts and the export of a run with no budget.
#[test]
fn a_sort_merge_holds_the_budget_it_answers_under() {
    let scratch = Scratch::new("long");
    // Rows of 10 KB; rows of 100 KB, whose runs' heads outgrow a batch; rows
    // of 1 MB, each as long as a batch; and 20,000 columns and 40,000, whose
    // names are most of what is held; and rows of 8 MB, whose freed buffers a
    // thread's own arena keeps.
    for (rows, cells, length) in [
        (4_000, 20, 500),
        (400, 4, 25_000),
        (40, 4, 250_000),
        (50, 20_000, 1),
        (1, 40_000, 1),
        (6, 1, 8_000_000),
    ] {
        let pair = scratch.pair(rows, cells, length, "\n");
        let out = scratch.0.join("x");
        let export = out.to_string_lossy().into_owned();
        let free = compara(&pair, &["--engine", "turbo", "--export-dir", &export])
            .output()
            .expect("compara runs");
        assert_eq!(free.status.code(), Some(1));
        let (want, want_export) = (
            counts(&String::from_utf8_lossy(&free.stdout)),
            exported(&out),
        );
        for threads in ["1", "4"] {
            let case = format!("rows of {} bytes, {threads} threads", cells * length);
            let mut memory = "2M".to_string();
            for tries in 0.. {
                let _ = std::fs::remove_dir_all(&out);
                let args = [
                    "--engine",
                    "sortmerge",
                    "--threads",
                    threads,
                    "--memory",
                    &memory,
                    "--export-dir",
                    &export,
                ];
                let (code, summary, said, held) = watched(compara(&pair, &args));
                if code == 2 {
                    assert!(tries < 3, "{case}: {said}");
                    memory = named_memory(&said).unwrap_or_else(|| panic!("{case}: {said}"));
                    continue;
                }
                assert_eq!(code, 1, "{case}: {said}");
                let mb: u64 = memory.trim_end_matches('M').parse().expect("a named size");
                let held = least_held(held, mb * 1024, || {
                    let _ = std::fs::remove_dir_all(&out);
                    compara(&pair, &args)
                });
                assert!(
                    held <= mb * 1024,
                    "{case}: answered under --memory {memory} holding {held} KB"
                );
                assert_eq!(counts(&summary), want, "{case}");
                assert!(exported(&out) == want_export, "{case}: another export");
                let limited = Command::new("sh")
                    .arg("-c")
                    .arg(format!(
                        "ulimit -d {}; exec \"$0\" \"$@\"",
                        mb.max(10) * 1024
                    ))
                    .arg(env!("CARGO_BIN_EXE_compara"))
                    .arg("compare")
                    .args(&pair)
                    .args(["-k", "id"])
                    .args(args)
                    .env("COMPARA_CONTAIN", "0")
                    .env_remove("COMPARA_MEMORY")
                    .output()
                    .expect("compara runs");
                let said = String::from_utf8_lossy(&limited.stderr);
                assert_eq!(limited.status.code(), Some(1), "{case}: {said}");
                break;
            }
        }
    }
}

/// `auto` hands a file whose lines end in a carriage return alone to
/// `sortmerge`, with the budget it was given: that run holds it too.
#[test]
fn auto_holds_its_budget_where_sortmerge_reads_the_file() {
    let scratch = Scratch::new("auto");
    let pair = scratch.pair(4_000, 20, 500, "\r");
    for threads in ["4", "16"] {
        let args = ["--threads", threads, "--memory", "24M"];
        let (code, summary, said, held) = watched(compara(&pair, &args));
        assert_eq!(code, 1, "{said}");
        assert!(summary.contains("engine sortmerge"), "{summary}");
        let held = least_held(held, 24 * 1024, || compara(&pair, &args));
        assert!(
            held <= 24 * 1024,
            "{threads} threads: answered under --memory 24M holding {held} KB"
        );
    }
}

/// A report's lists of repeated keys are counted in its budget as its other
/// lists are: keys far longer than the rest of their rows, each of them twice.
#[test]
fn a_report_of_long_repeated_keys_holds_the_budget_it_answers_under() {
    let scratch = Scratch::new("repeated");
    let pair = ['a', 'b'].map(|last| {
        let path = scratch.0.join(format!("{last}.csv"));
        let mut text = String::from("id,v\n");
        for r in 0..60_000 {
            text.push_str(&format!("{}{:06},{r}{last}\n", "k".repeat(300), r / 2));
        }
        std::fs::write(&path, text).expect("a fixture");
        path
    });
    let report = scratch.0.join("r.html").to_string_lossy().into_owned();
    for threads in ["1", "4"] {
        let mut memory = "16M".to_string();
        for tries in 0.. {
            let args = ["--engine", "sortmerge", "--threads", threads, "-o", &report];
            let args = [&args[..], &["--memory", &memory]].concat();
            let (code, _, said, held) = watched(compara(&pair, &args));
            if code == 2 {
                assert!(tries < 3, "{threads} threads: {said}");
                memory = named_memory(&said).unwrap_or_else(|| panic!("{said}"));
                continue;
            }
            assert_eq!(code, 1, "{threads} threads: {said}");
            let mb: u64 = memory.trim_end_matches('M').parse().expect("a named size");
            let held = least_held(held, mb * 1024, || compara(&pair, &args));
            assert!(
                held <= mb * 1024,
                "{threads} threads: answered under --memory {memory} holding {held} KB"
            );
            break;
        }
    }
}
