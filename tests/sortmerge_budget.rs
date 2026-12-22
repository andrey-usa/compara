//! Under a stated budget (`--memory`) `sortmerge` holds the budget it answers
//! under, whatever the length of the rows.
//!
//! What it reads ahead of its merge was cut in blocks of 4,096 rows, however
//! long: rows of 10 KB took 264 MB of it under an 8 MB budget at four threads.
#![cfg(target_os = "linux")]

use std::io::{BufWriter, Write as _};
use std::path::PathBuf;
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
fn watched(mut command: Command) -> (i32, String, String, u64) {
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("compara runs");
    let status = format!("/proc/{}/status", child.id());
    let mut most = 0;
    while child.try_wait().expect("a child").is_none() {
        let held = std::fs::read_to_string(&status).ok().and_then(|s| {
            let line = s.lines().find(|l| l.starts_with("VmData:"))?;
            line.split_whitespace().nth(1)?.parse().ok()
        });
        most = most.max(held.unwrap_or(0));
        std::thread::sleep(std::time::Duration::from_micros(200));
    }
    let out = child.wait_with_output().expect("its output");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
        most,
    )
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
        assert!(
            held <= 24 * 1024,
            "{threads} threads: answered under --memory 24M holding {held} KB"
        );
    }
}
