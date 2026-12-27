//! Under a stated budget (`--memory`) `native` holds the budget it answers
//! under, and refuses the budget it cannot hold with one it can.
//!
//! It never asked, but for the rows a report lists: 200,000 rows a side were
//! answered at `--memory 8M` holding 121 MB.
#![cfg(target_os = "linux")]

use std::path::PathBuf;
use std::process::{Command, Stdio};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "compara-native-budget-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("a temp directory");
        Scratch(dir)
    }

    /// A pair of `rows` rows after the header `id` and `names`, as `row`
    /// writes row `r` of file `a` or `b`.
    fn pair(&self, names: &str, rows: usize, row: impl Fn(usize, char) -> String) -> [PathBuf; 2] {
        ['a', 'b'].map(|side| {
            let path = self.0.join(format!("{side}.csv"));
            let mut text = format!("id,{names}\n");
            for r in 0..rows {
                text.push_str(&row(r, side));
                text.push('\n');
            }
            std::fs::write(&path, text).expect("a fixture");
            path
        })
    }

    fn report(&self) -> String {
        self.0.join("r.html").to_string_lossy().into_owned()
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

/// The budgets a refusal names, in megabytes.
fn named(said: &str) -> Vec<u64> {
    let after = said.split("`--memory ").skip(1);
    let sizes = after.filter_map(|rest| rest.split("M`").next()?.parse().ok());
    sizes.collect()
}

/// The summary's counts, without the engine and the time.
fn counts(summary: &str) -> String {
    let line = summary.lines().find(|l| l.contains("matched"));
    let line = line.unwrap_or_default();
    line.split("| engine").next().unwrap_or(line).to_string()
}

/// `--memory 2M` is refused, the first budget the refusal names answers, and
/// so may the other it names, the least that can, and those between. A run that answers holds its budget, and has the
/// counts of a run with none.
fn holds(what: &str, pair: &[PathBuf; 2], more: &[&str]) {
    let free = compara(pair, &[&["--engine", "native"], more].concat())
        .output()
        .expect("compara runs");
    assert_eq!(free.status.code(), Some(1), "{what}");
    let want = counts(&String::from_utf8_lossy(&free.stdout));
    for threads in ["1", "4"] {
        // The error of a run that was refused.
        let under = |megabytes: u64| {
            let case = format!("{what}, {threads} threads, --memory {megabytes}M");
            let memory = format!("{megabytes}M");
            let args = ["--engine", "native", "--threads", threads];
            let args = [&args[..], &["--memory", &memory], more].concat();
            let (code, summary, said, held) = watched(compara(pair, &args));
            if code == 2 {
                return Some(said);
            }
            assert_eq!(code, 1, "{case}: {said}");
            let held = least_held(held, megabytes * 1024, || compara(pair, &args));
            assert!(held <= megabytes * 1024, "{case}: held {held} KB");
            assert_eq!(counts(&summary), want, "{case}");
            None
        };
        let said = under(2).unwrap_or_else(|| panic!("{what}: answered under 2 MB"));
        let budgets = named(&said);
        assert!(!budgets.is_empty(), "{what}: {said}");
        for &budget in &budgets[1..] {
            under(budget);
        }
        for eighths in 2..8 {
            under(budgets[0] * eighths / 8);
        }
        // The rows a report lists are counted once they are read, and a budget
        // that holds them is named then.
        let mut first = budgets[0];
        let mut tries = usize::from(more != ["--summary"]);
        while let Some(said) = under(first) {
            assert!(tries > 0, "{what}, {threads} threads: {said}");
            tries -= 1;
            first = named(&said)[0];
        }
    }
}

#[test]
fn native_holds_the_budget_it_answers_under() {
    let scratch = Scratch::new("rows");
    let pair = scratch.pair("n,v", 100_000, |r, side| {
        let changed = if r % 200 == 0 { side } else { 'x' };
        format!("{r},{},text of row {r} {changed}", r % 7)
    });
    holds("rows", &pair, &["--summary"]);
    holds("rows", &pair, &["-o", &scratch.report()]);
}

/// Rows so short that the lists of those that differ, every one, are much of
/// what is held, and a few more of them than a list that doubles has room for.
#[test]
fn native_holds_its_budget_where_every_row_differs() {
    let scratch = Scratch::new("differ");
    let pair = scratch.pair("v", 140_000, |r, side| format!("{r},{side}"));
    holds("every row differs", &pair, &["--summary"]);
    let pair = scratch.pair("v", 140_000, |r, side| format!("{side}{r},"));
    holds("no row in both", &pair, &["--summary"]);
}

/// The reader's own buffers hold a record whole.
#[test]
fn native_holds_its_budget_where_a_record_is_long() {
    let scratch = Scratch::new("record");
    let pair = scratch.pair("v", 9, |r, side| {
        format!(
            "{r},{}{side}",
            "v".repeat(if r == 4 { 9_000_000 } else { 1 })
        )
    });
    holds("a long record", &pair, &["--summary"]);
}

/// The rows after a key's first are stored in buffers of their own, and the
/// keys met more than once are listed.
#[test]
fn native_holds_its_budget_where_long_keys_repeat() {
    let scratch = Scratch::new("repeated");
    let pair = scratch.pair("v", 30_000, |r, side| {
        format!("{}{:06},{r}{side}", "k".repeat(300), r / 2)
    });
    holds("repeated keys", &pair, &["--summary"]);
    holds("repeated keys", &pair, &["-o", &scratch.report()]);
}

/// The names of 20,000 columns are most of what is held.
#[test]
fn native_holds_its_budget_where_the_columns_are_many() {
    let scratch = Scratch::new("columns");
    let names: Vec<String> = (0..20_000).map(|c| format!("column_{c}")).collect();
    let pair = scratch.pair(&names.join(","), 50, |r, side| {
        format!("{r}{}", format!(",{side}").repeat(20_000))
    });
    holds("many columns", &pair, &["--summary"]);
    holds("many columns", &pair, &["-o", &scratch.report()]);
}
