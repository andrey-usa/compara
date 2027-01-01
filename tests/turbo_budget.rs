//! Under a stated budget (`--memory`) `turbo` holds the budget it answers
//! under with keys that repeat and with wide tables, and refuses the budget it
//! cannot hold with one it can.
//!
//! The values of the keys a report lists as repeated, and the names of the
//! files' columns, were in no count: 200,000 repeated keys a side were
//! answered at 73 MB under a budget of 33, and 20,000 columns at 14 MB under
//! one of 5.
//!
//! A text file's key index is planned from a sample of its rows. Beside a
//! Parquet file it was given that plan and nothing of what the budget had
//! left, so a file with more rows than the sample gave was refused under every
//! budget, each time naming a larger one.
//!
//! A long text column of a Parquet file was held twice as it was read, and its
//! pages were in no count: 400 rows of 50 KB were answered at 47 MB under a
//! budget of 29. A text file whose first rows are its shortest took room for
//! as many of those as its bytes would make: 3,000 rows were answered at 9.7
//! MB under one of 8.
//!
//! So does `auto` on two Parquet files, on its columnar path. What it holds
//! for a column whatever its rows was in no count, and an export's changed
//! rows were counted in the columns that differ, where `changed.csv` has every
//! compared one: 200,000 rows of 20 columns, one of them changed in each row,
//! were exported at 164 MB under a budget of 54.
//!
//! A name was held up to nine times over, four of them in lists that nothing
//! read or that were there already: a JSON file of 5,000 names of 1,000 bytes
//! was answered at 49 MB under a budget of 45.
#![cfg(target_os = "linux")]

use std::path::PathBuf;
use std::process::{Command, Stdio};

use serde_json::Value;

mod child;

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
        .env_remove("COMPARA_FUSED_JOIN");
    if let Some(set) = env {
        compara.env(set, "1");
    }
    compara
}

/// The exit code, what was said, and the most kilobytes of data mappings
/// (`VmData`) seen while it ran.
fn watched(mut command: Command) -> (i32, String, u64) {
    let (out, most) = child::watched(command.stdout(Stdio::null()).stderr(Stdio::piped()));
    let said = String::from_utf8_lossy(&out.stderr).into_owned();
    (out.status.code().unwrap_or(-1), said, most)
}

/// The first budget a refusal names, in megabytes.
fn named(said: &str) -> Option<u64> {
    let at = said.find("`--memory ")? + "`--memory ".len();
    said[at..].split('M').next()?.parse().ok()
}

/// The least that the runs over a budget held, in kilobytes, where that is a
/// fault: `first` is what one run held, `run` makes another.
///
/// `VmPeak` may have seen as much mapped before a block is moved, a moment one
/// run in 25 or so shows: a run over the budget is not yet a fault. Nor is a
/// run within it a proof, where the threads' turns decide what is held at
/// once. So three runs are looked at, and where one is over, twelve more vote:
/// five of them over are a fault. Moments alone come to that about once in
/// 100,000 budgets; a fault in half of the runs is found 7 times in 10 at each
/// budget it passes, and one in every run always.
fn overrun(memory: u64, first: u64, run: impl Fn() -> u64) -> Option<u64> {
    const LOOKS: usize = 3;
    const VOTES: usize = 12;
    const FAULT: usize = 5;
    let passes = |held: &u64| *held > memory * 1024;
    if !passes(&first) && !(1..LOOKS).any(|_| passes(&run())) {
        return None;
    }
    let votes = std::iter::repeat_with(run).take(VOTES).filter(passes);
    let over: Vec<u64> = votes.take(FAULT).collect();
    (over.len() == FAULT).then(|| over.into_iter().min().expect("five"))
}

/// What a refusal under `memory` megabytes said, or nothing where the pair is
/// answered, with a line in `over` if that held more.
fn refused(
    case: &str,
    pair: &[String; 2],
    args: &[String],
    env: Option<&str>,
    memory: u64,
    over: &mut Vec<String>,
) -> Option<String> {
    let args = [args, &["--memory".into(), format!("{memory}M")]].concat();
    let run = || watched(compare(pair, &args, env));
    let (code, said, first) = run();
    if code == 2 {
        return Some(said);
    }
    assert!(code == 0 || code == 1, "{case} at {memory}M: {said}");
    if let Some(held) = overrun(memory, first, || run().2) {
        over.push(format!("{case}: --memory {memory}M, held {held} KB"));
    }
    None
}

/// From a budget too small, the budget each refusal names, until one answers,
/// and then each a little under it: every budget that is answered under is
/// held. Answers a line for each that was not.
fn climbed(case: &str, pair: &[String; 2], args: &[String], env: Option<&str>) -> Vec<String> {
    let mut over = Vec::new();
    let mut refused = |memory| refused(case, pair, args, env, memory, &mut over);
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
/// of them than the report lists: on the ordinary join and on the one inside
/// the sweep.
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
        for (threads, env) in [("1", None), ("4", None), ("4", Some("COMPARA_FUSED_JOIN"))] {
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

/// One key on nearly every row, a second on far fewer, and groups of fifty
/// rows, all in another order in the other file, with no list of rows to count:
/// what the engines hold to compare the groups is within the budget.
///
/// A refusal before the files are read says that repeated keys may take more,
/// and the next names a budget that holds them all, with a report too; where a
/// few rows repeat a key, or all on fifty rows with a report, the first budget
/// named answers. No engine holds more than its budget where it refuses it, either.
///
/// With a report, what the files' lists of repeated rows had taken while they
/// were indexed was in no count: every key on fifty rows was answered at up to
/// 14.6 MB under a budget of 14, in half of the runs, as the two files' lists
/// were or were not there at once. Counted for the refusal alone, they were still
/// held before it: every key on two rows was refused at 14 MB with more held.
#[test]
fn a_key_on_very_many_rows_holds_the_budget_it_answers_under() {
    let scratch = Scratch::new("group");
    let rows = 150_000;
    let pair = |name: &str, key: fn(usize) -> usize| {
        scratch.pair(name, |last| {
            let mut text = String::from("id,v,w\n");
            for row in 0..rows {
                // Each file by a step of its own, and one row in three another.
                let row = row * if last == 'a' { 7_919 } else { 104_729 } % rows;
                let end = if row % 3 == 0 { last } else { 'c' };
                text.push_str(&format!("{},{row:030},{end}\n", key(row)));
            }
            text
        })
    };
    let one = pair("one", |row| (row / 25_000).min(1));
    let fifties = pair("fifties", |row| row / 50);
    let twos = pair("twos", |row| row / 2);
    let few = pair("few", |row| row.max(100));
    let report = scratch.path("r.html");
    let near = ["--tolerance", "0.5"];
    let fused = Some("COMPARA_FUSED_JOIN");
    let mut over = Vec::new();
    // The last two: how often a budget is refused, from 4 MB on, and the most the
    // last one named may be.
    for (keys, engine, threads, env, extra, refused, most) in [
        ("one", "auto", "1", None, &[][..], 2, 15),
        ("one", "auto", "4", None, &[], 2, 17),
        ("one", "auto", "4", fused, &[], 2, 21),
        ("one", "sortmerge", "1", None, &[], 2, 31),
        ("one", "sortmerge", "4", None, &[], 2, 32),
        ("one", "sortmerge", "4", None, &near, 2, 41),
        ("fifties", "auto", "1", None, &[], 2, 14),
        ("fifties", "auto", "4", None, &[], 2, 16),
        ("fifties", "auto", "1", None, &["-o", &report], 1, 15),
        ("fifties", "auto", "4", None, &["-o", &report], 1, 17),
        ("twos", "auto", "1", None, &[], 2, 13),
        ("twos", "auto", "4", None, &[], 2, 15),
        ("twos", "auto", "1", None, &["-o", &report], 2, 28),
        ("twos", "auto", "4", None, &["-o", &report], 2, 30),
        ("few", "auto", "1", None, &[], 1, 13),
        ("few", "auto", "4", None, &[], 1, 14),
        ("few", "sortmerge", "4", None, &[], 1, 14),
    ] {
        let args = [&["--engine", engine, "--threads", threads], extra].concat();
        let args: Vec<String> = args.into_iter().map(String::from).collect();
        let case = format!("{keys}, {engine}, t{threads} {env:?} {extra:?}");
        let files = match keys {
            "one" => &one,
            "few" => &few,
            "twos" => &twos,
            _ => &fifties,
        };
        over.extend(climbed(&case, files, &args, env));
        let mut memory = 4;
        for early in [true, false].into_iter().take(refused) {
            let args = [&args[..], &["--memory".into(), format!("{memory}M")]].concat();
            let (code, said, held) = watched(compare(files, &args, env));
            assert_eq!(code, 2, "{case} at {memory}M: {said}");
            let warned = said.contains("where many keys repeat");
            assert_eq!(warned, early, "{case} at {memory}M: {said}");
            if let Some(held) = overrun(memory, held, || watched(compare(files, &args, env)).2) {
                over.push(format!("{case}: refused at {memory}M, held {held} KB"));
            }
            memory = named(&said).unwrap_or_else(|| panic!("{case}: {said}"));
        }
        assert!(memory <= most, "{case}: {memory}M named");
        let args = [&args[..], &["--memory".into(), format!("{memory}M")]].concat();
        let (code, said, _) = watched(compare(files, &args, env));
        assert_eq!(code, 1, "{case} at {memory}M: {said}");
    }
    assert!(
        over.is_empty(),
        "answered over budget:\n{}",
        over.join("\n")
    );
}

/// Each key on two rows of A and on one of B, with a report: the sections of
/// repeated keys do not fit beside the list of A's repeated rows, and are made
/// after the join, which has given that list back. They were in no count there:
/// this pair was answered at 46.2 MB under a budget of 43.
#[test]
fn repeated_keys_listed_after_the_join_hold_the_budget_it_answers_under() {
    let scratch = Scratch::new("late");
    let keys = 300_000_usize;
    let pair = scratch.pair("late", |last| {
        let (rows, step) = if last == 'a' {
            (2 * keys, 7_919)
        } else {
            (keys, 104_729)
        };
        let mut text = String::from("id,v,w\n");
        for row in 0..rows {
            let row = row * step % rows;
            let key = row / (rows / keys);
            text.push_str(&format!("{key},{row:030},{last}\n"));
        }
        text
    });
    let report = scratch.path("r.html");
    let mut over = Vec::new();
    for threads in ["1", "4"] {
        let args = ["--threads", threads, "-o", &report].map(String::from);
        over.extend(climbed(&format!("t{threads}"), &pair, &args, None));
    }
    assert!(
        over.is_empty(),
        "answered over budget:\n{}",
        over.join("\n")
    );
}

/// `path`'s pages dropped from the page cache, so that the next run reads it
/// from disk. False where they stay: a file system in memory has no disk.
#[cfg(target_os = "linux")]
fn evict(path: &str) -> bool {
    use std::os::fd::AsRawFd;
    let file = std::fs::File::open(path).expect("the file");
    file.sync_all().expect("written out");
    let c = std::ffi::CString::new(path).expect("a path");
    let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // Safety: `c` is a valid C string and `stat` is written by the call;
    // posix_fadvise takes an open descriptor and only drops clean pages.
    unsafe {
        libc::statfs(c.as_ptr(), stat.as_mut_ptr()) == 0
            && stat.assume_init().f_type != libc::TMPFS_MAGIC
            && libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) == 0
    }
}

/// A large pair on disk is joined inside A's sweep, which holds more than the
/// join after it. The budgets that answered the pair in the page cache were
/// refused from disk (18 MB for two keys on 150,000 rows, 21 named), and those
/// that answered were held at up to 1.6 MB more, a report's pair with no key
/// repeated among them.
#[cfg(target_os = "linux")]
#[test]
fn a_pair_on_disk_is_answered_as_in_the_page_cache_within_its_budget() {
    let scratch = Scratch::new("cold");
    let rows = 150_000;
    let pair = |name: &str, key: fn(usize) -> usize, every: usize| {
        scratch.pair(name, |last| {
            let mut text = String::from("id,v,w\n");
            for row in 0..rows {
                let row = row * if last == 'a' { 7_919 } else { 104_729 } % rows;
                let end = if row % every == 0 { last } else { 'c' };
                text.push_str(&format!("{},{row:030},{end}\n", key(row)));
            }
            text
        })
    };
    let pairs = [
        ("one", pair("one", |row| (row / 25_000).min(1), 3)),
        ("fifties", pair("fifties", |row| row / 50, 3)),
        ("distinct", pair("distinct", |row| row, 1)),
        // What its report lists is most of what it holds, and in no count
        // until it is joined.
        (
            "long",
            scratch.pair("long", |last| {
                let mut text = String::from("id,v,w\n");
                for row in 0..15_000 {
                    text.push_str(&format!("{row},{last}{row:0600},c\n"));
                }
                text
            }),
        ),
    ];
    let report = scratch.path("r.html");
    let mut wrong = Vec::new();
    for (name, pair) in &pairs {
        if !pair.iter().all(|path| evict(path)) {
            eprintln!("skipped: the files stay in memory here");
            return;
        }
        for extra in [&[][..], &["-o", &report]] {
            let run = |memory: u64, cold: bool| {
                let budget = format!("{memory}M");
                let args = [&["--threads", "4", "--memory", &budget], extra].concat();
                let args: Vec<String> = args.into_iter().map(String::from).collect();
                let mut compara = compare(pair, &args, None);
                compara
                    .env("COMPARA_COLD_FLOOR", if cold { "0" } else { "1000000000" })
                    .env("COMPARA_STREAM_CHUNK", "1000000")
                    .env("COMPARA_PHASES", "1");
                if cold {
                    assert!(
                        pair.iter().all(|path| evict(path)),
                        "{name} stays in memory"
                    );
                }
                watched(compara)
            };
            let case = format!("{name} {extra:?}");
            let least = (2..60)
                .find(|&memory| run(memory, false).0 == 1)
                .unwrap_or_else(|| panic!("{case}: no budget answers"));
            let (code, said, _) = run(least - 1, true);
            if code != 2 {
                wrong.push(format!("{case}: {}M from disk: {code}, {said}", least - 1));
            }
            let (mut inside, mut after) = (0, 0);
            for memory in (least..80).step_by(2) {
                let (code, said, first) = run(memory, true);
                if code != 1 {
                    wrong.push(format!("{case}: {memory}M from disk: {code}, {said}"));
                }
                if let Some(held) = overrun(memory, first, || run(memory, true).2) {
                    wrong.push(format!("{case}: --memory {memory}M, held {held} KB"));
                }
                inside += u32::from(said.contains("fused join"));
                after += u32::from(said.contains("joined after it instead"));
                if inside == 2 {
                    break;
                }
            }
            if inside == 0 {
                wrong.push(format!("{case}: never joined inside the sweep"));
            }
            if *name == "long" && !extra.is_empty() && after == 0 {
                wrong.push(format!(
                    "{case}: never joined after a sweep over its budget"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "from disk:\n{}", wrong.join("\n"));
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
        (true, 5_000, 1_000, 1, true),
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

/// A JSON file whose every row names a column of its own, a long one: each
/// thread that walked a piece of the file copied the names it met, in a heap
/// that kept their room once they were gone. On 2 to 12 threads 24 names of
/// 1 MB were answered at 135 to 171 MB under budgets of 125 to 165. A name the
/// file escapes is copied there still, and counted: on 4 threads 24 were
/// answered at 86 MB under 81.
#[test]
fn names_that_come_late_hold_the_budget_on_any_number_of_threads() {
    let scratch = Scratch::new("names-late");
    let mut over = Vec::new();
    for (how, first) in [("plain", "k"), ("escaped", "\\u006b")] {
        let pair = scratch.pair(how, |last| {
            let rest = "k".repeat(400_000);
            let row = |r: usize| format!("{{\"id\":{r},\"{first}{rest}{r}\":\"{last}\"}}\n");
            (0..48).map(row).collect()
        });
        for threads in ["1", "2", "3", "4", "12"] {
            let case = format!("{how}, t{threads}");
            let args = ["--threads", threads].map(String::from);
            // The names alone are 18.3 MB a copy. A file whose names pass their
            // part of the budget is refused before they are all read: none is
            // named.
            let mut memory = 56;
            while let Some(said) = refused(&case, &pair, &args, None, memory, &mut over) {
                memory = named(&said).unwrap_or(memory + 1);
                assert!(memory < 150, "{case}: {said}");
            }
        }
    }
    assert!(
        over.is_empty(),
        "answered over budget:\n{}",
        over.join("\n")
    );
}

/// `auto` on two Parquet files, with nothing written, a report and an export:
/// thousands of columns, where what a column takes whatever its rows is most
/// of what is held, and rows that change in one column of many, which an
/// export writes whole.
#[test]
fn a_parquet_pair_holds_the_budget_it_answers_under() {
    use compara::gendata::parquet::{Compression, Writer};
    let scratch = Scratch::new("columnar");
    let mut over = Vec::new();
    for (rows, columns) in [(4, 5_000), (4, 20_000), (40_000, 12)] {
        let names: Vec<String> = (0..columns).map(|c| format!("column_{c}")).collect();
        let names: Vec<&str> = ["id"]
            .into_iter()
            .chain(names.iter().map(String::as_str))
            .collect();
        let pair = ['a', 'b'].map(|last| {
            let path = scratch.path(&format!("{columns}-{last}.parquet"));
            let mut parquet = Writer::create(path.as_ref(), &names, Compression::None, 1 << 20)
                .expect("a writer")
                .with_dictionary_limit(0);
            for r in 0..rows {
                let (id, same) = (r.to_string(), format!("{:016}", r * 7_919));
                let first = format!("{same}{last}");
                let cells = [id.as_str(), &first];
                let cells = cells.into_iter().chain((1..columns).map(|_| same.as_str()));
                parquet.write_row(cells).expect("a row");
            }
            parquet.finish().expect("the footer");
            path
        });
        let page = scratch.path("report.html");
        let files = scratch.path("export");
        for output in [&[][..], &["-o", &page], &["--export-dir", &files]] {
            for threads in ["1", "4", "16"] {
                let case = format!("{rows} rows of {columns} columns, {output:?}, t{threads}");
                let args = [output, &["--engine", "auto", "--threads", threads]].concat();
                let args: Vec<String> = args.into_iter().map(String::from).collect();
                over.extend(climbed(&case, &pair, &args, None));
            }
        }
    }
    assert!(
        over.is_empty(),
        "answered over budget:\n{}",
        over.join("\n")
    );
}

/// The budget `auto` names for two Parquet files is near what it holds of
/// them. It was half as much again and more: the expanded pages of a column
/// counted twice, a page of gzip or zstd was there twice while it was
/// expanded, and the key indexes were kept while the columns were read. A
/// report and an export are refused naming what every row they may hold would
/// take, and less where few rows differ. Two dictionaries with no value in
/// common took a table of both, twice the size of the one that was counted.
#[test]
fn a_parquet_pair_is_named_a_budget_near_what_it_holds() {
    use compara::gendata::parquet::{Compression, Writer};
    let scratch = Scratch::new("near");
    let rows = 60_000;
    let pair = |apart: bool| {
        ['a', 'b'].map(|last| {
            let path = scratch.path(&format!("near-{apart}-{last}.parquet"));
            let mut parquet = Writer::create(
                path.as_ref(),
                &["id", "t", "u", "v"],
                Compression::Zstd,
                1 << 20,
            )
            .expect("a writer")
            .with_dictionary_limit(if apart { rows } else { 0 });
            let from = if apart && last == 'b' { rows } else { 0 };
            for r in 0..rows {
                let id = format!("key-{:012}", r * 7_919 % rows);
                let [t, u] = [7, 11].map(|by| format!("{:0100}", (from + r) * by));
                let v = format!("{r}{}", if r % 200 == 3 { last } else { 'v' });
                parquet
                    .write_row([id.as_str(), &t, &u, &v].into_iter())
                    .expect("a row");
            }
            parquet.finish().expect("the footer");
            path
        })
    };
    let (few, apart) = (pair(false), pair(true));
    let (page, files) = (scratch.path("report.html"), scratch.path("export"));
    let mut wrong = Vec::new();
    for (pair, output) in [
        (&few, &[][..]),
        (&few, &["-o", &page]),
        (&few, &["--export-dir", &files]),
        (&apart, &[]),
    ] {
        for threads in ["1", "4"] {
            let case = format!("{}, {output:?}, t{threads}", pair[0]);
            let args = [output, &["--engine", "auto", "--threads", threads]].concat();
            let args: Vec<String> = args.into_iter().map(String::from).collect();
            let said = refused(&case, pair, &args, None, 2, &mut wrong).expect("a refusal");
            let first = named(&said).expect("a budget");
            // Where it holds rows the second, for few that differ.
            let memory = match output {
                [] => Some(first),
                _ => said.split(", or ").nth(1).and_then(named),
            };
            let memory = memory.unwrap_or_else(|| panic!("{case}: {said}"));
            assert!(first >= memory, "{case}: {said}");
            let args = [&args[..], &["--memory".into(), format!("{memory}M")]].concat();
            let runs = (0..3).map(|_| watched(compare(pair, &args, None)));
            let held = runs.map(|(code, said, held)| {
                assert_eq!(code, 1, "{case} at {memory}M: {said}");
                held
            });
            let held = held.min().expect("three runs");
            if held > memory * 1024 || memory * 1024 > held * 7 / 5 {
                wrong.push(format!("{case}: named {memory}M, held {held} KB"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// `rows` as CSV at `path`, and as Parquet, plain pages, beside it.
fn both_formats(path: &str, rows: &[(usize, String)], last: char) -> [String; 2] {
    use compara::gendata::parquet::{Compression, Writer};
    let paths = ["csv", "parquet"].map(|format| format!("{path}.{format}"));
    let mut text = String::from("id,t,v\n");
    let names = ["id", "t", "v"];
    let mut parquet = Writer::create(paths[1].as_ref(), &names, Compression::None, 1 << 20)
        .expect("a writer")
        .with_dictionary_limit(0);
    for (id, t) in rows {
        let (id, v) = (
            id.to_string(),
            if id % 100 == 3 { last } else { 'v' }.to_string(),
        );
        text.push_str(&format!("{id},{t},{v}\n"));
        let row = [id.as_str(), t, v.as_str()];
        parquet.write_row(row.into_iter()).expect("a row");
    }
    parquet.finish().expect("the footer");
    std::fs::write(&paths[0], text).expect("a fixture");
    paths
}

/// A Parquet file against a text one with more rows than a sample gives,
/// either one first. Of rows of exponential length, few of them in the
/// sample's windows, the first budget named answers; of a file laid out to
/// hide its rows from the windows, the second.
#[test]
fn a_parquet_file_against_more_text_rows_than_sampled_answers_at_a_named_budget() {
    let scratch = Scratch::new("sampled");
    // The sample reads 32 windows of 64 KB, evenly spread.
    let (count, window) = (32, 64 << 10);
    let mut seed = 5u64;
    let mut long = || {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let part = ((seed >> 33) + 1) as f64 / (1u64 << 31) as f64;
        20 + (-part.ln() * 100_000.0) as usize
    };
    let long: Vec<_> = (0..100).map(|id| (id, "x".repeat(long()))).collect();
    let size = 4_000_000;
    let step = (size - window) / (count - 1);
    let (mut hidden, mut at) = (Vec::new(), 0);
    while at < size {
        // A row over each window, and short ones up to the next.
        let left = step - at % step;
        let row = if at == 0 || left < 4_000 {
            left % step + window + 2_000
        } else {
            1
        };
        let id = hidden.len();
        hidden.push((id, "x".repeat(row)));
        at += row + id.to_string().len() + 4;
    }
    let mut wrong = Vec::new();
    for (name, rows, most) in [("long", long, 1), ("hidden", hidden, 2)] {
        let [a, b] = ['a', 'b']
            .map(|last| both_formats(&scratch.path(&format!("{name}-{last}")), &rows, last));
        for pair in [[a[1].clone(), b[0].clone()], [a[0].clone(), b[1].clone()]] {
            for threads in ["1", "4", "16"] {
                let case = format!("{} {}, t{threads}", pair[0], pair[1]);
                let mut budgets = vec![1];
                let mut refused = String::new();
                while budgets.len() <= 5 {
                    let memory = format!("{}M", budgets[budgets.len() - 1]);
                    let args = ["--threads", threads, "--memory", &memory].map(String::from);
                    let (code, said, held) = watched(compare(&pair, &args, None));
                    if code != 2 {
                        assert_eq!(code, 1, "{case} at {memory}: {said}");
                        if held > budgets[budgets.len() - 1] * 1024 {
                            wrong.push(format!("{case}: --memory {memory} held {held} KB"));
                        }
                        break;
                    }
                    budgets.push(named(&said).unwrap_or_else(|| panic!("{case}: {said}")));
                    refused = said;
                }
                if budgets.len() - 1 > most {
                    wrong.push(format!(
                        "{case}: refused at {budgets:?} MB, last: {refused}"
                    ));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A nullable long text column that is most of a Parquet file, in one page,
/// against CSV, either one first, and against Parquet. The budgets between a
/// refusal and the one it names were answered under and not held. `auto`
/// compares the two Parquet files a column at a time, and held a thread's
/// stack more than the budget it named.
#[test]
fn a_long_text_column_holds_the_budget_it_answers_under() {
    let scratch = Scratch::new("long-text");
    // The rows of the fixtures: `scripts/make_long_text_fixtures.py`.
    let [a, b] = ['a', 'b'].map(|last| {
        let mut rows = String::from("id,t,v\n");
        for id in 0..400 {
            let text = format!("{id:05} fox ").repeat(5_000);
            let v = if id % 100 == 3 { last } else { 'v' };
            rows.push_str(&format!("{id},{text},{v}\n"));
        }
        let csv = scratch.path(&format!("{last}.csv"));
        std::fs::write(&csv, rows).expect("a fixture");
        let fixtures = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/budget");
        [csv, format!("{fixtures}/long_text_{last}.parquet")]
    });
    let mut over = Vec::new();
    for (x, y) in [(1, 0), (0, 1), (1, 1)] {
        let pair = [a[x].clone(), b[y].clone()];
        for threads in ["1", "4"] {
            let case = format!("{} {}, t{threads}", pair[0], pair[1]);
            if (x, y) == (1, 1) {
                let args = ["--engine", "auto", "--threads", threads].map(String::from);
                over.extend(climbed(&format!("{case}, auto"), &pair, &args, None));
            }
            let args = ["--engine", "turbo", "--threads", threads].map(String::from);
            over.extend(climbed(&case, &pair, &args, None));
            for memory in (24..=64).step_by(4) {
                refused(&case, &pair, &args, None, memory, &mut over);
            }
        }
    }
    assert!(over.is_empty(), "over budget:\n{}", over.join("\n"));
}

/// A CSV file whose first rows are its shortest, against one like it and
/// against a Parquet one.
#[test]
fn a_text_file_of_short_rows_first_holds_the_budget_it_answers_under() {
    let scratch = Scratch::new("short-first");
    let mut rows: Vec<_> = (0..4_000).map(|id| (id, "x".repeat(8))).collect();
    rows.extend((4_000..4_010).map(|id| (id, "y".repeat(1_000_000))));
    let [a, b] = ['a', 'b'].map(|last| both_formats(&scratch.path(&last.to_string()), &rows, last));
    let mut over = Vec::new();
    for x in [0, 1] {
        let pair = [a[x].clone(), b[0].clone()];
        for threads in ["1", "4"] {
            let case = format!("{} {}, t{threads}", pair[0], pair[1]);
            let args = ["--threads", threads].map(String::from);
            over.extend(climbed(&case, &pair, &args, None));
        }
    }
    assert!(over.is_empty(), "over budget:\n{}", over.join("\n"));
}
