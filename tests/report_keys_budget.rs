//! Under a stated budget (`--memory`), `turbo`'s join chooses each part's
//! least keys for a capped report section with those keys held, and the
//! budget counts that: as many parts as may choose at once, each holding
//! every key it chooses among, whichever parts they are. A run whose budget
//! cannot hold them is refused, naming a `--memory` that does, the same on
//! every run. Before, the keys were not counted, and how many parts held them
//! at once turned on the threads: at four threads this pair answered a
//! budget while holding up to a fifth more than it.

use std::path::{Path, PathBuf};
use std::process::Command;

/// Rows a side: four parts of the join, each of 50,000 rows.
const ROWS: usize = 200_000;

/// The bytes of a key: long, so that the parts' keys outweigh the rows a
/// section shows.
const KEY: usize = 100;

/// `--max-rows`: a part keeps the least 16,384 keys of its rows, choosing
/// among 32,768 at a time.
const SHOWN: usize = 16_383;

/// A pair of `ROWS` rows whose every row changed, keys in a scattered order,
/// in a directory of its own.
fn pair() -> (PathBuf, PathBuf, PathBuf) {
    let dir =
        std::env::temp_dir().join(format!("compara-report-keys-budget-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let (a, b) = (dir.join("a.csv"), dir.join("b.csv"));
    let mut text = [String::from("id,v\n"), String::from("id,v\n")];
    for i in 0..ROWS {
        let key = format!("k{:0width$}", (i * 40_503) % ROWS, width = KEY - 1);
        text[0].push_str(&format!("{key},{i}\n"));
        text[1].push_str(&format!("{key},{}\n", i + 1));
    }
    std::fs::write(&a, &text[0]).expect("a fixture");
    std::fs::write(&b, &text[1]).expect("a fixture");
    (dir, a, b)
}

/// The arguments of a run under `memory`.
fn args(memory: &str) -> Vec<String> {
    [
        "-k",
        "id",
        "--engine",
        "turbo",
        "--threads",
        "4",
        "--max-rows",
        &SHOWN.to_string(),
        "--memory",
        memory,
    ]
    .map(String::from)
    .to_vec()
}

/// The exit code and standard error of `compare` on `a` and `b` under
/// `memory`, with a report written in `dir`.
fn run(dir: &Path, a: &Path, b: &Path, memory: &str) -> (i32, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_compara"))
        .arg("compare")
        .arg(a)
        .arg(b)
        .args(args(memory))
        .arg("-o")
        .arg(dir.join("report.html"))
        .env("COMPARA_CONTAIN", "0")
        .env_remove("COMPARA_MEMORY")
        .env_remove("COMPARA_FUSED_JOIN")
        .output()
        .expect("compara runs");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// The `--memory` value after "give `--memory " in a refusal, in megabytes.
fn named_memory(said: &str) -> Option<u64> {
    let at = said.find("`--memory ")? + "`--memory ".len();
    said[at..]
        .split('`')
        .next()?
        .strip_suffix('M')?
        .parse()
        .ok()
}

#[test]
fn the_join_s_keys_are_counted_in_a_stated_budget() {
    let (dir, a, b) = pair();
    // Refused before the files are read, naming what the run needs besides
    // its report's rows; then, read and joined, refused again, naming what
    // the rows and the join's keys need too.
    let (code, said) = run(&dir, &a, &b, "3M");
    assert_eq!(code, 2, "answered under 3M: {said}");
    let first = named_memory(&said).unwrap_or_else(|| panic!("no --memory named: {said}"));
    let (code, said) = run(&dir, &a, &b, &format!("{first}M"));
    assert_eq!(code, 2, "answered at the first named {first}M: {said}");
    let named = named_memory(&said).unwrap_or_else(|| panic!("no --memory named: {said}"));

    // The four parts each hold the keys of 32,768 rows at once while they
    // choose (a key's bytes, its cell's mark and end); the first name counted
    // only the room the reading leaves (8 B a row of both files) where the
    // join is made. So the second must hold the difference.
    let keys = 4 * 2 * (SHOWN as u64 + 1) * (KEY as u64 + 3);
    let floor_room = 8 * 2 * ROWS as u64;
    assert!(
        (named - first) << 20 >= keys - floor_room,
        "named {named}M after {first}M: the parts' keys take {keys} B at once"
    );

    // The named budget answers, on every run, with the same answer.
    let runs: Vec<(i32, String)> = (0..3)
        .map(|_| run(&dir, &a, &b, &format!("{named}M")))
        .collect();
    assert_eq!(runs[0].0, 1, "at the named {named}M: {}", runs[0].1);
    for again in &runs[1..] {
        assert_eq!(again, &runs[0]);
    }

    // A library call weighs what the command line weighs.
    let mut opt = compara::options::Options::with_key(["id"]);
    opt.engine = "turbo".to_string();
    opt.threads = Some(4);
    opt.max_rows = SHOWN;
    opt.memory = compara::memory::parse_size(&format!("{first}M"));
    let Err(err) = compara::engine::compare(&a, &b, &mut opt) else {
        panic!("answered at {first}M in a library call");
    };
    assert_eq!(named_memory(&format!("{err}")), Some(named), "{err}");

    // Under a heap limit of as much, the join holds its keys within it.
    #[cfg(target_os = "linux")]
    for _ in 0..3 {
        let out = Command::new("sh")
            .arg("-c")
            .arg(format!("ulimit -d {}; exec \"$@\"", named * 1024))
            .arg("sh")
            .arg(env!("CARGO_BIN_EXE_compara"))
            .arg("compare")
            .arg(&a)
            .arg(&b)
            .args(args(&format!("{named}M")))
            .arg("-o")
            .arg(dir.join("limited.html"))
            .env("COMPARA_CONTAIN", "0")
            .env_remove("COMPARA_MEMORY")
            .env_remove("COMPARA_FUSED_JOIN")
            .output()
            .expect("compara runs");
        assert_eq!(
            out.status.code(),
            Some(1),
            "at {named}M under a heap limit of as much: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}
