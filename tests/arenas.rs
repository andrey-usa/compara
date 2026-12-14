//! Under a heap limit, a comparison's threads get an arena each when the
//! limit is at least twice the run's estimated need, and share one below that
//! ([`compara::memory::arenas_for`]). One arena serialises every allocation on
//! its lock, which cost a run far from its limit 1.6 to 2 times its wall time;
//! an arena each needs more room, which a run near its limit does not have.
//!
//! glibc fixes how many arenas there may be when a thread first needs one, so
//! the choice has to be made before the comparison starts its first thread.
//! `arenas_for` keeps one arena when another thread is already running, so a
//! run that reports an arena a thread made its choice on one thread.
//!
//! From the same line, its threads start as without a limit: the look at the
//! room a thread start makes near a limit ([`compara::parallel`]) is for a
//! run that may come near it.
//!
//! Linux with glibc only: elsewhere there are no arenas to choose.

#![cfg(all(target_os = "linux", target_env = "gnu"))]

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

struct Fixture {
    dir: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("compara-arenas-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let mut a = String::from("account_id,txn_id,v\n");
        let mut b = a.clone();
        for i in 0..2000 {
            a.push_str(&format!("A{i},T{i},{i}\n"));
            b.push_str(&format!(
                "A{i},T{i},{}\n",
                if i % 10 == 0 { i + 1 } else { i }
            ));
        }
        std::fs::write(dir.join("a.csv"), a).expect("a.csv");
        std::fs::write(dir.join("b.csv"), b).expect("b.csv");
        Fixture { dir }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.join(name)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// `compare A B` under `ulimit -d KB`, with `COMPARA_PHASES` set: its exit
/// code and the line saying which arenas it chose.
fn run(kb: u64, a: &str, b: &Path, stdin: Option<&Path>) -> (i32, String) {
    let script = format!(
        "ulimit -c 0; ulimit -d {kb}; exec {} compare {a} {} -k account_id,txn_id --threads 1",
        env!("CARGO_BIN_EXE_compara"),
        b.display(),
    );
    let input = match stdin {
        Some(p) => Stdio::from(std::fs::File::open(p).expect("stdin file")),
        None => Stdio::null(),
    };
    let out = Command::new("bash")
        .arg("-c")
        .arg(&script)
        .env("COMPARA_PHASES", "1")
        .env_remove("COMPARA_CONTAIN")
        .stdin(input)
        .output()
        .expect("bash");
    let stderr = String::from_utf8_lossy(&out.stderr);
    let line = stderr
        .lines()
        .find(|l| l.starts_with("malloc arenas:"))
        .unwrap_or_else(|| panic!("no arenas line in: {stderr}"))
        .to_string();
    (out.status.code().unwrap_or(-1), line)
}

#[test]
fn a_comparison_gets_an_arena_a_thread_from_twice_its_need_and_one_below() {
    let f = Fixture::new();
    let (a, b) = (f.path("a.csv"), f.path("b.csv"));
    let a_spec = a.to_string_lossy().into_owned();
    // What the binary counts: `--threads 1`, or the machine's cores if more.
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    let outputs = compara::memory::Outputs {
        report_rows: None,
        export: false,
    };
    let need = compara::memory::estimated_need(
        [&a_spec, &b.to_string_lossy()],
        compara::Engine::Auto,
        threads,
        outputs,
    )
    .expect("an estimate for two local CSV files");
    let line = need * compara::memory::ROOM_FOR_ARENAS;

    // At the line: an arena a thread, chosen while it was the only thread.
    let (code, said) = run(line.div_ceil(1024), &a_spec, &b, None);
    assert_eq!(code, 1, "{said}");
    assert!(said.contains("one a thread (heap limit"), "{said}");
    assert!(
        said.ends_with("; threads start as without a limit"),
        "{said}"
    );

    // A kilobyte under it: one shared by every thread, as a heap limit always gave.
    let (code, said) = run(line / 1024 - 1, &a_spec, &b, None);
    assert_eq!(code, 1, "{said}");
    assert!(
        said.contains("one shared by every thread (heap limit"),
        "{said}"
    );
    assert!(said.contains("under 2x"), "{said}");
    assert!(!said.contains("threads start"), "{said}");

    // Standard input has no size to estimate from: one, however far the limit.
    let (code, said) = run(line.div_ceil(1024) * 4, "-", &b, Some(&a));
    assert_eq!(code, 1, "{said}");
    assert!(
        said.contains("no estimate: an input is standard input"),
        "{said}"
    );
}
