//! A stated budget (`--memory`) counts the rows a report and an export hold,
//! under every engine that holds them.
//!
//! The rows are known only once the inputs are read, so a run whose report
//! would take it past the budget is refused then, naming a budget and a
//! `--max-rows` that hold them; each named value answers. The decision is
//! made from counts -- the bytes the lists hold and what the engine holds of
//! the inputs -- never from what the process holds, so it is the same on every
//! system, on every run, and in a library call. Before, every engine took any
//! budget and held the rows regardless.

use std::fs;
use std::path::PathBuf;
use std::process::Command;

/// Rows a side, every one changed in every cell: a kilobyte a cell, so the
/// report's lists hold about 32 MB, both sides of each changed cell.
const ROWS: usize = 4_000;
const BUDGET: &str = "24M";

struct Pair {
    dir: PathBuf,
}

impl Pair {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "compara-report-budget-{name}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("a scratch directory");
        for (side, fill) in [("a", 'a'), ("b", 'b')] {
            let mut text = String::from("id,v,w,x,y\n");
            for i in 0..ROWS {
                let cell = format!("{i}{}", fill.to_string().repeat(1000));
                text.push_str(&format!("K-{i:05},{cell},{cell},{cell},{cell}\n"));
            }
            fs::write(dir.join(format!("{side}.csv")), text).expect("a fixture");
        }
        Pair { dir }
    }

    fn side(&self, side: &str) -> PathBuf {
        self.dir.join(format!("{side}.csv"))
    }

    /// The exit code and standard error of a comparison with `args` on
    /// `threads` threads, with `env` set.
    fn run_with(
        &self,
        engine: &str,
        threads: &str,
        env: &[(&str, &str)],
        args: &[&str],
    ) -> (i32, String) {
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .arg("compare")
            .arg(self.side("a"))
            .arg(self.side("b"))
            .args(["-k", "id", "--threads", threads, "--engine", engine])
            .args(args)
            .env("COMPARA_CONTAIN", "0")
            .env_remove("COMPARA_MEMORY")
            .envs(env.iter().copied())
            .output()
            .expect("compara runs");
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    }

    fn run(&self, engine: &str, args: &[&str]) -> (i32, String) {
        self.run_with(engine, "1", &[], args)
    }

    fn report(&self) -> String {
        self.dir.join("report.html").to_string_lossy().into_owned()
    }
}

impl Drop for Pair {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// The value after `flag` in a refusal's hint, as `--memory 61M` or
/// `--max-rows 900` has it.
fn named<'a>(said: &'a str, flag: &str) -> Option<&'a str> {
    let at = said.find(&format!("`{flag} "))? + flag.len() + 2;
    said[at..].split('`').next()
}

#[test]
fn a_report_past_a_stated_budget_is_refused_naming_values_that_answer() {
    let pair = Pair::new("report");
    let report = pair.report();
    for engine in ["turbo", "sortmerge", "native"] {
        let (code, said) = pair.run(engine, &["--memory", BUDGET, "-o", &report]);
        assert_eq!(code, 2, "{engine}: {said}");
        assert!(
            said.contains("the report's rows need")
                && said.contains("more than the 24.0 MB budget"),
            "{engine}: {said}"
        );
        // Said as what the options ask for, not as an engine failing.
        assert!(!said.contains("engine failed"), "{engine}: {said}");
        let memory = named(&said, "--memory").unwrap_or_else(|| panic!("{engine}: {said}"));
        let (code, again) = pair.run(engine, &["--memory", memory, "-o", &report]);
        assert_eq!(code, 1, "{engine} at the named --memory {memory}: {again}");
        // `native` holds both files whole, past the budget before any report
        // row, so no number of rows holds it.
        if let Some(rows) = named(&said, "--max-rows") {
            let (code, again) = pair.run(
                engine,
                &["--memory", BUDGET, "--max-rows", rows, "-o", &report],
            );
            assert_eq!(code, 1, "{engine} at the named --max-rows {rows}: {again}");
        } else {
            assert_eq!(engine, "native", "{said}");
        }
    }
}

#[test]
fn the_refusal_is_the_same_on_every_run_and_in_a_library_call() {
    let pair = Pair::new("same");
    let report = pair.report();
    for engine in ["turbo", "sortmerge"] {
        let runs: Vec<(i32, String)> = (0..3)
            .map(|_| pair.run_with(engine, "4", &[], &["--memory", BUDGET, "-o", &report]))
            .collect();
        assert_eq!(runs[0].0, 2, "{engine}: {}", runs[0].1);
        for run in &runs[1..] {
            assert_eq!(run, &runs[0], "{engine}");
        }
        // The same budget given by the environment says how to give it there.
        let (code, said) =
            pair.run_with(engine, "4", &[("COMPARA_MEMORY", BUDGET)], &["-o", &report]);
        assert_eq!(code, 2, "{engine}: {said}");
        let memory = named(&runs[0].1, "--memory").expect("a named --memory");
        assert!(
            said.contains(&format!("`COMPARA_MEMORY={memory}`")),
            "{engine}: {said}"
        );

        // A library call weighs what the command line weighs.
        let mut opt = compara::options::Options::with_key(["id"]);
        opt.engine = engine.to_string();
        opt.threads = Some(4);
        opt.memory = compara::memory::parse_size(BUDGET);
        opt.row_lists = true;
        let Err(err) = compara::engine::compare(&pair.side("a"), &pair.side("b"), &mut opt) else {
            panic!("{engine}: answered in a library call");
        };
        let line = runs[0].1.lines().find(|l| l.starts_with("error:")).unwrap();
        assert_eq!(format!("error: {err}"), line, "{engine}");
    }
}

/// With and without a heap limit, which has the process share one malloc
/// arena: the refusal does not change, because nothing the allocator does
/// is weighed.
#[cfg(target_os = "linux")]
#[test]
fn a_heap_limit_does_not_change_the_refusal() {
    let pair = Pair::new("limit");
    let report = pair.report();
    for threads in ["1", "4"] {
        let (code, free) =
            pair.run_with("turbo", threads, &[], &["--memory", BUDGET, "-o", &report]);
        assert_eq!(code, 2, "{free}");
        let out = Command::new("sh")
            .arg("-c")
            .arg(format!(
                "ulimit -d 1048576; exec {} compare {} {} -k id --threads {threads} --engine turbo \
                 --memory {BUDGET} -o {report}",
                env!("CARGO_BIN_EXE_compara"),
                pair.side("a").display(),
                pair.side("b").display(),
            ))
            .env("COMPARA_CONTAIN", "0")
            .env_remove("COMPARA_MEMORY")
            .output()
            .expect("compara runs");
        assert_eq!(out.status.code(), Some(2));
        assert_eq!(
            String::from_utf8_lossy(&out.stderr),
            free,
            "--threads {threads}"
        );
    }
}

#[test]
fn an_export_alone_answers_where_its_rows_fit() {
    let pair = Pair::new("export");
    for engine in ["turbo", "sortmerge"] {
        let dir = pair.dir.join(format!("export-{engine}"));
        let dest = dir.to_string_lossy().into_owned();
        let (code, said) = pair.run(engine, &["--memory", BUDGET, "--export-dir", &dest]);
        assert_eq!(code, 1, "{engine}: {said}");
        let changed = fs::read_to_string(dir.join("changed.csv")).expect("changed.csv");
        assert_eq!(changed.lines().count(), ROWS + 1, "{engine}");
    }
}

#[test]
fn without_a_budget_nothing_is_weighed() {
    let pair = Pair::new("free");
    let report = pair.report();
    for engine in ["turbo", "sortmerge", "native"] {
        let (code, said) = pair.run(engine, &["-o", &report]);
        assert_eq!(code, 1, "{engine}: {said}");
    }
}
