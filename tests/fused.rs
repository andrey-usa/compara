//! The fused join: A's sweep joins each row while its pages are hot.
//!
//! Production takes this path once the input is past half the memory the
//! machine has available, or for a large pair read from disk, so most tests
//! force it with `COMPARA_FUSED_JOIN=1`; a few reach it the way production
//! does, from a pair dropped from the page cache with the floor that plan asks
//! from lowered (`COMPARA_COLD_FLOOR`). The env var is process-global and the tests run as
//! parallel threads, so every test that touches it holds the mutex below while
//! the var is set: a leaked `=1` would flip the path under the OOM tests, whose
//! allocation expectations assume the ordinary sweep.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use compara::gendata::{Compression, Format, generate_as};

fn fixture_id() -> u32 {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

const BIN: &str = env!("CARGO_BIN_EXE_compara");

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Fixture {
        Fixture::rows(20_000)
    }

    fn rows(rows: i64) -> Fixture {
        let dir = std::env::temp_dir().join(format!(
            "compara-fused-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        fs::create_dir_all(&dir).expect("a temp directory");
        generate_as(
            rows,
            &dir.join("a.csv"),
            &dir.join("b.csv"),
            7,
            Format::Csv,
            Compression::None,
        )
        .expect("the generator");
        Fixture(dir)
    }

    /// Many duplicate keys whose later rows are changed, removed, and matched:
    /// the later-duplicate subtraction has to take back exactly what the sweep
    /// added.
    fn with_duplicates() -> Fixture {
        let dir = std::env::temp_dir().join(format!(
            "compara-fused-dup-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        fs::create_dir_all(&dir).expect("a temp directory");
        let mut a = String::from("id,v\n");
        let mut b = String::from("id,v\n");
        for i in 0..10_000 {
            a.push_str(&format!("{i},a{i}\n"));
            // Even keys change, odd keys match; keys >= 9000 are A-only.
            let bv = if i >= 9000 {
                String::new()
            } else if i % 2 == 0 {
                format!("b{i}\n")
            } else {
                format!("a{i}\n")
            };
            if !bv.is_empty() {
                b.push_str(&format!("{i},{bv}"));
            }
        }
        // Later duplicates: changed, matched, and removed rows.
        for i in 0..500 {
            a.push_str(&format!("{i},dup{i}\n"));
        }
        for i in 9500..10_000 {
            b.push_str(&format!("{i},extra{i}\n"));
        }
        fs::write(dir.join("a.csv"), a).expect("a.csv");
        fs::write(dir.join("b.csv"), b).expect("b.csv");
        Fixture(dir)
    }

    /// Quoted fields with embedded newlines: the split guess fails and the
    /// sink resets, so the fused parts must come out empty before the retry.
    fn with_quotes() -> Fixture {
        let dir = std::env::temp_dir().join(format!(
            "compara-fused-q-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        fs::create_dir_all(&dir).expect("a temp directory");
        let mut a = String::from("id,v\n");
        let mut b = String::from("id,v\n");
        for i in 0..8000 {
            a.push_str(&format!("{i},\"line1\nline2-{i}\"\n"));
            b.push_str(&format!("{i},\"line1\nlineX-{i}\"\n"));
        }
        fs::write(dir.join("a.csv"), a).expect("a.csv");
        fs::write(dir.join("b.csv"), b).expect("b.csv");
        Fixture(dir)
    }

    fn with_ndjson() -> Fixture {
        let dir = std::env::temp_dir().join(format!(
            "compara-fused-j-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        fs::create_dir_all(&dir).expect("a temp directory");
        let mut a = String::new();
        let mut b = String::new();
        for i in 0..6000 {
            a.push_str(&format!("{{\"id\":{i},\"v\":\"a{i}\"}}\n"));
            b.push_str(&format!(
                "{{\"id\":{i},\"v\":\"{}\"}}\n",
                if i % 3 == 0 {
                    format!("c{i}")
                } else {
                    format!("a{i}")
                }
            ));
        }
        for i in 0..200 {
            a.push_str(&format!("{{\"id\":{i},\"v\":\"dup{i}\"}}\n"));
        }
        fs::write(dir.join("a.json"), a).expect("a.json");
        fs::write(dir.join("b.json"), b).expect("b.json");
        Fixture(dir)
    }

    /// The key and the compared column named with escapes in A, as Python's
    /// `json.dumps` writes a non-ASCII name, and plainly in B.
    fn with_escaped_names() -> Fixture {
        let dir = std::env::temp_dir().join(format!(
            "compara-fused-esc-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        fs::create_dir_all(&dir).expect("a temp directory");
        let mut a = String::new();
        let mut b = String::new();
        for i in 0..6000 {
            a.push_str(&format!("{{\"cl\\u00e9\":{i},\"v\\u00e9\":\"a{i}\"}}\n"));
            let v = if i % 3 == 0 { "c" } else { "a" };
            b.push_str(&format!("{{\"cl\u{e9}\":{i},\"v\u{e9}\":\"{v}{i}\"}}\n"));
        }
        fs::write(dir.join("a.json"), a).expect("a.json");
        fs::write(dir.join("b.json"), b).expect("b.json");
        Fixture(dir)
    }

    /// Names repeated in an object: A names every 4th row's key twice, the
    /// first wrongly, and B ends every 3rd row's `v` with a `null` after the
    /// changed value, so the last value of each name is the same on both
    /// sides. `c.json` is A with one name in Latin-1.
    fn with_repeated_names() -> Fixture {
        let dir = std::env::temp_dir().join(format!(
            "compara-fused-rep-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        fs::create_dir_all(&dir).expect("a temp directory");
        let mut a = String::new();
        let mut b = String::new();
        for i in 0..6000 {
            let k = if i % 4 == 0 { "\"id\":-1," } else { "" };
            let v = if i % 3 == 0 {
                "\"v\":null"
            } else {
                "\"v\":null,\"v\":\"a\""
            };
            a.push_str(&format!("{{{k}\"v\":\"x\",{v},\"id\":{i}}}\n"));
            let v = if i % 3 == 0 {
                "\"v\":\"b\",\"v\":null"
            } else {
                "\"v\":\"a\""
            };
            b.push_str(&format!("{{\"id\":{i},{v}}}\n"));
        }
        let mut c = a.clone().into_bytes();
        c.extend_from_slice(b"{\"id\":6000,\"v\xe9\":\"a\"}\n");
        fs::write(dir.join("a.json"), a).expect("a.json");
        fs::write(dir.join("b.json"), b).expect("b.json");
        fs::write(dir.join("c.json"), c).expect("c.json");
        Fixture(dir)
    }

    /// Past the chunking threshold, so four threads sweep four chunks, with a
    /// repeat after every third key: changed, and removed where the key is
    /// missing from B. Each part's first picks include repeats, so the report's
    /// lists need the repeats dropped, the places they held refilled, and the
    /// rows of every chunk after the first numbered past the ones before it.
    fn with_early_repeats() -> Fixture {
        let dir = std::env::temp_dir().join(format!(
            "compara-fused-lists-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        fs::create_dir_all(&dir).expect("a temp directory");
        let mut a = String::from("id,v,w\n");
        let mut b = String::from("id,v,w\n");
        for i in 0..300_000 {
            a.push_str(&format!("{i},a{i},x\n"));
            if i % 3 == 0 {
                a.push_str(&format!("{i},rep{i},y\n"));
            }
            if i % 7 != 0 {
                let v = if i % 2 == 0 { 'b' } else { 'a' };
                b.push_str(&format!("{i},{v}{i},x\n"));
            }
        }
        for i in 300_000..300_050 {
            b.push_str(&format!("{i},n,x\n"));
        }
        fs::write(dir.join("a.csv"), a).expect("a.csv");
        fs::write(dir.join("b.csv"), b).expect("b.csv");
        Fixture(dir)
    }

    /// Past the chunking threshold, with B's added rows interleaved among the
    /// rows A has -- one after every five hundredth -- rather than at the end:
    /// the sweep keeps the rows its matches skip over, and these are them.
    fn with_interleaved_additions() -> Fixture {
        let dir = std::env::temp_dir().join(format!(
            "compara-fused-added-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        fs::create_dir_all(&dir).expect("a temp directory");
        let mut a = String::from("id,v,w\n");
        let mut b = String::from("id,v,w\n");
        for i in 0..300_000 {
            let k = 2 * i;
            a.push_str(&format!("{k},a{k},x\n"));
            if i % 997 == 5 {
                a.push_str(&format!("{k},rep{k},y\n"));
            }
            if i % 1000 != 7 {
                let v = if i % 17 == 0 { 'b' } else { 'a' };
                b.push_str(&format!("{k},{v}{k},x\n"));
            }
            if i % 500 == 3 {
                b.push_str(&format!("{},new{},z\n", k + 1, k + 1));
            }
        }
        fs::write(dir.join("a.csv"), a).expect("a.csv");
        fs::write(dir.join("b.csv"), b).expect("b.csv");
        Fixture(dir)
    }

    /// The same 20,000-row pair as CSV and as Parquet, so either file can be
    /// given as either format.
    fn with_parquet() -> Fixture {
        let fx = Fixture::new();
        generate_as(
            20_000,
            &fx.path("a.parquet"),
            &fx.path("b.parquet"),
            7,
            Format::Parquet,
            Compression::None,
        )
        .expect("the generator");
        fx
    }

    /// Rows whose quoted field spans two lines, the second of which reads as
    /// a row keyed 999999 to a sweep that starts on it; that key's only real
    /// row is in B. About 5 MB a side, so a sweep on several threads guesses
    /// where its chunks start, and some guesses land inside a field. With
    /// `stray`, a quote that is content (`5" nail`) comes first, so the
    /// starts counted by quote parity are wrong too.
    fn with_a_key_inside_quotes(stray: bool) -> Fixture {
        let dir = std::env::temp_dir().join(format!(
            "compara-fused-k-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        fs::create_dir_all(&dir).expect("a temp directory");
        let mut a = String::from("id,v\n");
        if stray {
            a.push_str("-1,5\" nail\n");
        }
        for i in 0..200_000 {
            a.push_str(&format!("{i},\"text {i}\n999999,z\"\n"));
        }
        let b = format!("{a}999999,q\n");
        fs::write(dir.join("a.csv"), a).expect("a.csv");
        fs::write(dir.join("b.csv"), b).expect("b.csv");
        Fixture(dir)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Runs the binary in `dir`; `fused` sets `COMPARA_FUSED_JOIN=1`.
///
/// The variable is set on the child alone, not on this process, whose
/// environment every test thread shares: what makes `set_var` unsafe.
fn run(dir: &Path, args: &[&str], fused: bool) -> (i32, String, String) {
    let mut command = Command::new(BIN);
    command.current_dir(dir).args(args);
    if fused {
        command.env("COMPARA_FUSED_JOIN", "1");
    }
    let out = command.output().expect("the binary");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// The counts line without its trailing `| turbo 0.123s`, which is a clock.
fn counts(stdout: &str) -> String {
    let line = stdout.lines().next().unwrap_or_default();
    match line.rfind('|') {
        Some(at) => line[..at].trim_end().to_string(),
        None => line.to_string(),
    }
}

#[test]
fn fused_summary_counts_match_the_ordinary_join() {
    let fx = Fixture::new();
    let args = [
        "compare",
        "a.csv",
        "b.csv",
        "-k",
        "account_id,txn_id",
        "--summary",
    ];
    let (code, out, err) = run(&fx.0, &args, false);
    let (fcode, fout, ferr) = run(&fx.0, &args, true);
    assert_eq!(fcode, code, "fused run failed: {ferr}");
    assert_eq!(counts(&fout), counts(&out), "fused --summary disagrees");
    let _ = err;
}

#[test]
fn fused_report_runs_the_agreement_check_and_matches() {
    let fx = Fixture::new();
    // The report needs the row lists, so the forced fused run also runs the
    // ordinary join and asserts the two sets of counts agree.
    let args = [
        "compare",
        "a.csv",
        "b.csv",
        "-k",
        "account_id,txn_id",
        "--json",
        "fused.json",
        "-o",
        "fused.html",
        "--no-compress",
    ];
    let (code, out, err) = run(&fx.0, &args, false);
    let (fcode, fout, ferr) = run(&fx.0, &args, true);
    assert_eq!(fcode, code, "fused report run failed: {ferr}");
    assert_eq!(counts(&fout), counts(&out), "fused report counts disagree");
    let plain: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(fx.path("fused.json")).expect("fused.json"))
            .expect("json");
    let _ = (err, plain);
}

/// The fused join lets go of each file's pages once read (on Linux), and
/// reads some of them back: B's rows for the join, the insertion's proofs,
/// the report's rows, and the ordinary join the forced path checks itself
/// against. 100,000 rows is about 18 MB a file, so one sweep thread releases
/// what it has read twice before its end, and B's counts release blocks.
#[test]
fn a_pair_released_as_it_is_read_gives_the_ordinary_answer() {
    let fx = Fixture::rows(100_000);
    let json = |name: &str| -> serde_json::Value {
        let mut v: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(fx.path(name)).expect("the json"))
                .expect("json");
        let meta = v["meta"].as_object_mut().expect("meta");
        meta.remove("seconds");
        meta.remove("generated");
        v
    };
    for threads in ["1", "4"] {
        let args = |out: &'static str, report: &'static str| {
            [
                "compare",
                "a.csv",
                "b.csv",
                "-k",
                "account_id,txn_id",
                "-i",
                "updated_at",
                "--threads",
                threads,
                "--json",
                out,
                "-o",
                report,
                "--no-compress",
            ]
        };
        let (code, _, err) = run(&fx.0, &args("plain.json", "plain.html"), false);
        assert!(code <= 1, "ordinary run failed: {err}");
        let (fcode, _, ferr) = run(&fx.0, &args("fused.json", "fused.html"), true);
        assert_eq!(fcode, code, "fused run at {threads} threads failed: {ferr}");
        assert_eq!(
            json("fused.json"),
            json("plain.json"),
            "at {threads} threads"
        );
        assert_eq!(
            report_payload(&fx.path("fused.html")),
            report_payload(&fx.path("plain.html")),
            "the report's rows at {threads} threads"
        );
    }
}

#[test]
fn fused_later_duplicates_subtract_exactly() {
    let fx = Fixture::with_duplicates();
    let args = ["compare", "a.csv", "b.csv", "-k", "id", "--summary"];
    let (code, out, _) = run(&fx.0, &args, false);
    let (fcode, fout, ferr) = run(&fx.0, &args, true);
    assert_eq!(fcode, code, "fused run failed: {ferr}");
    assert_eq!(
        counts(&fout),
        counts(&out),
        "later-duplicate subtraction is off"
    );
    assert!(
        counts(&fout).contains("duplicate keys A 500"),
        "the fixture lost its duplicates: {}",
        counts(&fout)
    );
}

/// A row may leave its empty last cell out, or have an empty one more: it is the same
/// row then, though its line is another, in whichever file it stands.
#[test]
fn fused_repeated_rows_may_leave_out_an_empty_last_cell() {
    let fx = Fixture::rows(1);
    fs::write(fx.path("full.csv"), "id,v,w\n1,a,\n1,b,\n2,c,3\n").unwrap();
    for ragged in ["1,b\n1,a\n2,c,3\n", "1,b,,\n1,a,\n2,c,3\n"] {
        fs::write(fx.path("ragged.csv"), format!("id,v,w\n{ragged}")).unwrap();
        for pair in [["full.csv", "ragged.csv"], ["ragged.csv", "full.csv"]] {
            let args = ["compare", pair[0], pair[1], "-k", "id", "--summary"];
            for fused in [false, true] {
                let (code, out, err) = run(&fx.0, &args, fused);
                assert_eq!(code, 0, "{pair:?}, fused {fused}, {ragged:?}: {out}{err}");
            }
        }
    }
}

#[test]
fn fused_quoted_splits_reset_cleanly() {
    let fx = Fixture::with_quotes();
    let args = ["compare", "a.csv", "b.csv", "-k", "id", "--summary"];
    let (code, out, _) = run(&fx.0, &args, false);
    let (fcode, fout, ferr) = run(&fx.0, &args, true);
    assert_eq!(fcode, code, "fused run failed: {ferr}");
    assert_eq!(
        counts(&fout),
        counts(&out),
        "a wrong split guess leaked joined rows"
    );
}

#[test]
fn fused_ndjson_counts_match() {
    let fx = Fixture::with_ndjson();
    let args = ["compare", "a.json", "b.json", "-k", "id", "--summary"];
    let (code, out, _) = run(&fx.0, &args, false);
    let (fcode, fout, ferr) = run(&fx.0, &args, true);
    assert_eq!(fcode, code, "fused run failed: {ferr}");
    assert_eq!(counts(&fout), counts(&out), "fused ndjson disagrees");
}

#[test]
fn fused_ndjson_reads_a_name_by_what_its_escapes_spell() {
    let fx = Fixture::with_escaped_names();
    let args = ["compare", "a.json", "b.json", "-k", "cl\u{e9}", "--summary"];
    let (code, out, err) = run(&fx.0, &args, false);
    assert_eq!(code, 1, "{err}");
    assert!(
        counts(&out).contains("matched 6,000 (changed 2,000) | added 0 | removed 0"),
        "{out}"
    );
    let (fcode, fout, ferr) = run(&fx.0, &args, true);
    assert_eq!(fcode, code, "fused run failed: {ferr}");
    assert_eq!(counts(&fout), counts(&out), "fused ndjson disagrees");
}

#[test]
fn fused_ndjson_takes_a_repeated_name_s_last_value() {
    let fx = Fixture::with_repeated_names();
    for threads in ["1", "2", "4"] {
        let args = [
            "compare",
            "a.json",
            "b.json",
            "-k",
            "id",
            "--summary",
            "--threads",
            threads,
        ];
        let (code, out, err) = run(&fx.0, &args, false);
        assert_eq!(code, 0, "{err}");
        assert!(
            counts(&out).contains("matched 6,000 (changed 0) | added 0 | removed 0"),
            "{out}"
        );
        let (fcode, fout, ferr) = run(&fx.0, &args, true);
        assert_eq!(fcode, code, "fused run failed: {ferr}");
        assert_eq!(counts(&fout), counts(&out), "fused ndjson disagrees");
    }
    // A name that is not UTF-8: exit 2, with the line and the way out.
    for fused in [false, true] {
        let args = ["compare", "c.json", "b.json", "-k", "id"];
        let (code, out, err) = run(&fx.0, &args, fused);
        assert_eq!(code, 2, "{out}{err}");
        assert!(
            err.contains("c.json: line 6001: the member name \"v\\xE9\" is not UTF-8")
                && err.contains("iconv"),
            "{err}"
        );
    }
}

#[test]
fn fused_thread_counts_agree() {
    let fx = Fixture::with_duplicates();
    let mut expected = String::new();
    let mut expected_code = 0;
    for threads in ["1", "2", "4"] {
        let args = [
            "compare",
            "a.csv",
            "b.csv",
            "-k",
            "id",
            "--summary",
            "--threads",
            threads,
        ];
        let (code, out, err) = run(&fx.0, &args, true);
        if expected.is_empty() {
            expected = counts(&out);
            expected_code = code;
        } else {
            assert_eq!(
                code, expected_code,
                "thread count changed the outcome: {err}"
            );
            assert_eq!(counts(&out), expected, "thread count changed the counts");
        }
    }
}

#[test]
fn normalisation_still_takes_the_ordinary_path() {
    let fx = Fixture::new();
    let args = [
        "compare",
        "a.csv",
        "b.csv",
        "-k",
        "account_id,txn_id",
        "--summary",
        "--ignore-case",
    ];
    let (code, out, _) = run(&fx.0, &args, false);
    // Fused is refused under normalisation; the run must still agree.
    let (fcode, fout, ferr) = run(&fx.0, &args, true);
    assert_eq!(fcode, code, "run failed: {ferr}");
    assert_eq!(counts(&fout), counts(&out));
}

#[test]
fn fused_row_lists_match_the_ordinary_join() {
    let fx = Fixture::with_early_repeats();
    // Forced, the run also joins after the sweep and fails unless the report's
    // rows agree: the caps cut inside the first part (10), past it (50000,
    // the default), and past every list (200000).
    for threads in ["1", "4"] {
        for max_rows in ["10", "50000", "200000"] {
            let args = [
                "compare",
                "a.csv",
                "b.csv",
                "-k",
                "id",
                "--threads",
                threads,
                "--max-rows",
                max_rows,
                "-o",
                "report.html",
            ];
            let (code, out, _) = run(&fx.0, &args, false);
            let (fcode, fout, ferr) = run(&fx.0, &args, true);
            assert_eq!(
                fcode, code,
                "fused lists, --threads {threads} --max-rows {max_rows}: {ferr}"
            );
            assert_eq!(counts(&fout), counts(&out));
        }
    }
}

#[test]
fn fused_kept_added_rows_match_the_ordinary_join() {
    let fx = Fixture::with_interleaved_additions();
    // Forced, the run fails unless every row of the report -- the added ones
    // decoded from what the sweep kept -- agrees with the join after it.
    for threads in ["1", "4"] {
        for max_rows in ["10", "50000"] {
            let args = [
                "compare",
                "a.csv",
                "b.csv",
                "-k",
                "id",
                "--threads",
                threads,
                "--max-rows",
                max_rows,
                "-o",
                "report.html",
            ];
            let (code, out, _) = run(&fx.0, &args, false);
            let (fcode, fout, ferr) = run(&fx.0, &args, true);
            assert_eq!(
                fcode, code,
                "kept added rows, --threads {threads} --max-rows {max_rows}: {ferr}"
            );
            assert_eq!(counts(&fout), counts(&out));
        }
    }
}

/// Runs the binary in `dir` with `env` added to its environment only -- not
/// this process's, which the other tests share.
fn run_with(dir: &Path, args: &[&str], env: &[(&str, &str)]) -> (i32, String, String) {
    let out = Command::new(BIN)
        .current_dir(dir)
        .args(args)
        .env_remove("COMPARA_FUSED_JOIN")
        .env_remove("COMPARA_NARROW_HASH")
        .env_remove("COMPARA_MEMORY")
        .env_remove("COMPARA_PHASES")
        .env_remove("COMPARA_STREAM_CHUNK")
        .env_remove("COMPARA_COLD_FLOOR")
        .envs(env.iter().copied())
        .output()
        .expect("the binary");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// The report's data, without what differs between two runs of the same
/// comparison: the clock, and the time it was made.
fn report_payload(path: &Path) -> String {
    let html = fs::read_to_string(path).expect("the report");
    let open = "<script id=\"payload\" type=\"application/json\">";
    let start = html.find(open).expect("a plain payload") + open.len();
    let end = start + html[start..].find("</script>").expect("the payload's end");
    let mut doc: serde_json::Value = serde_json::from_str(&html[start..end]).expect("json");
    if let Some(meta) = doc.get_mut("meta").and_then(|m| m.as_object_mut()) {
        meta.remove("generated");
        meta.remove("seconds");
    }
    doc.to_string()
}

#[test]
fn a_chunk_guessed_inside_a_quoted_field_hides_no_row_of_b() {
    // A's sweep guesses its chunks' starts and joins each row into B as it
    // goes; a start guessed inside a quoted field reads the field's second
    // line as a row keyed 999999, which matches B's only row with that key.
    // The guess is found wrong and A swept again from counted starts, and
    // nothing the wrong sweep marked in B may outlive it: B's row is still
    // added, in the count and in the report's rows, by the plan a pair read
    // from disk takes and by the forced one, which also checks itself against
    // the ordinary join. A stray quote makes the counted starts wrong as well,
    // and the file is then swept whole, after a second undo.
    for (stray, threads) in [
        (false, "3"),
        (false, "4"),
        (false, "8"),
        (true, "4"),
        (true, "8"),
    ] {
        let fx = Fixture::with_a_key_inside_quotes(stray);
        let args = [
            "compare",
            "a.csv",
            "b.csv",
            "-k",
            "id",
            "--threads",
            threads,
            "--no-compress",
            "-o",
            "report.html",
        ];
        let (code, out, err) = run_with(&fx.0, &args, &[]);
        assert_eq!(
            code, 1,
            "ordinary run, stray {stray}, --threads {threads}: {err}"
        );
        assert!(
            counts(&out).contains("added 1"),
            "ordinary run, stray {stray}, --threads {threads}: {}",
            counts(&out)
        );
        let ordinary = report_payload(&fx.path("report.html"));
        for (how, cold, env) in [
            ("read from disk", true, &[("COMPARA_PHASES", "1")][..]),
            (
                "forced",
                false,
                &[("COMPARA_PHASES", "1"), ("COMPARA_FUSED_JOIN", "1")][..],
            ),
            (
                "read from disk, indexed as read in 64 KB chunks",
                true,
                &[("COMPARA_PHASES", "1"), ("COMPARA_STREAM_CHUNK", "65536")][..],
            ),
        ] {
            let (fcode, fout, ferr) = if cold {
                let Some(env) = from_disk(&fx, env) else {
                    continue;
                };
                run_with(&fx.0, &args, &env)
            } else {
                run_with(&fx.0, &args, env)
            };
            assert_eq!(fcode, code, "{how}, --threads {threads}: {ferr}");
            assert!(
                ferr.contains("fused join"),
                "{how}, stray {stray}, --threads {threads} did not take the fused join:\n{ferr}"
            );
            assert_eq!(counts(&fout), counts(&out), "{how}, --threads {threads}");
            assert_eq!(
                report_payload(&fx.path("report.html")),
                ordinary,
                "{how}, stray {stray}, --threads {threads}: the report's rows"
            );
        }
    }
}

#[test]
fn the_insertion_trailing_the_sweep_gives_the_ordinary_answer() {
    // Chunks of 4 KB, so these small files are swept in many: each side's
    // rows are inserted as the chunks come in, behind the sweep. Forced, the
    // run also joins after the sweep and fails unless every row agrees; the
    // report must be the ordinary join's too. Quoted fields across lines put
    // a chunk's guessed start inside a row, and that side is indexed as
    // before instead.
    let fixtures = [
        (Fixture::new(), "account_id,txn_id", true),
        (Fixture::with_duplicates(), "id", true),
        (Fixture::with_early_repeats(), "id", true),
        (Fixture::with_interleaved_additions(), "id", true),
        (Fixture::with_quotes(), "id", false),
    ];
    for (fx, key, streams) in fixtures {
        for threads in ["1", "4"] {
            let args = [
                "compare",
                "a.csv",
                "b.csv",
                "-k",
                key,
                "--threads",
                threads,
                "--max-rows",
                "1000",
                "--no-compress",
                "-o",
                "report.html",
            ];
            let (code, out, err) = run_with(&fx.0, &args, &[]);
            assert!(code == 0 || code == 1, "ordinary run failed: {err}");
            let ordinary = report_payload(&fx.path("report.html"));
            let (scode, sout, serr) = run_with(
                &fx.0,
                &args,
                &[
                    ("COMPARA_FUSED_JOIN", "1"),
                    ("COMPARA_STREAM_CHUNK", "4096"),
                    ("COMPARA_PHASES", "1"),
                ],
            );
            assert_eq!(scode, code, "key {key}, --threads {threads}: {serr}");
            assert_eq!(
                counts(&sout),
                counts(&out),
                "key {key}, --threads {threads}"
            );
            assert_eq!(
                report_payload(&fx.path("report.html")),
                ordinary,
                "key {key}, --threads {threads}"
            );
            for side in ["A", "B"] {
                let streamed = serr.contains(&format!("{side} sweep + index insert (streamed)"));
                assert_eq!(
                    streamed, streams,
                    "key {key}, --threads {threads}, side {side}:\n{serr}"
                );
            }
        }
    }
}

#[test]
fn rows_left_to_the_groups_of_repeated_keys_give_the_ordinary_answer() {
    // Where many of B's rows repeat a key the sweep of A does not join the rows
    // of such a key: they are compared as groups after it. The counts and every
    // row of the report are the ordinary join's, wherever the key repeats, with
    // the lists cut inside a chunk, and with hashes that keys share: a row is
    // left out by its key and not by its hash.
    let row = |i: usize, keys: usize, side: usize| {
        let key = i * 7_919 % keys;
        let cell = i * (31 + side) % 11;
        // A key that its first bytes do not show: quoted, or past them.
        match key % 5 {
            0 => format!("\"k,{key}\",{cell}\n"),
            1 => format!("{}{key},{cell}\n", "long".repeat(18)),
            _ => format!("k{key},{cell}\n"),
        }
    };
    let fx = Fixture::new();
    let write = |name: &str, keys: usize, side: usize, but: usize| {
        let mut text = String::from("id,v\n");
        // Every `but`th key on its first row alone.
        let kept = |i: &usize| *i < keys || !(i * 7_919 % keys).is_multiple_of(but);
        let rows = (0..6_000).filter(kept);
        rows.for_each(|i| text.push_str(&row(i, keys, side)));
        fs::write(fx.path(name), text).expect("a file");
    };
    // Keys of A and of B, on 6,000 rows each: many rows a key in both, in B
    // alone, in A alone; in a quarter of B's, so that most rows are joined; and
    // in A for keys that B has once, beside others that B repeats: a part's
    // list then holds rows to be dropped, and is made again without them.
    for (in_a, in_b, but) in [
        (120, 100, 6_000),
        (6_000, 300, 6_000),
        (300, 6_000, 6_000),
        (6_000, 4_500, 6_000),
        (3_000, 3_000, 2),
        (1_000, 1_000, 3),
    ] {
        write("a.csv", in_a, 0, 6_000);
        write("b.csv", in_b, 1, but);
        for (threads, max_rows, narrow) in [
            ("1", "50000", None),
            ("4", "50000", Some("10")),
            ("4", "20", None),
            ("4", "20", Some("12")),
        ] {
            let args = [
                "compare",
                "a.csv",
                "b.csv",
                "-k",
                "id",
                "--threads",
                threads,
                "--max-rows",
                max_rows,
                "--no-compress",
                "-o",
                "report.html",
            ];
            let case =
                format!("{in_a}, {in_b} by {but} keys, --threads {threads}, {max_rows} {narrow:?}");
            let (code, out, err) = run_with(&fx.0, &args, &[]);
            assert_eq!(code, 1, "{case}: {err}");
            let ordinary = report_payload(&fx.path("report.html"));
            let mut env = vec![
                ("COMPARA_FUSED_JOIN", "1"),
                ("COMPARA_STREAM_CHUNK", "9000"),
            ];
            env.extend(narrow.map(|bits| ("COMPARA_NARROW_HASH", bits)));
            let (fcode, fout, ferr) = run_with(&fx.0, &args, &env);
            assert_eq!(fcode, code, "{case}: {ferr}");
            assert_eq!(counts(&fout), counts(&out), "{case}");
            let fused = report_payload(&fx.path("report.html"));
            assert_eq!(fused, ordinary, "another report, {case}");
        }
    }
}

#[test]
fn rows_strewn_over_both_files_pair_off_by_notes_of_their_lines() {
    // 600 keys of 40 rows, each file in an order of its own: every line is asked
    // for by its key, far from the one before. Then both files' lines are hashed
    // in file order first, and the groups read those notes. A note that is not its
    // row's makes two rows that are the same look unlike: what differs is known
    // here, and is what a run under a budget says, which makes no notes. Where
    // both files hold their rows by key, notes would save nothing and none are made.
    const KEYS: usize = 600;
    const ROWS: usize = KEYS * 40;
    // Notes pay where most keys differ, by rows that are met early: then few lines
    // are read after their hashes. Of the other keys a wrong note would be seen.
    let differs = |key: usize| key % 4 != 3;
    let fewer = |key: usize| key % 50 == 11;
    let row = |row: usize, in_b: bool| {
        let (key, n) = (row / 40, row % 40);
        // Each row is there twice.
        let name = match row % 5 {
            // A quote that only the parser reads, which B doubles inside two more.
            0 if in_b => format!("\"{}\"\" pipe\"", n % 20),
            0 => format!("{}\" pipe", n % 20),
            1 => format!("\"{}, of {key}\"", n % 20),
            2 if in_b => format!("\"{}\"", n % 20),
            _ => format!("{}", n % 20),
        };
        let changed = in_b && differs(key) && n % 2 == 1;
        let end = if in_b && row % 3 == 0 { "\r\n" } else { "\n" };
        format!("k{key},{name},{}{end}", if changed { "new" } else { "old" })
    };
    let fx = Fixture::new();
    let write = |name: &str, step: usize, in_b: bool| {
        let rows = (0..ROWS).map(|i| i * step % ROWS);
        let kept = rows.filter(|row| !(in_b && row % 40 == 30 && fewer(row / 40)));
        let text = kept.fold("id,name,v\n".to_string(), |text, at| text + &row(at, in_b));
        fs::write(fx.path(name), text).expect("a file");
    };
    write("a.csv", 7_919, false);
    write("b.csv", 104_729, true);
    write("by-key-a.csv", 1, false);
    write("by-key-b.csv", 1, true);

    let changed = (0..KEYS).filter(|&key| differs(key) || fewer(key)).count();
    let line = format!("matched {KEYS} (changed {changed}, {changed} of them repeated keys)");
    let answer = |files: [&str; 2], more: &[&str], fused: &str, noted: bool| {
        let args = ["compare", files[0], files[1], "-k", "id", "--no-compress"];
        let args = [&args[..], &["-o", "report.html"], more].concat();
        let env = [("COMPARA_FUSED_JOIN", fused), ("COMPARA_PHASES", "1")];
        let (code, out, err) = run_with(&fx.0, &args, &env);
        let case = format!("{args:?}, fused {fused}");
        assert_eq!(code, 1, "{case}: {err}");
        assert!(out.contains(&line), "{case}: {out}");
        assert_eq!(err.contains("repeated keys' lines"), noted, "{case}: {err}");
        report_payload(&fx.path("report.html"))
    };
    let strewn = ["a.csv", "b.csv"];
    for threads in ["1", "4"] {
        let without = answer(
            strewn,
            &["--threads", threads, "--memory", "1G"],
            "0",
            false,
        );
        for fused in ["0", "1"] {
            let noted = answer(strewn, &["--threads", threads], fused, true);
            // Not by assert_eq!, which would print both reports.
            assert!(noted == without, "--threads {threads}, fused {fused}");
        }
    }
    answer(["by-key-a.csv", "by-key-b.csv"], &[], "0", false);
}

#[test]
fn keys_that_share_a_hash_are_told_apart() {
    // Narrowed to so few bits, a hash is shared by five to ten keys that
    // differ, which whole hashes do about never: the insertion, the probe and
    // the groups of repeated rows must read the keys, in the ordinary join and
    // in the one inside the sweep. The counts, the duplicate sections and
    // every row of the report are those of whole hashes. Fewer bits for the
    // larger pair show no more and take minutes: every probe walks past them.
    for (fx, bits) in [
        (Fixture::with_duplicates(), "10"),
        (Fixture::with_early_repeats(), "16"),
    ] {
        for fused in ["0", "1"] {
            for threads in ["1", "4"] {
                let args = [
                    "compare",
                    "a.csv",
                    "b.csv",
                    "-k",
                    "id",
                    "--threads",
                    threads,
                    "--max-rows",
                    "1000",
                    "--no-compress",
                    "-o",
                    "report.html",
                ];
                let join = ("COMPARA_FUSED_JOIN", fused);
                let (code, out, err) = run_with(&fx.0, &args, &[join]);
                assert!(code == 0 || code == 1, "whole hashes: {err}");
                let whole = report_payload(&fx.path("report.html"));
                let narrow = [join, ("COMPARA_NARROW_HASH", bits)];
                let (ncode, nout, nerr) = run_with(&fx.0, &args, &narrow);
                let case = format!("fused={fused}, --threads {threads}");
                assert_eq!(ncode, code, "{case}: {nerr}");
                assert_eq!(counts(&nout), counts(&out), "{case}");
                assert_eq!(
                    report_payload(&fx.path("report.html")),
                    whole,
                    "another report, {case}"
                );
            }
        }
    }
}

#[test]
fn a_stated_memory_budget_does_not_choose_the_join() {
    // Where page cache ends is the machine's to say: a budget far under what
    // the machine has bounds what the process holds, and the join inside A's
    // sweep holds more, so a pair the machine keeps in memory is joined after
    // both sweeps under any budget that holds the run, by flag or by the
    // environment -- and the report is the same either way, row for row. (A
    // budget under what the report's rows take it to is refused, naming one
    // that holds them: this run peaks under 40 MB.)
    let fx = Fixture::with_early_repeats();
    let args = |memory: &'static str| {
        [
            "compare",
            "a.csv",
            "b.csv",
            "-k",
            "id",
            "--threads",
            "4",
            "--max-rows",
            "1000",
            "--no-compress",
            "-o",
            "report.html",
            "--memory",
            memory,
        ]
    };
    let phases = [("COMPARA_PHASES", "1")];

    let (code, out, err) = run_with(&fx.0, &args("64G")[..12], &phases);
    assert!(code == 0 || code == 1, "unbudgeted run failed: {err}");
    assert!(
        !err.contains("fused join"),
        "a pair in memory took the fused path:\n{err}"
    );
    let ordinary = report_payload(&fx.path("report.html"));

    for memory in ["64M", "64G"] {
        let (bcode, bout, berr) = run_with(&fx.0, &args(memory), &phases);
        assert_eq!(bcode, code, "--memory {memory} failed: {berr}");
        assert!(
            !berr.contains("fused join"),
            "--memory {memory} took the fused path:\n{berr}"
        );
        assert_eq!(counts(&bout), counts(&out));
        assert_eq!(report_payload(&fx.path("report.html")), ordinary);
    }

    let (ecode, eout, eerr) = run_with(
        &fx.0,
        &args("1")[..12],
        &[("COMPARA_PHASES", "1"), ("COMPARA_MEMORY", "64M")],
    );
    assert_eq!(ecode, code, "COMPARA_MEMORY run failed: {eerr}");
    assert!(
        !eerr.contains("fused join"),
        "COMPARA_MEMORY=64M took the fused path:\n{eerr}"
    );
    assert_eq!(counts(&eout), counts(&out));
    assert_eq!(report_payload(&fx.path("report.html")), ordinary);
}

#[test]
fn a_memory_flag_that_is_not_a_size_is_refused() {
    let fx = Fixture::new();
    for bad in ["lots", "0", "8X"] {
        let args = [
            "compare",
            "a.csv",
            "b.csv",
            "-k",
            "account_id,txn_id",
            "--summary",
            "--memory",
            bad,
        ];
        let (code, _, err) = run_with(&fx.0, &args, &[]);
        assert_eq!(code, 2, "--memory {bad} was accepted");
        assert!(err.contains("--memory"), "--memory {bad}: {err}");
    }
}

/// The fused join joins A's rows as the sweep reads their text, and a Parquet
/// file has none: forced on a Parquet first file, the sweep joined no row and
/// the run failed its own agreement check after the whole compare ("disagrees").
/// It is refused before anything is read, with what to do instead. A Parquet
/// second file is read into B's index like any other, and joins. (`turbo` is
/// named: two Parquet files go to the columnar path otherwise.)
#[test]
fn a_parquet_first_file_is_refused_by_the_fused_join_and_a_second_one_joins() {
    let fx = Fixture::with_parquet();
    let args = |a: &'static str, b: &'static str| {
        [
            "compare",
            a,
            b,
            "-k",
            "account_id,txn_id",
            "--summary",
            "--engine",
            "turbo",
        ]
    };
    let (code, csv, err) = run(&fx.0, &args("a.csv", "b.csv"), false);
    assert_eq!(code, 1, "{err}");
    for (a, b) in [("a.parquet", "b.csv"), ("a.parquet", "b.parquet")] {
        let (code, out, err) = run(&fx.0, &args(a, b), false);
        assert_eq!(code, 1, "{a} {b}: {err}");
        assert_eq!(counts(&out), counts(&csv), "{a} {b}");
        let (code, _, err) = run(&fx.0, &args(a, b), true);
        assert_eq!(code, 2, "{a} {b}: {err}");
        assert!(
            err.contains("COMPARA_FUSED_JOIN")
                && err.contains("is Parquet")
                && err.contains("unset COMPARA_FUSED_JOIN"),
            "{a} {b}: {err}"
        );
    }
    let (code, out, err) = run(&fx.0, &args("a.csv", "b.parquet"), true);
    assert_eq!(code, 1, "{err}");
    assert_eq!(counts(&out), counts(&csv));
}

/// Drops the file's pages from the page cache, as a pair read once and
/// pushed out since: written out first, as the kernel keeps dirty pages.
/// False where they stay anyway: a file system in memory (tmpfs) has no disk
/// to drop them to.
#[cfg(target_os = "linux")]
fn evict(path: &Path) -> bool {
    use std::os::fd::AsRawFd;
    let file = fs::File::open(path).expect("the file");
    file.sync_all().expect("written out");
    let c = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).expect("a path");
    let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // Safety: `c` is a valid C string and `stat` is written by the call;
    // posix_fadvise takes an open descriptor and only drops clean pages.
    unsafe {
        if libc::statfs(c.as_ptr(), stat.as_mut_ptr()) != 0
            || stat.assume_init().f_type == libc::TMPFS_MAGIC
        {
            return false;
        }
        libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) == 0
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_pair_read_from_disk_copies_the_report_s_rows_within_the_heap_limit() {
    // The fused sweep copies the rows the report may show as it joins them.
    // Each 16 MB stretch of A it read set aside room for a whole section of
    // them, about 40 MB for this pair, so under a heap limit (`ulimit -d`)
    // the copies took the room A's index then needed, and a pair that
    // answers at 16 MB in memory was refused at 34-44 MB from disk. The copies now take what they hold, an eighth of the limit at
    // most, and the answer is the ordinary join's, row for row.
    let fx = Fixture::rows(200_000);
    let args = [
        "compare",
        "a.csv",
        "b.csv",
        "-k",
        "account_id,txn_id",
        "-i",
        "updated_at",
        "--threads",
        "4",
        "--no-compress",
        "-o",
        "report.html",
    ];
    let (code, out, err) = run_with(&fx.0, &args, &[]);
    assert!(code == 0 || code == 1, "unlimited run failed: {err}");
    let ordinary = report_payload(&fx.path("report.html"));
    for limit_mb in [36, 40] {
        let Some(env) = from_disk(&fx, &[("COMPARA_PHASES", "1")]) else {
            eprintln!("the temp directory keeps its pages in memory: no pair on disk to compare");
            return;
        };
        let script = format!(
            "ulimit -d {}; exec {BIN} {}",
            limit_mb * 1024,
            args.join(" ")
        );
        let run = Command::new("bash")
            .current_dir(&fx.0)
            .arg("-c")
            .arg(&script)
            .env_remove("COMPARA_FUSED_JOIN")
            .env_remove("COMPARA_MEMORY")
            .env_remove("COMPARA_STREAM_CHUNK")
            .envs(env.iter().copied())
            .output()
            .expect("bash");
        let (lout, lerr) = (
            String::from_utf8_lossy(&run.stdout),
            String::from_utf8_lossy(&run.stderr),
        );
        assert_eq!(run.status.code(), Some(code), "at {limit_mb} MB: {lerr}");
        assert!(
            lerr.contains("fused join"),
            "at {limit_mb} MB the pair on disk was not joined in its sweep:\n{lerr}"
        );
        assert_eq!(counts(&lout), counts(&out), "at {limit_mb} MB");
        assert_eq!(
            report_payload(&fx.path("report.html")),
            ordinary,
            "at {limit_mb} MB: the report's rows"
        );
    }
}

/// `env` with the floor the plan for a pair on disk asks the page cache
/// from lowered, after dropping the pair's pages: the fused join, reached the
/// way production reaches it for a large pair read from disk. `None` where
/// the pages stay (a file system in memory) or cannot be asked about.
fn from_disk<'e>(fx: &Fixture, env: &[(&'e str, &'e str)]) -> Option<Vec<(&'e str, &'e str)>> {
    #[cfg(target_os = "linux")]
    if evict(&fx.path("a.csv")) && evict(&fx.path("b.csv")) {
        let mut env = env.to_vec();
        env.push(("COMPARA_COLD_FLOOR", "0"));
        return Some(env);
    }
    let _ = (fx, env);
    None
}

#[cfg(target_os = "linux")]
#[test]
fn a_pair_on_disk_takes_the_fused_path_and_one_in_memory_does_not() {
    // Unforced, with memory to spare: the pair (about 74 MB) is under any
    // size gate, so only where its pages are decides. It is under the floor
    // the plan asks the page cache from, too, which is lowered for it. In the page cache it is
    // joined after both sweeps; dropped from it, inside A's sweep, as the
    // pair is read -- and the report is the same row for row.
    let fx = Fixture::rows(200_000);
    let args = [
        "compare",
        "a.csv",
        "b.csv",
        "-k",
        "account_id,txn_id",
        "-i",
        "updated_at",
        "--threads",
        "4",
        "--max-rows",
        "1000",
        "--no-compress",
        "-o",
        "report.html",
        "--memory",
        "64G",
    ];
    let phases = [("COMPARA_PHASES", "1"), ("COMPARA_COLD_FLOOR", "0")];
    for f in ["a.csv", "b.csv"] {
        fs::read(fx.path(f)).expect("read into the page cache");
    }
    let (code, out, err) = run_with(&fx.0, &args, &phases);
    assert!(code == 0 || code == 1, "in-memory run failed: {err}");
    assert!(
        !err.contains("fused join"),
        "a pair in memory took the fused path:\n{err}"
    );
    let ordinary = report_payload(&fx.path("report.html"));

    if !(evict(&fx.path("a.csv")) && evict(&fx.path("b.csv"))) {
        eprintln!("the temp directory keeps its pages in memory: no pair on disk to compare");
        return;
    }
    let (ccode, cout, cerr) = run_with(&fx.0, &args, &phases);
    assert_eq!(ccode, code, "on-disk run failed: {cerr}");
    assert!(
        cerr.contains("fused join"),
        "a pair on disk did not take the fused path:\n{cerr}"
    );
    assert!(
        cerr.contains("A sweep + index insert (streamed)")
            && cerr.contains("B sweep + index insert (streamed)"),
        "a pair on disk was not indexed behind its sweep:\n{cerr}"
    );
    assert_eq!(counts(&cout), counts(&out));
    assert_eq!(report_payload(&fx.path("report.html")), ordinary);

    // Under the floor, as the perf gate's pairs are, the plan is the one in
    // memory wherever the pages are.
    assert!(evict(&fx.path("a.csv")) && evict(&fx.path("b.csv")));
    let (fcode, fout, ferr) = run_with(&fx.0, &args, &[("COMPARA_PHASES", "1")]);
    assert_eq!(fcode, code, "on-disk run under the floor failed: {ferr}");
    assert!(
        !ferr.contains("fused join"),
        "a pair under the floor took the fused path:\n{ferr}"
    );
    assert_eq!(counts(&fout), counts(&out));
}

#[test]
fn a_last_row_without_a_newline_is_reported_with_its_own_cells() {
    // The fused sweep copies each changed row of B for the report, from its
    // start to the next row's. B's last row has no newline, so its copy ends
    // at its last cell, and A's next changed row copies its mate right after
    // it: read back, the last cell ran on into that row ("X2" for "X").
    let dir = std::env::temp_dir().join(format!(
        "compara-fused-lastrow-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    fs::create_dir_all(&dir).expect("a temp directory");
    let fx = Fixture(dir);
    fs::write(fx.path("a.csv"), "id,v\n1,x\n2,y\n").expect("a.csv");
    fs::write(fx.path("b.csv"), "id,v\n2,Y\n1,X").expect("b.csv");
    let args = [
        "compare",
        "a.csv",
        "b.csv",
        "-k",
        "id",
        "--threads",
        "2",
        "--no-compress",
        "-o",
        "report.html",
    ];
    let (code, out, err) = run_with(&fx.0, &args, &[]);
    assert_eq!(code, 1, "ordinary run: {err}");
    let ordinary = report_payload(&fx.path("report.html"));
    assert!(ordinary.contains(r#"[0,"x","X"]"#), "{ordinary}");
    // Forced, the run also joins after the sweep and fails unless the rows
    // agree; the report must be the ordinary join's too.
    let (fcode, fout, ferr) = run_with(
        &fx.0,
        &args,
        &[("COMPARA_PHASES", "1"), ("COMPARA_FUSED_JOIN", "1")],
    );
    assert_eq!(fcode, code, "{ferr}");
    assert!(ferr.contains("fused join"), "not fused:\n{ferr}");
    assert_eq!(counts(&fout), counts(&out));
    assert_eq!(
        report_payload(&fx.path("report.html")),
        ordinary,
        "the report's rows"
    );
}
