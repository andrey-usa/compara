//! The Parquet path against the CSV path, on the same rows.
//!
//! The claim the columnar path has to earn is that it is the *same* comparison:
//! the same data, in a format that stores it as columns of dictionary indices
//! rather than as lines of text, must produce the same report. So each case
//! generates a pair in both formats with `compara-gen-data`, which writes CSV
//! and Parquet from one field-by-field recipe, and asserts the whole result —
//! counts, per-column statistics, every changed cell, every added and removed
//! row, the duplicate sections. The generator writes uncompressed pages, which
//! both readers take; snappy, gzip, zstd and LZ4 pages are covered by the
//! fixtures in `tests/formats.rs`.

use std::path::{Path, PathBuf};
use std::process::Command;

use compara::contract::CompareResult;
use compara::engine::{compare, compare_packed};
use compara::options::{Engine, Options};
use compara::render;
use compara::report::render_packed;

/// A number no other fixture in this process has. The tests run as parallel
/// threads of one process, and the clock this used to take cannot tell them
/// apart: macOS reports microseconds, and two fixtures made in the same one
/// shared a directory, which the first to finish deleted under the other.
fn fixture_id() -> u32 {
    use std::sync::atomic::{AtomicU32, Ordering};
    static NEXT: AtomicU32 = AtomicU32::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn generator() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_compara-gen-data"))
}

struct Fixture {
    dir: PathBuf,
}

impl Fixture {
    fn new(tool: &Path, rows: &str, extra: &[&str]) -> Option<Self> {
        let dir = std::env::temp_dir().join(format!(
            "compara-pq-{}-{}",
            std::process::id(),
            fixture_id()
        ));
        std::fs::create_dir_all(&dir).ok()?;
        for flags in [&[][..], extra] {
            let out = Command::new(tool)
                .args(["--rows", rows, "--out-dir"])
                .arg(&dir)
                .args(["--prefix", "t"])
                .args(flags)
                .output()
                .ok()?;
            assert!(out.status.success(), "compara-gen-data failed: {out:?}");
        }
        Some(Fixture { dir })
    }

    fn path(&self, side: &str, ext: &str) -> PathBuf {
        self.dir.join(format!("t_{side}{ext}"))
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn options(key: &[&str], tweak: impl FnOnce(&mut Options)) -> Options {
    let mut opt = Options::with_key(key.iter().copied());
    opt.ignore = vec!["updated_at".to_string()];
    tweak(&mut opt);
    opt
}

/// Everything the contract carries, with the run's own facts removed so two
/// comparisons of the same rows in different formats are directly comparable.
fn contract(r: &CompareResult) -> String {
    let mut v = serde_json::to_value(r).expect("the result serialises");
    // `Meta` serialises flat, so the run's own facts -- which file, how long,
    // which path -- sit inside it and have to come out of there.
    for at in [Some("meta"), None] {
        let target = match at {
            Some(k) => v.get_mut(k),
            None => Some(&mut v),
        };
        if let Some(o) = target.and_then(|t| t.as_object_mut()) {
            for gone in ["a", "b", "seconds", "engine", "generated", "options"] {
                o.remove(gone);
            }
        }
    }
    serde_json::to_string(&v).unwrap()
}

fn run(path_a: &Path, path_b: &Path, opt: Options, engine: Engine) -> String {
    run_labelled(path_a, path_b, opt, engine).0
}

/// The contract, and the engine that actually ran.
fn run_labelled(
    path_a: &Path,
    path_b: &Path,
    mut opt: Options,
    engine: Engine,
) -> (String, String) {
    opt.engine = engine.to_string();
    let r = compare(path_a, path_b, &mut opt).expect("the comparison runs");
    (contract(&r), r.meta.engine.clone())
}

/// A Parquet pair has two readers behind it: the columnar path, which `auto`
/// takes, and `turbo`'s row decoder, which `--engine turbo` asks for. Both have
/// to give the answer the CSV of the same rows gives, and each is asked for by
/// name and checked to have run -- a test that asks for one and silently gets
/// the other covers half of what it says.
fn same_from_both_readers(
    from_csv: &str,
    a: &Path,
    b: &Path,
    opt: impl Fn() -> Options,
    what: &str,
) {
    for (engine, label) in [(Engine::Auto, "parquet"), (Engine::Turbo, "turbo")] {
        let (from_parquet, ran) = run_labelled(a, b, opt(), engine);
        assert_eq!(ran, label, "{what}: asked for {engine:?}, ran {ran}");
        assert_eq!(
            from_csv, from_parquet,
            "{what}: the {label} reader's report differs from the csv one"
        );
    }
}

/// One case: generate CSV and one Parquet flavour, and require the two reports
/// to agree in full.
fn same_report(rows: &str, gen_flags: &[&str], ext: &str, key: &[&str], tweak: fn(&mut Options)) {
    let tool = generator();
    let Some(f) = Fixture::new(&tool, rows, gen_flags) else {
        eprintln!("skipping: could not create the fixture");
        return;
    };
    let from_csv = run(
        &f.path("a", ".csv"),
        &f.path("b", ".csv"),
        options(key, tweak),
        Engine::Turbo,
    );
    same_from_both_readers(
        &from_csv,
        &f.path("a", ext),
        &f.path("b", ext),
        || options(key, tweak),
        &format!("{rows} rows, {gen_flags:?}"),
    );
}

const PLAIN: &[&str] = &["--format", "parquet", "--compression", "none"];

#[test]
fn parquet_matches_the_csv_it_was_written_from() {
    same_report("20k", PLAIN, ".parquet", &["account_id", "txn_id"], |_| {});
}

#[test]
fn uncompressed_matches() {
    same_report("20k", PLAIN, ".parquet", &["account_id", "txn_id"], |_| {});
}

#[test]
fn many_small_row_groups() {
    same_report(
        "20k",
        &[
            "--format",
            "parquet",
            "--compression",
            "none",
            "--row-group-size",
            "512",
        ],
        ".parquet",
        &["account_id", "txn_id"],
        |_| {},
    );
}

/// A dictionary budget the data crosses partway makes a column that is
/// dictionary encoded in some row groups and plain in others -- the shape a real
/// writer produces on a high-cardinality string, and the one the reader has to
/// fold into a single form.
#[test]
fn a_column_the_dictionary_gives_up_on() {
    same_report(
        "20k",
        &[
            "--format",
            "parquet",
            "--compression",
            "none",
            "--dict-limit",
            "175",
            "--row-group-size",
            "300",
        ],
        ".parquet",
        &["account_id", "txn_id"],
        |_| {},
    );
}

#[test]
fn every_column_plain() {
    same_report(
        "20k",
        &[
            "--format",
            "parquet",
            "--compression",
            "none",
            "--dict-limit",
            "1",
        ],
        ".parquet",
        &["account_id", "txn_id"],
        |_| {},
    );
}

#[test]
fn rows_that_do_not_fill_a_group() {
    same_report("1k", PLAIN, ".parquet", &["account_id", "txn_id"], |_| {});
}

/// A key column both sides store as a dictionary takes the shared-id path,
/// where the join never looks at a byte after the dictionaries are mapped.
#[test]
fn a_dictionary_key_column() {
    same_report("20k", PLAIN, ".parquet", &["currency", "status"], |_| {});
}

/// The key columns are read from a queue, `2 * key_size` jobs over as many
/// lanes as `--threads` allows, so which lane decodes which column is not fixed
/// and a job put away in the wrong slot would swap A's key column for B's. Three
/// key columns is six jobs, more than the lanes any runner here has, so the
/// lanes go round the queue more than once.
#[test]
fn a_key_wider_than_the_lanes() {
    same_report(
        "20k",
        PLAIN,
        ".parquet",
        &["account_id", "txn_id", "currency"],
        |_| {},
    );
}

/// One lane, which is the other end of that queue: every job on the calling
/// thread, in order, with nothing spawned.
#[test]
fn one_thread_reads_every_key_column() {
    same_report(
        "20k",
        PLAIN,
        ".parquet",
        &["account_id", "txn_id", "currency"],
        |o| {
            o.threads = Some(1);
        },
    );
}

/// More threads than columns: each column's row groups are split into runs,
/// each read on a thread of its own, with both sides of a column at once. The
/// report is still the CSV's -- on many small groups, compressed and not, and
/// on a column that is dictionary encoded in some groups and plain in others,
/// so that runs meet in both forms.
#[test]
fn row_groups_read_in_runs() {
    for flags in [
        &[
            "--format",
            "parquet",
            "--compression",
            "none",
            "--row-group-size",
            "512",
        ][..],
        &[
            "--format",
            "parquet",
            "--compression",
            "zstd",
            "--row-group-size",
            "700",
        ][..],
        &[
            "--format",
            "parquet",
            "--compression",
            "none",
            "--dict-limit",
            "175",
            "--row-group-size",
            "300",
        ][..],
    ] {
        same_report("20k", flags, ".parquet", &["account_id", "txn_id"], |o| {
            o.threads = Some(16);
        });
    }
}

#[test]
fn with_trim() {
    same_report("20k", PLAIN, ".parquet", &["account_id", "txn_id"], |o| {
        o.trim = true;
    });
}

#[test]
fn with_empty_is_null() {
    same_report("20k", PLAIN, ".parquet", &["account_id", "txn_id"], |o| {
        o.empty_is_null = true;
    });
}

/// A tolerance makes equality non-transitive, so it cannot be given an id: the
/// column falls back to comparing bytes, and must still agree.
#[test]
fn with_tolerance() {
    same_report("20k", PLAIN, ".parquet", &["account_id", "txn_id"], |o| {
        o.tolerance = 0.01;
    });
}

#[test]
fn with_a_small_cap() {
    same_report("20k", PLAIN, ".parquet", &["account_id", "txn_id"], |o| {
        o.max_rows = 3;
    });
}

/// A section cut at `--max-rows` shows the rows with the least keys, the
/// first rows of the section sorted, whichever engine made the report and in
/// whatever order the rows were found. `native` sorts every row, so it is the
/// reference. `turbo` and the columnar path join in file order: they showed
/// the first rows they met instead, sorted. The pair is in no key order, with
/// more keys than one of `turbo`'s join chunks and caps that cut every
/// section (some 4,000 changed rows, 70 added, 70 removed) or none of them.
#[test]
fn a_cut_section_shows_its_least_keys_on_every_engine() {
    let tool = generator();
    let Some(f) = Fixture::new(&tool, "70k", PLAIN) else {
        eprintln!("skipping: could not create the fixture");
        return;
    };
    let key = ["account_id", "txn_id"];
    for max_rows in [1, 7, 69, 100, 2500, 50_000] {
        let opt = || options(&key, |o| o.max_rows = max_rows);
        let (csv_a, csv_b) = (f.path("a", ".csv"), f.path("b", ".csv"));
        let reference = run(&csv_a, &csv_b, opt(), Engine::Native);
        for engine in [Engine::SortMerge, Engine::Turbo] {
            assert_eq!(
                reference,
                run(&csv_a, &csv_b, opt(), engine),
                "--max-rows {max_rows}: csv {engine:?} shows other rows than native"
            );
        }
        same_from_both_readers(
            &reference,
            &f.path("a", ".parquet"),
            &f.path("b", ".parquet"),
            opt,
            &format!("--max-rows {max_rows}"),
        );
    }
}

/// One side Parquet and one side text cannot take the columnar path -- there is
/// no column to compare a byte stream against -- so `turbo` decodes the Parquet
/// side into rows instead. Slower than the columnar path, and the same answer:
/// that is what this checks, against csv against csv on the same rows.
#[test]
fn a_mixed_parquet_and_text_pair_is_read_as_rows() {
    let tool = generator();
    let Some(f) = Fixture::new(&tool, "1k", PLAIN) else {
        return;
    };
    let key = &["account_id", "txn_id"];
    let from_text = run(
        &f.path("a", ".csv"),
        &f.path("b", ".csv"),
        options(key, |_| {}),
        Engine::Turbo,
    );
    let mixed = run(
        &f.path("a", ".parquet"),
        &f.path("b", ".csv"),
        options(key, |_| {}),
        Engine::Turbo,
    );
    assert_eq!(
        from_text, mixed,
        "the mixed pair differs from csv against csv"
    );

    // And it is honest about the path it took: `turbo`, not `parquet`.
    let mut opt = options(key, |_| {});
    let result = compare(&f.path("a", ".parquet"), &f.path("b", ".csv"), &mut opt)
        .expect("a mixed pair is answered");
    assert_eq!(result.meta.engine, "turbo");
}

/// An engine that cannot read Parquet says so by name rather than handing the
/// footer to a CSV parser and reporting the parse error it makes of it.
#[test]
fn an_engine_that_cannot_read_parquet_says_so() {
    let tool = generator();
    let Some(f) = Fixture::new(&tool, "1k", PLAIN) else {
        return;
    };
    let mut opt = options(&["account_id", "txn_id"], |_| {});
    opt.engine = "sortmerge".to_string();
    let err = compare(&f.path("a", ".parquet"), &f.path("b", ".csv"), &mut opt)
        .expect_err("sortmerge cannot read parquet");
    assert!(
        err.to_string().contains("reads CSV only"),
        "the error should say which: {err}"
    );
}

/// The report says which path ran -- which is not always the columnar one.
///
/// This used to assert that `--engine turbo` on a Parquet pair still reported
/// `parquet`, because the router ignored the request and always took the
/// columnar path. That was the bug rather than the contract: a zstd file was
/// refused outright by a binary that could read it, and asking for the reader
/// that could did nothing. Both halves are pinned here now.
#[test]
fn the_report_names_the_path_that_ran() {
    let tool = generator();
    let Some(f) = Fixture::new(&tool, "1k", PLAIN) else {
        return;
    };
    let (a, b) = (f.path("a", ".parquet"), f.path("b", ".parquet"));

    let mut opt = options(&["account_id", "txn_id"], |_| {});
    let by_default = compare(&a, &b, &mut opt).unwrap();
    assert_eq!(
        by_default.meta.engine, "parquet",
        "the fast path by default"
    );

    let mut opt = options(&["account_id", "txn_id"], |_| {});
    opt.engine = "turbo".to_string();
    let asked_for = compare(&a, &b, &mut opt).unwrap();
    assert_eq!(
        asked_for.meta.engine, "turbo",
        "an explicit request is honoured"
    );

    // Same rows, two readers: the counts have to agree, or one of them is wrong.
    assert_eq!(by_default.counts, asked_for.counts);
}

/// zstd, which polars writes unless told otherwise, is read on the columnar
/// path, and reads as the same rows written uncompressed.
///
/// It used to fall through to `turbo`, which was itself the fix for an NYC TLC
/// trip-data file, zstd, turned away with "only uncompressed and snappy
/// parquet are read here" by a build that read zstd perfectly well through
/// `turbo`. What still falls through, the delta encodings, is held to that in
/// tests/formats.rs.
#[test]
fn a_zstd_pair_is_read_on_the_columnar_path() {
    use compara::gendata::{Compression, Format, generate_as};

    let dir = std::env::temp_dir().join(format!(
        "compara-zstd-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).expect("a temp directory");

    let plain = |side: &str| dir.join(format!("plain_{side}.parquet"));
    let zstd = |side: &str| dir.join(format!("zstd_{side}.parquet"));
    generate_as(
        2_000,
        &plain("a"),
        &plain("b"),
        7,
        Format::Parquet,
        Compression::None,
    )
    .expect("the plain pair");
    generate_as(
        2_000,
        &zstd("a"),
        &zstd("b"),
        7,
        Format::Parquet,
        Compression::Zstd,
    )
    .expect("the zstd pair");

    let mut opt = options(&["account_id", "txn_id"], |_| {});
    let compressed = compare(&zstd("a"), &zstd("b"), &mut opt).expect("zstd is read, not refused");
    assert_eq!(
        compressed.meta.engine, "parquet",
        "zstd on the columnar path"
    );

    // The same rows written twice, once each way. Reading them has to give the
    // same answer, or one of the two is reading something else.
    let mut opt = options(&["account_id", "txn_id"], |_| {});
    let uncompressed = compare(&plain("a"), &plain("b"), &mut opt).expect("plain is read");
    assert_eq!(
        uncompressed.meta.engine, "parquet",
        "the columnar path, unchanged"
    );
    assert_eq!(compressed.counts, uncompressed.counts);
    assert_eq!(compressed.columns, uncompressed.columns);

    let _ = std::fs::remove_dir_all(&dir);
}

/// A file that is simply wrong still fails, rather than being handed to the
/// other reader and reported as its problem.
#[test]
fn a_real_error_is_not_dressed_up_as_an_unsupported_codec() {
    let tool = generator();
    let Some(f) = Fixture::new(&tool, "1k", PLAIN) else {
        return;
    };
    let mut opt = options(&["no_such_column"], |_| {});
    let err = compare(&f.path("a", ".parquet"), &f.path("b", ".parquet"), &mut opt)
        .expect_err("a key column that is in neither file");
    // Said as what it is, a key the files don't have, not handed to the other
    // reader or blamed on an engine.
    let text = err.to_string();
    assert!(
        text.starts_with("key column \"no_such_column\" not in A"),
        "{text}"
    );
    assert!(
        !text.contains("turbo") && !text.contains("engine failed"),
        "{text}"
    );
}

/// A page that will not decode is said with the file it is in: which of the
/// two to replace. `turbo`'s refusals named neither.
#[test]
fn a_page_that_will_not_decode_names_its_file() {
    let dir = std::env::temp_dir().join(format!(
        "compara-pq-corrupt-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let ids: &[&str] = &["1", "2", "3"];
    let columns = [(Stored::Plain, ids), (Stored::Plain, &["a", "x", "c"][..])];
    let (whole, bad) = (dir.join("whole.parquet"), dir.join("bad.parquet"));
    let text = dir.join("text.csv");
    std::fs::write(&text, "id,v\n1,a\n2,y\n3,c\n").unwrap();
    raw_parquet(&whole, columns, 0);
    // Pages that are none of what the footer says they are compressed with.
    for (codec, name) in [(1, "Snappy"), (2, "gzip"), (6, "zstd")] {
        raw_parquet(&bad, columns, codec);
        for (a, b) in [(&whole, &bad), (&bad, &whole), (&text, &bad), (&bad, &text)] {
            for engine in [Engine::Auto, Engine::Turbo] {
                let mut opt = Options::with_key(["id"]);
                opt.engine = engine.to_string();
                let said = compare(a, b, &mut opt)
                    .expect_err(&format!("{name} pages that are not"))
                    .to_string();
                let names = |path: &Path| said.contains(&path.display().to_string());
                assert!(names(&bad) && !names(&whole), "{name}, {engine}: {said}");
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The counts do not depend on the pass that only produces a sample.
///
/// A key matches from either side or from neither, so the number of B's keys
/// with an A counterpart is exactly the pair count the A pass produces, and
/// `added` is B's distinct keys minus it. What the B pass is *for* is the
/// report's added section, which names rows -- so when nothing will read those
/// rows the pass does not run and the count is derived instead. That is a
/// second full random-probed pass over A's table skipped, and on a 2M pair it
/// is the whole of this path's join.
///
/// The derivation is the risk, so this asks for it where it is hardest: two
/// files of different sizes, so a million of B's keys have no counterpart at
/// all, and duplicate keys on both sides so "distinct" and "rows" are not the
/// same number.
#[test]
fn skipping_the_added_sample_does_not_change_the_counts() {
    let tool = generator();
    let Some(big) = Fixture::new(&tool, "20k", PLAIN) else {
        return;
    };
    let Some(small) = Fixture::new(&tool, "5k", PLAIN) else {
        return;
    };

    // Both directions: B larger than A is where `added` is large and derived,
    // A larger than B is where it is zero and must stay zero.
    for (a, b) in [
        (small.path("a", ".parquet"), big.path("b", ".parquet")),
        (big.path("a", ".parquet"), small.path("b", ".parquet")),
    ] {
        let with = compare(&a, &b, &mut options(&["account_id", "txn_id"], |_| {}))
            .expect("the comparison runs");
        let without = compare(
            &a,
            &b,
            &mut options(&["account_id", "txn_id"], |o| o.row_lists = false),
        )
        .expect("the comparison runs");

        assert_eq!(
            serde_json::to_string(&with.counts).unwrap(),
            serde_json::to_string(&without.counts).unwrap(),
            "the counts changed when the added sample was skipped ({} vs {})",
            a.display(),
            b.display()
        );
        // The case the assert above would pass vacuously on.
        assert!(
            with.counts.added > 0 || with.counts.removed > 0,
            "this pair has neither added nor removed rows, so it proves nothing"
        );
    }
}

/// A value that is only whitespace trims to nothing, and nothing is absent:
/// under `--trim`, `"  "` against an empty cell is no change, the same as
/// CSV and as Parquet, through either Parquet reader. It once was a change
/// under `--trim` alone unless `--empty-is-null` was given too, and the
/// columnar path once disagreed with the others about it.
///
/// `compara-gen-data` never writes such a value, which is why `with_trim` above could
/// not see it; this writes its own pair, in both formats, from one table.
#[test]
fn trim_keeps_a_value_that_trims_to_nothing() {
    use compara::gendata::parquet::{Compression, Writer};

    const COLUMNS: [&str; 3] = ["id", "v", "w"];
    let a = [
        ["k1", "  ", "x"],
        ["k2", "a", "y"],
        ["k3", "  ", "z"],
        ["k4", " b ", "w"],
    ];
    let b = [
        ["k1", "", "x"],
        ["k2", "a", "y"],
        ["k3", "\t", "z"],
        ["k4", "b", "w"],
    ];
    let dir = std::env::temp_dir().join(format!("compara-pq-trim-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (side, rows) in [("a", &a), ("b", &b)] {
        let mut csv = COLUMNS.join(",") + "\n";
        for row in rows.iter() {
            csv += &(row.join(",") + "\n");
        }
        std::fs::write(dir.join(format!("{side}.csv")), csv).unwrap();
        let mut w = Writer::create(
            &dir.join(format!("{side}.parquet")),
            &COLUMNS,
            Compression::None,
            1024,
        )
        .unwrap();
        for row in rows.iter() {
            w.write_row(row.iter().copied()).unwrap();
        }
        w.finish().unwrap();
    }

    // (trim, empty_is_null, changed rows): under --trim, k1 is "  " against an
    // empty cell and k3 "  " against a tab, both nothing, and k4 " b " against
    // "b": no change, with or without --empty-is-null, which changes nothing.
    // Without --trim, k1, k3 and k4 change.
    for (trim, empty_is_null, changed) in [
        (true, false, 0),
        (true, true, 0),
        (false, false, 3),
        (false, true, 3),
    ] {
        let opt = || {
            let mut o = Options::with_key(["id"]);
            o.trim = trim;
            o.empty_is_null = empty_is_null;
            o
        };
        let from_csv = run(&dir.join("a.csv"), &dir.join("b.csv"), opt(), Engine::Turbo);
        let counted: serde_json::Value = serde_json::from_str(&from_csv).unwrap();
        assert_eq!(
            counted["counts"]["changed"], changed,
            "csv, trim={trim} empty_is_null={empty_is_null}: {from_csv}"
        );
        same_from_both_readers(
            &from_csv,
            &dir.join("a.parquet"),
            &dir.join("b.parquet"),
            opt,
            &format!("trim={trim} empty_is_null={empty_is_null}"),
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The CLI writes the columnar path's report from its rows held packed, and
/// the library builds the same lists as cells: the two must be the same
/// report, byte for byte, below the cap, at it and past it.
#[test]
fn the_columnar_reports_packed_rows_are_its_cells() {
    let tool = generator();
    let Some(f) = Fixture::new(&tool, "1k", PLAIN) else {
        eprintln!("skipping: could not create the fixture");
        return;
    };
    let (a, b) = (f.path("a", ".parquet"), f.path("b", ".parquet"));
    for ignored in [true, false] {
        for max_rows in [1, 2, 7, 100_000] {
            let mut opt = options(&["account_id", "txn_id"], |o| {
                o.max_rows = max_rows;
                if !ignored {
                    o.ignore.clear();
                }
            });
            opt.engine = Engine::Auto.to_string();
            let (result, packed) = compare_packed(&a, &b, &mut opt.clone()).expect("compare");
            assert_eq!(result.meta.engine, "parquet");
            let packed = packed.expect("the columnar path keeps the report's rows packed");
            let mut cells = compare(&a, &b, &mut opt).expect("compare");
            cells.meta = result.meta.clone();
            assert!(cells.changed.rows.len() <= max_rows);
            for compress in [false, true] {
                let want = render(&cells, compress).expect("render");
                let got = render_packed(
                    &packed.head(&result.meta),
                    packed.sections(&result.dup_a, &result.dup_b),
                    compress,
                )
                .expect("render_packed");
                assert!(
                    got == want,
                    "--max-rows {max_rows}, updated_at ignored {ignored}, compress \
                     {compress}: the packed report differs from its cells' report"
                );
            }
        }
    }
}

/// A Parquet value longer than a field packs into is refused by every path
/// that reads it, never read as no value. Packed, it was a sentinel the join
/// reads as absent: under `--engine turbo` two different values of 8 MB were
/// the same, and so under `auto` was a Parquet file against a CSV whose cell
/// was empty, and `head` showed the cell empty.
#[test]
fn a_parquet_value_longer_than_a_field_is_refused_not_read_as_absent() {
    use compara::gendata::parquet::{Compression, Writer};

    // The longest a field packs (23 bits of length) and one byte more.
    const MAX: usize = (1 << 23) - 1;
    let dir = std::env::temp_dir().join(format!(
        "compara-pq-long-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let write = |name: &str, long: &str, dictionary: bool| {
        let path = dir.join(name);
        let mut w = Writer::create(&path, &["id", "v"], Compression::None, 1024).unwrap();
        if !dictionary {
            w = w.with_dictionary_limit(0);
        }
        for (id, v) in [("1", "a"), ("2", long), ("3", "c"), ("4", "d"), ("5", "e")] {
            w.write_row([id, v].into_iter()).unwrap();
        }
        w.finish().unwrap();
        path
    };
    std::fs::write(dir.join("b.csv"), "id,v\n1,a\n2,\n3,c\n4,d\n5,e\n").unwrap();
    let csv = dir.join("b.csv");
    let opt = |engine: Engine, ignore: bool| {
        let mut o = Options::with_key(["id"]);
        o.engine = engine.to_string();
        if ignore {
            o.ignore = vec!["v".to_string()];
        }
        o
    };
    let changed = |r: &CompareResult| r.counts.changed;

    for dictionary in [false, true] {
        let what = if dictionary { "dictionary" } else { "plain" };
        let (x, y) = ("x".repeat(MAX + 1), "y".repeat(MAX + 1));
        let a = write(&format!("a-{what}.parquet"), &x, dictionary);
        let b = write(&format!("b-{what}.parquet"), &y, dictionary);
        for (engine, other) in [
            (Engine::Turbo, &b),
            (Engine::Auto, &b),
            (Engine::Turbo, &csv),
            (Engine::Auto, &csv),
        ] {
            let err = compare(&a, other, &mut opt(engine, false)).expect_err(&format!(
                "{what}, {engine:?} against {}: a value of {} bytes is refused",
                other.display(),
                MAX + 1
            ));
            let said = err.to_string();
            assert!(said.len() < 400, "{what}, {engine:?}: {said}");
            assert!(
                said.contains("column \"v\"")
                    && said.contains(&format!("{} bytes", MAX + 1))
                    && said.contains("--ignore"),
                "{what}, {engine:?}: the refusal names the column, the length and what to do: \
                 {said}"
            );
            // `auto` on a Parquet pair is refused by the columnar reader, which
            // reads these pages itself, in turbo's words.
            if engine == Engine::Auto {
                let turbo = compare(&a, other, &mut opt(Engine::Turbo, false))
                    .expect_err("turbo refuses it too")
                    .to_string();
                assert_eq!(said, turbo, "{what}, against {}", other.display());
            }
            // Without the column, the rest of the file is compared.
            let r = compare(&a, other, &mut opt(engine, true)).expect("compared without v");
            assert_eq!(changed(&r), 0, "{what}, {engine:?}, v ignored");
        }
        let head = compara::engine::head(&a, 10, &opt(Engine::Auto, false));
        assert!(head.is_err(), "{what}: head shows the long cell as empty");

        // At the longest a field packs, the values are read whole and differ.
        let (x, y) = ("x".repeat(MAX), "y".repeat(MAX));
        let a = write(&format!("a-max-{what}.parquet"), &x, dictionary);
        let b = write(&format!("b-max-{what}.parquet"), &y, dictionary);
        for engine in [Engine::Turbo, Engine::Auto] {
            let r = compare(&a, &b, &mut opt(engine, false)).expect("a field's length is read");
            assert_eq!(changed(&r), 1, "{what}, {engine:?}, {MAX} bytes");
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// How [`raw_parquet`] stores a column.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Stored {
    /// BYTE_ARRAY, PLAIN, on a version-1 data page: the columnar path reads it.
    Plain,
    /// BYTE_ARRAY, PLAIN, on a version-2 data page: read there too.
    PlainV2,
    /// BYTE_ARRAY, DELTA_LENGTH_BYTE_ARRAY, on a version-1 page.
    DeltaLength,
    /// BYTE_ARRAY, DELTA_BYTE_ARRAY, on a version-1 page.
    Delta,
    /// FIXED_LEN_BYTE_ARRAY as long as the first value; every value is.
    Fixed,
    /// INT64, PLAIN: each value is a number.
    Int,
    /// INT64, DELTA_BINARY_PACKED.
    IntDelta,
}

/// A Parquet file of two required columns, `id` and `v`, in one row group of
/// uncompressed pages, written byte by byte so the test can choose each
/// column's type, encoding and page version. `codec` is what the footer says
/// the pages are compressed with, whatever they are.
fn raw_parquet(path: &Path, columns: [(Stored, &[&str]); 2], codec: i32) {
    fn uv(out: &mut Vec<u8>, mut n: u64) {
        while n >= 0x80 {
            out.push(n as u8 | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
    }
    fn zz(out: &mut Vec<u8>, n: i64) {
        uv(out, ((n << 1) ^ (n >> 63)) as u64);
    }
    // DELTA_BINARY_PACKED: blocks of 128, four miniblocks of 32 each.
    fn delta(ints: &[i64]) -> Vec<u8> {
        let mut out = Vec::new();
        uv(&mut out, 128);
        uv(&mut out, 4);
        uv(&mut out, ints.len() as u64);
        zz(&mut out, ints.first().copied().unwrap_or(0));
        let deltas: Vec<i64> = ints.windows(2).map(|w| w[1] - w[0]).collect();
        for block in deltas.chunks(128) {
            let min = *block.iter().min().unwrap();
            zz(&mut out, min);
            let rel: Vec<u64> = block.iter().map(|d| (d - min) as u64).collect();
            let minis: Vec<&[u64]> = rel.chunks(32).collect();
            let width = |m: &[u64]| 64 - m.iter().max().unwrap().leading_zeros();
            for i in 0..4 {
                out.push(minis.get(i).map_or(0, |m| width(m)) as u8);
            }
            for m in minis {
                let w = width(m) as usize;
                let mut bits = vec![0u8; 32 * w / 8];
                for (i, &x) in m.iter().enumerate() {
                    for b in 0..w {
                        if x >> b & 1 == 1 {
                            bits[(i * w + b) / 8] |= 1 << ((i * w + b) % 8);
                        }
                    }
                }
                out.extend(bits);
            }
        }
        out
    }
    // Thrift's compact protocol: the field headers, stops and lists a footer needs.
    struct T {
        b: Vec<u8>,
        last: Vec<i16>,
    }
    impl T {
        fn field(&mut self, id: i16, ty: u8) {
            let d = id - *self.last.last().unwrap();
            if (1..=15).contains(&d) {
                self.b.push((d as u8) << 4 | ty);
            } else {
                self.b.push(ty);
                zz(&mut self.b, id.into());
            }
            *self.last.last_mut().unwrap() = id;
        }
        fn i32(&mut self, id: i16, v: i64) {
            self.field(id, 5);
            zz(&mut self.b, v);
        }
        fn i64(&mut self, id: i16, v: i64) {
            self.field(id, 6);
            zz(&mut self.b, v);
        }
        fn bin(&mut self, id: i16, v: &[u8]) {
            self.field(id, 8);
            uv(&mut self.b, v.len() as u64);
            self.b.extend_from_slice(v);
        }
        fn list(&mut self, id: i16, ty: u8, n: usize) {
            self.field(id, 9);
            assert!(n < 15);
            self.b.push((n as u8) << 4 | ty);
        }
        fn begin(&mut self, id: i16) {
            self.field(id, 12);
            self.last.push(0);
        }
        // A struct that is an element of a list: no field header.
        fn element(&mut self) {
            self.last.push(0);
        }
        fn end(&mut self) {
            self.b.push(0);
            self.last.pop();
        }
    }
    let t = || T {
        b: Vec::new(),
        last: vec![0],
    };

    let rows = columns[0].1.len();
    let mut file = b"PAR1".to_vec();
    let mut chunks = Vec::new();
    for (stored, values) in columns {
        assert_eq!(values.len(), rows);
        let ints = || values.iter().map(|v| v.parse::<i64>().unwrap());
        let plain = || {
            values.iter().fold(Vec::new(), |mut out, v| {
                out.extend((v.len() as u32).to_le_bytes());
                out.extend(v.as_bytes());
                out
            })
        };
        let (body, encoding) = match stored {
            Stored::Plain | Stored::PlainV2 => (plain(), 0),
            Stored::Fixed => (values.concat().into_bytes(), 0),
            Stored::Int => (ints().flat_map(i64::to_le_bytes).collect(), 0),
            Stored::IntDelta => (delta(&ints().collect::<Vec<_>>()), 5),
            Stored::DeltaLength => {
                let lengths: Vec<i64> = values.iter().map(|v| v.len() as i64).collect();
                ([delta(&lengths), values.concat().into_bytes()].concat(), 6)
            }
            Stored::Delta => {
                let (mut prefixes, mut suffixes, mut prev) = (Vec::new(), Vec::new(), "");
                for v in values {
                    let p = prev
                        .bytes()
                        .zip(v.bytes())
                        .take_while(|(a, b)| a == b)
                        .count();
                    prefixes.push(p as i64);
                    suffixes.push(&v[p..]);
                    prev = v;
                }
                let lengths: Vec<i64> = suffixes.iter().map(|s| s.len() as i64).collect();
                (
                    [
                        delta(&prefixes),
                        delta(&lengths),
                        suffixes.concat().into_bytes(),
                    ]
                    .concat(),
                    7,
                )
            }
        };
        let mut h = t();
        h.i32(1, if stored == Stored::PlainV2 { 3 } else { 0 });
        h.i32(2, body.len() as i64);
        h.i32(3, body.len() as i64);
        if stored == Stored::PlainV2 {
            h.begin(8);
            h.i32(1, rows as i64);
            h.i32(2, 0);
            h.i32(3, rows as i64);
            h.i32(4, encoding);
            h.i32(5, 0);
            h.i32(6, 0);
            h.field(7, 2);
        } else {
            h.begin(5);
            h.i32(1, rows as i64);
            h.i32(2, encoding);
            h.i32(3, 3);
            h.i32(4, 3);
        }
        h.end();
        h.b.push(0);
        let at = file.len() as i64;
        file.extend(h.b);
        file.extend(body);
        chunks.push((stored, encoding, at, file.len() as i64 - at));
    }
    let physical = |stored: Stored| match stored {
        Stored::Int | Stored::IntDelta => 2,
        Stored::Fixed => 7,
        _ => 6,
    };
    let mut m = t();
    m.i32(1, 1);
    m.list(2, 12, 3);
    m.element();
    m.bin(4, b"schema");
    m.i32(5, 2);
    m.end();
    for ((stored, values), name) in columns.iter().zip(["id", "v"]) {
        m.element();
        m.i32(1, physical(*stored));
        if *stored == Stored::Fixed {
            m.i32(2, values[0].len() as i64);
        }
        m.i32(3, 0);
        m.bin(4, name.as_bytes());
        if physical(*stored) == 6 {
            m.i32(6, 0);
        }
        m.end();
    }
    m.i64(3, rows as i64);
    m.list(4, 12, 1);
    m.element();
    m.list(1, 12, 2);
    for (i, ((stored, encoding, at, size), name)) in chunks.iter().zip(["id", "v"]).enumerate() {
        m.element();
        m.i64(2, *at);
        m.begin(3);
        m.i32(1, physical(*stored));
        m.list(2, 5, 2);
        zz(&mut m.b, *encoding);
        zz(&mut m.b, 3);
        m.list(3, 8, 1);
        uv(&mut m.b, name.len() as u64);
        m.b.extend(name.as_bytes());
        m.i32(4, codec.into());
        m.i64(5, rows as i64);
        m.i64(6, *size);
        m.i64(7, *size);
        m.i64(9, *at);
        // Numbers come with the greatest and the least of them.
        if physical(*stored) == 2 {
            let ints = || columns[i].1.iter().map(|v| v.parse::<i64>().unwrap());
            m.begin(12);
            m.bin(5, &ints().max().unwrap().to_le_bytes());
            m.bin(6, &ints().min().unwrap().to_le_bytes());
            m.end();
        }
        m.end();
        m.end();
    }
    m.i64(2, chunks.iter().map(|c| c.3).sum());
    m.i64(3, rows as i64);
    m.end();
    m.b.push(0);
    file.extend(&m.b);
    file.extend((m.b.len() as u32).to_le_bytes());
    file.extend(b"PAR1");
    std::fs::write(path, file).unwrap();
}

/// A pair the columnar path declines -- for a text column's encoding, a word
/// column's, or a column stored as neither text nor one word-sized type in
/// both files -- goes to `turbo` under `auto`, and when
/// `turbo` then refuses it for a value longer than a field, that refusal is
/// said alone: it names the column and the length and says to leave the column
/// out, where the columnar half ("only PLAIN and dictionary parquet encodings
/// are read here") said nothing anyone could act on. It is word for word what
/// a named `turbo` says, and what the columnar path says of a version-2 page,
/// which it reads itself. A pair neither reader can read for what it is (a
/// codec) still says both.
#[test]
fn a_long_value_the_columnar_path_declines_is_refused_by_turbo_alone() {
    const MAX: usize = (1 << 23) - 1;
    let dir = std::env::temp_dir().join(format!(
        "compara-pq-declined-long-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let opt = |engine: Engine, ignore: bool| {
        let mut o = Options::with_key(["id"]);
        o.engine = engine.to_string();
        if ignore {
            o.ignore = vec!["v".to_string()];
        }
        o
    };
    let (x, y) = ("x".repeat(MAX + 1), "y".repeat(MAX + 1));
    let ids: &[&str] = &["1", "2", "3"];
    let (long_a, long_b): (&[&str], &[&str]) = (&["a", &x, "c"], &["a", &y, "c"]);
    // (case, A's id, B's id, v): one per refusal that hands the pair on; the
    // last two meet the check of how each file stores its columns, the one
    // through `v` and the other through the key.
    let cases = [
        (
            "delta length",
            Stored::Plain,
            Stored::Plain,
            Stored::DeltaLength,
        ),
        ("delta", Stored::Plain, Stored::Plain, Stored::Delta),
        ("page v2", Stored::Plain, Stored::Plain, Stored::PlainV2),
        (
            "word encoding",
            Stored::IntDelta,
            Stored::IntDelta,
            Stored::Plain,
        ),
        ("fixed length", Stored::Plain, Stored::Plain, Stored::Fixed),
        (
            "key types differ",
            Stored::Int,
            Stored::Plain,
            Stored::Plain,
        ),
    ];
    for (what, id_a, id_b, v) in cases {
        // Every fixed-length value is as long as the first.
        let (va, vb): (&[&str], &[&str]) = if v == Stored::Fixed {
            (&[&x], &[&y])
        } else {
            (long_a, long_b)
        };
        let ids = &ids[..va.len()];
        let a = dir.join(format!("{what}-a.parquet"));
        let b = dir.join(format!("{what}-b.parquet"));
        raw_parquet(&a, [(id_a, ids), (v, va)], 0);
        raw_parquet(&b, [(id_b, ids), (v, vb)], 0);

        let turbo = compare(&a, &b, &mut opt(Engine::Turbo, false))
            .expect_err(&format!(
                "{what}: turbo refuses a value of {} bytes",
                MAX + 1
            ))
            .to_string();
        let auto = compare(&a, &b, &mut opt(Engine::Auto, false))
            .expect_err(&format!(
                "{what}: auto refuses a value of {} bytes",
                MAX + 1
            ))
            .to_string();
        assert!(
            turbo.contains("column \"v\"")
                && turbo.contains(&format!("{} bytes", MAX + 1))
                && turbo.contains("--ignore"),
            "{what}: turbo names the column, the length and what to do: {turbo}"
        );
        assert_eq!(auto, turbo, "{what}: auto says turbo's refusal alone");
        assert!(auto.len() < 400, "{what}: {} bytes: {auto}", auto.len());

        // What it says to do works: without the column, turbo answers.
        let r = compare(&a, &b, &mut opt(Engine::Auto, true)).expect("compared without v");
        assert_eq!(r.counts.changed, 0, "{what}, v ignored");
        // And the same pair with short values is read, by turbo where the
        // columnar path declines it, and differs.
        // Nine bytes, so a fixed-length column is one the columnar path reads
        // as text.
        let sa = dir.join(format!("{what}-short-a.parquet"));
        let sb = dir.join(format!("{what}-short-b.parquet"));
        let short = |v: &'static str| {
            if va.len() == 1 {
                vec![v]
            } else {
                vec!["a", v, "c"]
            }
        };
        raw_parquet(&sa, [(id_a, ids), (v, &short("xxxxxxxxx"))], 0);
        raw_parquet(&sb, [(id_b, ids), (v, &short("yyyyyyyyy"))], 0);
        let r = compare(&sa, &sb, &mut opt(Engine::Auto, false)).expect("short values are read");
        assert_eq!(
            (r.meta.engine.as_str(), r.counts.changed),
            (
                if ["page v2", "fixed length"].contains(&what) {
                    "parquet"
                } else {
                    "turbo"
                },
                1
            ),
            "{what}, short values"
        );
        for p in [a, b, sa, sb] {
            let _ = std::fs::remove_file(p);
        }
    }

    // Brotli, which neither reader decodes: the columnar refusal and turbo's
    // are both said, the first saying what the fast path could not read.
    let (a, b) = (dir.join("brotli-a.parquet"), dir.join("brotli-b.parquet"));
    raw_parquet(&a, [(Stored::Plain, ids), (Stored::Plain, long_a)], 4);
    raw_parquet(&b, [(Stored::Plain, ids), (Stored::Plain, long_b)], 4);
    let said = compare(&a, &b, &mut opt(Engine::Auto, false))
        .expect_err("brotli is read by neither reader")
        .to_string();
    assert!(
        said.starts_with("reading the Parquet files: ")
            && said.contains("could not read them either: ")
            && said.contains("Brotli"),
        "{said}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// A codec neither Parquet reader decodes is named by both, and what to do is
/// said: under `auto` the columnar half names the codec too, where it used to
/// blame the schema. The pages are never decoded, so the footer's word is the
/// whole fixture.
#[test]
fn a_codec_compara_does_not_read_is_named_with_what_to_do() {
    let dir = std::env::temp_dir().join(format!(
        "compara-pq-codec-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let ids: &[&str] = &["1", "2", "3"];
    let opt = |engine: Engine| {
        let mut o = Options::with_key(["id"]);
        o.engine = engine.to_string();
        o
    };
    for (codec, name) in [(4, "Brotli"), (3, "LZO"), (5, "the deprecated LZ4 framing")] {
        let (a, b) = (dir.join("a.parquet"), dir.join("b.parquet"));
        raw_parquet(
            &a,
            [(Stored::Plain, ids), (Stored::Plain, &["a", "x", "c"])],
            codec,
        );
        raw_parquet(
            &b,
            [(Stored::Plain, ids), (Stored::Plain, &["a", "y", "c"])],
            codec,
        );
        let turbo = compare(&a, &b, &mut opt(Engine::Turbo))
            .expect_err(&format!("{name} is read by neither reader"))
            .to_string();
        assert_eq!(
            turbo,
            format!(
                "reading the Parquet files: {}: compressed with {name}, which compara does not \
                 read: recompress it with Snappy, gzip, zstd, LZ4_RAW or none",
                a.display()
            )
        );
        let auto = compare(&a, &b, &mut opt(Engine::Auto))
            .expect_err(&format!("{name} is read by neither reader"))
            .to_string();
        assert_eq!(
            auto,
            format!(
                "reading the Parquet files: compression with {name} is not read here: {}; the \
                 slower reader, which handles more of the format, could not read them either: \
                 {}",
                a.display(),
                turbo.trim_start_matches("reading the Parquet files: ")
            )
        );
        // The paths vary with the temp dir (long on macOS and Windows); weigh the rest.
        let bare = auto.replace(&a.display().to_string(), "a.parquet");
        assert!(bare.len() < 360, "{name}: {} bytes: {bare}", bare.len());
        // One such file against a text file is read by turbo alone.
        std::fs::write(dir.join("b.csv"), "id,v\n1,a\n2,y\n3,c\n").unwrap();
        let mixed = compare(&a, &dir.join("b.csv"), &mut opt(Engine::Auto))
            .expect_err(&format!("{name} against a CSV"))
            .to_string();
        assert!(
            mixed.contains(&format!("{}: compressed with {name}", a.display()))
                && mixed.contains("recompress it with"),
            "{mixed}"
        );
    }
    // Written uncompressed, the same pair is read, on the columnar path.
    let (a, b) = (dir.join("a.parquet"), dir.join("b.parquet"));
    raw_parquet(
        &a,
        [(Stored::Plain, ids), (Stored::Plain, &["a", "x", "c"])],
        0,
    );
    raw_parquet(
        &b,
        [(Stored::Plain, ids), (Stored::Plain, &["a", "y", "c"])],
        0,
    );
    let r = compare(&a, &b, &mut opt(Engine::Auto)).expect("an uncompressed pair is read");
    assert_eq!((r.meta.engine.as_str(), r.counts.changed), ("parquet", 1));
    let _ = std::fs::remove_dir_all(&dir);
}

/// The `--memory` value after "give `--memory " in a refusal.
fn named_memory(said: &str) -> Option<&str> {
    let at = said.find("`--memory ")? + "`--memory ".len();
    said[at..].split('`').next()
}

/// Bytes that are no text take more in a report and an export than in the
/// file: one that is no UTF-8 is written as U+FFFD, three bytes. The footer's
/// least and greatest value show it, and the budget `auto` names counts it;
/// it counted the bytes as they are stored, and was refused again.
#[test]
fn a_budget_named_for_bytes_that_are_no_text_answers() {
    let budget = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/budget");
    let dir = std::env::temp_dir().join(format!(
        "compara-pq-bytes-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).expect("a temp directory");
    for (threads, output) in ["1", "4", "16"]
        .into_iter()
        .flat_map(|t| [(t, "-o"), (t, "--export-dir")])
    {
        let run = |memory: &str| {
            let out = Command::new(env!("CARGO_BIN_EXE_compara"))
                .arg("compare")
                .args(["a", "b"].map(|s| budget.join(format!("long_bytes_{s}.parquet"))))
                .args(["-k", "id", "--threads", threads, "--memory", memory, output])
                .arg(dir.join(format!("out{output}")))
                .env("COMPARA_CONTAIN", "0")
                .env_remove("COMPARA_MEMORY")
                .output()
                .expect("compara runs");
            let said = String::from_utf8_lossy(&out.stderr).into_owned();
            (out.status.code(), said)
        };
        let case = format!("{output} at {threads} threads");
        let (code, said) = run("1M");
        assert_eq!(code, Some(2), "{case}: {said}");
        let named = named_memory(&said).unwrap_or_else(|| panic!("{case}: {said}"));
        let (code, again) = run(named);
        assert_eq!(code, Some(1), "{case}, at the {named} named: {again}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Text that shares nearly all of each value with the one before it takes far
/// more in memory than in the file, and only `turbo` reads it. Under a budget
/// too small for a page of it, the budget a refusal names counted the text as
/// it is stored, or under `auto` was the columnar path's, and was refused too.
#[test]
fn a_budget_refused_for_prefix_shared_text_names_one_that_answers() {
    let dir = std::env::temp_dir().join(format!(
        "compara-pq-shared-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let ids: Vec<String> = (0..4_000).map(|r| r.to_string()).collect();
    let text = |side: &str| {
        let text = |r: usize| format!("{}{r:06}{side}", "a long text ".repeat(500));
        (0..4_000).map(text).collect::<Vec<String>>()
    };
    let paths = ["a", "b"].map(|side| {
        let path = dir.join(format!("{side}.parquet"));
        let (ids, text) = (Vec::from_iter(ids.iter().map(|v| &**v)), text(side));
        let text = Vec::from_iter(text.iter().map(|v| &**v));
        raw_parquet(&path, [(Stored::Plain, &ids), (Stored::Delta, &text)], 0);
        path
    });
    let [a, b] = &paths;
    let run = |engine: Engine, memory: &str| {
        let mut opt = Options::with_key(["id"]);
        opt.engine = engine.to_string();
        opt.threads = Some(1);
        opt.memory = compara::memory::parse_size(memory);
        opt.row_lists = false;
        compare(a, b, &mut opt).map(|r| r.counts.changed)
    };
    let refused = |engine, memory| run(engine, memory).expect_err("48 MB of text").to_string();
    for memory in ["1M", "8M", "24M"] {
        let said = refused(Engine::Turbo, memory);
        let named = named_memory(&said).unwrap_or_else(|| panic!("{said}"));
        let answered = run(Engine::Turbo, named);
        assert_eq!(answered.expect(memory), 4_000, "{memory}: {said}");
        // `auto` says what the reader that takes the file needs, and that alone.
        assert_eq!(refused(Engine::Auto, memory), said);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A stated budget refuses a Parquet pair, and names the budget that does,
/// the same from the command line and from a library call, under turbo and
/// on the columnar path: each thread counts as the budget has the arenas
/// chosen, not as this process chose them, which a library call never does.
/// Sixteen threads, where the two counts were 56 MB apart.
#[test]
fn a_budget_decides_a_parquet_pair_the_same_from_the_command_line_and_a_library_call() {
    use compara::gendata::{Compression, Format, generate_as};

    let dir = std::env::temp_dir().join(format!(
        "compara-pq-budget-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let (a, b) = (dir.join("a.parquet"), dir.join("b.parquet"));
    generate_as(20_000, &a, &b, 7, Format::Parquet, Compression::None).expect("the pair");
    let cli = |engine: &str, memory: &str| {
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .arg("compare")
            .arg(&a)
            .arg(&b)
            .args(["-k", "account_id,txn_id", "--threads", "16"])
            .args(["--engine", engine, "--memory", memory])
            .env("COMPARA_CONTAIN", "0")
            .env_remove("COMPARA_MEMORY")
            .output()
            .expect("compara runs");
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let library = |engine: &str, memory: &str| {
        let mut opt = Options::with_key(["account_id", "txn_id"]);
        opt.engine = engine.to_string();
        opt.threads = Some(16);
        opt.memory = compara::memory::parse_size(memory);
        // No report, as the command line without -o.
        opt.row_lists = false;
        compare(&a, &b, &mut opt)
    };
    for engine in ["turbo", "auto"] {
        let (code, said) = cli(engine, "1M");
        assert_eq!(code, 2, "{engine}: {said}");
        let line = said.lines().find(|l| l.starts_with("error:")).unwrap();
        let Err(err) = library(engine, "1M") else {
            panic!("{engine}: a library call answered under 1M");
        };
        assert_eq!(format!("error: {err}"), line, "{engine}");
        let memory = named_memory(line).unwrap_or_else(|| panic!("{engine}: {line}"));
        let (code, again) = cli(engine, memory);
        assert_eq!(code, 1, "{engine} at the named --memory {memory}: {again}");
        if let Err(err) = library(engine, memory) {
            panic!("{engine}: a library call at the named --memory {memory}: {err}");
        }
        // A heap limit, far or near, and the C library's own arena setting
        // do not change it either.
        #[cfg(target_os = "linux")]
        {
            let mb: u64 = memory.trim_end_matches('M').parse().expect("a named size");
            for (limit_kb, arenas) in [(4u64 << 20, "1"), (mb * 1024 * 3 / 2, "8")] {
                let at = |memory: &str| {
                    let out = Command::new("sh")
                        .arg("-c")
                        .arg(format!(
                            "ulimit -d {limit_kb}; exec \"$0\" compare \"$1\" \"$2\" -k \
                             account_id,txn_id --threads 16 --engine {engine} --memory {memory}"
                        ))
                        .arg(env!("CARGO_BIN_EXE_compara"))
                        .arg(&a)
                        .arg(&b)
                        .env("COMPARA_CONTAIN", "0")
                        .env("MALLOC_ARENA_MAX", arenas)
                        .env_remove("COMPARA_MEMORY")
                        .output()
                        .expect("compara runs");
                    (
                        out.status.code().unwrap_or(-1),
                        String::from_utf8_lossy(&out.stderr).into_owned(),
                    )
                };
                let (code, limited) = at("1M");
                assert_eq!(code, 2, "{engine} under {limit_kb} KB: {limited}");
                let under = limited.lines().find(|l| l.starts_with("error:"));
                assert_eq!(under, Some(line), "{engine} under {limit_kb} KB");
                let (code, again) = at(memory);
                assert_eq!(code, 1, "{engine} at {memory} under {limit_kb} KB: {again}");
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A library compare under a stated budget holds that budget at the value
/// the command line names, at 16 threads: its threads take the command
/// line's smaller stack, as decided from the budget, where nothing in a
/// library process chooses the C library's arenas. With the runtime's 2 MB
/// stacks the 20,000-row pair here held 45 MB at the 28 MB turbo's refusal
/// names; it holds 22 MB. What is left is glibc's heap a thread: `auto` on
/// 200,000 rows at 32 threads held 44 to 47 MB at the 44 MB named, and holds
/// 36 MB in a process that first calls `hold_budgets_as_the_command_line`, as
/// the last one here does. The call runs in a process of its own, this test
/// run again alone, whose data size (what `ulimit -d` bounds) is read while
/// it runs; Linux only, where that size is in /proc.
#[cfg(target_os = "linux")]
#[test]
fn a_library_compare_holds_the_budget_the_command_line_names() {
    use compara::gendata::{Compression, Format, generate_as};
    const CALL: &str = "COMPARA_TEST_LIBRARY_CALL";
    const NAME: &str = "a_library_compare_holds_the_budget_the_command_line_names";

    let vmdata_kb = || -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
        status
            .lines()
            .find_map(|l| l.strip_prefix("VmData:"))
            .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
            .unwrap_or(0)
    };
    if let Ok(call) = std::env::var(CALL) {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        let [a, b, engine, threads, memory, process] = call.split('\t').collect::<Vec<_>>()[..]
        else {
            panic!("{CALL}: {call}");
        };
        if process == "as the command line" {
            compara::memory::hold_budgets_as_the_command_line();
        }
        let (peak, done) = (
            Arc::new(AtomicU64::new(0)),
            Arc::new(AtomicBool::new(false)),
        );
        let sampler = {
            let (peak, done) = (Arc::clone(&peak), Arc::clone(&done));
            std::thread::Builder::new()
                .stack_size(64 << 10)
                .spawn(move || {
                    while !done.load(Ordering::Acquire) {
                        peak.fetch_max(vmdata_kb(), Ordering::AcqRel);
                        std::thread::sleep(std::time::Duration::from_micros(100));
                    }
                })
                .expect("a sampling thread")
        };
        let mut opt = Options::with_key(["account_id", "txn_id"]);
        opt.engine = engine.to_string();
        opt.threads = threads.parse().ok();
        opt.memory = compara::memory::parse_size(memory);
        opt.row_lists = false;
        let answered = compare(Path::new(a), Path::new(b), &mut opt).map(|_| ());
        peak.fetch_max(vmdata_kb(), Ordering::AcqRel);
        done.store(true, Ordering::Release);
        sampler.join().expect("the sampling thread");
        println!(
            "library call: answered={} vmdata_peak_kb={}",
            answered.is_ok(),
            peak.load(Ordering::Acquire)
        );
        return;
    }

    let dir = std::env::temp_dir().join(format!(
        "compara-pq-library-peak-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let (a, b) = (dir.join("a.parquet"), dir.join("b.parquet"));
    for (rows, engine, threads, process) in [
        (20_000, "turbo", "16", "as it started"),
        (20_000, "auto", "16", "as it started"),
        (200_000, "auto", "32", "as the command line"),
    ] {
        let case = format!("{engine} on {rows} rows at {threads} threads, a process {process}");
        generate_as(rows, &a, &b, 7, Format::Parquet, Compression::None).expect("the pair");
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .arg("compare")
            .arg(&a)
            .arg(&b)
            .args(["-k", "account_id,txn_id", "--threads", threads])
            .args(["--engine", engine, "--memory", "1M"])
            .env("COMPARA_CONTAIN", "0")
            .env_remove("COMPARA_MEMORY")
            .output()
            .expect("compara runs");
        let said = String::from_utf8_lossy(&out.stderr);
        let memory = named_memory(&said).unwrap_or_else(|| panic!("{case}: {said}"));
        let budget = compara::memory::parse_size(memory).expect("a named size");
        let (a, b) = (a.to_str().unwrap(), b.to_str().unwrap());
        let call = [a, b, engine, threads, memory, process].join("\t");
        // The C library's and the runtime's own settings left as a host
        // process has them, unset.
        let out = Command::new(std::env::current_exe().expect("this test"))
            .args([NAME, "--exact", "--nocapture", "--test-threads", "1"])
            .env(CALL, call)
            .env("COMPARA_CONTAIN", "0")
            .env_remove("COMPARA_MEMORY")
            .env_remove("RUST_MIN_STACK")
            .env_remove("MALLOC_ARENA_MAX")
            .env_remove("GLIBC_TUNABLES")
            .output()
            .expect("the library call runs");
        let printed = String::from_utf8_lossy(&out.stdout);
        let line = printed
            .lines()
            .find_map(|l| Some(l.split_once("library call: ")?.1))
            .unwrap_or_else(|| panic!("{case}: {printed}"));
        assert!(
            line.contains("answered=true"),
            "{case}, at {memory}: {line}"
        );
        let peak_kb: u64 = line
            .rsplit("vmdata_peak_kb=")
            .next()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or_else(|| panic!("{case}: {line}"));
        assert!(
            peak_kb << 10 <= budget,
            "{case}: a library call at the named --memory {memory} held {peak_kb} KB"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A stated budget for a Parquet file against a text one is held or refused,
/// as for two Parquet files: the run holds the text file's key index (17
/// bytes a row at the least, before its table) and the program's own beside
/// the Parquet file's decoded columns, and a budget under that is refused, by
/// counts, the same on every machine, with a budget that answers. A
/// 2,000-row Parquet file against a 100,000-row CSV file (index at least
/// 1.7 MB) under 1 MB answered, the Parquet file's own decode being all that
/// was weighed. Either side first, `turbo` and `auto`, 1 and 16 threads; on
/// Linux the named budget also answers as a heap limit (`ulimit -d`).
#[test]
fn a_parquet_file_against_a_text_one_is_held_to_a_stated_budget_or_refused() {
    use compara::gendata::{Compression, Format, generate_as};

    let dir = std::env::temp_dir().join(format!(
        "compara-pq-text-budget-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).expect("a temp directory");
    let (pq, unused_pq) = (dir.join("a.parquet"), dir.join("b.parquet"));
    let (unused_csv, csv) = (dir.join("a.csv"), dir.join("b.csv"));
    generate_as(
        2_000,
        &pq,
        &unused_pq,
        7,
        Format::Parquet,
        Compression::None,
    )
    .expect("Parquet");
    generate_as(
        100_000,
        &unused_csv,
        &csv,
        7,
        Format::Csv,
        Compression::None,
    )
    .expect("CSV");
    let run = |first: &Path, second: &Path, engine: &str, threads: &str, memory: &str| {
        let out = Command::new(env!("CARGO_BIN_EXE_compara"))
            .arg("compare")
            .arg(first)
            .arg(second)
            .args(["-k", "account_id,txn_id", "--threads", threads])
            .args(["--engine", engine, "--memory", memory])
            .env("COMPARA_CONTAIN", "0")
            .env_remove("COMPARA_MEMORY")
            .output()
            .expect("compara runs");
        (
            out.status.code().unwrap_or(-1),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    for (first, second) in [(&pq, &csv), (&csv, &pq)] {
        for engine in ["turbo", "auto"] {
            for threads in ["1", "16"] {
                let case = format!("{engine}, {threads} threads, {}", first.display());
                let (code, said) = run(first, second, engine, threads, "1M");
                assert_eq!(code, 2, "{case}: answered under 1M: {said}");
                let line = said.lines().find(|l| l.starts_with("error:")).unwrap();
                assert!(line.contains("key indexes"), "{case}: {line}");
                let memory = named_memory(line).unwrap_or_else(|| panic!("{case}: {line}"));
                let (code, again) = run(first, second, engine, threads, memory);
                assert_eq!(code, 1, "{case} at the named --memory {memory}: {again}");
                #[cfg(target_os = "linux")]
                {
                    let mb: u64 = memory.trim_end_matches('M').parse().expect("a named size");
                    let out = Command::new("sh")
                        .arg("-c")
                        .arg(format!(
                            "ulimit -d {}; exec \"$0\" compare \"$1\" \"$2\" -k \
                             account_id,txn_id --threads {threads} --engine {engine} \
                             --memory {memory}",
                            mb * 1024
                        ))
                        .arg(env!("CARGO_BIN_EXE_compara"))
                        .arg(first)
                        .arg(second)
                        .env("COMPARA_CONTAIN", "0")
                        .env_remove("COMPARA_MEMORY")
                        .output()
                        .expect("compara runs");
                    assert_eq!(
                        out.status.code(),
                        Some(1),
                        "{case} at {memory} under a heap limit of as much: {}",
                        String::from_utf8_lossy(&out.stderr)
                    );
                }
            }
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// Where more rows differ than a report shows, each column chooses those with
/// the least keys, and holds their keys while it does: the budget counts one
/// such list, and as many choose at once as it holds. It counted none, so with
/// long keys the run held more than `--memory` allows.
#[cfg(target_os = "linux")]
#[test]
fn the_keys_a_report_s_rows_are_chosen_by_are_counted_in_a_stated_budget() {
    const ROWS: usize = 40_000;
    let dir = std::env::temp_dir().join(format!(
        "compara-pq-keys-budget-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let keys: Vec<String> = (0..ROWS)
        .map(|i| format!("{:0600}", (i * 40_503) % ROWS))
        .collect();
    let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
    let (a, b) = (dir.join("a.parquet"), dir.join("b.parquet"));
    for (file, value) in [(&a, "x"), (&b, "y")] {
        let values = vec![value; ROWS];
        raw_parquet(file, [(Stored::Plain, &keys), (Stored::Plain, &values)], 0);
    }
    let report = dir.join("report.html");
    let report = report.to_str().unwrap();
    holds_at_the_budget_named(&dir, &["--max-rows", "9999", "-o", report]);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Has `auto` compare `a.parquet` and `b.parquet` of `dir` on `id`, with
/// `more`, under the least budget it names, once a smaller one was refused and
/// so on until it answers, and there again under a heap limit of as much.
#[cfg(target_os = "linux")]
fn holds_at_the_budget_named(dir: &Path, more: &[&str]) {
    // What `compare` ends with and says under `memory`, in megabytes, and under
    // a heap limit of `limit`.
    let run = |threads: &str, memory: u64, limit: Option<u64>| {
        let limit = limit.map_or("unlimited".to_string(), |mb| (mb * 1024).to_string());
        let ran = Command::new("sh")
            .arg("-c")
            .arg("ulimit -d \"$0\"; exec \"$@\"")
            .arg(limit)
            .arg(env!("CARGO_BIN_EXE_compara"))
            .arg("compare")
            .args([dir.join("a.parquet"), dir.join("b.parquet")])
            .args(["-k", "id", "--engine", "auto", "--threads", threads])
            .args(["--memory", &format!("{memory}M")])
            .args(more)
            .env("COMPARA_CONTAIN", "0")
            .env_remove("COMPARA_MEMORY")
            .output()
            .expect("compara runs");
        let said = String::from_utf8_lossy(&ran.stderr).into_owned();
        (ran.status.code(), said)
    };
    for threads in ["1", "4", "8", "16"] {
        // The least budget named each time, until it answers there.
        let (mut memory, mut tries) = (1, 0);
        loop {
            let (code, said) = run(threads, memory, None);
            if code == Some(1) {
                break;
            }
            let named = said.rsplit("--memory ").find_map(|rest| {
                let digits = rest.split(|c: char| !c.is_ascii_digit()).next()?;
                digits.parse::<u64>().ok()
            });
            tries += 1;
            assert!(code == Some(2) && tries < 5, "{threads} threads: {said}");
            memory = named.unwrap_or_else(|| panic!("no budget named: {said}"));
        }
        let (code, said) = run(threads, memory, Some(memory));
        assert_eq!(code, Some(1), "{threads} threads at {memory}M: {said}");
    }
}

/// The keys of the rows a report lists are held twice while a list is made, and
/// those that repeat in a section of their own: counted, where they are long,
/// with the export's own lists of them and without.
#[test]
#[cfg(target_os = "linux")]
fn the_keys_a_report_lists_are_counted_in_a_stated_budget() {
    const ROWS: usize = 30_000;
    let dir = std::env::temp_dir().join(format!(
        "compara-pq-listed-keys-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let [export, report] = ["export", "report.html"].map(|name| dir.join(name));
    let [export, report] = [&export, &report].map(|path| path.to_str().unwrap());
    // Which key row `i` of A has, and of B: none in common; every one twice in
    // each file; and a third in A alone, a third in both, a third in B alone.
    type KeyOf = fn(usize) -> usize;
    let pairs: [[KeyOf; 2]; 3] = [
        [|i| i, |i| ROWS + i],
        [|i| i / 2, |i| i / 2],
        [|i| i, |i| ROWS / 2 + i],
    ];
    for of in pairs {
        for (file, of, value) in [("a.parquet", of[0], "x"), ("b.parquet", of[1], "y")] {
            let keys: Vec<String> = (0..ROWS).map(|i| format!("{:0600}", of(i))).collect();
            let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
            let values = vec![value; ROWS];
            let columns = [(Stored::Plain, &keys[..]), (Stored::Plain, &values[..])];
            raw_parquet(&dir.join(file), columns, 0);
        }
        holds_at_the_budget_named(&dir, &["-o", report]);
        let both = ["--max-rows", "100", "--export-dir", export, "-o", report];
        holds_at_the_budget_named(&dir, &both);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A cell with a comma or a quote is written between quotes, so an export's
/// block is longer than its cells: by a few bytes, for which its buffer took
/// twice the room, or by as much again. Few rows of long cells are one block.
#[test]
#[cfg(target_os = "linux")]
fn an_export_s_quoted_cells_hold_in_a_stated_budget() {
    let dir = std::env::temp_dir().join(format!(
        "compara-pq-quoted-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let export = dir.join("export");
    let ids: Vec<String> = (0..1_900).map(|i| format!("{i:04}")).collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    for cell in ["x".repeat(2_040) + ",", "\"x".repeat(1_020)] {
        for (file, side) in [("a.parquet", "a"), ("b.parquet", "b")] {
            let cell = format!("{side}{cell}");
            let cells = vec![cell.as_str(); ids.len()];
            let columns = [(Stored::Plain, &ids[..]), (Stored::Plain, &cells[..])];
            raw_parquet(&dir.join(file), columns, 0);
        }
        holds_at_the_budget_named(&dir, &["--export-dir", export.to_str().unwrap()]);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// The numbers of a Parquet file are held as text beside another file's, and
/// the budget named counts them no longer than the least and the greatest that
/// the footer tells: 20 bytes each before, whatever they were.
#[test]
fn a_parquet_file_s_numbers_count_no_longer_than_its_footer_tells() {
    const ROWS: usize = 200_000;
    let dir = std::env::temp_dir().join(format!(
        "compara-pq-numbers-budget-{}-{}",
        std::process::id(),
        fixture_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let ids: Vec<String> = (0..ROWS).map(|i| (100_000 + i).to_string()).collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    let values: Vec<&str> = (0..ROWS).map(|i| ["-7", "12", "305"][i % 3]).collect();
    let (a, b) = (dir.join("a.parquet"), dir.join("b.csv"));
    raw_parquet(&a, [(Stored::Int, &ids), (Stored::Int, &values)], 0);
    let rows = ids.iter().zip(&values);
    let text: String = rows.map(|(id, v)| format!("{id},{v}\n")).collect();
    std::fs::write(&b, format!("id,v\n{text}")).unwrap();
    let run = |megabytes: u64| {
        let mut opt = Options::with_key(["id"]);
        opt.threads = Some(1);
        opt.row_lists = false;
        opt.memory = Some(megabytes << 20);
        compare(&a, &b, &mut opt)
    };
    let said = run(1).expect_err("1 MB holds neither file").to_string();
    let named = said.split("--memory ").nth(1).and_then(|rest| {
        let digits = rest.split(|c: char| !c.is_ascii_digit()).next()?;
        digits.parse::<u64>().ok()
    });
    let named = named.unwrap_or_else(|| panic!("no budget named: {said}"));
    // The run's own, both indexes at 24 B a row, two fields a row and the text:
    // 6 bytes and 4, where it was 40.
    let most = (6 << 20) + ROWS as u64 * (2 * 24 + 2 * 8 + 8 + 10);
    assert!(named << 20 <= most + (1 << 20), "{named} MB named: {said}");
    let answered = run(named).unwrap_or_else(|e| panic!("at {named} MB: {e}"));
    let counts = &answered.counts;
    assert_eq!((counts.changed, counts.matched), (0, ROWS as i64));
    let _ = std::fs::remove_dir_all(&dir);
}
