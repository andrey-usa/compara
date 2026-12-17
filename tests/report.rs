//! The report is one self-contained file that any of the five implementations
//! could have produced.

use std::fs;
use std::path::PathBuf;

use compara::contract::{CellDiff, CompareResult};
use compara::engine::{compare, compare_packed};
use compara::options::{Engine, Options};
use compara::render;
use compara::report::render_packed;

/// Each test gets its own directory: they run in parallel and each cleans up
/// after itself, so a shared one would be deleted out from under a sibling.
fn sample() -> (CompareResult, PathBuf) {
    use std::sync::atomic::{AtomicU32, Ordering};
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let dir = std::env::temp_dir().join(format!(
        "compara-report-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir).expect("temp dir");
    let a = dir.join("a.csv");
    let b = dir.join("b.csv");
    fs::write(&a, "id,name,qty\n1,ann,5\n2,bob,7\n3,cid,9\n").expect("write");
    fs::write(&b, "id,name,qty\n1,ann,5\n2,bob,8\n4,dee,1\n").expect("write");
    let mut opt = Options::with_key(["id"]);
    opt.engine = Engine::Native.label().to_string();
    let result = compare(&a, &b, &mut opt).expect("compare");
    (result, dir)
}

/// Extracts the payload element's mode and body.
fn payload(html: &str) -> (String, String) {
    let open = "<script id=\"payload\" type=\"application/";
    let start = html.find(open).expect("payload element") + open.len();
    let mode_end = start + html[start..].find("\">").expect("payload mode");
    let body_start = mode_end + 2;
    let body_end = body_start + html[body_start..].find("</script>").expect("payload end");
    (
        html[start..mode_end].to_string(),
        html[body_start..body_end].to_string(),
    )
}

/// The report has to work from a file:// URL with no network at all, so nothing
/// in it may point outwards.
#[test]
fn the_report_is_self_contained() {
    let (result, dir) = sample();
    let html = render(&result, true).expect("render");
    for forbidden in ["http://", "https://", "<link", "src=\"//"] {
        assert!(
            !html.contains(forbidden),
            "the report reaches outside itself: {forbidden}"
        );
    }
    for placeholder in ["__TITLE__", "__MODE__", "__PAYLOAD__"] {
        assert!(
            !html.contains(placeholder),
            "{placeholder} was left unsubstituted"
        );
    }
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn the_gzip_payload_is_smaller_than_plain_json() {
    let (result, dir) = sample();
    let compressed = render(&result, true).expect("render");
    let plain = render(&result, false).expect("render");
    let (mode, body) = payload(&compressed);
    assert_eq!(mode, "gzip");
    assert!(!body.is_empty());
    assert!(
        compressed.len() < plain.len(),
        "gzip payload ({}) is no smaller than plain JSON ({})",
        compressed.len(),
        plain.len()
    );
    let _ = fs::remove_dir_all(dir);
}

/// An uncompressed payload sits inside a `<script>`, where markup in a value
/// can end the element early (`</script>`) or, subtler, keep it from ending at
/// all (`<!--<script>`, which leaves the element's own end tag as data and the
/// report's code with it). No `<` may reach the page; JSON reads `\u003c`.
#[test]
fn a_plain_payload_holds_no_markup() {
    let (mut result, dir) = sample();
    for name in ["a</script>x.csv", "a<!--<script>x.csv", "<!--"] {
        result.meta.a.name = name.to_string();
        let html = render(&result, false).expect("render");
        let (mode, body) = payload(&html);
        assert_eq!(mode, "json");
        assert!(!body.contains('<'), "markup in the payload: {name}");
        let decoded: serde_json::Value = serde_json::from_str(&body).expect("valid JSON");
        assert_eq!(decoded["meta"]["a"]["name"], name);
    }
    let _ = fs::remove_dir_all(dir);
}

#[test]
fn the_title_is_html_escaped() {
    let (mut result, dir) = sample();
    result.meta.a.name = "<img onerror=\"x\">".to_string();
    let html = render(&result, true).expect("render");
    assert!(!html.contains("<img onerror="), "the title was not escaped");
    let _ = fs::remove_dir_all(dir);
}

/// A file name that spells one of the template's slots is text in the title,
/// not a place to put the payload: `x__PAYLOAD__.csv` took the payload into
/// the title and left the report's own slot empty, so the page said the
/// browser could not decode it.
#[test]
fn a_file_name_that_spells_a_slot_stays_a_file_name() {
    let (mut result, dir) = sample();
    for compress in [true, false] {
        result.meta.a.name = "x__PAYLOAD____MODE____TITLE__.csv".to_string();
        let html = render(&result, compress).expect("render");
        let title = &html[html.find("<title>").unwrap() + 7..html.find("</title>").unwrap()];
        assert!(
            title.starts_with("x__PAYLOAD____MODE____TITLE__.csv"),
            "{title}"
        );
        let (mode, body) = payload(&html);
        assert_eq!(mode, if compress { "gzip" } else { "json" });
        assert_ne!(body, "__PAYLOAD__", "the payload went elsewhere");
        if !compress {
            let decoded: serde_json::Value = serde_json::from_str(&body).expect("valid JSON");
            assert_eq!(
                decoded["meta"]["a"]["name"],
                "x__PAYLOAD____MODE____TITLE__.csv"
            );
        }
    }
    let _ = fs::remove_dir_all(dir);
}

/// The page forbids the network itself, ahead of any script, so a value that
/// ever got past the escaping still could not load or send anything.
#[test]
fn the_report_forbids_the_network_itself() {
    let (result, dir) = sample();
    for compress in [true, false] {
        let html = render(&result, compress).expect("render");
        let csp = html
            .find("<meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none';")
            .expect("a Content-Security-Policy");
        assert!(
            csp < html.find("<script").expect("a script"),
            "the policy comes after a script"
        );
    }
    let _ = fs::remove_dir_all(dir);
}

/// The compact `[column, a, b]` triple every implementation reads.
#[test]
fn a_cell_diff_serialises_as_a_triple() {
    let diff = CellDiff {
        column: 2,
        a: Some("x".into()),
        b: None,
    };
    assert_eq!(
        serde_json::to_string(&diff).expect("json"),
        r#"[2,"x",null]"#
    );
}

/// `sortmerge` keeps a report's rows packed and writes the payload from them
/// (`render_packed`); the report must be the one its rows as cells give
/// (`render`), byte for byte, compressed or not.
#[test]
fn a_packed_report_is_the_report_of_its_cells() {
    let (_, dir) = sample();
    let (a, b) = (dir.join("a.csv"), dir.join("b.csv"));
    let mut opt = Options::with_key(["id"]);
    opt.engine = Engine::SortMerge.label().to_string();
    let (result, packed) = compare_packed(&a, &b, &mut opt.clone()).expect("compare");
    let packed = packed.expect("sortmerge keeps the report's rows packed");
    let mut cells = compare(&a, &b, &mut opt).expect("compare");
    cells.meta = result.meta.clone();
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
            "compress {compress}: the packed report differs from its cells' report \
             ({} bytes vs {}); first differing byte at {:?}",
            got.len(),
            want.len(),
            got.bytes().zip(want.bytes()).position(|(x, y)| x != y)
        );
    }
    let (_, body) = payload(
        &render_packed(
            &packed.head(&result.meta),
            packed.sections(&result.dup_a, &result.dup_b),
            false,
        )
        .expect("render_packed"),
    );
    let parsed: serde_json::Value =
        serde_json::from_str(&body).expect("the payload is one JSON object");
    assert_eq!(parsed["counts"]["changed"], 1);
    fs::remove_dir_all(dir).ok();
}

/// A section cut at `--max-rows` shows the rows with the least keys under
/// every engine, keys ordered as the section is sorted: by their text a byte
/// at a time, a key before every longer key it begins (`k1` < `k10` < `k9`),
/// a quoted key by what it holds, an empty key cell after every value. The
/// rows are in no key order, and enough of them that each list is trimmed to
/// its least keys many times over at the smaller caps.
#[test]
fn a_cut_section_shows_the_least_keys_under_every_engine() {
    let (_, dir) = sample();
    let (a, b) = (dir.join("least_a.csv"), dir.join("least_b.csv"));
    let id = |i: u32| match i % 5 {
        0 => format!("k{i}"),
        1 => format!("\"k,{i}\""),
        2 => format!("\"k\"\"{i}\""),
        3 => format!("é{i}"),
        _ => format!("K{}", i * 31),
    };
    let order = |n: u32| (0..n).map(move |i| (i * 7919) % n);
    let (mut a_text, mut b_text) = (String::from("id,g,qty\n"), String::from("id,g,qty\n"));
    for i in order(3000) {
        // A sixth only in A, a sixth only in B, every third matched row changed;
        // some rows with an empty second key cell.
        let g = if i % 7 == 0 { "" } else { "x" };
        if i % 6 != 5 {
            a_text.push_str(&format!("{},{g},{i}\n", id(i)));
        }
        if i % 6 != 4 {
            let qty = if i % 3 == 0 { i + 1 } else { i };
            b_text.push_str(&format!("{},{g},{qty}\n", id(i)));
        }
    }
    fs::write(&a, a_text).expect("write");
    fs::write(&b, b_text).expect("write");
    for max_rows in [1, 2, 3, 10, 99, 400, 5000] {
        let run = |engine: Engine| {
            let mut opt = Options::with_key(["id", "g"]);
            opt.engine = engine.label().to_string();
            opt.max_rows = max_rows;
            compare(&a, &b, &mut opt).expect("compare")
        };
        let native = run(Engine::Native);
        assert!(native.counts.changed > 0 && native.counts.added > 0 && native.counts.removed > 0);
        for engine in [Engine::SortMerge, Engine::Turbo] {
            let got = run(engine);
            for (name, want, got) in [
                ("changed", &native.changed, &got.changed),
                ("added", &native.added, &got.added),
                ("removed", &native.removed, &got.removed),
            ] {
                assert_eq!(
                    want, got,
                    "{engine:?} --max-rows {max_rows}: the {name} section shows other rows than native"
                );
            }
        }
    }
    fs::remove_dir_all(dir).ok();
}

/// Every engine but the columnar one keeps a report's rows packed and writes
/// the payload from them; the report must be the one its rows as cells give,
/// byte for byte, past `--max-rows` too. A list holds one row past its cap,
/// which says only that the cap was reached: `sortmerge`'s payload showed
/// that row, one more than `--max-rows` and than the cells give.
#[test]
fn a_packed_report_past_the_cap_is_the_report_of_its_cells() {
    let (_, dir) = sample();
    let (a, b) = (dir.join("wide_a.csv"), dir.join("wide_b.csv"));
    // Rows 1-12 against 5-16: four removed, four added, and every second
    // matched row changed, in an order neither file sorts by.
    let ids = |from: u32| (from..from + 12).map(|i| (i * 7) % 23 + 100);
    let mut a_text = String::from("id,name,qty\n");
    let mut b_text = a_text.clone();
    for id in ids(1) {
        a_text.push_str(&format!("{id},n{id},{id}\n"));
    }
    for id in ids(5) {
        let qty = if id % 2 == 0 { id + 1 } else { id };
        b_text.push_str(&format!("{id},n{id},{qty}\n"));
    }
    fs::write(&a, a_text).expect("write");
    fs::write(&b, b_text).expect("write");
    for engine in [Engine::SortMerge, Engine::Native, Engine::Turbo] {
        for max_rows in [1, 2, 3, 4, 5, 100] {
            let mut opt = Options::with_key(["id"]);
            opt.engine = engine.label().to_string();
            opt.max_rows = max_rows;
            let (result, packed) = compare_packed(&a, &b, &mut opt.clone()).expect("compare");
            let packed = packed.expect("the engine keeps the report's rows packed");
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
                    "{engine:?} --max-rows {max_rows} compress {compress}: the packed report \
                     differs from its cells' report ({} bytes vs {})",
                    got.len(),
                    want.len(),
                );
            }
        }
    }
    fs::remove_dir_all(dir).ok();
}
