#![no_main]
// compara.toml, the subset of TOML src/profiles.rs reads. Input = the file's bytes. What was read
// is written back as TOML and read again: the same profiles, or a string or a list was misread.
#[path = "hook.rs"]
mod hook;
use compara::profiles::{parse, Profile};
use libfuzzer_sys::fuzz_target;
use std::fmt::Write;

fuzz_target!(|data: &[u8]| {
    hook::arm("profiles", data);
    // The file is read as UTF-8 or refused before the parser sees it.
    let Ok(text) = std::str::from_utf8(data) else {
        return;
    };
    let Ok(read) = parse(text) else { return };
    let mut toml = String::new();
    for (name, profile) in &read {
        written(&mut toml, name, profile);
    }
    let again = parse(&toml).unwrap_or_else(|e| panic!("{e}, in what was read, as:\n{toml}"));
    // As text: a tolerance of `nan` is read, for the options to refuse, and equals nothing.
    assert_eq!(read.len(), again.len(), "profiles lost in:\n{toml}");
    for (name, profile) in &read {
        assert_eq!(
            format!("{profile:?}"),
            format!("{:?}", again[name]),
            "in:\n{toml}"
        );
    }
});

/// The profile as a table. Lists alternate between one line and a line an item.
fn written(out: &mut String, name: &str, p: &Profile) {
    writeln!(out, "[profiles.{}]", quoted(name)).unwrap();
    for (i, (key, list)) in [
        ("key", &p.key),
        ("compare", &p.compare),
        ("ignore", &p.ignore),
    ]
    .into_iter()
    .enumerate()
    {
        if let Some(list) = list {
            let end = if i % 2 == 0 { " " } else { " # ]\n" };
            write!(out, "{key} = [{end}").unwrap();
            for item in list {
                write!(out, "{},{end}", quoted(item)).unwrap();
            }
            writeln!(out, "]").unwrap();
        }
    }
    for (key, flag) in [
        ("trim", p.trim),
        ("ignore_case", p.ignore_case),
        ("empty_is_null", p.empty_is_null),
        ("allow_extra_fields", p.allow_extra_fields),
    ] {
        if let Some(flag) = flag {
            writeln!(out, "{key} = {flag}").unwrap();
        }
    }
    if let Some(n) = p.tolerance {
        writeln!(out, "tolerance = {n}").unwrap();
    }
    if let Some(n) = p.max_rows {
        writeln!(out, "max_rows = {n}").unwrap();
    }
    if let Some(c) = p.delimiter {
        writeln!(out, "delimiter = {}", quoted(&c.to_string())).unwrap();
    }
    for (key, text) in [("encoding", &p.encoding), ("engine", &p.engine)] {
        if let Some(text) = text {
            writeln!(out, "{key} = {} # \"", quoted(text)).unwrap();
        }
    }
}

/// A basic string: every escape the reader has, and nothing else escaped.
fn quoted(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c if c.is_control() => write!(out, "\\u{:04X}", c as u32).unwrap(),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}
