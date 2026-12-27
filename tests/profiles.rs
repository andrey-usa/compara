//! compara.toml profiles, which the other implementations read too.

use std::collections::HashMap;
use std::fs;
use std::sync::mpsc;
use std::time::Duration;

use compara::options::Options;
use compara::profiles;

const CONFIG: &str = r#"
# a comment
[profiles.orders]
key       = ["order_id", "line_no"]
compare   = ["qty", "price"]
ignore    = ["updated_at"]   # trailing comment
trim      = true
tolerance = 0.005
max_rows  = 100
engine    = "native"

[profiles.other]
key = ["id"]
"#;

#[test]
fn a_profile_becomes_the_base_layer_of_the_options() {
    let found = profiles::parse(CONFIG).expect("parse");
    assert_eq!(found.len(), 2);

    let mut opt = Options::default();
    found["orders"].clone().apply_to(&mut opt);
    assert_eq!(opt.key, vec!["order_id", "line_no"]);
    assert_eq!(
        opt.compare,
        Some(vec!["qty".to_string(), "price".to_string()])
    );
    assert_eq!(
        opt.ignore,
        vec!["updated_at"],
        "a trailing comment leaked into ignore"
    );
    assert!(opt.trim);
    assert_eq!(opt.tolerance, 0.005);
    assert_eq!(opt.max_rows, 100);
    assert_eq!(opt.engine, "native");

    // Anything given on the command line is applied after, and wins.
    opt.max_rows = 7;
    assert_eq!(opt.max_rows, 7);
}

/// The example the repository ships has to be one this reads.
#[test]
fn the_shipped_example_parses() {
    let text = fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/compara.example.toml"))
        .expect("the example");
    let found = profiles::parse(&text).expect("parse");
    assert_eq!(
        found["demo"].key,
        Some(vec!["account_id".into(), "txn_id".into()])
    );
    assert_eq!(found["demo"].trim, Some(true));
    assert_eq!(found["report"].engine.as_deref(), Some("turbo"));
}

/// A list written one name to a line, as a formatter writes it. Read a line
/// at a time it was an empty key, and the comparison was refused for having
/// none.
#[test]
fn a_list_may_run_over_lines() {
    let found = profiles::parse(
        r#"
[profiles.orders]
key = [
  "order_id",   # the order
  "line_no",
]
ignore = [ "updated_at"
         , 'run # id' ]
trim = true
"#,
    )
    .expect("parse");
    let p = &found["orders"];
    assert_eq!(p.key, Some(vec!["order_id".into(), "line_no".into()]));
    assert_eq!(p.ignore, Some(vec!["updated_at".into(), "run # id".into()]));
    assert_eq!(p.trim, Some(true));

    let err = profiles::parse("[profiles.x]\nkey = [\n \"id\",\n").unwrap_err();
    assert!(err.to_string().contains("never closed"), "{err}");
}

/// What `parse` makes of `text`, or a panic after a minute. The files below
/// are a few megabytes: read once, milliseconds; a part of them read again on
/// every line, minutes. No machine is slow enough to mix them up.
fn parsed_in_time(text: String) -> compara::Result<HashMap<String, profiles::Profile>> {
    let (send, receive) = mpsc::channel();
    std::thread::spawn(move || send.send(profiles::parse(&text)));
    receive
        .recv_timeout(Duration::from_secs(60))
        .expect("still reading the profiles after a minute")
}

/// The list so far was read again on every line for the bracket that closes
/// it: 256 KB of lines took 46 seconds.
#[test]
fn a_list_over_many_lines_is_read_once() {
    let lines = "\n".repeat(1_000_000);
    let err = parsed_in_time(format!("[profiles.x]\nkey = [{lines}")).unwrap_err();
    assert!(err.to_string().contains("never closed"), "{err}");

    let found = parsed_in_time(format!("[profiles.x]\nkey = [{lines}'id']\n")).expect("parse");
    assert_eq!(found["x"].key, Some(vec!["id".into()]));
}

/// A string left open at the end of a line is still open on the next one: a
/// bracket in it closes nothing.
#[test]
fn a_bracket_in_a_string_over_two_lines_does_not_close_the_list() {
    for (list, item) in [
        ("[\"a\n], \\\"\n] b\"]", "a ], \" ] b"),
        ("['a\n], \\\n] b']", "a ], \\ ] b"),
    ] {
        let found = profiles::parse(&format!("[profiles.x]\nkey = {list}\n")).expect(list);
        assert_eq!(found["x"].key, Some(vec![item.into()]), "{list}");
    }
}

/// The profile's name was copied for every line under it.
#[test]
fn a_long_profile_name_is_not_read_again_for_every_key() {
    let name = "n".repeat(2_000_000);
    let keys = "key=a\n".repeat(400_000);
    let found = parsed_in_time(format!("[profiles.{name}]\n{keys}")).expect("parse");
    assert_eq!(found[&name].key, Some(vec!["a".into()]));
}

/// A key a profile does not have is a misspelt one, and used to change
/// nothing without a word: `ignore_cas = true` compared with case.
#[test]
fn a_key_no_profile_has_is_refused_by_name() {
    let err = profiles::parse("[profiles.x]\nkey = [\"id\"]\nignore_cas = true\n").unwrap_err();
    let text = err.to_string();
    assert!(
        text.starts_with(
            "line 3: unknown key `ignore_cas` in profile x (did you mean `ignore_case`?)"
        ),
        "{text}"
    );
    let err = profiles::parse("[profiles.x]\nthreads = 4\n").unwrap_err();
    let text = err.to_string();
    assert!(
        text.contains("unknown key `threads`") && !text.contains("did you mean"),
        "{text}"
    );
    // A table that is not a profile is someone else's.
    let found = profiles::parse("[tool.other]\nanything = 1\n[profiles.x]\nkey = [\"id\"]\n")
        .expect("parse");
    assert_eq!(found.len(), 1);
}

/// `trim = yes` did not trim, and did not say so.
#[test]
fn a_flag_is_true_or_false() {
    for bad in ["yes", "1", "\"true\"", "True"] {
        let err = profiles::parse(&format!("[profiles.x]\ntrim = {bad}\n")).unwrap_err();
        assert!(
            err.to_string().contains("trim must be true or false"),
            "{bad}: {err}"
        );
    }
    let found = profiles::parse("[profiles.x]\ntrim = false # off\nignore_case = true\n").unwrap();
    assert_eq!(
        (found["x"].trim, found["x"].ignore_case),
        (Some(false), Some(true))
    );
    let err = profiles::parse("[profiles.x]\ntolerance = lots\n").unwrap_err();
    assert!(
        err.to_string().contains("tolerance must be a number"),
        "{err}"
    );
}

/// A tab is `"\t"` in TOML, and that was read as a backslash.
#[test]
fn a_delimiter_is_one_character_however_it_is_spelt() {
    for (written, want) in [
        (r#""\t""#, '\t'),
        (r#"'\t'"#, '\t'),
        (r#""tab""#, '\t'),
        (r#"";""#, ';'),
        (r#""|""#, '|'),
    ] {
        let found = profiles::parse(&format!("[profiles.x]\ndelimiter = {written}\n"))
            .unwrap_or_else(|e| panic!("{written}: {e}"));
        assert_eq!(found["x"].delimiter, Some(want), "{written}");
    }
    let err = profiles::parse("[profiles.x]\ndelimiter = \";;\"\n").unwrap_err();
    assert!(err.to_string().contains("must be one character"), "{err}");
}

/// A profile name that is not in the file is answered with the ones that are.
#[test]
fn a_profile_not_found_names_the_ones_there_are() {
    let found = profiles::parse(CONFIG).expect("parse");
    let err = profiles::not_found("order", Some(std::path::Path::new("compara.toml")), &found);
    assert!(err.is_input());
    assert_eq!(
        err.to_string(),
        "profile not found: order (compara.toml has: orders, other)"
    );
    let none = profiles::not_found("x", None, &Default::default()).to_string();
    assert!(none.contains("no compara.toml here"), "{none}");
}

#[test]
fn an_explicit_config_path_that_does_not_exist_is_an_error() {
    let missing = std::env::temp_dir().join("compara-no-such-config.toml");
    let _ = fs::remove_file(&missing);
    assert!(profiles::load(Some(&missing.to_string_lossy())).is_err());
}

#[test]
fn parse_list_drops_empty_entries() {
    assert_eq!(compara::parse_list(" a, b ,,c "), vec!["a", "b", "c"]);
    assert!(compara::parse_list("  ").is_empty());
}

/// A profile's tab delimiter is written `"\t"` or `"tab"`; the escape used to
/// be read as a backslash, and a longer value as its first character.
#[test]
fn a_profile_names_a_tab_delimiter() {
    for (written, read) in [(r#""\t""#, '\t'), (r#""tab""#, '\t'), (r#"";""#, ';')] {
        let found = profiles::parse(&format!(
            "[profiles.p]\nkey = [\"id\"]\ndelimiter = {written}\n"
        ))
        .expect("parse");
        let mut opt = Options::default();
        found["p"].clone().apply_to(&mut opt);
        assert_eq!(opt.delimiter, Some(read), "{written}");
    }
    let refused = profiles::parse("[profiles.p]\nkey = [\"id\"]\ndelimiter = \"ab\"\n");
    assert!(refused.is_err(), "a two-character delimiter was accepted");
}

/// A checked-out repository brings the file `--profile` reads: what is wrong
/// in it is said in a line, not repeated whole, and not to a terminal that
/// would act on it.
#[test]
fn an_error_repeats_a_line_s_worth_of_the_file() {
    let long = "\u{1b}[2Jx".repeat(100_000);
    let table = "[profiles.p]\n";
    for text in [
        format!("[{long}"),
        format!("[profiles.{long}]\nx"),
        format!("[profiles.{long}]\nx = 1"),
        format!("[profiles.\"{long}]"),
        format!("{table}{long}"),
        format!("{table}{long} = 1"),
        format!("{table}{long} = ["),
        format!("{table}key = '{long}"),
        format!("{table}key = \"{long}"),
        format!("{table}key = \"\\u{long}"),
        format!("{table}key = \"\\q{long}"),
        format!("{table}key = 'a' {long}"),
        format!("{table}key = ['a'] {long}"),
        format!("{table}key = ['a' {long}]"),
        format!("{table}trim = {long}"),
        format!("{table}tolerance = {long}"),
        format!("{table}max_rows = {long}"),
        format!("{table}delimiter = '{long}'"),
    ] {
        let said = profiles::parse(&text)
            .expect_err("a mistake in the file")
            .to_string();
        let start: String = said.chars().take(300).collect();
        assert!(said.len() < 1_200, "{} bytes: {start}", said.len());
        assert!(!said.contains('\u{1b}'), "{start:?}");
    }
    // What a profile may set to any text is refused where it is used.
    let long = "\u{1b}[2J\u{9b}x".repeat(100_000);
    let engine = long.parse::<compara::options::Engine>().map(|_| ());
    let encoding = compara::options::encoding_note(&long).map(|_| ());
    let utf_16 = compara::options::encoding_note(&format!("utf-16{long}")).map(|_| ());
    for said in [engine, encoding, utf_16] {
        let said = said.expect_err("no such name").to_string();
        assert!(said.len() < 1_200, "{} bytes", said.len());
        assert!(!said.contains(['\u{1b}', '\u{9b}']), "{said:?}");
    }
    let names: String = (0..5_000).map(|i| format!("[profiles.p{i}]\n")).collect();
    let found = profiles::parse(&names).expect("parse");
    let said = profiles::not_found("q", Some("c.toml".as_ref()), &found).to_string();
    assert!(
        said.contains("p0, p1, ") && said.contains(", … (5000 in all)"),
        "{said}"
    );
}

#[test]
fn a_file_too_long_for_profiles_is_refused_unread() {
    let path = std::env::temp_dir().join(format!("compara-long-{}.toml", std::process::id()));
    let file = path.to_str().expect("a UTF-8 path");
    let text = |bytes: usize| format!("[profiles.p]\ntrim = true\n#{}", "x".repeat(bytes - 26));
    fs::write(&path, text(1 << 20)).expect("a file");
    let whole = profiles::load(Some(file));
    fs::write(&path, text((1 << 20) + 1)).expect("a file");
    let longer = profiles::load(Some(file));
    // Three gigabytes that take no room on disk.
    let sparse = fs::File::create(&path).and_then(|f| f.set_len(3 << 30));
    let sparse = sparse.map(|()| profiles::load(Some(file)));
    fs::remove_file(&path).expect("the file");
    assert_eq!(whole.expect("a megabyte")["p"].trim, Some(true));
    longer.expect_err("a byte more");
    let said = sparse.expect("a file").expect_err("3 GB").to_string();
    assert!(
        said.contains("is 3.0 GB; a file of profiles is at most 1.0 MB"),
        "{said}"
    );
}

/// `\u` takes four hexadecimal digits; a sign is not one.
#[test]
fn an_escape_is_four_digits() {
    let read = |hex: &str| profiles::parse(&format!("[profiles.p]\nkey = \"\\u{hex}\""));
    assert_eq!(
        read("0069d").expect("i, d")["p"].key,
        Some(vec!["id".into()])
    );
    for hex in ["+069d", "-069", "69", "d800", "00g9"] {
        let said = read(hex).expect_err(hex).to_string();
        assert!(said.contains("is not a character in"), "{hex}: {said}");
    }
}
