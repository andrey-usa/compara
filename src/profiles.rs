//! Named comparison profiles from `compara.toml`, so a recurring comparison does
//! not get retyped.
//!
//! ```toml
//! [profiles.orders]
//! key       = ["order_id", "line_no"]
//! compare   = ["qty", "price", "status"]   # omit for all common non-key columns
//! ignore    = ["updated_at"]
//! trim      = true
//! tolerance = 0.005
//! ```
//!
//! The file format is shared with the other implementations.

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Read;
use std::path::{Path, PathBuf};

use crate::alloc;
use crate::error::{Error, Result};
use crate::options::Options;

/// One profile. Every field is optional because "absent" and "false" mean
/// different things: only the keys actually present override the defaults.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Profile {
    pub key: Option<Vec<String>>,
    pub compare: Option<Vec<String>>,
    pub ignore: Option<Vec<String>>,
    pub trim: Option<bool>,
    pub ignore_case: Option<bool>,
    pub empty_is_null: Option<bool>,
    pub allow_extra_fields: Option<bool>,
    pub tolerance: Option<f64>,
    pub max_rows: Option<usize>,
    pub delimiter: Option<char>,
    pub encoding: Option<String>,
    pub engine: Option<String>,
}

impl Profile {
    /// Lays the profile down under the command line, which then overrides it.
    /// Its lists of names are moved: a copy of one is as long as the file.
    pub fn apply_to(self, opt: &mut Options) {
        if let Some(v) = self.key {
            opt.key = v;
        }
        if let Some(v) = self.compare {
            opt.compare = Some(v);
        }
        if let Some(v) = self.ignore {
            opt.ignore = v;
        }
        if let Some(v) = self.trim {
            opt.trim = v;
        }
        if let Some(v) = self.ignore_case {
            opt.ignore_case = v;
        }
        if let Some(v) = self.empty_is_null {
            opt.empty_is_null = v;
        }
        if let Some(v) = self.allow_extra_fields {
            opt.allow_extra_fields = v;
        }
        if let Some(v) = self.tolerance {
            opt.tolerance = v;
        }
        if let Some(v) = self.max_rows {
            opt.max_rows = v;
        }
        if let Some(v) = self.delimiter {
            opt.delimiter = Some(v);
        }
        if let Some(v) = self.encoding {
            opt.encoding = v;
        }
        if let Some(v) = self.engine {
            opt.engine = v;
        }
    }
}

/// Where a config file is looked for when no path is given.
pub fn search_path() -> Vec<PathBuf> {
    let mut paths = vec![PathBuf::from("compara.toml")];
    if let Ok(home) = std::env::var("HOME") {
        paths.push(PathBuf::from(home).join(".config/compara/compara.toml"));
    }
    paths
}

/// Reads the profile tables from a config file, or returns nothing when there is none.
///
/// This reads the subset of TOML the config format actually uses — `[profiles.x]`
/// tables of scalars and string arrays — rather than pulling in a parser for a
/// file that is a dozen lines long.
pub fn load(explicit: Option<&str>) -> Result<HashMap<String, Profile>> {
    find(explicit).map(|(_, profiles)| profiles)
}

/// [`load`], with the file the profiles came from: `None` when no path was
/// given and neither place a config file is looked for has one.
pub fn find(explicit: Option<&str>) -> Result<(Option<PathBuf>, HashMap<String, Profile>)> {
    let candidates: Vec<PathBuf> = match explicit {
        Some(p) => vec![PathBuf::from(p)],
        None => search_path(),
    };
    for path in candidates {
        if !path.is_file() {
            continue;
        }
        let text = read(&path)?;
        let profiles = parse(&text).map_err(|e| match e.is_out_of_memory() {
            true => e.context(format!("cannot read {}: ", path.display())),
            false => Error::input(format!("cannot parse {}: {e}", path.display())),
        })?;
        return Ok((Some(path), profiles));
    }
    match explicit {
        Some(p) => Err(Error::new(format!("config file not found: {p}"))),
        None => Ok((None, HashMap::new())),
    }
}

/// The most a config file may have: it is a few lines a profile, and with
/// `--profile` one is read that a checked-out repository may have brought.
const MOST_BYTES: u64 = 1 << 20;

fn read(path: &Path) -> Result<String> {
    let failed = |e| Error::from(e).context(format!("cannot read {}: ", path.display()));
    let file = std::fs::File::open(path).map_err(failed)?;
    let mut len = file.metadata().map_err(failed)?.len();
    let mut text = String::new();
    if len <= MOST_BYTES {
        // One byte more than that shows a file that has grown since.
        let mut file = file.take(MOST_BYTES + 1);
        file.read_to_string(&mut text).map_err(failed)?;
        len = text.len() as u64;
    }
    if len > MOST_BYTES {
        let human = crate::source::human;
        return Err(Error::input(format!(
            "{} is {}; a file of profiles is at most {}",
            path.display(),
            human(len),
            human(MOST_BYTES)
        )));
    }
    Ok(text)
}

/// What an error repeats of `text`, which may be all of the file.
fn shown(text: &str) -> String {
    crate::columns::shown_name(text, false)
}

/// The refusal for a profile name the config file does not have, with what
/// it does have: a name is usually one letter off one of them.
pub fn not_found(name: &str, file: Option<&Path>, profiles: &HashMap<String, Profile>) -> Error {
    let mut names: Vec<&str> = match alloc::sized(profiles.len(), VALUE) {
        Ok(names) => names,
        Err(e) => return e,
    };
    names.extend(profiles.keys().map(String::as_str));
    names.sort_unstable();
    let has = match (file, names.is_empty()) {
        (None, _) => "no compara.toml here or in ~/.config/compara; --config PATH names one".into(),
        (Some(path), true) => format!("{} has no [profiles.NAME] table", path.display()),
        (Some(path), false) => {
            let names = crate::columns::first_names(names.into_iter());
            format!("{} has: {names}", path.display())
        }
    };
    Error::input(format!("profile not found: {name} ({has})"))
}

/// The keys a profile may set, as the config file spells them.
const KEYS: [&str; 12] = [
    "key",
    "compare",
    "ignore",
    "trim",
    "ignore_case",
    "allow_extra_fields",
    "empty_is_null",
    "tolerance",
    "max_rows",
    "delimiter",
    "encoding",
    "engine",
];

/// What a refused allocation says it was for. A list of names can be most of
/// the file, and be taken with little left.
const VALUE: &str = "a file of profiles";

/// Room for `extra` bytes more in `text`, with a check, amortised.
fn text_room(text: &mut String, extra: usize) -> Result<()> {
    if text.capacity() - text.len() >= extra || text.try_reserve(extra).is_ok() {
        return Ok(());
    }
    Err(alloc::refuse(VALUE, text.len().saturating_add(extra)))
}

/// Parses the profile tables out of a config file's text.
///
/// Everything in a `[profiles.NAME]` table is read or refused: a key this
/// does not know, or a value of the wrong kind, is a mistake that would
/// otherwise change nothing and say nothing -- `ignore_cas = true` compared
/// with case, and `trim = yes` did not trim. Tables that are not profiles
/// belong to something else and are passed over.
pub fn parse(text: &str) -> Result<HashMap<String, Profile>> {
    let mut out: HashMap<String, Profile> = HashMap::new();
    // The table the lines are in, held rather than looked up by its name for
    // every key: that read a long name again on every line. Beside it its name
    // as an error shows it.
    let mut current: Option<(String, &mut Profile)> = None;
    let mut lines = text.lines().enumerate();
    while let Some((n, raw_line)) = lines.next() {
        let at = |e: Error| e.context(format!("line {}: ", n + 1));
        let line = strip_comment(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        if let Some(table) = line.strip_prefix('[') {
            let name = table
                .strip_suffix(']')
                .ok_or_else(|| {
                    at(Error::new(format!(
                        "a table name is never closed: {}",
                        shown(line)
                    )))
                })?
                .trim();
            current = match name.strip_prefix("profiles.") {
                Some(profile) => {
                    let name = text_of(profile.trim()).map_err(at)?;
                    alloc::map_room(&mut out, 1, VALUE).map_err(at)?;
                    Some((shown(&name), out.entry(name).or_default()))
                }
                None => None,
            };
            continue;
        }
        let Some((name, profile)) = &mut current else {
            continue;
        };
        let Some((key, value)) = line.split_once('=') else {
            return Err(at(Error::new(format!(
                "expected `key = value` in profile {name}, got: {}",
                shown(line)
            ))));
        };
        // An array may be written over several lines, one name to a line,
        // as formatters write it: read as one value. Taken a line at a
        // time, `key = [` was an empty key and the lines under it were
        // dropped. Each line is looked at once for the closing bracket: from
        // the list's start every time, a megabyte of lines took minutes.
        let mut value = Cow::Borrowed(value.trim());
        let mut list = ListScan::default();
        let mut seen = 0;
        while value.starts_with('[') && !list.closes_in(&value[seen..]) {
            seen = value.len();
            let Some((_, more)) = lines.next() else {
                return Err(at(Error::new(format!(
                    "the list for `{}` is never closed with a `]`",
                    shown(key.trim())
                ))));
            };
            let more = strip_comment(more).trim();
            let whole = match &mut value {
                Cow::Owned(whole) => whole,
                Cow::Borrowed(first) => {
                    value = Cow::Owned(alloc::string(first, VALUE).map_err(at)?);
                    value.to_mut()
                }
            };
            text_room(whole, more.len() + 1).map_err(at)?;
            whole.push(' ');
            whole.push_str(more);
        }
        assign(profile, name, key.trim(), &value).map_err(at)?;
    }
    Ok(out)
}

fn assign(profile: &mut Profile, name: &str, key: &str, raw: &str) -> Result<()> {
    let list = || -> Result<Vec<String>> {
        let mut items = if raw.starts_with('[') {
            list_of(raw)?
        } else {
            vec![text_of(raw)?]
        };
        items.retain(|s| !s.is_empty());
        Ok(items)
    };
    let flag = || match raw {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(Error::new(format!(
            "{key} must be true or false, got: {}",
            shown(raw)
        ))),
    };
    let number = || Error::new(format!("{key} must be a number, got: {}", shown(raw)));
    match key {
        "key" => profile.key = Some(list()?),
        "compare" => profile.compare = Some(list()?),
        "ignore" => profile.ignore = Some(list()?),
        "trim" => profile.trim = Some(flag()?),
        "ignore_case" => profile.ignore_case = Some(flag()?),
        "allow_extra_fields" => profile.allow_extra_fields = Some(flag()?),
        "empty_is_null" => profile.empty_is_null = Some(flag()?),
        "tolerance" => profile.tolerance = Some(raw.parse().map_err(|_| number())?),
        "max_rows" => profile.max_rows = Some(raw.parse().map_err(|_| number())?),
        "delimiter" => {
            profile.delimiter = crate::options::parse_delimiter(&text_of(raw)?)
                .map_err(|e| Error::new(e.to_string().replace("--delimiter", "delimiter")))?;
        }
        "encoding" => profile.encoding = Some(text_of(raw)?),
        "engine" => profile.engine = Some(text_of(raw)?),
        _ => {
            // Two edits change a name's length by two characters at most.
            let meant = KEYS
                .iter()
                .filter(|k| key.len() <= k.len() + 8)
                .map(|k| (distance(key, k), k))
                .filter(|(d, _)| *d <= 2)
                .min()
                .map(|(_, k)| format!(" (did you mean `{k}`?)"))
                .unwrap_or_default();
            return Err(Error::new(format!(
                "unknown key `{}` in profile {name}{meant}: a profile sets {}",
                shown(key),
                KEYS.join(", ")
            )));
        }
    }
    Ok(())
}

/// Removes a trailing `#` comment: one outside any string.
fn strip_comment(value: &str) -> &str {
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for (i, c) in value.char_indices() {
        match quote {
            Some('"') if escaped => escaped = false,
            Some('"') if c == '\\' => escaped = true,
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None if c == '"' || c == '\'' => quote = Some(c),
            None if c == '#' => return &value[..i],
            None => {}
        }
    }
    value
}

/// Where a list read a piece at a time stands: the string it is inside, and
/// whether the last character there was a backslash.
#[derive(Default)]
struct ListScan {
    quote: Option<char>,
    escaped: bool,
}

impl ListScan {
    /// Whether `more`, the next piece of the list, has the bracket that
    /// closes it, outside any string.
    fn closes_in(&mut self, more: &str) -> bool {
        for c in more.chars() {
            match self.quote {
                Some('"') if self.escaped => self.escaped = false,
                Some('"') if c == '\\' => self.escaped = true,
                Some(q) if c == q => self.quote = None,
                Some(_) => {}
                None if c == '"' || c == '\'' => self.quote = Some(c),
                None if c == ']' => return true,
                None => {}
            }
        }
        false
    }
}

/// One value as text: a `"basic"` string with its escapes read, a
/// `'literal'` one as written, or a bare word.
fn text_of(raw: &str) -> Result<String> {
    let (text, rest) = string_at(raw.trim())?;
    if rest.trim().is_empty() {
        Ok(text)
    } else {
        Err(Error::new(format!(
            "unexpected text after a value: {}",
            shown(rest.trim())
        )))
    }
}

/// The string or bare word `raw` opens with, and what follows it.
fn string_at(raw: &str) -> Result<(String, &str)> {
    let mut chars = raw.char_indices();
    match chars.next() {
        Some((_, '\'')) => match raw[1..].find('\'') {
            Some(end) => Ok((alloc::string(&raw[1..1 + end], VALUE)?, &raw[end + 2..])),
            None => Err(Error::new(format!(
                "a string is never closed: {}",
                shown(raw)
            ))),
        },
        Some((_, '"')) => {
            let mut out = String::new();
            while let Some((i, c)) = chars.next() {
                text_room(&mut out, c.len_utf8())?;
                match c {
                    '"' => return Ok((out, &raw[i + 1..])),
                    '\\' => match chars.next().map(|(_, e)| e) {
                        Some('t') => out.push('\t'),
                        Some('n') => out.push('\n'),
                        Some('r') => out.push('\r'),
                        Some('"') => out.push('"'),
                        Some('\\') => out.push('\\'),
                        Some('u') => {
                            let hex: String = chars.by_ref().take(4).map(|(_, h)| h).collect();
                            // Digits alone: `from_str_radix` takes a sign too.
                            let four = hex.len() == 4 && hex.bytes().all(|b| b.is_ascii_hexdigit());
                            let c = u32::from_str_radix(&hex, 16)
                                .ok()
                                .filter(|_| four)
                                .and_then(char::from_u32)
                                .ok_or_else(|| {
                                    Error::new(format!(
                                        "\\u{} is not a character in: {}",
                                        shown(&hex),
                                        shown(raw)
                                    ))
                                })?;
                            out.push(c);
                        }
                        other => {
                            return Err(Error::new(format!(
                                "\\{} is not an escape a string has, in: {}",
                                shown(&other.map(String::from).unwrap_or_default()),
                                shown(raw)
                            )));
                        }
                    },
                    c => out.push(c),
                }
            }
            Err(Error::new(format!(
                "a string is never closed: {}",
                shown(raw)
            )))
        }
        _ => {
            let end = raw.find([',', ']']).unwrap_or(raw.len());
            Ok((alloc::string(raw[..end].trim(), VALUE)?, &raw[end..]))
        }
    }
}

/// A `["list", "of", "strings"]`, a comma after the last allowed.
fn list_of(raw: &str) -> Result<Vec<String>> {
    let mut rest = raw.trim().strip_prefix('[').unwrap_or(raw).trim_start();
    let mut items = Vec::new();
    loop {
        if let Some(after) = rest.strip_prefix(']') {
            return if after.trim().is_empty() {
                Ok(items)
            } else {
                Err(Error::new(format!(
                    "unexpected text after a list: {}",
                    shown(after.trim())
                )))
            };
        }
        let (item, after) = string_at(rest)?;
        alloc::push(&mut items, item, VALUE)?;
        rest = after.trim_start();
        match rest.strip_prefix(',') {
            Some(after) => rest = after.trim_start(),
            None if rest.starts_with(']') => {}
            None => {
                return Err(Error::new(format!(
                    "expected `,` or `]` in a list, got: {}",
                    shown(rest)
                )));
            }
        }
    }
}

/// The edits between two short names, for "did you mean".
fn distance(a: &str, b: &str) -> usize {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.iter().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, y) in b.iter().enumerate() {
            let above = row[j + 1];
            row[j + 1] = (diagonal + usize::from(x != y))
                .min(above + 1)
                .min(row[j] + 1);
            diagonal = above;
        }
    }
    row[b.len()]
}
