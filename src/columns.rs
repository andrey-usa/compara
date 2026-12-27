//! Column resolution, normalisation, cell equality and key ordering.
//!
//! These rules are what make the engines interchangeable, so they live in one
//! place rather than in each backend.

use std::cmp::Ordering;
use std::collections::HashMap;

use crate::contract::{EngineMeta, Uneven, Val};
use crate::error::{Error, Result};
use crate::keyhash;
use crate::options::Options;

/// Which columns take part, and which exist on only one side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resolved {
    pub compared: Vec<String>,
    pub only_in_a: Vec<String>,
    pub only_in_b: Vec<String>,
}

/// What a list of `names` holds.
pub(crate) fn names_listed(names: &[String]) -> u64 {
    let of = |name: &String| (size_of::<String>() + crate::alloc::block(name.len()).max(32)) as u64;
    names.iter().map(of).sum()
}

/// What a CSV reader holds of the header `names`: two records of it, the text
/// and the cells' ends, each in a buffer doubled to.
pub(crate) fn names_read(names: &[String]) -> u64 {
    let text = names.iter().map(|name| name.len() as u64).sum::<u64>();
    let ends = (names.len() as u64).next_power_of_two() * 8;
    2 * (text.next_power_of_two() + ends)
}

impl Resolved {
    /// Turns the resolution into the contract's [`EngineMeta`], which takes
    /// its names: a header's field can be megabytes long.
    pub fn meta(self, key: &[String], a_cols: usize, b_cols: usize) -> Result<EngineMeta> {
        Ok(EngineMeta {
            key: crate::alloc::names(key)?,
            compared: self.compared,
            only_in_a: self.only_in_a,
            only_in_b: self.only_in_b,
            a_cols,
            b_cols,
            a_uneven: Uneven::default(),
            b_uneven: Uneven::default(),
        })
    }
}

impl Uneven {
    /// Counts a row that has `over` fields more than the header, or fewer
    /// where that is negative, or refuses it: `extra` says that a field past
    /// the header's last holds something. An empty one, of a separator that
    /// ends each row, loses nothing. The row is on line `line` of `path`, asked
    /// for only to say so.
    ///
    /// The refusal does not say how many fields that makes: a file of a folder
    /// has fewer than the engine sees, which were in its folder's name.
    pub(crate) fn row(
        &mut self,
        over: isize,
        extra: bool,
        opt: &Options,
        path: &std::path::Path,
        line: impl FnOnce() -> usize,
    ) -> Result<()> {
        if over < 0 {
            self.short += 1;
        } else if extra && opt.allow_extra_fields {
            self.long += 1;
        } else if extra {
            return Err(Error::input(format!(
                "{}: line {} has {over} field{} more than the header, so the values after the \
                 first extra separator are in the wrong columns: put a value that holds the \
                 separator in quotes, or leave out what is past the last column with \
                 --allow-extra-fields",
                path.display(),
                line(),
                if over == 1 { "" } else { "s" },
            )));
        }
        Ok(())
    }

    pub(crate) fn add(&mut self, other: Uneven) {
        self.short += other.short;
        self.long += other.long;
    }
}

/// Works out the compared columns from the two headers.
pub fn resolve(a_cols: &[String], b_cols: &[String], opt: &Options) -> Result<Resolved> {
    // Columns are matched by name: two of one name in a file would leave one
    // of them out of the comparison without a word. Unnamed ones (a header
    // ending in commas, as spreadsheets write it) have no name to match by.
    // A repeated name the options leave out (`-i`, or not in `-c`) is never
    // read, so it is no reason to refuse the file.
    //
    // Every name list is looked up in a set built once: `-c` can name every
    // column of a table of tens of thousands, and a search of the list for
    // each header column, and of the header for each name, is quadratic.
    //
    // Each set is asked room for with a check: a set of a header's names is a
    // few dozen bytes a column, megabytes for a wide one.
    type Names<'a> = std::collections::HashSet<&'a str>;
    fn set(list: &[String]) -> Result<Names<'_>> {
        crate::alloc::set_of(list.iter().map(String::as_str), LOOKUP)
    }
    let key_set: Names = set(&opt.key)?;
    let ignore_set: Names = set(&opt.ignore)?;
    let wanted_set: Option<Names> = opt.compare.as_deref().map(set).transpose()?;
    let read = |c: &String| {
        key_set.contains(c.as_str())
            || (!ignore_set.contains(c.as_str())
                && wanted_set.as_ref().is_none_or(|w| w.contains(c.as_str())))
    };
    for (side, cols) in [("A", a_cols), ("B", b_cols)] {
        let mut seen = std::collections::HashSet::new();
        crate::alloc::set_room(&mut seen, cols.len(), LOOKUP)?;
        if let Some(twice) = cols
            .iter()
            .filter(|c| !c.trim().is_empty() && read(c))
            .find(|c| !seen.insert(c.as_str()))
        {
            // A name cut short is no name to pass to -i.
            let leave_out = if twice.len() > SHOWN_NAME {
                "-i and the whole name".to_string()
            } else {
                format!("-i {twice}")
            };
            return Err(Error::input(format!(
                "{side} has two columns named {}; compara matches columns by name, so rename one \
                 (or leave it out with {leave_out})",
                shown_name(twice, true)
            )));
        }
    }
    // A name with a space at either end is shown in quotes: `id ` in a
    // list reads as `id`, the name that was asked for and not found.
    let shown = |cols: &[String]| {
        let mut list = cols
            .iter()
            .take(12)
            .map(|c| shown_name(c, c.trim() != c))
            .collect::<Vec<_>>()
            .join(", ");
        if cols.len() > 12 {
            list.push_str(&format!(", … ({} in all)", cols.len()));
        }
        list
    };
    // Looked up by name, not searched for: a table of sixty thousand columns
    // searched a list of sixty thousand for each of them, at every step here.
    let a_has: Names = set(a_cols)?;
    let b_has: Names = set(b_cols)?;
    for (side, cols, has) in [("A", a_cols, &a_has), ("B", b_cols, &b_has)] {
        let missing: Vec<&str> = opt
            .key
            .iter()
            .filter(|k| !has.contains(k.as_str()))
            .map(String::as_str)
            .collect();
        if !missing.is_empty() {
            return Err(Error::input(format!(
                "key column {} not in {side} (its columns: {}){}",
                missing
                    .iter()
                    .map(|k| shown_name(k, true))
                    .collect::<Vec<_>>()
                    .join(", "),
                shown(cols),
                near(&missing, cols.iter())
            )));
        }
    }

    // A name that is in neither file is a typo, and a typo here is the one that
    // does not announce itself: `--key` makes the answer impossible and
    // `--compare` refuses, but a misspelled `--ignore` silently compares the
    // column it was meant to drop and reports it as changed on every row. It
    // cost a benchmark run, and a `-i x,y,z` against a `z2` column sat in this
    // repository's own C suite until the check went in.
    //
    // In *neither* file, not in both: `--ignore` is subtractive, so naming a
    // column that only one side has is a real name doing no harm -- it is not
    // compared either way. Only a name nothing has can be a mistake.
    let unknown: Vec<&str> = opt
        .ignore
        .iter()
        .filter(|c| !a_has.contains(c.as_str()) && !b_has.contains(c.as_str()))
        .map(String::as_str)
        .collect();
    if !unknown.is_empty() {
        return Err(Error::input(format!(
            "ignore column(s) present in neither file: {} (A has: {}; B has: {}){}",
            shown_names(&unknown),
            shown(a_cols),
            shown(b_cols),
            near(&unknown, a_cols.iter().chain(b_cols))
        )));
    }

    // Each name below is copied with a check, and once where it can be moved:
    // a header's field can be megabytes long, and a copy of it is no smaller.
    let common: Vec<String> =
        crate::alloc::names(a_cols.iter().filter(|c| b_has.contains(c.as_str())))?;

    let requested: Vec<String> = match &opt.compare {
        None => common,
        Some(wanted) => {
            let bad: Vec<&str> = wanted
                .iter()
                .filter(|c| !(a_has.contains(c.as_str()) && b_has.contains(c.as_str())))
                .map(String::as_str)
                .collect();
            if !bad.is_empty() {
                return Err(Error::input(format!(
                    "compare column(s) not present in both files: {} (in both: {}){}",
                    shown_names(&bad),
                    shown(&common),
                    near(&bad, common.iter())
                )));
            }
            crate::alloc::names(wanted)?
        }
    };

    let compared: Vec<String> = requested
        .into_iter()
        .filter(|c| !key_set.contains(c.as_str()) && !ignore_set.contains(c.as_str()))
        .collect();

    Ok(Resolved {
        compared,
        only_in_a: crate::alloc::names(a_cols.iter().filter(|c| !b_has.contains(c.as_str())))?,
        only_in_b: crate::alloc::names(b_cols.iter().filter(|c| !a_has.contains(c.as_str())))?,
    })
}

/// What a refused set or lookup of the columns says it was for.
const LOOKUP: &str = crate::alloc::COLUMN_LOOKUP;

/// Where each of `names` is in `header`: the first column of that name, or
/// `None` where it has none.
///
/// Found by a binary search of the header's columns in the order of their
/// names, sorted once: a search of the header for each name is the square of
/// the width (`native` took 13 s to set up a pair of 100,000 columns, and
/// minutes for 600,000). The order is a word a column, a quarter of what a
/// hash map of the names would hold, and both it and the answer are asked
/// for with a check.
pub fn places<'a>(
    header: &[String],
    names: impl IntoIterator<Item = &'a String>,
) -> Result<Vec<Option<usize>>> {
    let names = names.into_iter();
    let mut out = Vec::new();
    crate::alloc::grow(&mut out, names.size_hint().0, LOOKUP)?;
    let mut order: Vec<usize> = crate::alloc::sized(header.len(), LOOKUP)?;
    order.extend(0..header.len());
    // Equal names stay in the header's order, so the first of them is found.
    order.sort_unstable_by(|&x, &y| header[x].cmp(&header[y]).then(x.cmp(&y)));
    for name in names {
        let at = order.partition_point(|&i| header[i] < *name);
        let found = order.get(at).copied().filter(|&i| header[i] == *name);
        crate::alloc::push(&mut out, found, LOOKUP)?;
    }
    Ok(out)
}

/// How much of a column name an error shows. A name is a field of the
/// header, as long as the longest record the readers take: a missing key
/// beside a 6 MB name made a 6 MB message, two of them a 12 MB one, and
/// their copies aborted a run under a heap limit that the comparison itself
/// fitted in. The start of a name and its length tell it apart in a message.
pub(crate) const SHOWN_NAME: usize = 64;

/// `name`, or any text of a file, as a message shows it, quoted (as `{:?}`
/// writes it) or not: whole up to [`SHOWN_NAME`] bytes, else its first
/// [`SHOWN_NAME`] bytes or less, at a character boundary, then `…` and its
/// length. Control characters are escapes: a terminal would act on them.
pub(crate) fn shown_name(name: &str, quoted: bool) -> String {
    let mut end = name.len().min(SHOWN_NAME);
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    let start = &name[..end];
    let mut out = if quoted {
        format!("{start:?}")
    } else {
        escaped(start)
    };
    if end < name.len() {
        out.push_str(&format!("… ({} bytes)", name.len()));
    }
    out
}

/// `text` with its control characters as escapes: what a terminal is shown of
/// a file's text.
pub fn escaped(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c.is_control() {
            true => out.extend(c.escape_default()),
            false => out.push(c),
        }
    }
    out
}

/// The columns a message lists of a file's: the first twelve, [`shown_name`]
/// each, and where there are more, how many in all. A wide file's names
/// together are megabytes, which no message needs.
pub fn first_names<'a>(names: impl Iterator<Item = &'a str>) -> String {
    const LISTED: usize = 12;
    let (mut list, mut count) = (String::new(), 0);
    for name in names {
        if count < LISTED {
            list.push_str(if count > 0 { ", " } else { "" });
            list.push_str(&shown_name(name, false));
        }
        count += 1;
    }
    if count > LISTED {
        list.push_str(&format!(", … ({count} in all)"));
    }
    list
}

/// A list of names asked for, as a message shows it: [`shown_name`] each.
fn shown_names(list: &[&str]) -> String {
    list.iter()
        .map(|n| shown_name(n, false))
        .collect::<Vec<_>>()
        .join(", ")
}

/// For a name that was asked for and is not among `cols`: the column that is
/// the same but for its case or the spaces around it, which is nearly always
/// the one that was meant. Names are matched exactly, and a header of `ID`
/// or `id ` answered a key of `id` with a list in which the name seemed to
/// be there. None of `missing` is among `cols`.
///
/// The columns are gone through once however many names are missing: a
/// profile's list of names can be as long as the header.
fn near<'a>(missing: &[&str], cols: impl Iterator<Item = &'a String>) -> String {
    let fold = |s: &str| s.trim().to_lowercase();
    // The first column that folds as each missing name does.
    let mut first: HashMap<String, Option<&String>> = HashMap::new();
    if crate::alloc::map_room(&mut first, missing.len(), LOOKUP).is_err() {
        return String::new(); // The message says what is wrong without it.
    }
    first.extend(missing.iter().map(|name| (fold(name), None)));
    // A character's lower case is a byte at least and the character four at
    // most, so a column more than four times as long as the longest name's
    // lower case cannot fold to any: it is passed over before its lower case
    // is made, which for a long name is a copy as long.
    let longest = first.keys().map(String::len).max().unwrap_or(0);
    for c in cols.filter(|c| c.trim().len() <= longest.saturating_mul(4)) {
        if let Some(slot) = first.get_mut(&fold(c)) {
            slot.get_or_insert(c);
        }
    }
    let found: Vec<String> = missing
        .iter()
        .filter_map(|name| {
            let c = (*first.get(&fold(name))?)?;
            Some(format!(
                "{} for {}",
                shown_name(c, true),
                shown_name(name, true)
            ))
        })
        .collect();
    if found.is_empty() {
        String::new()
    } else {
        format!(
            "; a name is matched exactly, case and spaces included: there is {}",
            found.join(", ")
        )
    }
}

/// Treats an empty field as absent, quoted or not.
///
/// This is what DuckDB's reader does, and the other implementations follow it,
/// so every engine here must too or a count would change with the engine.
pub fn empty_to_null(s: &str) -> Val {
    if s.is_empty() {
        None
    } else {
        Some(s.to_string())
    }
}

/// Applies `--trim` and `--ignore-case` to one cell.
///
/// An empty value is absent before this is asked, in every format, and a
/// value that `--trim` empties is absent after it: `"  "` against an empty
/// cell, or a missing one, is no change. `--empty-is-null` said that once
/// and is kept for the command lines and profiles that name it.
pub fn normalise(v: Val, opt: &Options) -> Val {
    let mut s = v?;
    if opt.trim {
        s = s.trim().to_string();
    }
    if opt.ignore_case {
        s = s.to_lowercase();
    }
    if s.is_empty() {
        return None;
    }
    Some(s)
}

/// Parses a cell as a number, for `--tolerance`.
///
/// Deliberately stricter than [`f64::from_str`]: `inf` and `nan` are ordinary
/// text in a CSV, and treating them as numbers would make two unequal strings
/// compare equal.
pub(crate) fn as_number(v: Option<&str>) -> Option<f64> {
    let s = v?.trim();
    if s.is_empty() {
        return None;
    }
    let body = s.strip_prefix(['+', '-']).unwrap_or(s);
    if !body.starts_with(|c: char| c.is_ascii_digit() || c == '.') {
        return None;
    }
    if !body
        .chars()
        .all(|c| c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '+' | '-'))
    {
        return None;
    }
    s.parse::<f64>().ok().filter(|f| f.is_finite())
}

/// What a column holds, as far as comparing its text goes. A file that stores
/// typed values (Parquet) renders each in one fixed spelling, which another
/// file's text need not share: `31.40` is the 31.4 a Parquet DOUBLE stores,
/// and `2026-09-01 02:15:00` the timestamp it renders `2026-09-01T02:15:00`.
/// Such a column is compared by value wherever both cells parse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Typed {
    Text,
    Number,
    Instant,
}

impl Typed {
    /// The kind a compared column gets when its two files say `a` and `b`.
    pub fn of_pair(a: Typed, b: Typed) -> Typed {
        if a == Typed::Number || b == Typed::Number {
            Typed::Number
        } else if a == Typed::Instant || b == Typed::Instant {
            Typed::Instant
        } else {
            Typed::Text
        }
    }

    /// Whether two present cells' bytes, unequal as text, hold the same value.
    pub fn same_value(self, a: &[u8], b: &[u8]) -> bool {
        let (Ok(a), Ok(b)) = (std::str::from_utf8(a), std::str::from_utf8(b)) else {
            return false;
        };
        match self {
            Typed::Text => false,
            Typed::Number => matches!((decimal(a), decimal(b)), (Some(x), Some(y)) if x == y),
            Typed::Instant => matches!((instant(a), instant(b)), (Some(x), Some(y)) if x == y),
        }
    }

    /// The value a present cell's bytes hold, folded into the hash `h`: two
    /// that are [`Typed::same_value`] alike. `None` for one that holds none.
    pub(crate) fn hash_value(self, v: &[u8], h: u64, mul: u64) -> Option<u64> {
        let text = std::str::from_utf8(v).ok()?;
        let fold = |h, bytes: &[u8]| {
            bytes.chunks(8).fold(h, |h, word| {
                let mut eight = [0; 8];
                eight[..word.len()].copy_from_slice(word);
                keyhash::word(h, u64::from_le_bytes(eight), mul)
            })
        };
        match self {
            Typed::Text => None,
            Typed::Number => decimal(text).map(|(negative, digits, scale)| {
                let h = keyhash::word(h, scale as u64 ^ u64::from(negative) << 63, mul);
                fold(h, &digits)
            }),
            Typed::Instant => instant(text).map(|text| fold(h, text.as_bytes())),
        }
    }

    /// [`differs`] for a column of this kind.
    pub fn differs(self, a: &Val, b: &Val, opt: &Options) -> bool {
        match self {
            Typed::Text => differs(a, b, opt),
            Typed::Number if opt.tolerance > 0.0 => differs(a, b, opt),
            Typed::Number => match (
                a.as_deref().and_then(decimal),
                b.as_deref().and_then(decimal),
            ) {
                (Some(x), Some(y)) => x != y,
                _ => differs(a, b, opt),
            },
            Typed::Instant => match (
                a.as_deref().and_then(instant),
                b.as_deref().and_then(instant),
            ) {
                (Some(x), Some(y)) => x != y,
                _ => differs(a, b, opt),
            },
        }
    }
}

/// A number as its exact decimal value: the sign, the significant digits and
/// the power of ten they are scaled by, so `31.40`, `31.4` and `3.14e1` are one
/// value and `-0` is `0`. Exact rather than an `f64`, because two integers past
/// 2^53 (a 19-digit id) or two DECIMAL(38) values can differ in a digit an
/// `f64` does not keep. `None` for text that is not a number.
fn decimal(s: &str) -> Option<(bool, Vec<u8>, i64)> {
    let (negative, body) = match s.as_bytes().first()? {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(at) => (&body[..at], Some(&body[at + 1..])),
        None => (body, None),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all_digits = |t: &str| t.bytes().all(|c| c.is_ascii_digit());
    if whole.len() + fraction.len() == 0 || !all_digits(whole) || !all_digits(fraction) {
        return None;
    }
    let mut scale: i64 = match exponent {
        Some(e) => {
            let digits = e.strip_prefix(['+', '-']).unwrap_or(e);
            if digits.is_empty() || digits.len() > 9 || !all_digits(digits) {
                return None;
            }
            e.parse().ok()?
        }
        None => 0,
    };
    scale -= fraction.len() as i64;
    let mut digits: Vec<u8> = whole
        .bytes()
        .chain(fraction.bytes())
        .skip_while(|&c| c == b'0')
        .collect();
    while digits.last() == Some(&b'0') {
        digits.pop();
        scale += 1;
    }
    if digits.is_empty() {
        return Some((false, digits, 0));
    }
    Some((negative, digits, scale))
}

/// A date, time or timestamp in one spelling: `T` between date and time, no
/// trailing zeros in the fraction, no UTC marker (`Z`, `+00:00`). A time
/// without seconds has none: `10:00` is `10:00:00`. `None` for text that is not
/// one. The letters may be small, as `--ignore-case` makes them.
fn instant(s: &str) -> Option<String> {
    let s = s
        .strip_suffix(['Z', 'z'])
        .or_else(|| s.strip_suffix("+00:00"))
        .unwrap_or(s);
    if s.is_empty() {
        return None;
    }
    let b = s.as_bytes();
    let date = b.len() >= 10
        && digits_in(b, 0..4)
        && b[4] == b'-'
        && digits_in(b, 5..7)
        && b[7] == b'-'
        && digits_in(b, 8..10);
    let (date_part, time_part) = if date && b.len() == 10 {
        (&s[..10], "")
    } else if date && b.len() >= 16 && matches!(b[10], b' ' | b'T' | b't') {
        (&s[..10], &s[11..])
    } else if !date {
        ("", s)
    } else {
        return None;
    };
    let mut time = String::new();
    if !time_part.is_empty() {
        let t = time_part.as_bytes();
        if !(t.len() >= 5 && digits_in(t, 0..2) && t[2] == b':' && digits_in(t, 3..5)) {
            return None;
        }
        let (seconds, fraction) = match t.len() {
            5 => ("00", ""),
            8.. if t[5] == b':' && digits_in(t, 6..8) => (&time_part[6..8], &time_part[8..]),
            _ => return None,
        };
        let fraction = match fraction.strip_prefix('.') {
            Some(f) if f.bytes().all(|c| c.is_ascii_digit()) => f.trim_end_matches('0'),
            None if fraction.is_empty() => "",
            _ => return None,
        };
        time.push_str(&time_part[..5]);
        time.push(':');
        time.push_str(seconds);
        if !fraction.is_empty() {
            time.push('.');
            time.push_str(fraction);
        }
    }
    Some(format!("{date_part}T{time}"))
}

fn digits_in(b: &[u8], r: std::ops::Range<usize>) -> bool {
    b.get(r).is_some_and(|d| d.iter().all(u8::is_ascii_digit))
}

/// SQL's `IS DISTINCT FROM`, with the numeric tolerance applied where both sides
/// parse as numbers.
///
/// Two absent values are equal; one absent value differs from any present one.
pub fn differs(a: &Val, b: &Val, opt: &Options) -> bool {
    differs_text(a.as_deref(), b.as_deref(), opt)
}

/// [`differs`] on borrowed text, for an engine that reads cells in place and
/// copies only the ones it keeps.
pub fn differs_text(a: Option<&str>, b: Option<&str>, opt: &Options) -> bool {
    if a.is_none() && b.is_none() {
        return false;
    }
    if opt.tolerance > 0.0
        && let (Some(x), Some(y)) = (as_number(a), as_number(b))
    {
        return (x - y).abs() > opt.tolerance;
    }
    a != b
}

/// Orders key values the way DuckDB orders `VARCHAR`: ascending, with absent
/// values last.
pub fn compare_keys(x: &[Val], y: &[Val], key_size: usize) -> Ordering {
    for i in 0..key_size {
        match (&x[i], &y[i]) {
            (None, None) => continue,
            (None, Some(_)) => return Ordering::Greater,
            (Some(_), None) => return Ordering::Less,
            (Some(a), Some(b)) => match a.cmp(b) {
                Ordering::Equal => continue,
                other => return other,
            },
        }
    }
    Ordering::Equal
}

/// Flattens a composite key into one string for hashing.
///
/// `\x00` marks an absent value and `\x01` separates columns; neither can appear
/// in a CSV field, so distinct keys cannot collide.
pub fn key_of(row: &[Val], key_size: usize) -> String {
    let mut out = String::new();
    for cell in row.iter().take(key_size) {
        match cell {
            None => out.push('\u{0}'),
            Some(s) => out.push_str(s),
        }
        out.push('\u{1}');
    }
    out
}

/// Guesses the delimiter from the header line, defaulting to a comma.
///
/// Ties go to the earliest candidate, so a header with no delimiter at all is a
/// comma — the same choice the other implementations make.
pub fn detect_delimiter(header_line: &str) -> u8 {
    let mut best = b',';
    let mut best_count = 0;
    for candidate in *b",;\t|" {
        let count = header_line.matches(candidate as char).count();
        if count > best_count {
            best = candidate;
            best_count = count;
        }
    }
    best
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn opt(key: &[&str], ignore: &[&str]) -> Options {
        Options {
            key: names(key),
            ignore: names(ignore),
            ..Options::default()
        }
    }

    /// [`near`] as it was, each missing name looked for among the columns.
    fn near_by_search<'a>(
        missing: &[&str],
        cols: impl Iterator<Item = &'a String> + Clone,
    ) -> String {
        let fold = |s: &str| s.trim().to_lowercase();
        let found: Vec<String> = missing
            .iter()
            .filter_map(|name| {
                let c = cols
                    .clone()
                    .find(|c| c.as_str() != *name && fold(c) == fold(name))?;
                Some(format!("{c:?} for {name:?}"))
            })
            .collect();
        if found.is_empty() {
            return String::new();
        }
        format!(
            "; a name is matched exactly, case and spaces included: there is {}",
            found.join(", ")
        )
    }

    /// The search-based resolution this module had before it used lookups;
    /// kept as the reference the lookup version is checked against.
    fn resolve_by_search(a_cols: &[String], b_cols: &[String], opt: &Options) -> Result<Resolved> {
        // Columns are matched by name: two of one name in a file would leave one
        // of them out of the comparison without a word. Unnamed ones (a header
        // ending in commas, as spreadsheets write it) have no name to match by.
        // A repeated name the options leave out (`-i`, or not in `-c`) is never
        // read, so it is no reason to refuse the file.
        let read = |c: &String| {
            opt.key.contains(c)
                || (!opt.ignore.contains(c)
                    && opt.compare.as_ref().is_none_or(|wanted| wanted.contains(c)))
        };
        for (side, cols) in [("A", a_cols), ("B", b_cols)] {
            let mut seen = std::collections::HashSet::new();
            if let Some(twice) = cols
                .iter()
                .filter(|c| !c.trim().is_empty() && read(c))
                .find(|c| !seen.insert(c.as_str()))
            {
                return Err(Error::input(format!(
                    "{side} has two columns named {twice:?}; compara matches columns by name, so rename one \
                     (or leave it out with -i {twice})"
                )));
            }
        }
        // A name with a space at either end is shown in quotes: `id ` in a
        // list reads as `id`, the name that was asked for and not found.
        let shown = |cols: &[String]| {
            let mut list = cols
                .iter()
                .take(12)
                .map(|c| {
                    if c.trim() == c {
                        c.clone()
                    } else {
                        format!("{c:?}")
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            if cols.len() > 12 {
                list.push_str(&format!(", … ({} in all)", cols.len()));
            }
            list
        };
        for (side, cols) in [("A", a_cols), ("B", b_cols)] {
            let missing: Vec<&str> = opt
                .key
                .iter()
                .filter(|k| !cols.contains(k))
                .map(String::as_str)
                .collect();
            if !missing.is_empty() {
                return Err(Error::input(format!(
                    "key column {} not in {side} (its columns: {}){}",
                    missing
                        .iter()
                        .map(|k| format!("{k:?}"))
                        .collect::<Vec<_>>()
                        .join(", "),
                    shown(cols),
                    near_by_search(&missing, cols.iter())
                )));
            }
        }

        // A name that is in neither file is a typo, and a typo here is the one that
        // does not announce itself: `--key` makes the answer impossible and
        // `--compare` refuses, but a misspelled `--ignore` silently compares the
        // column it was meant to drop and reports it as changed on every row. It
        // cost a benchmark run, and a `-i x,y,z` against a `z2` column sat in this
        // repository's own C suite until the check went in.
        //
        // In *neither* file, not in both: `--ignore` is subtractive, so naming a
        // column that only one side has is a real name doing no harm -- it is not
        // compared either way. Only a name nothing has can be a mistake.
        let unknown: Vec<&str> = opt
            .ignore
            .iter()
            .filter(|c| !a_cols.contains(c) && !b_cols.contains(c))
            .map(String::as_str)
            .collect();
        if !unknown.is_empty() {
            let either: Vec<String> = a_cols.iter().chain(b_cols).cloned().collect();
            return Err(Error::input(format!(
                "ignore column(s) present in neither file: {} (A has: {}; B has: {}){}",
                unknown.join(", "),
                shown(a_cols),
                shown(b_cols),
                near_by_search(&unknown, either.iter())
            )));
        }

        // Looked up by name, not searched for: a table of sixty thousand columns
        // searched a list of sixty thousand for each of them, at every step here.
        let a_has: std::collections::HashSet<&str> = a_cols.iter().map(String::as_str).collect();
        let b_has: std::collections::HashSet<&str> = b_cols.iter().map(String::as_str).collect();
        let common: Vec<String> = a_cols
            .iter()
            .filter(|c| b_has.contains(c.as_str()))
            .cloned()
            .collect();

        let requested: Vec<String> = match &opt.compare {
            None => common.clone(),
            Some(wanted) => {
                let bad: Vec<&str> = wanted
                    .iter()
                    .filter(|c| !(a_has.contains(c.as_str()) && b_has.contains(c.as_str())))
                    .map(String::as_str)
                    .collect();
                if !bad.is_empty() {
                    return Err(Error::input(format!(
                        "compare column(s) not present in both files: {} (in both: {}){}",
                        bad.join(", "),
                        shown(&common),
                        near_by_search(&bad, common.iter())
                    )));
                }
                wanted.clone()
            }
        };

        let compared: Vec<String> = requested
            .into_iter()
            .filter(|c| !opt.key.contains(c) && !opt.ignore.contains(c))
            .collect();

        Ok(Resolved {
            compared,
            only_in_a: a_cols
                .iter()
                .filter(|c| !b_has.contains(c.as_str()))
                .cloned()
                .collect(),
            only_in_b: b_cols
                .iter()
                .filter(|c| !a_has.contains(c.as_str()))
                .cloned()
                .collect(),
        })
    }

    // Both versions on the same generated option sets: the same `Resolved`, or
    // the same error text, for names present, absent, repeated, on one side
    // only and with spaces.
    #[test]
    fn lookups_give_what_searching_gave() {
        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut next = move |n: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            ((state >> 33) as usize) % n
        };
        let pool: Vec<String> = (0..9)
            .map(|i| match i {
                7 => "a b".to_string(),
                8 => " id".to_string(),
                _ => format!("c{i}"),
            })
            .chain(["id", "ID", "C1", "c1 ", ""].map(String::from))
            .collect();
        let pick = |max: usize, next: &mut dyn FnMut(usize) -> usize| -> Vec<String> {
            (0..next(max + 1))
                .map(|_| pool[next(pool.len())].clone())
                .collect()
        };
        let (mut ok, mut refused) = (0, 0);
        for _ in 0..4000 {
            let a_cols = pick(8, &mut next);
            let b_cols = pick(8, &mut next);
            let compare = (next(2) == 0).then(|| pick(6, &mut next));
            let o = Options {
                key: pick(2, &mut next),
                ignore: pick(3, &mut next),
                compare,
                ..Options::default()
            };
            let new = resolve(&a_cols, &b_cols, &o);
            let old = resolve_by_search(&a_cols, &b_cols, &o);
            match (new, old) {
                (Ok(n), Ok(o)) => {
                    assert_eq!(n, o);
                    ok += 1;
                }
                (Err(n), Err(o)) => {
                    assert_eq!(n.to_string(), o.to_string());
                    assert_eq!(n.is_input(), o.is_input());
                    refused += 1;
                }
                (n, o) => panic!("{a_cols:?} {b_cols:?}: {n:?} vs {o:?}"),
            }
        }
        assert!(
            ok > 100 && refused > 100,
            "{ok} resolved, {refused} refused"
        );
    }

    /// Columns are matched by name: a second column of one name was left out
    /// of the comparison, which then reported everything matched.
    #[test]
    fn two_columns_of_one_name_are_refused() {
        let err = resolve(
            &names(&["id", "id", "x"]),
            &names(&["id", "x"]),
            &opt(&["id"], &[]),
        )
        .unwrap_err();
        assert!(err.is_input());
        assert_eq!(
            err.to_string(),
            "A has two columns named \"id\"; compara matches columns by name, so rename one (or leave it out with -i id)"
        );
        let err = resolve(
            &names(&["id", "x"]),
            &names(&["id", "x", "x"]),
            &opt(&["id"], &[]),
        )
        .unwrap_err();
        assert!(
            err.to_string().starts_with("B has two columns named \"x\""),
            "{err}"
        );
        // A repeated column the options leave out isn't read: no refusal.
        let twice = names(&["id", "v", "v", "w"]);
        assert!(resolve(&twice, &twice, &opt(&["id"], &["v"])).is_ok());
        let only_w = Options {
            compare: Some(names(&["w"])),
            ..opt(&["id"], &[])
        };
        assert!(resolve(&twice, &twice, &only_w).is_ok());
        // A header ending in commas names no column twice.
        let blank = names(&["id", "x", "", ""]);
        assert!(resolve(&blank, &blank, &opt(&["id"], &[])).is_ok());
    }

    /// A missing key says which side lacks it and what that side has, as a
    /// mistake in the input, not an engine failing.
    #[test]
    fn a_missing_key_names_the_side_and_its_columns() {
        let err = resolve(
            &names(&["id", "x"]),
            &names(&["x", "y"]),
            &opt(&["id"], &[]),
        )
        .unwrap_err();
        assert!(err.is_input());
        assert_eq!(
            err.to_string(),
            "key column \"id\" not in B (its columns: x, y)"
        );
        let many: Vec<String> = (0..20).map(|i| format!("c{i}")).collect();
        let err = resolve(&many, &many, &opt(&["id"], &[])).unwrap_err();
        assert!(err.to_string().ends_with(", … (20 in all))"), "{err}");
        let err = err.context_unless_input("the turbo engine failed: ");
        assert!(!err.to_string().contains("engine failed"), "{err}");
    }

    /// A name an error shows is cut to its first 64 bytes or less, at a
    /// character boundary, and says how long it is: one 6 MB name made a
    /// 6 MB message, two made 12 MB.
    #[test]
    fn a_long_name_is_shown_cut_with_its_length() {
        assert_eq!(shown_name("id", false), "id");
        assert_eq!(shown_name("id ", true), "\"id \"");
        // A terminal would act on it: this one clears the screen.
        assert_eq!(shown_name("\u{1b}[2Jid\u{e9}", false), "\\u{1b}[2Jid\u{e9}");
        let exact = "x".repeat(SHOWN_NAME);
        assert_eq!(shown_name(&exact, false), exact);
        let long = format!("{}{}", "x".repeat(63), "\u{e9}".repeat(10));
        assert_eq!(
            shown_name(&long, false),
            format!("{}… ({} bytes)", "x".repeat(63), long.len())
        );
        assert_eq!(
            shown_name(&long, true),
            format!("\"{}\"… ({} bytes)", "x".repeat(63), long.len())
        );

        let big = "n".repeat(6 << 20);
        let start = "n".repeat(SHOWN_NAME);
        let cut = [
            format!("{start}… ({} bytes)", big.len()),
            format!("\"{start}\"… ({} bytes)", big.len()),
        ];
        let header = names(&["id", "v", &big]);
        let errors = [
            resolve(&header, &header, &opt(&["k"], &[])),
            resolve(&header, &header, &opt(&["id"], &["w"])),
            resolve(
                &header,
                &header,
                &Options {
                    compare: Some(names(&["w"])),
                    ..opt(&["id"], &[])
                },
            ),
            resolve(&names(&["id", &big, &big]), &header, &opt(&["id"], &[])),
            resolve(&header, &header, &opt(&[&big[..100]], &[&big[..200]])),
        ];
        for err in errors {
            let err = err.unwrap_err().to_string();
            assert!(err.len() < 600, "{} bytes: {}", err.len(), &err[..600]);
            assert!(cut.iter().any(|c| err.contains(c)), "{err}");
        }
        let err = resolve(&names(&["id", &big, &big]), &header, &opt(&["id"], &[]))
            .unwrap_err()
            .to_string();
        assert!(
            err.ends_with("(or leave it out with -i and the whole name)"),
            "{err}"
        );
        // A long name asked for is cut too.
        let err = resolve(&header, &header, &opt(&[&big[..100]], &[]))
            .unwrap_err()
            .to_string();
        assert!(
            err.starts_with(&format!(
                "key column \"{}\"… (100 bytes) not in A",
                &big[..64]
            )),
            "{err}"
        );
    }

    /// A column many times longer than a name asked for is not lower-cased to
    /// be compared with it, and one whose spaces make it long still is.
    #[test]
    fn a_near_name_is_found_past_a_long_one() {
        let big = format!("ID{}", "n".repeat(6 << 20));
        let spaced = format!("{}Id{}", " ".repeat(1000), " ".repeat(1000));
        let header = names(&["k", &big, &spaced]);
        let err = resolve(&header, &header, &opt(&["id"], &[]))
            .unwrap_err()
            .to_string();
        assert!(
            err.ends_with(&format!(
                "there is {} for \"id\"",
                shown_name(&spaced, true)
            )),
            "{}",
            &err[err.len().saturating_sub(300)..]
        );
        assert_eq!(
            near(&["id"], names(&["ID"]).iter()),
            near(&["id"], names(&[&big, "ID"]).iter())
        );
    }

    /// A name that differs from a column only by its case or by spaces
    /// around it gets the column named: in a plain list `id ` reads as `id`.
    #[test]
    fn a_name_that_nearly_matches_is_pointed_out() {
        let padded = names(&["id ", " v"]);
        let err = resolve(&padded, &names(&["id", "v"]), &opt(&["id"], &[])).unwrap_err();
        assert_eq!(
            err.to_string(),
            "key column \"id\" not in A (its columns: \"id \", \" v\"); a name is matched \
             exactly, case and spaces included: there is \"id \" for \"id\""
        );
        let cased = names(&["ID", "Amount"]);
        let err = resolve(&cased, &cased, &opt(&["id"], &[])).unwrap_err();
        assert!(
            err.to_string().ends_with("there is \"ID\" for \"id\""),
            "{err}"
        );
        let mut o = opt(&["ID"], &[]);
        o.compare = Some(names(&["amount"]));
        let err = resolve(&cased, &cased, &o).unwrap_err();
        assert!(
            err.to_string()
                .ends_with("there is \"Amount\" for \"amount\""),
            "{err}"
        );
        let err = resolve(&cased, &cased, &opt(&["ID"], &["AMOUNT"])).unwrap_err();
        assert!(
            err.to_string()
                .ends_with("there is \"Amount\" for \"AMOUNT\""),
            "{err}"
        );
        // Nothing like it: nothing more to say.
        let err = resolve(&cased, &cased, &opt(&["key"], &[])).unwrap_err();
        assert_eq!(
            err.to_string(),
            "key column \"key\" not in A (its columns: ID, Amount)"
        );
    }

    /// The fault this check exists for. `--key` makes the answer impossible and
    /// `--compare` refuses, but a misspelled `--ignore` used to compare the
    /// column it meant to drop and call it changed on every row -- in silence.
    #[test]
    fn an_ignore_name_in_neither_file_is_refused() {
        let a = names(&["x", "y", "id", "z2"]);
        let b = a.clone();
        let err = resolve(&a, &b, &opt(&["id"], &["x", "y", "z"])).unwrap_err();
        let text = err.to_string();
        assert!(text.contains("present in neither file"), "{text}");
        assert!(
            text.contains('z'),
            "the name has to be in the message: {text}"
        );
    }

    /// `--ignore` is subtractive, so a name only one side carries is real and
    /// does no harm: that column is not compared either way. Refusing it would
    /// break the ordinary case of one flag set across files whose schemas
    /// differ at the edges.
    #[test]
    fn an_ignore_name_in_one_file_is_allowed() {
        let a = names(&["id", "shared", "only_a"]);
        let b = names(&["id", "shared", "only_b"]);
        for name in ["only_a", "only_b"] {
            let r = resolve(&a, &b, &opt(&["id"], &[name]));
            assert!(r.is_ok(), "{name} is a real column: {:?}", r.err());
        }
    }

    #[test]
    fn a_real_ignore_name_still_drops_its_column() {
        let a = names(&["id", "keep", "drop"]);
        let b = a.clone();
        let r = resolve(&a, &b, &opt(&["id"], &["drop"])).expect("a real name");
        assert_eq!(r.compared, names(&["keep"]));
    }

    /// The check must not fire on an empty `--ignore`, which is the default.
    #[test]
    fn no_ignore_at_all_is_fine() {
        let a = names(&["id", "v"]);
        let r = resolve(&a, &a.clone(), &opt(&["id"], &[])).expect("no ignore");
        assert_eq!(r.compared, names(&["v"]));
    }

    /// It applies with `--compare` given too: the name is still a typo, even
    /// where the comparison set was named explicitly and `--ignore` is unused.
    #[test]
    fn it_applies_even_when_compare_is_explicit() {
        let a = names(&["id", "v", "w"]);
        let mut o = opt(&["id"], &["nope"]);
        o.compare = Some(names(&["v"]));
        assert!(resolve(&a, &a.clone(), &o).is_err());
    }
    #[test]
    fn an_instant_has_one_spelling() {
        let same = [
            ("2026-09-01 02:15:00", "2026-09-01T02:15:00"),
            ("2026-09-01T02:15:00Z", "2026-09-01 02:15:00"),
            ("2026-09-01 02:15:00+00:00", "2026-09-01T02:15:00"),
            ("2026-09-01 02:15:00.000", "2026-09-01T02:15:00"),
            ("2026-09-01 02:15:00.250", "2026-09-01T02:15:00.25"),
            ("02:15:00.0", "02:15:00"),
            ("2026-09-01t02:15:00z", "2026-09-01 02:15:00"),
            ("2026-09-01 02:15", "2026-09-01T02:15:00"),
            ("2026-09-01T02:15Z", "2026-09-01T02:15:00Z"),
            ("2026-09-01 02:15+00:00", "2026-09-01T02:15:00"),
            ("02:15", "02:15:00"),
        ];
        for (a, b) in same {
            assert!(
                Typed::Instant.same_value(a.as_bytes(), b.as_bytes()),
                "{a} vs {b}"
            );
        }
        let different = [
            ("2026-09-01 02:15:00", "2026-09-01T02:15:01"),
            ("2026-09-01 02:15:00", "2026-08-01T02:15:00"),
            ("2026-09-01 02:15:00.1", "2026-09-01T02:15:00.01"),
            ("2026-09-01 02:15:00+02:00", "2026-09-01T02:15:00"),
            ("2026-09-01", "2026-09-01T00:00:00"),
            ("2026-09-01 02:15", "2026-09-01T02:15:01"),
            ("2026-09-01 02:15", "2026-09-01T02:15:00.5"),
            ("2026-09-01 02:15:", "2026-09-01T02:15:00"),
            ("2026-09-01 02:15.0", "2026-09-01T02:15:00"),
            ("2026-09-01 02:15:0", "2026-09-01T02:15:00"),
            ("2026-09-01 02", "2026-09-01T02:00:00"),
            ("2026-09-01 02:15+02:00", "2026-09-01T02:15:00"),
            ("2:15", "02:15:00"),
            ("02é15", "02:15:00"),
            ("2026-09-01 02:15é", "2026-09-01T02:15:00"),
            ("not a time", "not a time "),
            ("", "Z"),
        ];
        for (a, b) in different {
            assert!(
                !Typed::Instant.same_value(a.as_bytes(), b.as_bytes()),
                "{a} vs {b}"
            );
        }
    }

    #[test]
    fn a_number_is_compared_by_value_only_where_both_cells_parse() {
        let opt = Options::default();
        let v = |s: &str| Some(s.to_string());
        assert!(!Typed::Number.differs(&v("31.40"), &v("31.4"), &opt));
        assert!(!Typed::Number.differs(&v("1e10"), &v("10000000000"), &opt));
        assert!(!Typed::Number.differs(&v("-0.0"), &v("0"), &opt));
        assert!(!Typed::Number.differs(&v("+1.50E-3"), &v("0.0015"), &opt));
        // Past 2^53 an f64 holds both of these as the same number.
        assert!(Typed::Number.differs(&v("9007199254740993"), &v("9007199254740992"), &opt));
        assert!(Typed::Number.differs(
            &v("12345678901234567890.12"),
            &v("12345678901234567890.13"),
            &opt
        ));
        assert!(!Typed::Number.same_value(b"9007199254740993", b"9007199254740992"));
        assert!(Typed::Number.differs(&v(" 1"), &v("1"), &opt));
        assert!(Typed::Number.differs(&v("1e"), &v("1"), &opt));
        assert!(Typed::Number.differs(&v("."), &v("0"), &opt));
        assert!(Typed::Number.differs(&v("31.41"), &v("31.4"), &opt));
        assert!(Typed::Number.differs(&v("n/a"), &v("N/A"), &opt));
        assert!(Typed::Text.differs(&v("31.40"), &v("31.4"), &opt));
    }
}
