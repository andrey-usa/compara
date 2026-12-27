//! What `--trim` and `--ignore-case` leave of a value, by its bytes, for the
//! engines that compare and hash cells where they lie.
//!
//! A cell of nearly every file is ASCII, and what the options leave of it is
//! then a run of its own bytes, an ASCII capital read as its small letter: no
//! string is made. Only a value with other characters in it is lowercased into
//! one, as `to_lowercase` has to.
//!
//! Bytes that are no UTF-8 stay what they are. Read as U+FFFD, two values that
//! differed in them alone were equal: `Caf\xE9` and `Caf\xE8`, of two Latin-1
//! files.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::hash::{Hash, Hasher};

use crate::columns::as_number;
use crate::keyhash;
use crate::options::Options;

/// Whether the options change what a value reads as. A tolerance does not: it
/// is asked of two compared cells that differ, and never of a key.
#[inline]
pub fn rewrites(opt: &Options) -> bool {
    opt.trim || opt.ignore_case
}

/// White space in ASCII, by `char::is_whitespace`.
#[inline]
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t'..=b'\r')
}

/// `v` without the white space `--trim` cuts at its ends.
#[inline]
pub fn trimmed<'a>(v: &'a [u8], opt: &Options) -> &'a [u8] {
    if !opt.trim {
        return v;
    }
    let mut v = v;
    while let [b, rest @ ..] = v
        && is_space(*b)
    {
        v = rest;
    }
    while let [rest @ .., b] = v
        && is_space(*b)
    {
        v = rest;
    }
    match v {
        [first, .., last] if !(first.is_ascii() && last.is_ascii()) => trimmed_unicode(v),
        // One byte that is not ASCII is no character.
        _ => v,
    }
}

/// [`trimmed`] of bytes that may have a space outside ASCII at an end.
#[inline(never)]
fn trimmed_unicode(v: &[u8]) -> &[u8] {
    let lead = v.utf8_chunks().next().map_or("", |chunk| chunk.valid());
    let v = &v[lead.len() - lead.trim_start().len()..];
    let tail = match v.utf8_chunks().last() {
        Some(chunk) if chunk.invalid().is_empty() => chunk.valid(),
        _ => "",
    };
    &v[..v.len() - (tail.len() - tail.trim_end().len())]
}

/// `v` as the options leave it, but for ASCII capitals, which [`same`],
/// [`hash`] and [`Folded`] read as small letters. No byte where nothing is
/// left, which is an absent value.
#[inline]
pub fn of<'a>(v: &'a [u8], opt: &Options) -> Cow<'a, [u8]> {
    let v = trimmed(v, opt);
    if !opt.ignore_case || v.is_ascii() {
        Cow::Borrowed(v)
    } else {
        Cow::Owned(lowercased(v))
    }
}

/// `v` with its UTF-8 in lower case.
#[inline(never)]
fn lowercased(v: &[u8]) -> Vec<u8> {
    if let Ok(text) = std::str::from_utf8(v) {
        return text.to_lowercase().into_bytes();
    }
    let mut out = Vec::with_capacity(v.len());
    for chunk in v.utf8_chunks() {
        out.extend_from_slice(chunk.valid().to_lowercase().as_bytes());
        out.extend_from_slice(chunk.invalid());
    }
    out
}

/// Whether two values, as [`of`] gave them, are one.
#[inline]
pub fn same(x: &[u8], y: &[u8], opt: &Options) -> bool {
    x == y || (opt.ignore_case && x.eq_ignore_ascii_case(y))
}

/// An order of values, as [`of`] gave them, in which two are equal exactly
/// where they are [`same`].
pub fn order(x: &[u8], y: &[u8], opt: &Options) -> Ordering {
    if opt.ignore_case {
        let lower = u8::to_ascii_lowercase;
        return x.iter().map(lower).cmp(y.iter().map(lower));
    }
    x.cmp(y)
}

/// Whether two cells, as [`of`] gave them, differ: by more than the tolerance
/// where both are numbers. An absent one differs from every other value.
pub fn differ(x: &[u8], y: &[u8], opt: &Options) -> bool {
    if x.is_empty() || y.is_empty() {
        return x.is_empty() != y.is_empty();
    }
    if opt.tolerance > 0.0 {
        let number = |v| as_number(std::str::from_utf8(v).ok());
        if let (Some(a), Some(b)) = (number(x), number(y)) {
            return (a - b).abs() > opt.tolerance;
        }
    }
    !same(x, y, opt)
}

/// A present value, as [`of`] gave it, folded into the hash `h`: equal ones
/// ([`same`]) alike.
#[inline]
pub fn hash(v: &[u8], h: u64, mul: u64, opt: &Options) -> u64 {
    if opt.ignore_case {
        folded::<true>(v, h, mul)
    } else {
        folded::<false>(v, h, mul)
    }
}

#[inline]
fn folded<const LOWER: bool>(v: &[u8], mut h: u64, mul: u64) -> u64 {
    let read = |w: u64| if LOWER { lower_word(w) } else { w };
    let (words, tail) = v.as_chunks::<8>();
    for w in words {
        h = keyhash::word(h, read(u64::from_le_bytes(*w)), mul);
    }
    if !tail.is_empty() {
        h = keyhash::word(h, read(keyhash::tail_word(v, tail.len())), mul);
    }
    keyhash::word(h, v.len() as u64, mul)
}

/// Eight bytes, the ASCII capitals among them as small letters.
#[inline]
fn lower_word(w: u64) -> u64 {
    const ONES: u64 = 0x0101_0101_0101_0101;
    const HIGH: u64 = 0x8080_8080_8080_8080;
    // Each sum sets a byte's high bit from `A` on, and past `Z`; no byte of
    // seven bits carries into the next.
    let seven = w & !HIGH;
    let from_a = seven + ONES * u64::from(0x80 - b'A');
    let past_z = seven + ONES * u64::from(0x7F - b'Z');
    w | ((from_a ^ past_z) & !w & HIGH) >> 2
}

/// A value [`of`] gave under `--ignore-case`, as the key of a table.
pub struct Folded<'a>(pub Cow<'a, [u8]>);

impl PartialEq for Folded<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.0.eq_ignore_ascii_case(&other.0)
    }
}

impl Eq for Folded<'_> {}

impl Hash for Folded<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        let k = keyhash::keys();
        state.write_u64(folded::<true>(&self.0, k.start, k.mul));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reference: the value as its characters, a byte that is no UTF-8
    /// one of its own, trimmed and lowercased as the options ask.
    fn read(v: &[u8], opt: &Options) -> Vec<Result<char, u8>> {
        let mut out: Vec<Result<char, u8>> = Vec::new();
        for chunk in v.utf8_chunks() {
            out.extend(chunk.valid().chars().map(Ok));
            out.extend(chunk.invalid().iter().map(|&b| Err(b)));
        }
        if opt.trim {
            let kept = |c: &Result<char, u8>| !c.is_ok_and(char::is_whitespace);
            let from = out.iter().position(kept).unwrap_or(out.len());
            let to = out.iter().rposition(kept).map_or(from, |at| at + 1);
            out = out[from..to].to_vec();
        }
        if opt.ignore_case {
            out = out
                .into_iter()
                .flat_map(|c| match c {
                    Ok(c) => c.to_lowercase().map(Ok).collect(),
                    Err(b) => vec![Err(b)],
                })
                .collect();
        }
        out
    }

    /// Every pair of values made of up to three of these parts is equal, and
    /// hashes alike, exactly where the reference reads one value in both.
    #[test]
    fn two_values_are_one_where_their_characters_are() {
        // Every white space there is in ASCII, one that is not (U+001F), three
        // outside it; letters whose case changes their length or leaves ASCII
        // (the Kelvin sign is `k`); bytes that are no UTF-8, cut characters
        // and a lone surrogate among them; a word's worth.
        let parts: [&[u8]; 26] = [
            b"",
            b" ",
            b"\t",
            b"\n",
            b"\x0b",
            b"\x0c",
            b"\r",
            b"\x1f",
            b"\0",
            "\u{85}".as_bytes(),
            "\u{a0}".as_bytes(),
            "\u{3000}".as_bytes(),
            b"a",
            b"A",
            b"Z",
            b"[",
            b"k",
            "\u{212a}".as_bytes(),
            "\u{e9}".as_bytes(),
            "\u{c9}".as_bytes(),
            "\u{130}".as_bytes(),
            b"\xe9",
            b"\xc9",
            b"\xe3\x80",
            b"\xed\xa0\x80",
            b"ACC-0001",
        ];
        let mut values: Vec<Vec<u8>> = Vec::new();
        for a in parts {
            for b in parts {
                values.push([a, b].concat());
                values.push([a, b"x", b].concat());
                values.push([a, b, a].concat());
            }
        }
        for (trim, ignore_case) in [(false, false), (true, false), (false, true), (true, true)] {
            let mut opt = Options::with_key(["id"]);
            (opt.trim, opt.ignore_case) = (trim, ignore_case);
            let k = keyhash::from_seed(7);
            let got: Vec<_> = values.iter().map(|v| of(v, &opt)).collect();
            let hashes: Vec<_> = got.iter().map(|v| hash(v, k.start, k.mul, &opt)).collect();
            let want: Vec<_> = values.iter().map(|v| read(v, &opt)).collect();
            let step = if cfg!(miri) { 97 } else { 1 };
            for i in (0..values.len()).step_by(step) {
                assert_eq!(got[i].is_empty(), want[i].is_empty(), "{:?}", values[i]);
                for j in (0..values.len()).step_by(step) {
                    let equal = want[i] == want[j];
                    let what =
                        || format!("{:?} and {:?}, {trim} {ignore_case}", values[i], values[j]);
                    assert_eq!(same(&got[i], &got[j], &opt), equal, "{}", what());
                    assert_eq!(order(&got[i], &got[j], &opt).is_eq(), equal, "{}", what());
                    assert_eq!(differ(&got[i], &got[j], &opt), !equal, "{}", what());
                    assert_eq!(hashes[i] == hashes[j], equal, "{}", what());
                }
            }
        }
    }

    #[test]
    fn a_word_is_lowercased_as_its_bytes_are() {
        for b in 0..=255u8 {
            for at in 0..8 {
                for beside in [0u8, b'A', b'Z', 0x7F, 0x80, 0xFF] {
                    let mut w = [beside; 8];
                    w[at] = b;
                    assert_eq!(
                        lower_word(u64::from_le_bytes(w)).to_le_bytes(),
                        w.map(|b| b.to_ascii_lowercase()),
                        "{w:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_tolerance_is_asked_of_two_numbers_alone() {
        let mut opt = Options::with_key(["id"]);
        opt.tolerance = 0.5;
        for (x, y, want) in [
            ("1", "1.5", false),
            ("1", "1.6", true),
            (" 1", "1E0", false),
            ("", "", false),
            ("", "0", true),
            ("nan", "nan", false),
            ("inf", "nan", true),
            ("1e999", "1e999", false),
            ("1e999", "1e998", true),
            ("a", "b", true),
        ] {
            assert_eq!(differ(x.as_bytes(), y.as_bytes(), &opt), want, "{x} {y}");
            assert_eq!(differ(y.as_bytes(), x.as_bytes(), &opt), want, "{y} {x}");
        }
        assert!(differ(b"1\xe9", b"1\xe8", &opt));
    }
}
