//! Comparing two Parquet files without turning them back into rows.
//!
//! The Rust twin of `cpp/src/pqdiff.cpp`, and the same design. The `turbo`
//! engine beside this one has one shape: map the file, find every row, reduce
//! each row to a handful of (offset, length) fields. That shape is right for a
//! text format, where a value's boundaries are only known by scanning for them.
//!
//! Parquet is not that. A value's boundaries are written down, values of one
//! column are contiguous, and -- this is the part worth exploiting -- a
//! low-cardinality column is stored as small integers indexing a dictionary of
//! its distinct values. Reading such a file back into rows in order to compare
//! them row by row throws away the one thing the format gives you.
//!
//! So this path is columnar end to end. It reads the key columns, joins on them
//! once to produce a list of matched `(a_row, b_row)` pairs, and then walks the
//! compared columns one at a time, releasing each before reading the next. Where
//! both sides of a column are dictionary encoded, the two dictionaries are
//! mapped onto one shared id space once -- a few thousand string comparisons --
//! after which "did this cell change" is `i32 != i32`, which the compiler
//! vectorises, and the resulting mismatch mask is scanned eight bytes at a time
//! with the same SWAR trick the CSV scanner uses to find a delimiter.
//!
//! A column of numbers, dates or booleans is held as one word per row, in a
//! canonical form (see [`parquet::Words`]), so that "did this cell change" is a
//! `u64` compare there too, and a cell is written out as text only when the
//! report shows it or `--export-dir` lists it -- by the `turbo` reader's own
//! rule, so the two paths cannot disagree about how a value reads.
//!
//! The result is the same `EngineResult`, and therefore the same JSON, as
//! comparing the same data as CSV.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::io::Write;
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use memmap2::Mmap;

mod repeats;

use super::turbo::parquet::{ValueKind, value_kinds};
use crate::alloc;
use crate::columns::{places, resolve};
use crate::contract::{Cell, ColumnStat, Counts, EngineResult, Section, Val};
use crate::engine::Stage;
use crate::engine::room;
use crate::engine::sortmerge::{ADDED, Capped as ReportList, PackedReport, REMOVED};
use crate::error::{Error, Result};
use crate::keyhash::{self, tail_word};
use crate::least::{self, CHOOSING_AT_ONCE, Gate, Least, most_at_once};
use crate::memory;
use crate::normal;
use crate::options::Options;
use crate::parallel;
use crate::parquet::{self, ColumnHeld};
use crate::phases::Phases;
use crate::report::Checked;
use crate::sections::{ExportDir, ExportHeader, packed_result};
use repeats::{Kept, Repeats};

/// True when both paths are Parquet, so the caller knows to come here.
pub fn is_parquet(path: &Path) -> bool {
    parquet::is_parquet(path)
}

// ---------------------------------------------------------------------------
// Values: the same rules as the CSV path, on a plain byte span
// ---------------------------------------------------------------------------

/// One cell. Parquet values carry no escaping -- a byte array is its own bytes
/// -- so where the CSV path has to read a field through its escape decoder,
/// here a cell is already a span. A word-sized value is its eight bytes, a
/// UUID its sixteen and a longer decimal its own, with `kind` saying how they
/// read as text.
#[derive(Clone, Copy)]
struct Look<'a> {
    bytes: &'a [u8],
    null: bool,
    kind: Option<ValueKind>,
}

impl<'a> Look<'a> {
    const NONE: Look<'static> = Look {
        bytes: &[],
        null: true,
        kind: None,
    };

    /// The bytes it is written in, or the most a value of its kind is.
    fn written_most(self) -> usize {
        match (self.null, self.kind) {
            (true, _) => 0,
            (false, None) => self.bytes.len(),
            (false, Some(kind)) => kind.written_most(),
        }
    }
}

/// A present cell as text: its bytes, or its value written out.
fn text_of(c: Look<'_>) -> Cow<'_, str> {
    match c.kind {
        Some(kind) => {
            let mut out = Vec::with_capacity(kind.written_most());
            kind.write(c.bytes, &mut out);
            Cow::Owned(String::from_utf8(out).unwrap_or_default())
        }
        None => String::from_utf8_lossy(c.bytes),
    }
}

/// The bytes a value stored as `bytes` is written in at the most ([`render`]):
/// a byte that is no UTF-8 is written as a character of three, and a character
/// lowercased can take more bytes than it had, no more than that.
fn text_most(bytes: &[u8], opt: &Options) -> u64 {
    let as_it_is = bytes.is_ascii() || (!opt.ignore_case && std::str::from_utf8(bytes).is_ok());
    bytes.len() as u64 * if as_it_is { 1 } else { 3 }
}

/// A cell's bytes as the options leave them ([`normal::of`]), or its value
/// written out where it is of a kind: what a cell or a key that is not stored
/// alike on both sides is compared by.
#[inline]
fn normalised<'a>(c: Look<'a>, opt: &Options) -> Cow<'a, [u8]> {
    match c.kind {
        _ if c.null => Cow::Borrowed(&[]),
        None => normal::of(c.bytes, opt),
        Some(kind) => {
            let mut out = Vec::with_capacity(kind.written_most());
            kind.write(c.bytes, &mut out);
            Cow::Owned(out)
        }
    }
}

/// A cell as the text the report and the export show.
fn value_of(c: Look<'_>, opt: &Options) -> Val {
    if c.null || c.bytes.is_empty() {
        return None;
    }
    let mut text = text_of(c).into_owned();
    if opt.trim {
        text = text.trim().to_string();
    }
    if opt.ignore_case {
        text = text.to_lowercase();
    }
    // A value that trims to nothing is absent, as an empty one already is:
    // `"  "` under --trim is the empty cell it looks like, in every format.
    if text.is_empty() {
        return None;
    }
    Some(text)
}

/// [`value_of`] that refuses rather than aborting when there is no room: the
/// values the report holds. There are up to `cap + 1` of them a column and
/// each is its own few bytes, so at a heap limit the run meets the ceiling in
/// one of these loops; unchecked, that was "memory allocation of 10 bytes
/// failed" and exit 134 once the small-allocation reserve was spent on them
/// (`crate::alloc`).
///
/// Trimming and lowercasing work in place on the one checked string rather
/// than making a second; only a value that is not ASCII is lowercased into a
/// new string, as `to_lowercase` has to.
fn value_checked(c: Look<'_>, opt: &Options, what: &str) -> Result<Val> {
    if c.null || c.bytes.is_empty() {
        return Ok(None);
    }
    let mut text = match c.kind {
        Some(kind) => {
            let mut out: Vec<u8> = alloc::sized(kind.written_most(), what)?;
            kind.write(c.bytes, &mut out);
            String::from_utf8(out).unwrap_or_default()
        }
        None => match std::str::from_utf8(c.bytes) {
            Ok(s) => alloc::string(s, what)?,
            // Replacing what is not UTF-8 allocates on its own; it is reached
            // only by such input, which is not what a budget is tight for.
            Err(_) => String::from_utf8_lossy(c.bytes).into_owned(),
        },
    };
    if opt.trim {
        let t = text.trim();
        let (from, to) = (t.as_ptr() as usize - text.as_ptr() as usize, t.len());
        text.truncate(from + to);
        text.drain(..from);
    }
    if opt.ignore_case {
        if text.is_ascii() {
            text.make_ascii_lowercase();
        } else {
            text = text.to_lowercase();
        }
    }
    if text.is_empty() {
        return Ok(None);
    }
    Ok(Some(text))
}

/// The rows of a file from which its keys are indexed, or looked up in the
/// other's index, beside the other file's and not after them: with fewer it is
/// done before a thread has started. Measured: 4,000 rows took 3% less time
/// one file after the other, 8,000 rows 1%, and 16,000 took 5% more.
const OWN_ROWS: usize = 1 << 13;

/// What an export block's refusal names.
const EXPORT_BLOCK: &str = "a block of an export file's rows";

/// What a report value's refusal names, by the list it was for.
const CHANGED_CELL: &str = "a changed cell the report shows";
const REPORT_CELL: &str = "a cell of an added or removed row the report shows";
const REPORT_KEY: &str = "a key the report shows";

// `absent` and `same` run for every key cell the index and the join touch, and
// were calls: the compiler kept them out of line because the normalising half
// allocates. The common case is a null check and a byte compare, so that is what
// is inlined, and the normalising half is a call.
#[inline]
fn absent(c: Look<'_>, opt: &Options) -> bool {
    if c.null || c.bytes.is_empty() {
        return true;
    }
    // Nothing but `--trim` empties a value, and none of a kind.
    opt.trim && c.kind.is_none() && normalised(c, opt).is_empty()
}

/// Whether two key cells are one key's.
#[inline]
fn same(x: Look<'_>, y: Look<'_>, opt: &Options) -> bool {
    if x.kind.is_none() && normal::rewrites(opt) {
        return normal::same(&normalised(x, opt), &normalised(y, opt), opt);
    }
    let (xa, ya) = (absent(x, opt), absent(y, opt));
    if xa || ya {
        return xa && ya;
    }
    x.bytes == y.bytes
}

/// Clears in `neq`, which marks the pairs of rows whose cells are not stored
/// alike, those the options find no change in. A pair that is stored alike is
/// equal under any of them, so only the others are read.
#[inline(never)]
fn ask_options(a: &Col<'_>, xs: &[i32], b: &Col<'_>, ys: &[i32], opt: &Options, neq: &mut [u8]) {
    for ((ne, &x), &y) in neq.iter_mut().zip(xs).zip(ys) {
        if *ne != 0 {
            let (x, y) = (a.at(x as usize), b.at(y as usize));
            *ne = normal::differ(&normalised(x, opt), &normalised(y, opt), opt) as u8;
        }
    }
}

/// Marks in `neq` the pairs of rows whose cells differ as they are stored.
///
/// Out of its caller, where among the loops of the other ways each cell took up
/// to 5 more instructions, and a loop for each form the two sides can have, so
/// that no cell asks for it.
fn bytes_differ(a: &Col<'_>, xs: &[i32], b: &Col<'_>, ys: &[i32], neq: &mut [u8]) {
    match (a.c.dictionary, b.c.dictionary) {
        (false, false) => bytes_differ_in::<false, false>(a, xs, b, ys, neq),
        (false, true) => bytes_differ_in::<false, true>(a, xs, b, ys, neq),
        (true, false) => bytes_differ_in::<true, false>(a, xs, b, ys, neq),
        (true, true) => bytes_differ_in::<true, true>(a, xs, b, ys, neq),
    }
}

/// [`bytes_differ`] where `A` and `B` say which side is a dictionary's.
///
/// The two buffers are found once rather than per cell: which one a slice
/// belongs to is a property of the column, and asking per access costs a branch
/// and a bounds check on every one of ten million rows.
#[inline(never)]
fn bytes_differ_in<const A: bool, const B: bool>(
    a: &Col<'_>,
    xs: &[i32],
    b: &Col<'_>,
    ys: &[i32],
    neq: &mut [u8],
) {
    let (ab, bb) = (a.base(), b.base());
    // B's rows come in no order, and each costs two misses: its handle, then
    // its bytes. Both are fetched ahead, the bytes a stage behind the handle,
    // by when the handle is in cache.
    let handle = |row: usize| -> *const u8 {
        if B {
            b.c.index.as_ptr().wrapping_add(row).cast()
        } else {
            b.c.values.as_ptr().wrapping_add(row).cast()
        }
    };
    for (i, ((ne, &x), &y)) in neq.iter_mut().zip(xs).zip(ys).enumerate() {
        if let Some(&soon) = ys.get(i + PREFETCH_AHEAD) {
            prefetch_at(handle(soon as usize));
        }
        if let Some(&near) = ys.get(i + PREFETCH_AHEAD / 2) {
            // Of a null, the buffer's start: no more than a prefetch wasted.
            prefetch_at(
                bb.as_ptr()
                    .wrapping_add(b.slice_in::<B>(near as usize).offset()),
            );
        }
        let x = a.slice_in::<A>(x as usize);
        let y = b.slice_in::<B>(y as usize);
        // An absent cell has no bytes, and one of no bytes counts as absent.
        let (x, y) = (
            &ab[x.offset()..x.offset() + x.length()],
            &bb[y.offset()..y.offset() + y.length()],
        );
        *ne = !bytes_eq(x, y) as u8;
    }
}

/// FNV-1a, eight bytes at a time.
///
/// A hash here is internal in exactly the sense the CSV engine's is: nothing
/// outside this module sees one, so the only property it owes anyone is that
/// the two places that compute it agree. That is what lets it read a word at a
/// time -- see `turbo::hash_bytes`, which is the same function for the same
/// reason.
///
/// It matters more than the call sites suggest. Interning a dictionary costs
/// one call per *distinct* value and is nothing; a key column that is not
/// dictionary-encoded -- which a high-cardinality key column usually is not,
/// since a writer gives up on a dictionary that never repeats -- is hashed once
/// per row, on both sides, indexed and probed.
fn fold_bytes(mut h: u64, v: &[u8], mul: u64) -> u64 {
    let (words, tail) = v.as_chunks::<8>();
    for chunk in words {
        h = keyhash::word(h, u64::from_le_bytes(*chunk), mul);
    }
    if !tail.is_empty() {
        h = keyhash::word(h, tail_word(v, tail.len()), mul);
    }
    keyhash::word(h, v.len() as u64, mul)
}

/// [`fold_bytes`] of one eight-byte word, the same value without the loop
/// and the tail test: a word key column is hashed once per row on both sides.
#[inline]
fn fold_word(h: u64, w: &[u8; 8], mul: u64) -> u64 {
    keyhash::word(keyhash::word(h, u64::from_le_bytes(*w), mul), 8, mul)
}
fn fold_absent(h: u64, mul: u64) -> u64 {
    keyhash::word(h, keyhash::ABSENT, mul)
}
fn fold_id(h: u64, id: i32, mul: u64) -> u64 {
    keyhash::word(h, (id as u32) as u64, mul)
}

// ---------------------------------------------------------------------------
// A column, as the comparison sees it
// ---------------------------------------------------------------------------

/// `parquet::Column` hands back offsets; this resolves them against whichever
/// buffer they belong to and answers "what is in row r".
struct Col<'m> {
    c: parquet::Column,
    map: &'m [u8],
    /// Set for a column whose values are not text: held as words, or as the
    /// bytes of UUIDs or long decimals.
    kind: Option<ValueKind>,
}

impl<'m> Col<'m> {
    fn new(c: parquet::Column, map: &'m [u8], kind: Option<ValueKind>) -> Self {
        let kind = kind.filter(|kind| !kind.is_text());
        Col { c, map, kind }
    }
    #[inline]
    fn base(&self) -> &[u8] {
        if self.c.owned.is_empty() {
            self.map
        } else {
            &self.c.owned
        }
    }
    #[inline]
    fn at(&self, row: usize) -> Look<'_> {
        let cell = match &self.c.words {
            Some(w) => Look {
                bytes: &w.values[row],
                null: w.is_null(row),
                kind: None,
            },
            None => look(self.base(), self.slice_at(row)),
        };
        Look {
            kind: self.kind,
            ..cell
        }
    }
    /// The bytes its cells are written in at the most, in all and in the
    /// longest one: a value of a kind counts as the longest any of it is.
    fn written_most(&self, opt: &Options) -> (u64, u64) {
        if let Some(kind) = self.kind {
            let one = kind.written_most() as u64;
            return (self.rows() as u64 * one, one);
        }
        (0..self.rows()).fold((0, 0), |(all, longest), row| {
            let len = text_most(self.at(row).bytes, opt);
            (all + len, longest.max(len))
        })
    }
    /// A dictionary's value as it is stored.
    fn dict_at(&self, k: usize) -> Look<'_> {
        look(self.base(), self.c.dict[k])
    }
    /// Whether the options may change what a value of this column reads as: no
    /// value's of a kind, whose text has no space, and no letter that tells two
    /// of them apart by its case.
    fn rewritten(&self, opt: &Options) -> bool {
        normal::rewrites(opt) && self.kind.is_none()
    }
    /// The row's slice, without resolving it. Hot loops take this and the base
    /// separately, so neither the "which buffer" branch nor its bounds check
    /// is paid per cell.
    #[inline]
    fn slice_at(&self, row: usize) -> parquet::Slice {
        if self.c.dictionary {
            self.slice_in::<true>(row)
        } else {
            self.slice_in::<false>(row)
        }
    }
    /// [`Col::slice_at`] of a column known to be a dictionary's, or not.
    #[inline(always)]
    fn slice_in<const DICTIONARY: bool>(&self, row: usize) -> parquet::Slice {
        if DICTIONARY {
            let k = self.c.index[row];
            if k < 0 {
                return parquet::Slice::null();
            }
            return self.c.dict[k as usize];
        }
        self.c.values[row]
    }
    fn rows(&self) -> usize {
        self.c.rows()
    }
}

/// Resolves a slice against the buffer it belongs to.
#[inline]
fn look(base: &[u8], s: parquet::Slice) -> Look<'_> {
    if s.is_null() {
        return Look::NONE;
    }
    let at = s.offset();
    Look {
        bytes: &base[at..at + s.length()],
        null: false,
        kind: None,
    }
}

// ---------------------------------------------------------------------------
// One id space for two dictionaries
// ---------------------------------------------------------------------------

/// The trick the whole columnar path turns on. Two files' dictionaries are
/// interned into one dense id space, which costs one hash per *distinct* value
/// rather than one per row; after that, two cells are equal exactly when their
/// ids are, and a column diff is a comparison of two `i32` arrays.
///
/// A value is looked up by the slice the dictionary already holds, which lives
/// as long as the two columns do: copying each one into an allocation of its
/// own was a `malloc` per distinct value, 80,000 of them for one column of the
/// 200,000-row pair, and 2.6 MB of small blocks beside the table. `--trim`
/// leaves a run of the slice; only a value that `--ignore-case` changes past
/// ASCII is made here, so only that one is owned.
struct Ids<'v> {
    stored: HashMap<&'v [u8], i32, BuildHasherDefault<FoldHasher>>,
    /// Under `--ignore-case`, in place of `stored`.
    folded: HashMap<normal::Folded<'v>, i32, BuildHasherDefault<FoldHasher>>,
    /// The id of the first value.
    from: i32,
}

/// The id of a value that the other dictionary does not have, where nothing
/// needs its own.
const ELSEWHERE: i32 = -2;

impl<'v> Ids<'v> {
    /// An id space with room for `n` values, those of `col`, from the id
    /// `from`. The room is all taken here, or refused: growing to it by doubling
    /// held the old table and the new one at once, half again the final table,
    /// at the moment the most else was held.
    fn with_room(n: usize, col: &Col<'_>, from: i32, opt: &Options) -> Result<Self> {
        let mut ids = Ids {
            stored: HashMap::default(),
            folded: HashMap::default(),
            from,
        };
        if opt.ignore_case && col.rewritten(opt) {
            alloc::map_room(&mut ids.folded, n, INTERNED)?;
        } else {
            alloc::map_room(&mut ids.stored, n, INTERNED)?;
        }
        Ok(ids)
    }

    /// The id of `v`: with `GIVE` a new one if it has none, for which there is
    /// room, and otherwise [`ELSEWHERE`].
    #[inline]
    fn of<const GIVE: bool>(&mut self, v: &'v [u8]) -> i32 {
        if GIVE {
            let next = self.from + self.stored.len() as i32;
            *self.stored.entry(v).or_insert(next)
        } else {
            self.stored.get(v).copied().unwrap_or(ELSEWHERE)
        }
    }

    /// The id of entry `k` of `col`'s dictionary, -1 for an absent value.
    /// `rewritten` is whether the options change what it reads as.
    #[inline]
    fn of_entry<const GIVE: bool>(
        &mut self,
        col: &'v Col<'_>,
        k: usize,
        rewritten: bool,
        opt: &Options,
    ) -> i32 {
        // A null has no bytes.
        let mut v = col.dict_at(k).bytes;
        if rewritten {
            if opt.ignore_case {
                return self.of_folded::<GIVE>(normal::of(v, opt));
            }
            v = normal::trimmed(v, opt);
        }
        match v.is_empty() {
            true => -1,
            false => self.of::<GIVE>(v),
        }
    }

    /// [`Ids::of_entry`] for a value as `--ignore-case` reads it.
    #[inline(never)]
    fn of_folded<const GIVE: bool>(&mut self, v: Cow<'v, [u8]>) -> i32 {
        let v = normal::Folded(v);
        if v.0.is_empty() {
            -1
        } else if GIVE {
            let next = self.from + self.folded.len() as i32;
            *self.folded.entry(v).or_insert(next)
        } else {
            self.folded.get(&v).copied().unwrap_or(ELSEWHERE)
        }
    }

    /// The ids of `col`'s dictionary entries, as [`Ids::of_entry`] has them.
    fn code<const GIVE: bool>(&mut self, col: &'v Col<'_>, opt: &Options) -> Result<Vec<i32>> {
        let mut out = alloc::sized(col.c.dict.len(), "one id per dictionary entry")?;
        let rewritten = col.rewritten(opt);
        for k in 0..col.c.dict.len() {
            out.push(self.of_entry::<GIVE>(col, k, rewritten, opt));
        }
        Ok(out)
    }
}

/// The ids of the entries of `a`'s dictionary and of `b`'s, one for each value
/// and -1 for an absent one.
///
/// The smaller dictionary's values are given theirs, and the larger's are
/// looked up among them. One that is not there is [`ELSEWHERE`], which is all
/// that telling a row of one file from one of the other needs. With `every`,
/// rows of one file are told apart too, so those get ids of their own, in a
/// table made once the first is gone: neither is larger than the larger
/// dictionary needs. In one table for both, two files with few values in
/// common took it past that, to twice the size beside what it was.
fn shared_ids(
    a: &Col<'_>,
    b: &Col<'_>,
    every: bool,
    opt: &Options,
) -> Result<(Vec<i32>, Vec<i32>)> {
    let swapped = a.c.dict.len() > b.c.dict.len();
    let (few, many) = if swapped { (b, a) } else { (a, b) };
    let mut ids = Ids::with_room(few.c.dict.len(), few, 0, opt)?;
    let of_few = ids.code::<true>(few, opt)?;
    let mut of_many = ids.code::<false>(many, opt)?;
    let given = (ids.stored.len() + ids.folded.len()) as i32;
    drop(ids);
    if every {
        let left = of_many.iter().filter(|&&id| id == ELSEWHERE).count();
        let mut ids = Ids::with_room(left, many, given, opt)?;
        let rewritten = many.rewritten(opt);
        for (k, id) in of_many.iter_mut().enumerate() {
            if *id == ELSEWHERE {
                *id = ids.of_entry::<true>(many, k, rewritten, opt);
            }
        }
    }
    Ok(if swapped {
        (of_many, of_few)
    } else {
        (of_few, of_many)
    })
}

/// What a refusal to intern two dictionaries names.
const INTERNED: &str = "the interned dictionary values";

/// The key hash this file already uses, as a `Hasher`, for interning. The
/// default SipHash is keyed against collision attacks, which a table of one
/// file's own dictionary values does not need; it was 0.18B instructions on the
/// 2M pair for 1.6M lookups.
#[derive(Default)]
struct FoldHasher(u64);

impl Hasher for FoldHasher {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, bytes: &[u8]) {
        let k = keyhash::keys();
        self.0 = fold_bytes(self.0 ^ k.start, bytes, k.mul);
    }
    /// A value hashed already ([`normal::Folded`]).
    fn write_u64(&mut self, hash: u64) {
        self.0 = hash;
    }
}

// ---------------------------------------------------------------------------
// What a compared column costs while it is in flight
// ---------------------------------------------------------------------------

/// One file's mapping, footer, column table and name, where the key and then
/// the compared columns are in it ([`slots`]), and its columns' kinds.
type FileParts<'f> = (
    &'f [u8],
    &'f parquet::FileMeta,
    &'f parquet::Meta<'f>,
    &'f str,
    &'f [usize],
    &'f [Option<ValueKind>],
);

/// Where each of `names`, which [`resolve`] found in the file, is among the
/// file's columns. Found once for the run: a search of the header wherever a
/// column's place was wanted was the square of the width, 9 parts in 10 of
/// the run at 5,000 columns.
fn slots<'n>(header: &[String], names: impl Iterator<Item = &'n String>) -> Result<Vec<usize>> {
    let found = places(header, names)?;
    let mut slots = alloc::sized(found.len(), alloc::COLUMN_LOOKUP)?;
    slots.extend(found.into_iter().map(|at| at.expect("a resolved column")));
    Ok(slots)
}

/// What [`column_costs`] weighs.
struct ColumnSizes<'f> {
    /// How many of each file's places are the key's; the rest are compared.
    keys: usize,
    a: FileParts<'f>,
    b: FileParts<'f>,
    /// How many of a column's changed pairs the report holds at most.
    shown: u64,
    /// How many threads may read one side of a column at once.
    ways: usize,
}

/// What the column at `at` holds, read by as many as `ways` threads, and what
/// a value of it takes as text: of some kinds, more than their bytes tell.
fn held_at((data, fm, _, path, _, kinds): FileParts<'_>, at: usize, ways: usize) -> ColumnHeld {
    let mut held = parquet::column_held(data, fm, at, path, ways);
    let written = kinds[at].map_or(0, ValueKind::written_mostly);
    held.text = held.text.max(written as u64);
    held
}

/// What the ids that two dictionaries of a column share take while they are
/// given ([`shared_ids`]): a table sized for the larger at the most, and an id
/// for each entry of both and its handle. None where a side has no dictionary.
fn interning(a: ColumnHeld, b: ColumnHeld) -> u64 {
    if a.dictionary == 0 || b.dictionary == 0 {
        return 0;
    }
    id_table_bytes(a.dictionary.max(b.dictionary))
        .saturating_add(a.dictionary.saturating_add(b.dictionary).saturating_mul(12))
}

/// The room each compared column takes while it is read and compared, beyond
/// what the run already holds, from the footers alone.
///
/// - Its two sides as they are read ([`ColumnHeld::reading`]).
/// - The id space its two dictionaries share, when both have one
///   ([`interning`]).
/// - The pairs the report shows: each pair's position, its two cells' ends
///   and its key while the least keys are chosen.
fn column_costs(s: &ColumnSizes<'_>) -> Result<Vec<InFlight>> {
    let (a_slots, b_slots) = (&s.a.4[s.keys..], &s.b.4[s.keys..]);
    let mut costs = alloc::sized(a_slots.len(), "the cost of each compared column")?;
    for (&at_a, &at_b) in a_slots.iter().zip(b_slots) {
        let (a, b) = (held_at(s.a, at_a, s.ways), held_at(s.b, at_b, s.ways));
        costs.push(InFlight {
            cost: a
                .reading
                .saturating_add(b.reading)
                .saturating_add(interning(a, b))
                .saturating_add(s.shown.saturating_mul(32)),
            read: a.read.saturating_add(b.read),
            text: [a.text, b.text],
        });
    }
    Ok(costs)
}

/// What a compared column takes while it is in flight.
#[derive(Clone, Copy)]
struct InFlight {
    /// All it takes but the cells kept of it.
    cost: u64,
    /// Its two sides once they are read, of that.
    read: u64,
    /// About what a cell of each side takes as text.
    text: [u64; 2],
}

/// What the columnar path needs: what it holds whatever columns are in flight
/// and each compared column's cost while it is ([`column_costs`]), from the
/// footers, before anything is read.
struct Need {
    /// The lists of the columns ([`columns_held`]), the key columns, their ids
    /// and the count of each key's rows, the matched pairs, the program's own
    /// and the threads.
    held: u64,
    /// The most that is held before the first compared column is read: the key
    /// columns while they are, their ids while they are given, or the indexes
    /// of both files, which go once the rows are matched.
    before: u64,
    /// What the threads take of `held`.
    threads: u64,
    /// The report's rows, made once every column is compared and the columns
    /// in flight are gone.
    report: u64,
    /// Each compared column's cost in flight, the costliest first.
    costs: Vec<u64>,
    /// The same with what they are made of, in the columns' order.
    each: Vec<InFlight>,
    /// About what the cells of a row of each file take: the key's text and
    /// every compared column's, with the end of each.
    row: [u64; 2],
    /// The key's text of it, of the file that has it longer.
    key: u64,
}

/// About the most that a list holds to choose the report's rows among `rows`
/// that differ, and none where it shows them all ([`least::most_choosing`]).
fn choosing_room(need: &Need, rows: u64, opt: &Options) -> u64 {
    match opt.row_lists {
        true => least::most_choosing(opt.max_rows.saturating_add(1), rows, need.key),
        false => 0,
    }
}

impl Need {
    /// With `lanes` columns in flight at once: the costliest that many.
    fn at(&self, lanes: usize) -> u64 {
        let columns = self
            .costs
            .iter()
            .take(lanes.max(1))
            .fold(0u64, |sum, &c| sum.saturating_add(c));
        self.held
            .saturating_add(columns.max(self.report))
            .max(self.before)
    }

    /// The most columns in flight that `room` holds, up to `most`; one when
    /// it holds none.
    fn lanes_in(&self, room: u64, most: usize) -> usize {
        (1..=most.max(1))
            .take_while(|&lanes| lanes == 1 || self.at(lanes) <= room)
            .last()
            .unwrap_or(1)
    }
}

/// The figures [`Need`] is made of, fitted on the lowest heap limit
/// (`ulimit -d`, steps of 256 KB, the most of three draws) at which each run
/// of a spread answered: gen-data's Parquet pairs at 10,000, 50,000, 200,000
/// and 1M rows a side, with dictionary and plain pages, zstd pages, row
/// groups of 20,000 rows, 200,000 rows against 50,000, four compared columns,
/// and a B side with the same keys and other values in every cell; each with
/// `updated_at` ignored and compared (it changes in every row), at 1 and 4
/// threads, with a report and without, 120 runs. With what the report's
/// cells take weighed as the columns go ([`ReportRoom`]), every run is
/// covered at 1.15 times its limit or more; the gate's 200,000-row pairs at
/// 1.26-1.47. Each thread the run may start counts as it does for the other
/// engines: under a stated budget as that budget has the arenas chosen from
/// the run's planning estimate ([`memory::thread_need_planned`]).
mod need {
    /// The program's own, whatever the files.
    pub const FIXED: u64 = 3 << 20;
    /// Each row of either file: its count, where keys repeat.
    pub const ROW: u64 = 4;
    /// Each row of either file while it is indexed, beside its count and the
    /// slots ([`super::slots_for`]): its hash, and its key's first row.
    pub const INDEXED: u64 = 12;
    /// Each pair the files may match: both its rows. They are there twice
    /// while the ranges' are merged, in less than the indexes took.
    pub const PAIR: u64 = 8;
    /// Each row the report may show as changed, once the columns are
    /// compared: its key and place, and the lists made of it.
    pub const SHOWN_ROW: u64 = 128;
}

/// [`room::budget_hint`] of `bytes` rounded up to a megabyte.
fn budget_hint(bytes: u64, opt: &Options) -> String {
    room::budget_hint(bytes.div_ceil(1 << 20).max(1), None, opt.memory.is_some())
}

/// What the report and the export hold of the rows that changed, were added
/// or were removed, which the footers cannot say: counted against a stated
/// budget as each column is compared, from the cells it keeps for them.
///
/// Two moments are weighed, and the larger is what the run needs. While the
/// last column is compared, it is in flight beside the cells kept of all of
/// them, which count at [`KEPT_16`] sixteenths a byte. Then the report's lists
/// are made from its cells while those are still held, so that they count
/// [`REPORT_HELD_16`], beside the rows the report shows ([`Need::report`]) or
/// their keys, where those take more ([`ReportRoom::list`]).
/// The export's changed cells, every compared column's at each pair that
/// changed in any, are gathered once every column is compared, and count at
/// [`KEPT_16`], as its added and removed rows' do from the first moment.
///
/// More columns go at once where the budget holds each beside the cells
/// already kept ([`ReportRoom::turn`]). A column that differs in more rows than
/// the report shows chooses those with the least keys, and with long keys holds
/// more for that than for its cells: one such list counts in the first moment,
/// and more choose at once where the budget holds them ([`ReportRoom::choose`]).
///
/// The columns the export keeps from the first pass are only to save reading
/// them again: they are let go where the cells need their room, so no run is
/// refused for them. The files are written once the cells are gathered and
/// the kept columns gone: the write's blocks in flight count in their place,
/// or a column read again does, the largest of the three. The blocks count at
/// [`EXPORT_IN_FLIGHT`] or the cells' bytes where those are fewer.
///
/// Everything weighed is a count, so the same files, budget and `--threads`
/// answer or are refused the same on every machine, on every run and in a
/// library call. Once the run's count passes the budget a column keeps no
/// cells, and the refusal made once every column is counted
/// ([`ReportRoom::check`]) names the least budget that holds them.
struct ReportRoom {
    budget: Option<u64>,
    /// [`Need::held`] without its threads, and `lists`.
    base: u64,
    /// The lists of an export's added and removed rows, gone before the
    /// report's are made.
    lists: u64,
    /// [`Need::report`].
    report: u64,
    threads: usize,
    /// The run's planning estimate, which chooses the arenas a budget gives
    /// ([`memory::thread_need_planned`]).
    plan: u64,
    /// What the columns kept from the first pass for the export hold together,
    /// and none once they are let go.
    kept: std::sync::atomic::AtomicU64,
    /// The most text the export's write holds: [`EXPORT_IN_FLIGHT`] with an
    /// export, none without.
    in_flight: u64,
    /// The costliest compared column in flight. With an export one at least is
    /// read again beside the cells already gathered.
    column: u64,
    /// What is in flight ([`ReportRoom::turn`], [`ReportRoom::choose`]), and
    /// where the next waits for some of it to end.
    flying: Mutex<Flying>,
    landed: std::sync::Condvar,
    /// The cells the columns keep for the report, and those the export writes.
    cells: std::sync::atomic::AtomicU64,
    changed: std::sync::atomic::AtomicU64,
    /// The largest copy that was held of a side of an exported column while it
    /// was put in the file's order ([`Listed::cells`]).
    copy: std::sync::atomic::AtomicU64,
    /// The copies of the repeated keys' cells that a tolerance has made. Not
    /// taken off once they are gone: what was turned away beside them must be
    /// refused at the end.
    copied: std::sync::atomic::AtomicU64,
    /// About what a list holds while it chooses the rows with the least keys
    /// for the report, and none where no more differ than it shows.
    choosing: u64,
    /// The most that one of those lists held.
    chose: std::sync::atomic::AtomicU64,
    /// The keys of the rows the report lists, and of them those of the list
    /// that has the most ([`ReportRoom::list`]).
    keys: std::sync::atomic::AtomicU64,
    most_keys: std::sync::atomic::AtomicU64,
    /// The report's sections of repeated keys ([`section_bytes`]).
    repeated: u64,
    /// What is held whatever the rows once the columns are gone, and the
    /// threads of `--threads`: what is there while the report is written.
    fixed: u64,
    asked: Option<usize>,
    /// What they are, in a refusal.
    what: &'static str,
}

/// What is held for the columns in flight, and beside them for the lists that
/// choose the report's rows ([`ReportRoom`]).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Flying {
    columns: u64,
    choosing: u64,
}

/// What a byte of the cells a column keeps for the report counts, in
/// sixteenths: the cells, and the report's copy of them while both are
/// held. Measured up to 2.3 times, past the rows' own [`need::SHOWN_ROW`]
/// (every cell of 50,000 and 200,000 rows changed, 150,000 rows removed, a
/// column that changes in every row); 2.625 covers each of those runs at
/// 1.15 times its heap limit or more.
const REPORT_HELD_16: u64 = 42;

/// What a byte of the cells kept of a column counts at least, in sixteenths:
/// the cells, held until the report or the file is written, and the room that
/// a column's take past them while they are written out.
const KEPT_16: u64 = 20;

/// What a row an export writes takes beside its cells and its key: its place,
/// and its place in the file's order ([`Listed::bytes`]).
const LISTED_ROW: u64 = 12;

impl ReportRoom {
    /// The room of a run that needs `need`, with no cell counted yet and no
    /// column kept.
    fn new(need: &Need, threads: usize, plan: u64, opt: &Options) -> Self {
        let exporting = opt.export_dir.is_some();
        let none = || std::sync::atomic::AtomicU64::new(0);
        ReportRoom {
            budget: None,
            base: need.held.saturating_sub(need.threads),
            lists: 0,
            report: need.report,
            threads,
            plan,
            kept: none(),
            in_flight: if exporting {
                EXPORT_IN_FLIGHT as u64
            } else {
                0
            },
            column: need.costs.first().copied().unwrap_or(0),
            flying: Mutex::default(),
            landed: std::sync::Condvar::new(),
            cells: none(),
            changed: none(),
            copy: none(),
            copied: none(),
            choosing: 0,
            chose: none(),
            keys: none(),
            most_keys: none(),
            repeated: 0,
            fixed: need::FIXED,
            asked: opt.threads,
            what: match (opt.row_lists, exporting) {
                (true, true) => "the report's and the export's rows",
                (false, _) => "the export's rows",
                (true, false) => "the report's rows",
            },
        }
    }

    /// What the run needs under `budget` with `cells` and `changed` counted,
    /// and `kept` bytes of the export's columns.
    fn need_at(&self, budget: u64, cells: u64, changed: u64, kept: u64) -> u64 {
        let [keys, most] = [&self.keys, &self.most_keys].map(|n| n.load(AtomicOrdering::Relaxed));
        self.need_with(budget, cells, changed, kept, [keys, most, self.repeated])
    }

    /// [`ReportRoom::need_at`] with the keys of the report's rows given, those
    /// of its longest list, and what its sections of repeated keys take.
    fn need_with(
        &self,
        budget: u64,
        cells: u64,
        changed: u64,
        kept: u64,
        [keys, most, repeated]: [u64; 3],
    ) -> u64 {
        let threads =
            memory::thread_need_planned(budget, self.plan).saturating_mul(self.threads as u64);
        let in_flight = self.in_flight.min(cells.saturating_add(changed));
        let again = if changed > 0 && kept == 0 {
            self.column
        } else {
            0
        };
        let copy = self.copy.load(AtomicOrdering::Relaxed);
        let both = cells.saturating_add(changed);
        // A list is made from a copy of its keys, beside those made before it,
        // where the export's lists were.
        let listed = |bytes: u64| bytes.saturating_sub(self.lists);
        let told = (self.report.max(listed(keys.saturating_add(most))))
            .saturating_add(kept.max(in_flight).max(again))
            .saturating_add(memory_sixteenths(cells, REPORT_HELD_16))
            .saturating_add(kept_cells(changed, copy));
        // The sections are made beside the lists, once the columns are gone.
        let rows = repeated.saturating_add(keys);
        let told = told.max(listed(rows).saturating_add(kept_cells(cells, 0)));
        // They are written with the inputs gone, on lanes of their own.
        let written = match rows.saturating_add(cells) {
            0 => 0,
            _ => (self.fixed.saturating_add(rows))
                .saturating_add(kept_cells(cells, 0))
                .saturating_add(crate::report::lanes_held(budget, self.asked)),
        };
        let last = (kept.saturating_add(self.column))
            .saturating_add(self.chose.load(AtomicOrdering::Relaxed));
        self.base
            .saturating_add(self.copied.load(AtomicOrdering::Relaxed))
            .saturating_add(threads)
            .saturating_add(told.max(last.saturating_add(kept_cells(both, copy))))
            .max(written)
    }

    /// Waits until the budget holds a column that takes `cost` in flight, its
    /// cells among it, beside those in flight and the cells kept so far, or
    /// until it is the only one. It is in flight until what this answers is
    /// dropped.
    fn turn(&self, cost: u64) -> Turn<'_> {
        let mut flying = self.flying.lock().unwrap_or_else(|e| e.into_inner());
        while flying.columns > 0
            && !self.holds(
                (flying.columns)
                    .saturating_add(cost)
                    .saturating_add(flying.choosing.max(self.choosing)),
            )
        {
            flying = (self.landed.wait(flying)).unwrap_or_else(|e| e.into_inner());
        }
        let columns = cost.max(1).min(u64::MAX - flying.columns);
        flying.columns += columns;
        Turn {
            room: self,
            took: Flying {
                columns,
                choosing: 0,
            },
        }
    }

    /// Waits until the budget holds one more list that chooses among the rows
    /// that differ, beside the others and the columns in flight, or until it is
    /// the only one. It has the room until what this answers is dropped, and
    /// waits for nothing meanwhile.
    fn choose(&self) -> Turn<'_> {
        let mut flying = self.flying.lock().unwrap_or_else(|e| e.into_inner());
        let more = |f: &Flying| f.choosing.saturating_add(self.choosing);
        while flying.choosing > 0 && !self.holds(flying.columns.saturating_add(more(&flying))) {
            flying = (self.landed.wait(flying)).unwrap_or_else(|e| e.into_inner());
        }
        let choosing = self.choosing.max(1).min(u64::MAX - flying.choosing);
        flying.choosing += choosing;
        Turn {
            room: self,
            took: Flying {
                columns: 0,
                choosing,
            },
        }
    }

    /// The items `least` was offered with the least keys, and counts what
    /// choosing them took.
    fn chosen<T: Copy>(
        &self,
        least: Least<'_, T>,
        key: &mut impl FnMut(&T, &mut Vec<u8>) -> Result<()>,
    ) -> Result<Vec<T>> {
        let listed = least.listed();
        let (items, keys) = least.finish_counted(key)?;
        self.chose
            .fetch_max(listed.saturating_add(keys), AtomicOrdering::Relaxed);
        Ok(items)
    }

    /// Whether a stated budget holds columns and lists that take `flying`
    /// together, beside the cells kept so far.
    fn holds(&self, flying: u64) -> bool {
        let Some(budget) = self.budget else {
            return true;
        };
        let [cells, changed, kept, copied] = [&self.cells, &self.changed, &self.kept, &self.copied]
            .map(|n| n.load(AtomicOrdering::Relaxed));
        let threads =
            memory::thread_need_planned(budget, self.plan).saturating_mul(self.threads as u64);
        let cells = kept_cells(cells.saturating_add(changed), 0);
        [threads, kept, copied, flying, cells]
            .iter()
            .fold(self.base, |sum, &n| sum.saturating_add(n))
            <= budget
    }

    /// Whether the export's columns are kept from the first pass.
    fn keeps(&self) -> bool {
        self.kept.load(AtomicOrdering::Relaxed) > 0
    }

    /// Whether `cells` and `changed` fit the budget: beside the columns the
    /// export keeps, or without them, which are then let go by `free`.
    fn fits(&self, cells: u64, changed: u64, free: impl FnOnce()) -> bool {
        let Some(budget) = self.budget else {
            return true;
        };
        let kept = self.kept.load(AtomicOrdering::Relaxed);
        if self.need_at(budget, cells, changed, kept) <= budget {
            return true;
        }
        if kept > 0 {
            self.kept.store(0, AtomicOrdering::Relaxed);
            free();
        }
        self.need_at(budget, cells, changed, 0) <= budget
    }

    /// Counts the `cells` one more compared column keeps for the report, and
    /// those the export writes of one, `changed` or of added and removed rows,
    /// and says whether they may be kept: whether all that is counted so far
    /// fits ([`ReportRoom::fits`]).
    fn add(&self, cells: u64, changed: u64, free: impl FnOnce()) -> bool {
        let cells = self
            .cells
            .fetch_add(cells, AtomicOrdering::Relaxed)
            .saturating_add(cells);
        let changed = self
            .changed
            .fetch_add(changed, AtomicOrdering::Relaxed)
            .saturating_add(changed);
        self.fits(cells, changed, free)
    }

    /// Lets the export's kept columns go by `free` where `changed` bytes more
    /// of its cells do not fit beside them.
    fn make_room(&self, changed: u64, free: impl FnOnce()) {
        let [cells, so_far] = [&self.cells, &self.changed].map(|n| n.load(AtomicOrdering::Relaxed));
        self.fits(cells, so_far.saturating_add(changed), free);
    }

    /// Counts the keys of `rows` of `s`, which one of the report's lists shows:
    /// their text, and an end for each cell. The rows a report shows count
    /// [`need::SHOWN_ROW`] each before they are known, in which a key of a few
    /// dozen bytes has room, but not three of 64.
    fn list(
        &self,
        s: &KeySide<'_>,
        key_size: usize,
        rows: impl Iterator<Item = usize>,
        opt: &Options,
    ) -> Result<()> {
        if self.budget.is_none() || !opt.row_lists {
            return Ok(());
        }
        let (mut key, mut keys) = (Vec::new(), 0u64);
        for row in rows {
            key.clear();
            encode_key(s, key_size, row, opt, &mut key)?;
            keys += (key.len() + 8 * key_size) as u64;
        }
        self.keys.fetch_add(keys, AtomicOrdering::Relaxed);
        self.most_keys.fetch_max(keys, AtomicOrdering::Relaxed);
        Ok(())
    }

    /// Counts a copy of `bytes` there was of one side of an exported column.
    fn copied_once(&self, bytes: u64) {
        self.copy.fetch_max(bytes, AtomicOrdering::Relaxed);
    }

    /// How many lanes may gather the export's changed cells at once, up to
    /// `lanes`: under a stated budget, one, and as many more as have room for
    /// a column and its cells beside all of them, each column's at the `most`
    /// they can be. The kept columns are let go by `free` if they do not fit
    /// beside that many cells ([`ReportRoom::fits`]).
    fn gather_lanes(
        &self,
        lanes: usize,
        most: impl Iterator<Item = u64>,
        free: impl FnOnce(),
    ) -> usize {
        let Some(budget) = self.budget else {
            return lanes;
        };
        let (all, one) = most.fold((0u64, 0u64), |(all, one), c| {
            (all.saturating_add(c), one.max(c))
        });
        let cells = self.cells.load(AtomicOrdering::Relaxed);
        let changed = self.changed.load(AtomicOrdering::Relaxed);
        let changed = changed.saturating_add(all);
        self.fits(cells, changed, free);
        let kept = self.kept.load(AtomicOrdering::Relaxed);
        let need = self.need_at(budget, cells, changed, kept);
        let more = budget.saturating_sub(need) / self.column.saturating_add(one).max(1);
        lanes.clamp(1, 1 + usize::try_from(more).unwrap_or(usize::MAX - 1))
    }

    /// The least budget, in whole megabytes, that holds `cells` and `changed`.
    fn least(&self, cells: u64, changed: u64) -> u64 {
        // A larger budget may give each thread an arena, which it then holds
        // too: up from the least, to the first budget that holds what it needs
        // there.
        let mut least = self.need_at(0, cells, changed, 0).div_ceil(1 << 20) << 20;
        // One more of the report's lanes at a time, too.
        for _ in 0..32 {
            let there = self.need_at(least, cells, changed, 0);
            if there <= least {
                break;
            }
            least = there.div_ceil(1 << 20) << 20;
        }
        least
    }

    /// The budgets, in megabytes, that a refusal before the reading names, for
    /// [`room::budget_hint`]. What the report and the export hold of the rows
    /// that differ is known only once they are read, so the budget is one that
    /// holds every row, as many of them as a report shows and each that an
    /// export writes, and a smaller one that holds one row in [`room::FEW`].
    /// Rows are reckoned as long as the pages say ([`Need::row`]).
    fn named(
        &self,
        need: &Need,
        (a_rows, b_rows): (u64, u64),
        opt: &Options,
    ) -> (u64, Option<(u64, String)>) {
        let least = need.at(1).div_ceil(1 << 20).max(1);
        let exporting = opt.export_dir.is_some();
        if !opt.row_lists && !exporting {
            return (least, None);
        }
        // With `rows` of each file different, changed or removed and added.
        let with = |rows: u64| {
            let (a, b) = (a_rows.min(rows), b_rows.min(rows));
            // A file's rows are in two of the report's three lists. A changed
            // cell's place is held once for both files, and a column's cells
            // of a file, their ends and the places are an allocation each.
            let columns = need.each.len() as u64;
            let shown = |rows: u64, row: u64| match opt.row_lists {
                true => (rows.min(2 * (opt.max_rows as u64 + 1)))
                    .saturating_mul(row.saturating_add(4 * columns))
                    .saturating_add(columns * 5 * alloc::block(1) as u64),
                false => 0,
            };
            let shown = shown(a, need.row[0]).saturating_add(shown(b, need.row[1]));
            let file = |rows: u64, row: u64| rows.saturating_mul(row.saturating_add(LISTED_ROW));
            let written = match exporting {
                true => file(a, need.row[0]).saturating_add(file(b, need.row[1])),
                false => 0,
            };
            // A copy of the widest column's cells, unless they are long.
            let texts = need.each.iter().flat_map(|c| c.text);
            let short = texts.filter(|&text| text < LONG_CELL as u64);
            let copy = match (exporting, short.max()) {
                (true, Some(text)) => a.max(b).saturating_mul(text + 8),
                _ => 0,
            };
            self.copy.store(copy, AtomicOrdering::Relaxed);
            let chose = choosing_room(need, a.min(b), opt);
            self.chose.store(chose, AtomicOrdering::Relaxed);
            (self.least(shown, written) >> 20).max(least)
        };
        let few = with(a_rows.max(b_rows).div_ceil(room::FEW));
        let pairs = format!("at most 1 row in {} differs", room::FEW);
        (with(u64::MAX), Some((few, pairs)))
    }

    /// Refuses the run if what every column counted takes it past the
    /// budget, naming the least that holds it.
    fn check(&self, opt: &Options) -> Result<()> {
        let Some(budget) = self.budget else {
            return Ok(());
        };
        let cells = self.cells.load(AtomicOrdering::Relaxed);
        let changed = self.changed.load(AtomicOrdering::Relaxed);
        let kept = self.kept.load(AtomicOrdering::Relaxed);
        let need = self.need_at(budget, cells, changed, kept);
        if need <= budget {
            return Ok(());
        }
        let least = self.least(cells, changed);
        let without = self.need_with(budget, 0, 0, 0, [0; 3]);
        let human = crate::source::human;
        Err(Error::input(format!(
            "{} need {} here beside the {} the run needs without them, more than the {} budget",
            self.what,
            human(need.saturating_sub(without)),
            human(without),
            human(budget)
        ))
        .with_hint(budget_hint(least, opt)))
    }
}

/// A column in flight ([`ReportRoom::turn`]), or a list that chooses
/// ([`ReportRoom::choose`]).
struct Turn<'a> {
    room: &'a ReportRoom,
    took: Flying,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        let mut flying = self.room.flying.lock().unwrap_or_else(|e| e.into_inner());
        flying.columns -= self.took.columns;
        flying.choosing -= self.took.choosing;
        drop(flying);
        self.room.landed.notify_all();
    }
}

/// What `cells` kept of the columns take, and `copy`, the largest there was
/// beside them ([`ReportRoom::copy`]).
fn kept_cells(cells: u64, copy: u64) -> u64 {
    memory_sixteenths(cells, KEPT_16).max(cells.saturating_add(copy))
}

/// `sixteenths` sixteenths of `bytes`.
fn memory_sixteenths(bytes: u64, sixteenths: u64) -> u64 {
    u64::try_from(u128::from(bytes) * u128::from(sixteenths) / 16).unwrap_or(u64::MAX)
}

/// What a list of `len` entries of `each` bytes holds: an allocation of its
/// own, which for a cell or two of each of many columns is more than the cells.
fn list_bytes(len: usize, each: usize) -> u64 {
    match len.saturating_mul(each) {
        0 => 0,
        bytes => alloc::block(bytes) as u64,
    }
}

/// What `cells` holds.
fn cells_bytes(cells: &Cells) -> u64 {
    list_bytes(cells.text.capacity(), 1).saturating_add(list_bytes(cells.ends.capacity(), 8))
}

/// What the run holds for each column whatever its rows: the lists of the two
/// footers, and for each compared column its places, its name in each list of
/// them, its tally and what it came to ([`ColOut`]). A few KB for a table of
/// twenty columns, 40 MB for one of twenty thousand.
fn columns_held(files: [&parquet::Meta<'_>; 2], compared: &[String], exporting: bool) -> u64 {
    /// The copies of a compared column's name: the resolved columns', the
    /// tally's and the answer's copy of it, and the header of the added and
    /// removed rows.
    const NAMES: usize = 4;
    // Its two places, its cost twice and its turn, its tally, and what it came
    // to.
    let column = size_of::<([usize; 2], u64, InFlight, (u64, usize))>()
        + (size_of::<ColumnStat>() - size_of::<String>())
        + size_of::<ColOut>()
        + if exporting {
            size_of::<(Sides, [&Cells; 4], Stashed<'_>)>()
        } else {
            0
        };
    let read = files
        .iter()
        .map(|meta| meta.listed + (meta.names.len() * size_of::<Option<ValueKind>>()) as u64)
        .sum::<u64>();
    compared.iter().fold(read, |sum, name| {
        let name = size_of::<String>() + alloc::block(name.len());
        sum.saturating_add((column + NAMES * name) as u64)
    })
}

/// A file as [`memory::estimated_need`] has it from its footer: its rows, its
/// columns, and what every column's pages expand to.
fn figures(meta: &parquet::Meta) -> memory::Input {
    memory::Input::Parquet {
        rows: meta.rows.max(0) as u64,
        columns: meta.names.len() as u64,
        bytes: meta.expanded.iter().fold(0u64, |a, &e| a.saturating_add(e)),
    }
}

/// [`Need`] for a comparison, from the footers: what is held for each column
/// (`columns`), the key columns twice over (read in runs and joined, as a
/// compared column is), their shared ids where both sides store a dictionary,
/// with an id a row kept for the join.
///
/// Under a budget someone `stated`, each thread counts as that budget has the
/// arenas chosen from the run's planning estimate `plan`
/// ([`memory::thread_need_planned`]), as the command line chooses them, not
/// as this process chose them, which a library call never does and a heap
/// limit also decides: so the same files, budget and threads are refused, and
/// named a budget, the same everywhere. With none, as the arenas chosen
/// ([`memory::thread_need`]).
fn need_of(
    s: &ColumnSizes<'_>,
    rows: (u64, u64),
    threads: usize,
    columns: u64,
    stated: Option<u64>,
    plan: u64,
) -> Result<Need> {
    let (a_rows, b_rows) = rows;
    let both = a_rows.saturating_add(b_rows);
    // The key columns while they are read, every one at once, and once they
    // are, with an id a row where two dictionaries share them; the ids are
    // given a column at a time.
    let (mut reading, mut keys, mut shared) = (0u64, 0u64, 0u64);
    let mut key_text = [0u64; 2];
    for (&at_a, &at_b) in s.a.4[..s.keys].iter().zip(&s.b.4[..s.keys]) {
        let (a, b) = (held_at(s.a, at_a, s.ways), held_at(s.b, at_b, s.ways));
        reading = reading.saturating_add(a.reading).saturating_add(b.reading);
        keys = keys.saturating_add(a.read).saturating_add(b.read);
        for (sum, text) in key_text.iter_mut().zip([a.text, b.text]) {
            *sum = sum.saturating_add(text).saturating_add(8);
        }
        let ids = interning(a, b);
        if ids > 0 {
            keys = keys.saturating_add(both.saturating_mul(4));
            shared = shared.max(ids);
        }
    }
    let index = both
        .saturating_mul(need::INDEXED)
        .saturating_add(4 * (slots_for(a_rows) + slots_for(b_rows)));
    let each = column_costs(s)?;
    let mut costs = alloc::sized(each.len(), "the cost of each compared column")?;
    costs.extend(each.iter().map(|c| c.cost));
    costs.sort_unstable_by(|x, y| y.cmp(x));
    let row = [0, 1].map(|side| {
        let cells = each.iter().map(|c| c.text[side].saturating_add(8));
        cells.fold(key_text[side], u64::saturating_add)
    });
    let mut need = Need {
        held: need::FIXED
            .saturating_add(columns)
            .saturating_add(keys)
            .saturating_add(both.saturating_mul(need::ROW))
            .saturating_add(a_rows.min(b_rows).saturating_mul(need::PAIR)),
        before: need::FIXED
            .saturating_add(columns)
            .saturating_add(reading.max(keys.saturating_add(shared))),
        threads: 0,
        report: s.shown.saturating_mul(need::SHOWN_ROW),
        costs,
        each,
        row,
        key: key_text[0].max(key_text[1]),
    };
    let each = match stated {
        Some(budget) => memory::thread_need_planned(budget, plan),
        None => memory::thread_need(),
    };
    need.threads = each.saturating_mul(threads as u64);
    need.held = need.held.saturating_add(need.threads);
    need.before = (need.before.saturating_add(need.threads)).max(need.held.saturating_add(index));
    Ok(need)
}

/// About what [`Ids`] takes for `n` values: the hash table's buckets, a power
/// of two at most seven eighths full, each an entry and a control byte.
fn id_table_bytes(n: u64) -> u64 {
    let buckets = n.saturating_mul(8).div_ceil(7).max(4).next_power_of_two();
    buckets.saturating_mul(size_of::<(&[u8], i32)>() as u64 + 1)
}

/// How many columns may be in flight at once in `room`, their `costs` given,
/// the costliest first: as many as half of `room` holds, and one at least.
/// The other half is left to what the run keeps of each column once it is
/// compared and to the report made from them.
fn lanes_in_room(room: u64, costs: &[u64]) -> usize {
    let mut taken = 0u64;
    let fit = costs.iter().take_while(|&&cost| {
        taken = taken.saturating_add(cost);
        taken <= room / 2
    });
    fit.count().max(1)
}

/// How many of an export's kept columns may be gathered at once where a heap
/// limit leaves `room`, each column's cells at the `most` they can be.
///
/// All the cells are held in the end, and a lane holds its column's twice
/// while it orders them: near the limit, whether they fit would turn on which
/// lanes did so at once. So half the room is to hold all of it, and one column
/// goes where it does not.
fn gather_in_room(room: u64, most: impl Iterator<Item = u64>) -> usize {
    let (all, one) = most.fold((0u64, 1u64), |(all, one), c| {
        (all.saturating_add(c), one.max(c))
    });
    let more = (room / 2).saturating_sub(kept_cells(all, 0)) / one.saturating_mul(2);
    usize::try_from(more).unwrap_or(usize::MAX).max(1)
}

// ---------------------------------------------------------------------------
// Keys
// ---------------------------------------------------------------------------

/// One file's key columns. A key column both sides store as a dictionary is
/// reduced to a shared id per row, and from there hashing and equality are
/// integer work; anything else stays bytes and is compared as bytes.
struct KeySide<'m> {
    col: Vec<Col<'m>>,
    /// Filled where the column is id-coded on both sides.
    id: Vec<Vec<i32>>,
    rows: usize,
}

/// Folds in a key column the options may change the text of. Apart from
/// [`hash_rows`], whose loop over plain text it cost 3 instructions a cell.
#[inline(never)]
fn hash_rewritten(read: KeyRead<'_>, from: usize, out: &mut [u64], opt: &Options, mul: u64) {
    for (h, r) in out.iter_mut().zip(from..) {
        let v = normal::of(read.bytes(r).unwrap_or_default(), opt);
        *h = if v.is_empty() {
            fold_absent(*h, mul)
        } else {
            normal::hash(&v, *h, mul, opt)
        };
    }
}

/// The key hash of rows `from..from + out.len()` of `s`, into `out`.
///
/// A column at a time rather than a row at a time: the per-row form paid for
/// its setup -- which columns are ids, whether anything normalises -- on every
/// row, about 140 instructions a row for a key of two integers, where the loop
/// over one column of words is a load, a multiply and a shift. Each row's hash
/// folds its columns in the same order either way, so the value is the same.
fn hash_rows(as_id: &[bool], s: &KeySide<'_>, from: usize, out: &mut [u64], opt: &Options) {
    let k = keyhash::keys();
    let mul = k.mul;
    out.fill(k.start);
    let rows = from..from + out.len();
    for (j, &coded) in as_id.iter().enumerate() {
        if coded {
            for (h, &id) in out.iter_mut().zip(&s.id[j][rows.clone()]) {
                *h = fold_id(*h, id, mul);
            }
            continue;
        }
        // A word is absent only when null and is never normalised away, so
        // this is the general case below with nothing left to decide.
        if let Some(w) = &s.col[j].c.words {
            let values = &w.values[rows.clone()];
            if w.nulls.is_empty() {
                for (h, v) in out.iter_mut().zip(values) {
                    *h = fold_word(*h, v, mul);
                }
            } else {
                for ((h, v), r) in out.iter_mut().zip(values).zip(rows.clone()) {
                    *h = if w.is_null(r) {
                        fold_absent(*h, mul)
                    } else {
                        fold_word(*h, v, mul)
                    };
                }
            }
            continue;
        }
        let read = KeyRead::of(false, s, j);
        if s.col[j].rewritten(opt) {
            hash_rewritten(read, from, out, opt, mul);
            continue;
        }
        for (h, r) in out.iter_mut().zip(rows.clone()) {
            *h = match read.bytes(r) {
                None => fold_absent(*h, mul),
                Some(v) => fold_bytes(*h, v, mul),
            };
        }
    }
}

fn row_eq(
    as_id: &[bool],
    x: &KeySide<'_>,
    rx: usize,
    y: &KeySide<'_>,
    ry: usize,
    opt: &Options,
) -> bool {
    for (j, &coded) in as_id.iter().enumerate() {
        if coded {
            if x.id[j][rx] != y.id[j][ry] {
                return false;
            }
        } else if let (Some(xw), Some(yw)) = (&x.col[j].c.words, &y.col[j].c.words) {
            // `same` on two words: both null, or neither and the same word.
            let null = xw.is_null(rx);
            if null != yw.is_null(ry) || (!null && xw.values[rx] != yw.values[ry]) {
                return false;
            }
        } else if !same(x.col[j].at(rx), y.col[j].at(ry), opt) {
            return false;
        }
    }
    true
}

/// One side's key column as the hot loops read it, settled once rather than
/// asked per cell: which form it is held in, and the buffers that form reads.
/// `row_eq` and `Col::at` asked both on every cell -- whether the column was
/// coded, held as words, a dictionary, which buffer its slices point into --
/// and on the 200k-row Parquet pair that was about 450 instructions per key
/// comparison, most of the join.
#[derive(Clone, Copy)]
enum KeyRead<'a> {
    Id(&'a [i32]),
    Word(&'a parquet::Words),
    Dict {
        base: &'a [u8],
        dict: &'a [parquet::Slice],
        index: &'a [i32],
    },
    Plain {
        base: &'a [u8],
        values: &'a [parquet::Slice],
    },
}

impl<'a> KeyRead<'a> {
    fn of(coded: bool, s: &'a KeySide<'_>, j: usize) -> Self {
        if coded {
            return KeyRead::Id(&s.id[j]);
        }
        let col = &s.col[j];
        if let Some(w) = &col.c.words {
            return KeyRead::Word(w);
        }
        if col.c.dictionary {
            KeyRead::Dict {
                base: col.base(),
                dict: &col.c.dict,
                index: &col.c.index,
            }
        } else {
            KeyRead::Plain {
                base: col.base(),
                values: &col.c.values,
            }
        }
    }

    /// A byte column's cell, or `None` where it is absent -- null or empty, as
    /// [`absent`] reads a cell when nothing normalises.
    #[inline(always)]
    fn bytes(self, row: usize) -> Option<&'a [u8]> {
        let (base, s) = match self {
            KeyRead::Dict { base, dict, index } => {
                let k = index[row];
                if k < 0 {
                    return None;
                }
                (base, dict[k as usize])
            }
            KeyRead::Plain { base, values } => (base, values[row]),
            KeyRead::Id(_) | KeyRead::Word(_) => unreachable!("not a byte column"),
        };
        if s.is_null() || s.length() == 0 {
            return None;
        }
        Some(&base[s.offset()..s.offset() + s.length()])
    }

    /// Starts the fetch of what [`KeyRead::bytes`] and its kin read first
    /// of `row`: the id, word or slice handle.
    #[inline(always)]
    fn prefetch(self, row: usize) {
        let p: *const u8 = match self {
            KeyRead::Id(v) => v.as_ptr().wrapping_add(row).cast(),
            KeyRead::Word(w) => w.values.as_ptr().wrapping_add(row).cast(),
            KeyRead::Dict { index, .. } => index.as_ptr().wrapping_add(row).cast(),
            KeyRead::Plain { values, .. } => values.as_ptr().wrapping_add(row).cast(),
        };
        prefetch_at(p);
    }

    fn is_bytes(self) -> bool {
        matches!(self, KeyRead::Dict { .. } | KeyRead::Plain { .. })
    }
}

/// Two byte strings equal, short ones by a load or two rather than a call to
/// `memcmp`: a key cell is typically an id of a dozen bytes.
#[inline(always)]
fn bytes_eq(p: &[u8], q: &[u8]) -> bool {
    let n = p.len();
    if n != q.len() {
        return false;
    }
    if n > 16 {
        return p == q;
    }
    if n >= 8 {
        let word = |v: &[u8], at: usize| u64::from_le_bytes(v[at..at + 8].try_into().unwrap());
        return word(p, 0) == word(q, 0) && word(p, n - 8) == word(q, n - 8);
    }
    n == 0 || tail_word(p, n) == tail_word(q, n)
}

/// Whether two key cells of text that are not the same bytes, `None` where one
/// is absent, are one value under the options.
#[inline(never)]
fn rewritten_eq(p: Option<&[u8]>, q: Option<&[u8]>, opt: &Options) -> bool {
    let [p, q] = [p, q].map(|v| normal::of(v.unwrap_or_default(), opt));
    normal::same(&p, &q, opt)
}

/// [`row_eq`] between two sides, with each key column read through a
/// [`KeyRead`] decided once, and whether the options may change its text. A
/// column held in different forms on the two sides keeps `row_eq`.
struct KeyEq<'a> {
    cols: Vec<(KeyRead<'a>, KeyRead<'a>, bool)>,
    general: bool,
    as_id: &'a [bool],
    x: &'a KeySide<'a>,
    y: &'a KeySide<'a>,
    opt: &'a Options,
}

impl<'a> KeyEq<'a> {
    fn new(as_id: &'a [bool], x: &'a KeySide<'a>, y: &'a KeySide<'a>, opt: &'a Options) -> Self {
        let cols: Vec<_> = as_id
            .iter()
            .enumerate()
            .map(|(j, &coded)| {
                let rewritten = x.col[j].rewritten(opt);
                (
                    KeyRead::of(coded, x, j),
                    KeyRead::of(coded, y, j),
                    rewritten,
                )
            })
            .collect();
        let general = !cols.iter().all(|&(a, b, _)| match (a, b) {
            (KeyRead::Id(_), KeyRead::Id(_)) | (KeyRead::Word(_), KeyRead::Word(_)) => true,
            _ => a.is_bytes() && b.is_bytes(),
        });
        KeyEq {
            cols,
            general,
            as_id,
            x,
            y,
            opt,
        }
    }

    /// The second stage of the sweep's prefetch: the slot `h` lands in,
    /// fetched [`PREFETCH_AHEAD`] / 2 probes ago, names the first side's row a
    /// hit will compare.
    #[inline(always)]
    fn prefetch_mate(&self, into: &Index, h: u64) {
        let word = into.slots[(h & into.mask) as usize];
        if word != 0 && into.tag_is(word, h) {
            let row = into.row_of(word);
            for &(a, ..) in &self.cols {
                a.prefetch(row);
            }
        }
    }

    /// Whether row `rx` of the first side has the key of row `ry` of the second.
    #[inline(always)]
    fn eq(&self, rx: usize, ry: usize) -> bool {
        if self.general {
            return row_eq(self.as_id, self.x, rx, self.y, ry, self.opt);
        }
        for &(a, b, rewritten) in &self.cols {
            let same = match (a, b) {
                (KeyRead::Id(x), KeyRead::Id(y)) => x[rx] == y[ry],
                (KeyRead::Word(x), KeyRead::Word(y)) => {
                    let null = x.is_null(rx);
                    null == y.is_null(ry) && (null || x.values[rx] == y.values[ry])
                }
                _ => match (a.bytes(rx), b.bytes(ry)) {
                    (None, None) => true,
                    (Some(p), Some(q)) if bytes_eq(p, q) => true,
                    (p, q) => rewritten && rewritten_eq(p, q, self.opt),
                },
            };
            if !same {
                return false;
            }
        }
        true
    }
}

/// An open-addressed table over one file's distinct keys, first occurrence wins.
///
/// A slot is one word: the top bits of the key's hash, and the row of the
/// key's first occurrence plus one, with zero meaning empty. Carrying the hash
/// *inside* the slot is the point -- a probe that misses is settled by the word
/// it already loaded, where a table of bare positions would have to follow each
/// one into a separate array of hashes and take a second cache miss to reject
/// it. At ten million keys those second misses were the join. Holding the row
/// rather than a position in `firsts` saves the hop a hit took through
/// `firsts` to find it, a miss of its own on every probe that matched.
#[derive(Default)]
struct Index {
    slots: Vec<u32>,
    mask: u64,
    /// Low bits of a slot holding positions plus one; the high bits hold the
    /// top of the key's hash as a tag. Chosen from the row count in `build`,
    /// so the slot stays four bytes at any scale this port runs.
    pos_bits: u32,
    pos_mask: u32,
    /// The first row of each distinct key, in row order.
    firsts: Vec<i32>,
    /// Per row, how many more times the key that first appears there
    /// appears again; empty while no key has.
    extra: Vec<u32>,
    /// Each row whose key an earlier one has: that key's first row, over it.
    later: Vec<u64>,
    /// Per distinct key, for probing the other side.
    hashes: Vec<u64>,
    rows: i64,
    /// How many distinct keys there are: `firsts` goes once it is read.
    unique: i64,
    dup_keys: i64,
    dup_rows: i64,
}

/// How many slots the index of `rows` rows has: a power of two, about a third
/// of it empty at least.
fn slots_for(rows: u64) -> u64 {
    let least = rows.saturating_mul(3).saturating_add(16).div_ceil(2);
    least.next_power_of_two().max(1 << 12)
}

impl Index {
    /// What it holds but for the count of each key's rows.
    fn bytes(&self) -> u64 {
        let rows = list_bytes(self.firsts.capacity(), size_of::<i32>())
            .saturating_add(list_bytes(self.later.capacity(), size_of::<u64>()));
        list_bytes(self.slots.capacity(), size_of::<u32>())
            .saturating_add(list_bytes(self.hashes.capacity(), size_of::<u64>()))
            .saturating_add(rows)
    }

    /// Lets go what only the join reads: all but how often each key repeats and
    /// the rows that do, which [`Repeats::of`] takes.
    fn joined(&mut self) {
        self.slots = Vec::new();
        self.firsts = Vec::new();
        self.hashes = Vec::new();
    }

    fn set_pos_bits(&mut self, n: usize) {
        let mut bits = 1u32;
        while bits < 32 && (n + 1) > ((1usize << bits) - 1) {
            bits += 1;
        }
        self.pos_bits = bits;
        self.pos_mask = if bits >= 32 {
            0xFFFF_FFFF
        } else {
            ((1u64 << bits) - 1) as u32
        };
    }

    /// Packs a slot: the top `32 - pos_bits` bits of the hash above the
    /// row plus one. Zero tag bits (past two billion rows) degrades to no tag
    /// rather than a wrong answer.
    fn slot_for(&self, hash: u64, row: usize) -> u32 {
        let pos = row as u32 + 1;
        let tag_bits = 32 - self.pos_bits;
        if tag_bits == 0 {
            pos
        } else {
            (((hash >> (64 - tag_bits)) as u32) << self.pos_bits) | pos
        }
    }

    /// Whether the slot's tag matches the hash's top bits.
    fn tag_is(&self, word: u32, hash: u64) -> bool {
        let tag_bits = 32 - self.pos_bits;
        if tag_bits == 0 {
            return true;
        }
        (word >> self.pos_bits) == (hash >> (64 - tag_bits)) as u32
    }

    /// The first row a non-empty slot holds.
    fn row_of(&self, word: u32) -> usize {
        ((word & self.pos_mask) - 1) as usize
    }
}

/// Hashes are computed in parallel because a row's hash depends on nothing but
/// that row; insertion is serial because first-occurrence-wins depends on the
/// order rows arrive, and threading it would make the answer depend on the
/// scheduler. Same split as the CSV path.
/// How many rows ahead a slot probe is started. The same distance the CSV engine
/// uses, and as there it is not delicate.
const PREFETCH_AHEAD: usize = 32;

/// Starts the fetch of the slot `h` will land in, without waiting for it.
///
/// The build loop walks an array of hashes it already holds and the sweep walks
/// another, and both then probe a slot table of tens of megabytes: a serial chain
/// of misses, each waiting on an address known long before the load was issued.
#[inline]
/// A worker that panicked. Nothing in here is expected to, but a panic in a
/// thread must not become a wrong answer in the caller.
fn panicked() -> Error {
    Error::new("a comparison worker panicked")
}

fn prefetch_slot(slots: &[u32], mask: u64, h: u64) {
    // The bound the pointer below rests on, checked where tests run with
    // debug assertions (ci's Linux x86-64 leg): a prefetch shows nothing a
    // test could see, so no answer would catch it.
    debug_assert!(((h & mask) as usize) < slots.len());
    #[cfg(target_arch = "x86_64")]
    // Safety: the index is masked into the table's length, so the pointer is in
    // bounds, and a prefetch has no architectural effect in any case.
    unsafe {
        use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        _mm_prefetch::<_MM_HINT_T0>(slots.as_ptr().add((h & mask) as usize) as *const i8);
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        let _ = (slots, mask, h);
    }
}

/// Starts the fetch of the cache line at `p`, which need not be valid: a
/// prefetch has no effect but on the cache.
#[inline]
fn prefetch_at(p: *const u8) {
    #[cfg(target_arch = "x86_64")]
    // Safety: a prefetch has no architectural effect, and the address is not
    // dereferenced.
    unsafe {
        use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        _mm_prefetch::<_MM_HINT_T0>(p.cast());
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        let _ = p;
    }
}

fn build_index(as_id: &[bool], s: &KeySide<'_>, opt: &Options, threads: usize) -> Result<Index> {
    let n = s.rows;
    let mut hs = alloc::filled(0u64, n, "one hash per row")?;
    let ways = if n < (1 << 15) { 1 } else { threads.max(1) };
    if ways == 1 {
        hash_rows(as_id, s, 0, &mut hs, opt);
    } else {
        let per = n.div_ceil(ways);
        // How many chunks got a thread. The OS can refuse one -- a thread wants
        // a stack, and a stack is a private mapping, which is the same budget
        // everything else here comes out of -- and the chunks it refuses are
        // hashed below instead of taking the process down with a panic.
        let mut spawned = 0usize;
        std::thread::scope(|scope| {
            for (p, chunk) in hs.chunks_mut(per).enumerate() {
                let go = move || hash_rows(as_id, s, p * per, chunk, opt);
                if crate::parallel::spawn_scoped(scope, go).is_err() {
                    break;
                }
                spawned = p + 1;
            }
        });
        let left = (spawned * per).min(n);
        hash_rows(as_id, s, left, &mut hs[left..], opt);
    }

    let mut ix = Index {
        rows: n as i64,
        ..Index::default()
    };
    // Sized to about a two-thirds load: linear probing is still short there,
    // and a smaller table is a smaller working set, which is what this phase is
    // actually limited by.
    let cap = slots_for(n as u64) as usize;
    // Written rather than calloc'd, for the reason the CSV engine's `empty_table`
    // gives: a fresh mapping is one shared page of zeroes until something writes
    // to it, and nothing reads this table before the inserts start, so every one
    // of its pages would be first touched by a random probe.
    ix.slots = alloc::sized(cap, "the key index")?;
    ix.slots.resize(cap, 0u32);
    ix.mask = cap as u64 - 1;
    ix.set_pos_bits(n);
    alloc::grow(&mut ix.firsts, n, "one row per distinct key")?;

    let eq = KeyEq::new(as_id, s, s, opt);
    for r in 0..n {
        let h = hs[r];
        if let Some(&soon) = hs.get(r + PREFETCH_AHEAD) {
            prefetch_slot(&ix.slots, ix.mask, soon);
        }
        let mut at = (h & ix.mask) as usize;
        loop {
            let slot = ix.slots[at];
            if slot == 0 {
                ix.slots[at] = ix.slot_for(h, r);
                // The distinct keys' hashes move down over those of the rows
                // before: there are no more of them than there are rows.
                hs[ix.firsts.len()] = h;
                ix.firsts.push(r as i32);
                break;
            }
            if ix.tag_is(slot, h) {
                let first = ix.row_of(slot);
                if eq.eq(first, r) {
                    if ix.extra.is_empty() {
                        ix.extra = alloc::filled(0u32, n, "a repeat count per row")?;
                    }
                    ix.extra[first] += 1;
                    let later = (first as u64) << 32 | r as u64;
                    alloc::push(&mut ix.later, later, crate::groups::ROWS)?;
                    if ix.extra[first] == 1 {
                        ix.dup_keys += 1;
                        ix.dup_rows += 1; // the first occurrence counts once the key repeats
                    }
                    ix.dup_rows += 1;
                    break;
                }
            }
            at = (at + 1) & ix.mask as usize;
        }
    }
    ix.unique = ix.firsts.len() as i64;
    hs.truncate(ix.firsts.len());
    ix.hashes = hs;
    Ok(ix)
}

/// Looks one side's row up in the other side's table.
/// `eq` compares a row of the table's side (first) with one of the probing
/// side (second).
#[inline(always)]
fn lookup(into: &Index, eq: &KeyEq<'_>, row: usize, h: u64) -> i32 {
    let mut at = (h & into.mask) as usize;
    loop {
        let slot = into.slots[at];
        if slot == 0 {
            return -1;
        }
        if into.tag_is(slot, h) {
            let first = into.row_of(slot);
            if eq.eq(first, row) {
                return first as i32;
            }
        }
        at = (at + 1) & into.mask as usize;
    }
}

// ---------------------------------------------------------------------------
// Row lists, capped but exactly counted
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Capped {
    held: Vec<i32>,
    total: i64,
}

impl Capped {
    /// Several lists as one, in the order given: every list's total, and the
    /// first `cap + 1` of their rows -- one past the cap, so a section can
    /// still report that it was truncated. Sized once, from what the lists
    /// hold, rather than doubled into.
    ///
    /// Where they hold more than that, the list is the `cap + 1` with the
    /// least keys of them all ([`least`]), `key` giving a row's.
    fn merged<'p>(
        cap: usize,
        what: &'static str,
        lists: impl Iterator<Item = (&'p [i32], i64)> + Clone,
        mut key: impl FnMut(&i32, &mut Vec<u8>) -> Result<()>,
    ) -> Result<Capped> {
        let held: usize = lists.clone().map(|(rows, _)| rows.len()).sum();
        if held > cap.saturating_add(1) {
            let mut least = Least::new(cap.saturating_add(1), what);
            let mut total = 0;
            for (rows, t) in lists {
                for row in rows {
                    least.offer(*row, &mut key)?;
                }
                total += t;
            }
            return Ok(Capped {
                held: least.finish(&mut key)?,
                total,
            });
        }
        let most = held.min(cap.saturating_add(1));
        let mut out = Capped {
            held: alloc::sized(most, what)?,
            total: 0,
        };
        for (rows, total) in lists {
            let room = most - out.held.len();
            out.held.extend_from_slice(&rows[..rows.len().min(room)]);
            out.total += total;
        }
        Ok(out)
    }
}

/// What a refusal names for the report's row lists.
const REMOVED_LIST: &str = "the report's list of removed rows";
const ADDED_LIST: &str = "the report's list of added rows";

// ---------------------------------------------------------------------------
// The export: every listed row, as text
// ---------------------------------------------------------------------------

/// One column's cells for `--export-dir`, in the order its file lists them:
/// their text in one buffer and an end offset each. The row path holds an
/// exported cell as a `Val`, a heap string per cell; at sixty thousand changed
/// rows of eighteen columns, both sides, that is two million of them.
#[derive(Default)]
struct Cells {
    text: Vec<u8>,
    /// Where each cell ends. The top bit marks an absent cell, which writes as
    /// the same empty field as `""` and differs from it only in key order,
    /// where an absent value sorts last.
    ends: Vec<u64>,
    /// What a refusal to grow them names.
    what: &'static str,
}

const ABSENT_CELL: u64 = 1 << 63;
const EXPORTED: &str = "the exported cells of one column";

impl Cells {
    fn with_room(n: usize, what: &'static str) -> Result<Self> {
        Ok(Cells {
            text: Vec::new(),
            ends: alloc::sized(n, what)?,
            what,
        })
    }

    fn push(&mut self, c: Look<'_>, opt: &Options) -> Result<()> {
        let present = render(c, opt, &mut self.text, self.what)?;
        let end = self.text.len() as u64;
        alloc::push(
            &mut self.ends,
            if present { end } else { end | ABSENT_CELL },
            self.what,
        )
    }

    /// Cell `i` as text, `None` where it is absent.
    fn text(&self, i: usize) -> Option<&str> {
        // [`render`] writes UTF-8 only: a word's digits, or a value's text
        // with what is not UTF-8 replaced.
        self.get(i)
            .map(|b| std::str::from_utf8(b).expect("a cell's text is UTF-8"))
    }

    fn get(&self, i: usize) -> Option<&[u8]> {
        let end = self.ends[i];
        if end & ABSENT_CELL != 0 {
            return None;
        }
        let start = match i {
            0 => 0,
            _ => self.ends[i - 1] & !ABSENT_CELL,
        };
        Some(&self.text[start as usize..end as usize])
    }

    fn field(&self, i: usize) -> &[u8] {
        self.get(i).unwrap_or_default()
    }

    /// The bytes of cells `lo..hi` together.
    fn span(&self, lo: usize, hi: usize) -> usize {
        let end = |i: usize| (self.ends[i] & !ABSENT_CELL) as usize;
        match (lo, hi) {
            (_, 0) => 0,
            (0, _) => end(hi - 1),
            _ => end(hi - 1) - end(lo - 1),
        }
    }

    /// The same cells, cell `order[i]` as cell `i`.
    fn permuted(&self, order: &[u32]) -> Result<Cells> {
        let mut out = Cells {
            text: alloc::sized(self.text.len(), self.what)?,
            ends: alloc::sized(order.len(), self.what)?,
            what: self.what,
        };
        for &at in order {
            let at = at as usize;
            let end = self.ends[at];
            let start = match at {
                0 => 0,
                _ => self.ends[at - 1] & !ABSENT_CELL,
            };
            out.text
                .extend_from_slice(&self.text[start as usize..(end & !ABSENT_CELL) as usize]);
            out.ends.push(out.text.len() as u64 | (end & ABSENT_CELL));
        }
        Ok(out)
    }
}

/// One compared column's cells of the changed pairs: A's, then B's.
type Sides = (Cells, Cells);

/// What a refusal to hold the report rows' keys names.
const PICK_KEYS: &str = "the keys of the report's rows";

/// Appends the key of row `row` of `s` to `out`, encoded for [`least`]: each
/// key cell as the report holds it ([`render`]), so that the rows a list
/// keeps are the rows its section, sorted by key ([`by_key`]), starts with.
fn encode_key(
    s: &KeySide<'_>,
    key_size: usize,
    row: usize,
    opt: &Options,
    out: &mut Vec<u8>,
) -> Result<()> {
    // Every key cell text with nothing to normalise or replace, and plain:
    // its bytes, with one check for room for them all.
    let mut few: [&[u8]; 8] = [&[]; 8];
    if key_size <= few.len() && !normal::rewrites(opt) {
        let plain = s.col[..key_size].iter().zip(&mut few).all(|(col, bytes)| {
            let cell = col.at(row);
            *bytes = cell.bytes;
            cell.kind.is_none() && !cell.null && least::plain_ascii(cell.bytes)
        });
        if plain && few[..key_size].iter().all(|b| !b.is_empty()) {
            return least::encode_plains(out, few[..key_size].iter().copied(), PICK_KEYS);
        }
    }
    for col in &s.col[..key_size] {
        let cell = col.at(row);
        // Text with nothing to normalise or replace is its own bytes, as
        // `render` writes it.
        if cell.kind.is_none() && !normal::rewrites(opt) {
            if cell.null || cell.bytes.is_empty() {
                least::encode_cell(out, None, PICK_KEYS)?;
                continue;
            }
            if least::plain_ascii(cell.bytes) {
                least::encode_plain(out, cell.bytes, PICK_KEYS)?;
                continue;
            }
            if std::str::from_utf8(cell.bytes).is_ok() {
                least::encode_cell(out, Some(cell.bytes), PICK_KEYS)?;
                continue;
            }
        }
        // Rendered in place, then made the cell's encoding; a value with a
        // zero byte in it, which never a word and seldom text is, is
        // rendered again into one of its own.
        let at = out.len();
        if !render(cell, opt, out, PICK_KEYS)? {
            out.truncate(at);
            least::encode_cell(out, None, PICK_KEYS)?;
        } else if out[at..].contains(&0) {
            let text = out.split_off(at);
            least::encode_cell(out, Some(&text), PICK_KEYS)?;
        } else {
            alloc::room(out, 3, PICK_KEYS)?;
            out.insert(at, 1);
            out.extend_from_slice(&[0, 0]);
        }
    }
    Ok(())
}

/// Appends a cell as the text its [`value_of`] reads as, without the string,
/// and says whether it is present.
fn render(c: Look<'_>, opt: &Options, out: &mut Vec<u8>, what: &str) -> Result<bool> {
    if c.null || c.bytes.is_empty() {
        return Ok(false);
    }
    if normal::rewrites(opt) {
        let Some(v) = value_of(c, opt) else {
            return Ok(false);
        };
        alloc::text_room(out, v.len(), what)?;
        out.extend_from_slice(v.as_bytes());
        return Ok(true);
    }
    match c.kind {
        Some(kind) => {
            alloc::text_room(out, kind.written_most(), what)?;
            kind.write(c.bytes, out);
        }
        // As `text_of` reads it: the bytes, unless they are not UTF-8. A string
        // of its own for those had several threads wait for each other.
        None => match std::str::from_utf8(c.bytes) {
            Ok(text) => {
                alloc::text_room(out, text.len(), what)?;
                out.extend_from_slice(text.as_bytes());
            }
            Err(_) => {
                for part in c.bytes.utf8_chunks() {
                    let (valid, wrong) = (part.valid(), part.invalid());
                    let instead = if wrong.is_empty() { "" } else { "\u{FFFD}" };
                    alloc::text_room(out, valid.len() + instead.len(), what)?;
                    out.extend_from_slice(valid.as_bytes());
                    out.extend_from_slice(instead.as_bytes());
                }
            }
        },
    }
    Ok(true)
}

/// A column's cells at `rows`, in that order.
fn cells_at(
    col: &Col<'_>,
    rows: impl ExactSizeIterator<Item = usize>,
    opt: &Options,
    what: &'static str,
) -> Result<Cells> {
    let mut cells = Cells::with_room(rows.len(), what)?;
    for r in rows {
        cells.push(col.at(r), opt)?;
    }
    Ok(cells)
}

/// The mean length from which [`Listed::cells`] takes a column's cells for long.
const LONG_CELL: usize = 64;

/// How rows `i` and `j` are ordered by their keys, `keys` a column each: as
/// [`crate::columns::compare_keys`] orders them, an absent cell after every value, the row's
/// place breaking ties.
fn by_key(keys: &[Cells], i: u32, j: u32) -> Ordering {
    for k in keys {
        match (k.get(i as usize), k.get(j as usize)) {
            (None, None) => continue,
            (None, Some(_)) => return Ordering::Greater,
            (Some(_), None) => return Ordering::Less,
            (Some(x), Some(y)) => match x.cmp(y) {
                Ordering::Equal => continue,
                other => return other,
            },
        }
    }
    i.cmp(&j)
}

/// The order of `n` rows, `by` telling which of two comes first.
fn ordered(n: usize, what: &str, by: impl Fn(u32, u32) -> Ordering) -> Result<Vec<u32>> {
    let mut order: Vec<u32> = alloc::sized(n, what)?;
    order.extend(0..n as u32);
    order.sort_unstable_by(|&i, &j| by(i, j));
    Ok(order)
}

const REPEATED: &str = "the duplicated keys the report shows";

/// The first rows of the repeated keys that a report shows of `ix`, up to
/// `cap`: those with the most rows, and of as many those with the least keys.
fn repeated_shown(
    s: &KeySide<'_>,
    key_size: usize,
    ix: &Index,
    cap: usize,
    opt: &Options,
) -> Result<Vec<u32>> {
    if cap == 0 || !opt.row_lists {
        return Ok(Vec::new());
    }
    let mut key = |&row: &u32, out: &mut Vec<u8>| {
        for byte in (!ix.extra[row as usize]).to_be_bytes() {
            alloc::push(out, byte, REPEATED)?;
        }
        encode_key(s, key_size, row as usize, opt, out)
    };
    let mut least = Least::new(cap, REPEATED);
    for (row, _) in ix.extra.iter().enumerate().filter(|(_, more)| **more > 0) {
        least.offer(row as u32, &mut key)?;
    }
    least.finish(&mut key)
}

/// What the report's section of the repeated keys at `rows` takes: a list a
/// row, and an allocation for each value.
fn section_bytes(s: &KeySide<'_>, key_size: usize, rows: &[u32]) -> u64 {
    let row = size_of::<Vec<Cell>>() + alloc::block((key_size + 1) * size_of::<Cell>());
    let value = |cell: Look<'_>| match cell.null {
        true => 0,
        false => alloc::block(cell.written_most()),
    };
    let values = |&at: &u32| {
        s.col[..key_size]
            .iter()
            .map(move |c| value(c.at(at as usize)))
    };
    (rows.len() * row + rows.iter().flat_map(values).sum::<usize>()) as u64
}

/// The rows one export file lists, in key order.
///
/// A column's cells are read in the order the rows were found, which is the
/// order of the file they come from, and put into key order afterwards. Reading them in key
/// order instead jumps through the whole column once per cell, and at three
/// hundred thousand changed rows of five million that second pass took twice
/// as long as the first; reordering a column's few megabytes of written-out
/// text while they are still in cache costs a fraction of it.
/// The most rows an export block holds.
const EXPORT_ROWS: usize = 8192;

/// The most export blocks encoded and not yet written at once, however many
/// threads: past this many lanes the file's write, not its encoding, is what
/// they wait on.
const EXPORT_WINDOW: usize = 16;

/// The blocks of an export file in flight ([`Listed::write`]): which are
/// taken and written, and those encoded, a slot each in the window.
struct Turns {
    /// The first row of the next block to take, and how many are taken.
    next: usize,
    taken: usize,
    /// How many are written.
    written: usize,
    /// The encoded blocks not yet written, block `b` in slot `b % window`.
    done: Vec<Option<Result<Vec<u8>>>>,
    /// The write ended or failed: no more blocks are taken.
    stop: bool,
}

struct Window {
    at: Mutex<Turns>,
    moved: std::sync::Condvar,
}

impl Window {
    fn lock(&self) -> std::sync::MutexGuard<'_, Turns> {
        self.at.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn wait<'a>(&self, at: std::sync::MutexGuard<'a, Turns>) -> std::sync::MutexGuard<'a, Turns> {
        self.moved.wait(at).unwrap_or_else(|e| e.into_inner())
    }
}

/// The most text, as sized before it is encoded, of an export file's blocks
/// encoded and not yet written ([`Listed::write`]), and what the write is
/// counted at under a stated budget ([`ReportRoom`]).
const EXPORT_IN_FLIGHT: usize = 8 << 20;

struct Listed {
    /// Rows of one side, or for the changed file the matched pairs, in the
    /// order they were found.
    found: Vec<usize>,
    /// The file's row `i` is the one found at `order[i]`.
    order: Vec<u32>,
    /// The key cells, in the file's order.
    keys: Vec<Cells>,
    /// What it held beside those while it was made: a key column more, in the
    /// order the rows were found.
    ordering: u64,
}

impl Listed {
    /// What it holds.
    fn bytes(&self) -> u64 {
        let rows = list_bytes(self.found.capacity(), 8) + list_bytes(self.order.capacity(), 4);
        self.keys.iter().fold(rows, |sum, k| sum + cells_bytes(k))
    }

    /// What making the list of `found` takes, before it is made.
    fn before(
        found: &[usize],
        key_side: &KeySide<'_>,
        key_size: usize,
        row_of: impl Fn(usize) -> usize,
    ) -> u64 {
        let column = |col: &Col<'_>| {
            let text = found.iter().map(|&id| col.at(row_of(id)).written_most());
            (text.sum::<usize>() + 8 * found.len()) as u64
        };
        let (all, one) = (key_side.col[..key_size].iter().map(column))
            .fold((0, 0), |(all, one), c| (all + c, c.max(one)));
        all + one + found.len() as u64 * LISTED_ROW
    }

    /// Sorted the way [`crate::columns::compare_keys`] sorts every engine's export: by each key
    /// column's text, an absent value last. Text compares as its UTF-8 bytes,
    /// which is how `String` orders, and the cells were made valid UTF-8 when
    /// they were written out.
    fn new(
        found: Vec<usize>,
        key_side: &KeySide<'_>,
        row_of: impl Fn(usize) -> usize,
        opt: &Options,
    ) -> Result<Self> {
        let mut keys = Vec::with_capacity(key_side.col.len());
        for col in &key_side.col {
            keys.push(cells_at(
                col,
                found.iter().map(|&id| row_of(id)),
                opt,
                EXPORTED,
            )?);
        }
        // In place, as `alloc::stable_order` sorts: the index as the last key makes
        // the unstable sort's order the stable one, without `sort_by`'s
        // scratch copy of every row's index.
        let order = ordered(found.len(), "the export's row order", |x, y| {
            by_key(&keys, x, y)
        })?;
        // A column goes once it is put in order: no more than one is there twice.
        let ordering = keys.iter().map(cells_bytes).max().unwrap_or(0);
        let keys = (keys.into_iter())
            .map(|k| k.permuted(&order))
            .collect::<Result<Vec<_>>>()?;
        Ok(Listed {
            found,
            order,
            keys,
            ordering,
        })
    }

    /// A column's cells at these rows, in the file's order; `row_of` turns
    /// what was found into a row of the column's file.
    ///
    /// Short ones are read in the order of the rows and then put in the file's,
    /// a second copy of them for a moment, which is answered beside them. Read
    /// in the file's order where the rows are in another, each was a miss or two
    /// far apart in the column: an export of 200,000 changed rows, 38 cells
    /// each, took 450 ms this way and 650 that way. Long ones, by a sample of
    /// them, are read in the file's order, in the room of their lengths: a copy
    /// is most of what they cost.
    fn cells(
        &self,
        col: &Col<'_>,
        row_of: impl Fn(usize) -> usize,
        opt: &Options,
    ) -> Result<(Cells, u64)> {
        let n = self.found.len();
        let length = |id: usize| match col.at(row_of(id)) {
            Look {
                kind: None, bytes, ..
            } => bytes.len(),
            _ => 0,
        };
        let some = self.found.iter().step_by(n.div_ceil(64).max(1));
        let looked = some.len();
        let sampled: usize = some.map(|&id| length(id)).sum();
        if n > 0 && sampled / LONG_CELL >= looked && !normal::rewrites(opt) {
            let mut cells = Cells::with_room(n, EXPORTED)?;
            cells.text = alloc::sized(self.found.iter().map(|&id| length(id)).sum(), EXPORTED)?;
            for &at in &self.order {
                cells.push(col.at(row_of(self.found[at as usize])), opt)?;
            }
            return Ok((cells, 0));
        }
        let cells = cells_at(col, self.found.iter().map(|&id| row_of(id)), opt, EXPORTED)?;
        Ok((cells.permuted(&self.order)?, cells_bytes(&cells)))
    }

    /// Writes the file: each row's key, then `cols` in turn.
    ///
    /// Quoting a field means scanning it, and at sixty thousand rows of
    /// thirty-eight fields that was a serial eighty milliseconds, as long as
    /// the second column pass. So rows are encoded in blocks on every lane, by
    /// the same writer with the same settings the header went through, and
    /// the blocks are written in order as they are done, at most
    /// [`EXPORT_WINDOW`] in flight and [`EXPORT_IN_FLIGHT`] of text as they
    /// are sized: a block is cut at [`EXPORT_ROWS`] rows or at its share of
    /// that, whichever comes first, and at one row at least. Written a wave
    /// of 8,192-row blocks a lane at a time, 32 lanes held the whole of the
    /// 200,000-row pair's changed file at once, 65 MB that no budget counted;
    /// in flight, the file is written while the lanes encode the blocks after
    /// it, at 4 threads in about four fifths of the time.
    fn write(
        &self,
        dir: &ExportDir,
        name: &str,
        header: ExportHeader<'_>,
        cols: &[&Cells],
        threads: usize,
    ) -> Result<()> {
        let path = &dir.path(name);
        let mut w = dir.file(name, header)?;
        w.flush()?;
        let mut file = w
            .into_inner()
            .map_err(|e| crate::output::write_failed(path, e.error()))?;
        // A block's text is held until its turn to be written, on every lane
        // at once: a few megabytes each, that grew by doubling with no
        // refusal, and under a heap limit that was where the export aborted
        // ("memory allocation of 4194304 bytes failed"). It is asked for
        // up front, as the block's cell bytes and a separator a field, and
        // only quoting grows it from there, checked.
        let sized = |lo: usize, hi: usize| -> usize {
            let fields = self.keys.iter().chain(cols.iter().copied());
            fields.map(|c| c.span(lo, hi)).sum::<usize>() + (hi - lo) * header.width()
        };
        let encode = |(lo, hi): (usize, usize)| -> Result<Vec<u8>> {
            let mut text: Vec<u8> = alloc::sized(sized(lo, hi), EXPORT_BLOCK)?;
            let mut sink = Checked::new(&mut text, EXPORT_BLOCK);
            let mut enc = csv::Writer::from_writer(&mut sink);
            let mut wrote = Ok(());
            for i in lo..hi {
                let fields = self.keys.iter().chain(cols.iter().copied());
                wrote = enc.write_record(fields.map(|c| c.field(i)));
                if wrote.is_err() {
                    break;
                }
            }
            let flushed = wrote.and_then(|()| enc.flush().map_err(csv::Error::from));
            drop(enc);
            if let Some(refused) = sink.refused() {
                return Err(refused);
            }
            flushed.map_err(|e| Error::new(format!("cannot write {}: {e}", path.display())))?;
            Ok(text)
        };
        let rows = self.order.len();
        let window = threads.clamp(1, EXPORT_WINDOW);
        let share = (EXPORT_IN_FLIGHT / window).max(1);
        // The rows of the block from `lo`: up to `EXPORT_ROWS`, fewer where
        // they size past a block's share of the window, which the sizes found
        // by halving say, as they only grow with the rows.
        let block_end = |lo: usize| -> usize {
            let mut hi = (lo + EXPORT_ROWS).min(rows);
            if sized(lo, hi) > share {
                let (mut fits, mut over) = (lo + 1, hi);
                while over - fits > 1 {
                    let mid = fits + (over - fits) / 2;
                    if sized(lo, mid) <= share {
                        fits = mid;
                    } else {
                        over = mid;
                    }
                }
                hi = fits;
            }
            hi
        };
        // The blocks are taken in order, by the lanes and by this thread when
        // the next block to write is not yet taken; none is taken more than
        // `window` past the last one written, so what is held is that many
        // blocks, encoded or being encoded, and this thread writes each as
        // soon as it is there while the lanes encode those after it.
        let line = Window {
            at: Mutex::new(Turns {
                next: 0,
                taken: 0,
                written: 0,
                done: (0..window).map(|_| None).collect(),
                stop: false,
            }),
            moved: std::sync::Condvar::new(),
        };
        // The next block, if the window has room for it: its number and rows.
        let take = |at: &mut Turns| -> Option<(usize, usize, usize)> {
            if at.stop || at.next >= rows || at.taken >= at.written + window {
                return None;
            }
            let (lo, hi) = (at.next, block_end(at.next));
            at.next = hi;
            at.taken += 1;
            Some((at.taken - 1, lo, hi))
        };
        let encoded = |lo: usize, hi: usize| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| encode((lo, hi))))
                .unwrap_or_else(|_| Err(panicked()))
        };
        let lane = || loop {
            let mut at = line.lock();
            let (b, lo, hi) = loop {
                if at.stop || at.next >= rows {
                    return;
                }
                if let Some(next) = take(&mut at) {
                    break next;
                }
                at = line.wait(at);
            };
            drop(at);
            let text = encoded(lo, hi);
            let mut at = line.lock();
            at.done[b % window] = Some(text);
            drop(at);
            line.moved.notify_all();
        };
        std::thread::scope(|scope| -> Result<()> {
            let lanes = if rows > 0 { window.min(threads) - 1 } else { 0 };
            let _lanes: Vec<_> = (0..lanes)
                .filter_map(|_| parallel::spawn_scoped(scope, lane).ok())
                .collect();
            let wrote = (|| -> Result<()> {
                for b in 0.. {
                    let mut at = line.lock();
                    let text = loop {
                        if let Some(text) = at.done[b % window].take() {
                            drop(at);
                            break text;
                        }
                        if b == at.taken {
                            let Some((_, lo, hi)) = take(&mut at) else {
                                return Ok(());
                            };
                            drop(at);
                            break encoded(lo, hi);
                        }
                        at = line.wait(at);
                    };
                    file.write_all(&text?)
                        .map_err(|e| crate::output::write_failed(path, &e))?;
                    line.lock().written = b + 1;
                    line.moved.notify_all();
                }
                Ok(())
            })();
            // The lanes stop at the next block they would take, the write
            // having ended or failed.
            line.lock().stop = true;
            line.moved.notify_all();
            wrote
        })?;
        file.commit()
    }
}

// ---------------------------------------------------------------------------
// What one compared column produced
// ---------------------------------------------------------------------------

#[derive(Default)]
struct ColOut {
    changed: i64,
    blanked: i64,
    filled: i64,
    /// The first cap+1 pairs where this column differs, and their two values
    /// packed, A's in `held_a` and B's in `held_b`. Every pair that reaches
    /// the report is among these -- a row only reaches the report by being
    /// one of the first cap+1 *changed* pairs, and the pairs where this
    /// column differs are a subset of those, in the same order.
    held: Vec<usize>,
    held_a: Cells,
    held_b: Cells,
    /// This column's cell of each added and removed row the report shows,
    /// packed: the text of them all and an end each.
    added_vals: Cells,
    removed_vals: Cells,
    /// With `--export-dir`, every added and removed row's cell, in the order
    /// the files list them.
    export_added: Cells,
    export_removed: Cells,
    /// With `--export-dir` under a stated budget, [`Col::written_most`] of its
    /// two sides together.
    written: u64,
    longest: u64,
    /// For `COMPARA_PHASES`: when the column's read began (seconds into the
    /// phase), how long it took for both files, and how long the comparison.
    began: f64,
    read: f64,
    compare: f64,
}

impl ColOut {
    /// Gives back the room its lists grew past what they hold: they are held
    /// until the last column is compared.
    fn fit(&mut self) {
        self.held.shrink_to_fit();
        for cells in [
            &mut self.held_a,
            &mut self.held_b,
            &mut self.added_vals,
            &mut self.removed_vals,
        ] {
            cells.text.shrink_to_fit();
        }
    }

    /// What the cells kept for the report hold.
    fn cells_held(&self) -> u64 {
        let cells = [
            &self.held_a,
            &self.held_b,
            &self.added_vals,
            &self.removed_vals,
        ];
        let held = list_bytes(self.held.capacity(), 8);
        cells
            .iter()
            .fold(held, |sum, c| sum.saturating_add(cells_bytes(c)))
    }

    /// Past the budget: the run is refused once every column is counted, and
    /// keeps nothing until then.
    fn let_go(&mut self) {
        self.held = Vec::new();
        for cells in [
            &mut self.held_a,
            &mut self.held_b,
            &mut self.added_vals,
            &mut self.removed_vals,
            &mut self.export_added,
            &mut self.export_removed,
        ] {
            *cells = Cells::default();
        }
    }
}

/// A compared column's two sides, kept for the export or not: a list of the one
/// pair, taken with a check and gone with it. In the place itself they were
/// 392 bytes for each column of a wide table, kept or not, and counted nowhere.
type Stashed<'f> = Mutex<Vec<(Col<'f>, Col<'f>)>>;

/// What a refused list of an entry a compared column says it was for.
const EACH_COLUMN: &str = "the list of what each compared column came to";

/// `items`, `n` of them at most, in a list taken with a check: an entry a
/// compared column is megabytes for a table of thousands.
fn listed<T>(n: usize, items: impl Iterator<Item = T>) -> Result<Vec<T>> {
    let mut list = alloc::sized(n, EACH_COLUMN)?;
    list.extend(items.take(n));
    Ok(list)
}

/// What `column` makes of each of `n` columns, on `lanes` threads, which take
/// them in the order `nth` gives. Each is put in its place as it is made: a
/// list a lane beside the whole was two entries more a column.
///
/// A failure stops the columns after it, not those before, so the error
/// reported is the first in that order (the one `--threads 1` reports)
/// whichever lane met it first.
fn on_lanes<T: Default + Send>(
    n: usize,
    lanes: usize,
    nth: impl Fn(usize) -> usize + Sync,
    column: impl Fn(usize) -> Result<T> + Sync,
) -> Result<Vec<T>> {
    let mut made: Vec<T> = listed(n, (0..n).map(|_| T::default()))?;
    let places = Mutex::new(&mut made);
    let (next, failed) = (AtomicUsize::new(0), parallel::FirstFailure::new());
    let work = || {
        loop {
            let at = next.fetch_add(1, AtomicOrdering::Relaxed);
            if at >= n || !failed.wanted(at) {
                return;
            }
            let c = nth(at);
            match column(c) {
                Ok(one) => places.lock().unwrap_or_else(|e| e.into_inner())[c] = one,
                Err(e) => return failed.note(at, e),
            }
        }
    };
    let panics = std::thread::scope(|scope| {
        // One lane runs here rather than waiting on a thread of its own.
        let handles: Vec<_> = (1..lanes).map(|_| parallel::spawn(scope, &work)).collect();
        work();
        // Each is joined, whichever panicked: one left would panic the scope.
        handles.into_iter().filter_map(|h| h.join().err()).count()
    });
    failed.into_result()?;
    if panics == 0 {
        Ok(made)
    } else {
        Err(panicked())
    }
}

const BLOCK: usize = 4096;

/// The bytes of the thirty-two-or-sixty-four at `at` that are not zero, one bit
/// each. Compiled only where the build targets a vector unit, exactly as
/// [`turbo::field`] does it, so neither binary pays for a runtime check.
#[cfg(all(
    target_arch = "x86_64",
    any(target_feature = "avx2", target_feature = "avx512bw")
))]
#[inline(always)]
fn vector_nonzero(neq: &[u8], at: usize) -> u64 {
    // Only a build for a vector unit compiles this: ci's x86-64-v3 step on
    // the Linux x86-64 leg, where debug assertions check the bound here and
    // `scan_mask`'s tests read against an unreadable page.
    debug_assert!(at + MASK_WIDTH <= neq.len());
    #[cfg(target_feature = "avx512bw")]
    // Safety: the caller has checked `at + 64 <= neq.len()`, and the build
    // targets a CPU with AVX-512BW or this function is not compiled at all.
    unsafe {
        use std::arch::x86_64::*;
        let chunk = _mm512_loadu_si512(neq.as_ptr().add(at) as *const _);
        _mm512_test_epi8_mask(chunk, chunk)
    }
    #[cfg(not(target_feature = "avx512bw"))]
    // Safety: as above, with AVX2 and thirty-two bytes.
    unsafe {
        use std::arch::x86_64::*;
        let chunk = _mm256_loadu_si256(neq.as_ptr().add(at) as *const _);
        let zero = _mm256_cmpeq_epi8(chunk, _mm256_setzero_si256());
        !(_mm256_movemask_epi8(zero) as u32) as u64
    }
}

#[cfg(all(target_arch = "x86_64", target_feature = "avx512bw"))]
const MASK_WIDTH: usize = 64;
#[cfg(all(
    target_arch = "x86_64",
    target_feature = "avx2",
    not(target_feature = "avx512bw")
))]
const MASK_WIDTH: usize = 32;

/// Calls `f` with each set bit's position in `bits`, in order, until it
/// fails.
fn each_set(bits: &[u64], mut f: impl FnMut(usize) -> Result<()>) -> Result<()> {
    for (i, &w) in bits.iter().enumerate() {
        let mut w = w;
        while w != 0 {
            f(i * 64 + w.trailing_zeros() as usize)?;
            w &= w - 1;
        }
    }
    Ok(())
}

/// The mismatch mask, read a register at a time -- the same scanner the CSV
/// path uses to find a delimiter, applied to finding a changed cell.
///
/// The arithmetic that makes this worth doing: about 0.7% of cells differ per
/// column, so an eight-byte word is all-zero 94.6% of the time, a 32-byte
/// vector 80%, a 64-byte one 64%. Every one of those is a correctly predicted
/// not-taken branch and eight, thirty-two or sixty-four cells retired. The work
/// on a *hit* is identical in all three -- one `trailing_zeros` per changed
/// cell -- so the only thing a wider register buys is fewer trips round the
/// skip path, which is where nearly all the loop is. That is the opposite trade
/// from the CSV scanner, where a wider register also means fewer loads, and it
/// is why both are measured rather than assumed.
fn scan_mask(neq: &[u8], base: usize, mut hit: impl FnMut(usize)) {
    let m = neq.len();
    let mut i = 0;
    #[cfg(all(
        target_arch = "x86_64",
        any(target_feature = "avx2", target_feature = "avx512bw")
    ))]
    while i + MASK_WIDTH <= m {
        let mut bits = vector_nonzero(neq, i);
        while bits != 0 {
            hit(base + i + bits.trailing_zeros() as usize);
            bits &= bits - 1;
        }
        i += MASK_WIDTH;
    }
    while i + 8 <= m {
        let mut w = u64::from_le_bytes(neq[i..i + 8].try_into().unwrap());
        while w != 0 {
            let byte = (w.trailing_zeros() >> 3) as usize;
            hit(base + i + byte);
            w &= !(0xFFu64 << (byte * 8));
        }
        i += 8;
    }
    while i < m {
        if neq[i] != 0 {
            hit(base + i);
        }
        i += 1;
    }
}

/// How a pair's two cells are told apart, decided once per column.
enum Way {
    /// Both sides dictionary encoded: the two dictionaries go into one id
    /// space, and the per-row work is two gathers and an integer compare.
    Coded { amap: Vec<i32>, bmap: Vec<i32> },
    /// Words of one kind on both sides: two cells read the same exactly when
    /// their words are equal, so no cell is written out to find that it did
    /// not change.
    Words,
    /// Byte arrays, compared as they are stored.
    Bytes,
    /// Stored in two forms: every pair is read as text.
    Unlike,
}

impl Way {
    /// For few pairs beside the column's rows: the cells of two dictionaries
    /// are compared as they are stored, and neither is coded whole for it.
    fn of_few(a: &Col<'_>, b: &Col<'_>, opt: &Options) -> Result<Way> {
        if a.c.dictionary && b.c.dictionary {
            return Ok(Way::Bytes);
        }
        Way::of(a, b, false, opt)
    }

    /// With `within`, two rows of one file are told apart by it too.
    fn of(a: &Col<'_>, b: &Col<'_>, within: bool, opt: &Options) -> Result<Way> {
        Ok(if a.c.dictionary && b.c.dictionary {
            let (amap, bmap) = shared_ids(a, b, within, opt)?;
            Way::Coded { amap, bmap }
        } else if a.c.words.is_some() && b.c.words.is_some() {
            Way::Words
        } else if a.c.words.is_some() || b.c.words.is_some() {
            Way::Unlike
        } else {
            Way::Bytes
        })
    }
}

/// Pairs of rows a column is compared at.
struct Pairs<'p> {
    /// The rows of the column's two sides.
    xs: &'p [i32],
    ys: &'p [i32],
    /// Which of the run's pairs is the first of them.
    from: usize,
    /// The threads that compare them.
    ways: usize,
}

/// Compares a column at `pairs`, into what it came to: how many changed, were
/// blanked and were filled, and the cells of the changed pairs that the report
/// shows, `key` giving a pair's. A bit for each pair that changed.
fn tell(
    (a_col, b_col): (&Col<'_>, &Col<'_>),
    way: &Way,
    pairs: &Pairs<'_>,
    opt: &Options,
    key: impl Fn(&usize, &mut Vec<u8>) -> Result<()>,
    room: &ReportRoom,
    out: &mut ColOut,
) -> Result<Vec<u64>> {
    let &Pairs {
        xs: pa,
        ys: pb,
        from,
        ways,
    } = pairs;
    let npairs = pa.len();
    let mut bits = alloc::filled(0u64, npairs.div_ceil(64), "one bit per pair in the column")?;
    // Whether a pair that is told apart so may be no change under the options,
    // and is read to find out: the ids are of what `--trim` and
    // `--ignore-case` leave, and a word has nothing for them.
    let asks = match way {
        Way::Coded { .. } | Way::Words => opt.tolerance > 0.0,
        Way::Bytes => a_col.rewritten(opt) || opt.tolerance > 0.0,
        Way::Unlike => true,
    } && !a_col.kind.is_some_and(ValueKind::is_uuid);

    // One block of pairs from `base`: a byte per pair, set where the
    // column differs.
    let fill = |base: usize, neq: &mut [u8]| {
        let m = neq.len();
        let (xs, ys) = (&pa[base..base + m], &pb[base..base + m]);
        match way {
            Way::Coded { amap, bmap } => {
                let (aix, bix) = (&a_col.c.index, &b_col.c.index);
                for (i, ne) in neq.iter_mut().enumerate() {
                    // Safety: every pair row is a row of its side's
                    // column, every non-negative index was validated
                    // against its dictionary at decode, and a map
                    // holds one id per entry.
                    let (ka, kb) = unsafe {
                        (
                            *aix.get_unchecked(*xs.get_unchecked(i) as usize),
                            *bix.get_unchecked(*ys.get_unchecked(i) as usize),
                        )
                    };
                    // Safety: see above.
                    let xa = if ka < 0 {
                        -1
                    } else {
                        unsafe { *amap.get_unchecked(ka as usize) }
                    };
                    // Safety: see above.
                    let xb = if kb < 0 {
                        -1
                    } else {
                        unsafe { *bmap.get_unchecked(kb as usize) }
                    };
                    *ne = (xa != xb) as u8;
                }
            }
            Way::Words => {
                let (Some(aw), Some(bw)) = (&a_col.c.words, &b_col.c.words) else {
                    unreachable!("words on both sides");
                };
                for i in 0..m {
                    if let Some(&soon) = ys.get(i + PREFETCH_AHEAD) {
                        prefetch_at(bw.values.as_ptr().wrapping_add(soon as usize).cast());
                    }
                    neq[i] = (aw.values[xs[i] as usize] != bw.values[ys[i] as usize]) as u8;
                }
                if !aw.nulls.is_empty() || !bw.nulls.is_empty() {
                    for i in 0..m {
                        neq[i] |= (aw.is_null(xs[i] as usize) != bw.is_null(ys[i] as usize)) as u8;
                    }
                }
            }
            Way::Bytes => bytes_differ(a_col, xs, b_col, ys, neq),
            Way::Unlike => neq.fill(1),
        }
        if asks {
            ask_options(a_col, xs, b_col, ys, opt, neq);
        }
    };
    // The pairs in `lo..hi`, a block at a time: where the column
    // differs, as bits in `bits`, whose first word is pair `lo`'s
    // (`lo` is a multiple of 64). The pairs are written straight
    // into the bits the report and the export read, rather than first
    // listed: a list of every changed pair was eight bytes a pair, and
    // twice that while it doubled, so a column that changed in every
    // row held 3 MB more than its two sides for the 200,000-row pair.
    let scan = |lo: usize, hi: usize, bits: &mut [u64]| {
        let mut neq = [0u8; BLOCK];
        let mut base = lo;
        while base < hi {
            let m = BLOCK.min(hi - base);
            fill(base, &mut neq[..m]);
            scan_mask(&neq[..m], base - lo, |p| bits[p >> 6] |= 1u64 << (p & 63));
            base += m;
        }
    };
    // The column's threads, which read its two sides, compare it too,
    // each a run of whole blocks into its own words, so the result is
    // the single pass's.
    let ways = if npairs >= 1 << 16 { ways.max(1) } else { 1 };
    if ways == 1 {
        scan(0, npairs, &mut bits);
    } else {
        // A run is whole blocks, and so whole words.
        let step = npairs.div_ceil(ways).div_ceil(BLOCK) * BLOCK;
        let runs: Vec<Mutex<&mut [u64]>> = bits.chunks_mut(step / 64).map(Mutex::new).collect();
        let part = |k: usize| {
            if let Some(run) = runs.get(k) {
                let mut run = run.lock().unwrap_or_else(|e| e.into_inner());
                scan(
                    (k * step).min(npairs),
                    ((k + 1) * step).min(npairs),
                    &mut run,
                );
            }
        };
        let finished = std::thread::scope(|scope| {
            let others: Vec<_> = (1..runs.len())
                .map(|k| parallel::spawn_at(scope, &part, k))
                .collect();
            part(0);
            others.into_iter().all(|h| h.join().is_ok())
        });
        if !finished {
            return Err(panicked());
        }
    }
    let changed: usize = bits.iter().map(|w| w.count_ones() as usize).sum();

    // The report's changed cells, sized once: up to fifty thousand of
    // them, a few megabytes a column. Where the column differs in more
    // pairs than that, the pairs with the least keys: the report shows
    // the changed pairs with the least keys, and each of those where
    // this column differs is among this column's least.
    // Without a report, none: the counts come from the bits, and a
    // pair that changes in every column held the first cap+1 cells of
    // each, 41 MB for 50,000 pairs where the bits took 13.
    let most = if opt.row_lists {
        changed.min(opt.max_rows.saturating_add(1))
    } else {
        0
    };
    let shown = if changed > most && most > 0 {
        let _turn = room.choose();
        let mut least = Least::new(most, "the changed cells the report shows");
        let mut key = |p: &usize, out: &mut Vec<u8>| key(&(from + p), out);
        each_set(&bits, |p| least.offer(p, &mut key))?;
        room.chosen(least, &mut key)?
    } else {
        Vec::new()
    };
    let mut next = shown.iter().copied().peekable();
    alloc::grow(&mut out.held, most, "the changed cells the report shows")?;
    for cells in [&mut out.held_a, &mut out.held_b] {
        cells.what = CHANGED_CELL;
        alloc::grow(&mut cells.ends, most, CHANGED_CELL)?;
    }
    out.changed += changed as i64;
    let (mut blanked, mut filled) = (0i64, 0i64);
    let before = out.held.len();
    let (held_p, held_a, held_b) = (&mut out.held, &mut out.held_a, &mut out.held_b);
    each_set(&bits, |p| {
        let x = a_col.at(pa[p] as usize);
        let y = b_col.at(pb[p] as usize);
        if absent(y, opt) {
            blanked += 1;
        }
        if absent(x, opt) {
            filled += 1;
        }
        let held = if shown.is_empty() {
            held_p.len() - before < most
        } else {
            next.next_if_eq(&p).is_some()
        };
        if held {
            held_a.push(x, opt)?;
            held_b.push(y, opt)?;
            held_p.push(from + p);
        }
        Ok(())
    })?;
    out.blanked += blanked;
    out.filled += filled;
    Ok(bits)
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

fn map(path: &Path) -> Result<Mmap> {
    let file = crate::source::open_input(path)
        .map_err(|e| Error::new(format!("cannot read {path:?}: {e}")))?;
    // SAFETY: the file is opened read-only and not modified while mapped, which
    // is the same contract the `turbo` engine's Slab makes.
    unsafe { Mmap::map(&file) }.map_err(|e| Error::new(format!("cannot map {path:?}: {e}")))
}

pub fn compare(
    a_path: &Path,
    b_path: &Path,
    opt: &Options,
    want_packed: bool,
) -> Result<EngineResult> {
    compare_staged(a_path, b_path, opt, want_packed, &mut Stage::Reading)
}

/// [`compare`], with `stage` moved on as the run passes from reading the files
/// to comparing them, writing the export files and making the report, so a
/// failure can be said with the stage it met.
pub(crate) fn compare_staged(
    a_path: &Path,
    b_path: &Path,
    opt: &Options,
    want_packed: bool,
    stage: &mut Stage,
) -> Result<EngineResult> {
    let mut phases = Phases::new("");
    let a_map = map(a_path)?;
    let b_map = map(b_path)?;
    let a_name = a_path.display().to_string();
    let b_name = b_path.display().to_string();
    // The footer is parsed once per file; every column read below reuses it.
    let a_fm = parquet::read_file_meta(&a_map, &a_name)?;
    let b_fm = parquet::read_file_meta(&b_map, &b_name)?;
    parquet::codecs_read(&a_fm, &a_name)?;
    parquet::codecs_read(&b_fm, &b_name)?;
    let a_meta = parquet::read_meta(&a_fm)?;
    let b_meta = parquet::read_meta(&b_fm)?;

    let resolved = resolve(a_meta.names, b_meta.names, opt)?;
    let key_size = opt.key.len();
    let nc = resolved.compared.len();
    let cap = opt.max_rows;
    let exporting = opt.export_dir.is_some();

    // What each column holds. Two columns are compared here only when both
    // files store them the same way -- as text, or as UUIDs, long decimals or
    // words of one kind -- since a word's eight bytes and another file's text,
    // a FLOAT and a DOUBLE, or decimals of two scales are not comparable by
    // their bytes. Anything else, a column
    // that the files of one side do not agree on too, goes to `turbo`, which
    // compares every value as the text it reads as.
    let kinds = |data: &[u8], names: &[String]| -> Result<Vec<Option<ValueKind>>> {
        match value_kinds(data) {
            Ok(k) if k.len() == names.len() => Ok(k),
            Err(e) if e.is_out_of_memory() => Err(e),
            _ => Err(Error::unsupported(
                "the parquet schema is not one this path reads",
            )),
        }
    };
    let (a_kinds, b_kinds) = (kinds(&a_map, a_meta.names)?, kinds(&b_map, b_meta.names)?);
    // Both footers are read, and with them the most of the small lists.
    alloc::halve_reserve();
    // The key columns' places in each file, then the compared columns'.
    let named = || opt.key.iter().chain(&resolved.compared);
    let (a_slots, b_slots) = (slots(a_meta.names, named())?, slots(b_meta.names, named())?);
    for ((name, &at_a), &at_b) in named().zip(&a_slots).zip(&b_slots) {
        let alike = a_kinds[at_a].zip(b_kinds[at_b]).is_some_and(|(ka, kb)| {
            let stored = ka.is_word() || ka.is_uuid() || ka.is_long_decimal();
            ka.is_text() && kb.is_text() || ka == kb && stored
        });
        if !alike {
            return Err(Error::unsupported(format!(
                "{name} is not stored as text, as UUIDs, as decimals of one scale or as one \
                 word-sized type in both files"
            )));
        }
    }

    let threads = opt.thread_budget();

    // --- how many columns at once -----------------------------------------
    //
    // This path holds the key columns of both files, an index over each and
    // the matched pairs throughout, and then each compared column of both files
    // while it is in flight. Only the second part can be traded for time, so
    // the memory budget (`--memory`, `COMPARA_MEMORY`, or what the machine has
    // free) decides how many columns are decoded at once, down to one. A budget
    // someone stated that cannot hold even one is refused before anything is
    // read, rather than taken as a suggestion.
    let (a_rows, b_rows) = (a_meta.rows.max(0) as u64, b_meta.rows.max(0) as u64);
    // Weighed from the footers ([`Need`]): the key columns, read in runs and
    // coded, their index and the matched pairs, then each compared column in
    // flight, the costliest first, or the report's rows once they are gone.
    let shown_rows = if opt.row_lists {
        a_rows.min(b_rows).min(cap as u64 + 1)
    } else {
        0
    };
    // The planning estimate the command line weighs to choose the arenas,
    // from the same footers: a budget gives each thread an arena where it
    // chose them so.
    let plan = memory::planned(
        [figures(&a_meta), figures(&b_meta)],
        crate::Engine::Auto,
        opt,
    );
    let columns = columns_held([&a_meta, &b_meta], &resolved.compared, exporting);
    let need = need_of(
        &ColumnSizes {
            keys: key_size,
            a: (&a_map, &a_fm, &a_meta, &a_name, &a_slots, &a_kinds),
            b: (&b_map, &b_fm, &b_meta, &b_name, &b_slots, &b_kinds),
            shown: shown_rows,
            ways: threads.div_ceil(2),
        },
        (a_rows, b_rows),
        threads,
        columns,
        memory::stated(opt.memory),
        plan,
    )?;
    // The refusal names the least budget that passes, from the same figure,
    // so it says what to do. It does not offer `--engine turbo`, which holds
    // every compared column of both files at once.
    let stated = memory::stated(opt.memory);
    let over_budget = |need: &Need, budget: u64, and: &str| {
        Error::input(format!(
            "comparing these files needs about {} here (the key columns and their \
             index{and}, and one column of each file at a time), more than the {} budget",
            crate::source::human(need.at(1)),
            crate::source::human(budget)
        ))
        .with_hint(budget_hint(need.at(1), opt))
    };
    if let Some(budget) = stated
        && need.at(1) > budget
    {
        // Not a budget for this reader where it does not take the files.
        parquet::encodings_read(&a_fm, &a_slots, &a_name)?;
        parquet::encodings_read(&b_fm, &b_slots, &b_name)?;
        let room = ReportRoom::new(&need, threads, plan, opt);
        let (least, smaller) = room.named(&need, (a_rows, b_rows), opt);
        let hint = match smaller {
            Some(_) => room::budget_hint(least, smaller, opt.memory.is_some()),
            None => format!(
                "{}; where many keys repeat it may be refused again, once they are read",
                budget_hint(need.at(1), opt)
            ),
        };
        return Err(over_budget(&need, budget, "").with_hint(hint));
    }
    // As many columns at once as the budget holds (what the machine has free
    // when none is stated), one at least.
    let lanes = need.lanes_in(memory::available(opt.memory), threads);

    // --- keys -------------------------------------------------------------
    //
    // Every key column of both files at once, one job each, then any column
    // both sides store as a dictionary is reduced to one shared id per row.
    //
    // One job per column and not one per side. These reads decode pages for
    // every row in the file and share nothing -- different files, different
    // columns, separate outputs -- so a side at a time is two jobs however wide
    // the key is, and the composite key this tool exists for is rarely one
    // column. Two jobs on a four-core machine is half of it idle for the whole
    // phase, and this phase reads as many bytes as any.
    //
    // Taken from a queue rather than one thread per job, the same way the
    // compared columns below are: the jobs are not the same size -- a
    // dictionary column and a plain one decode at different rates -- and
    // `--threads` has to mean something here too.
    let jobs: Vec<(bool, usize)> = (0..key_size)
        .flat_map(|j| [(false, j), (true, j)])
        .collect();
    let next = AtomicUsize::new(0);
    // Fewer key columns than threads leaves threads over, and each read
    // splits its row groups among its share of them.
    let key_ways = (threads / jobs.len().max(1)).max(1);
    let read_keys = || -> Vec<(usize, Result<parquet::Column>)> {
        let mut mine = Vec::new();
        loop {
            let at = next.fetch_add(1, AtomicOrdering::Relaxed);
            if at >= jobs.len() {
                return mine;
            }
            let (from_b, j) = jobs[at];
            let (data, fm, slot, name) = if from_b {
                (&b_map, &b_fm, b_slots[j], &b_name)
            } else {
                (&a_map, &a_fm, a_slots[j], &a_name)
            };
            mine.push((at, parquet::read_column(data, fm, slot, name, key_ways)));
        }
    };
    let mut read: Vec<Option<Result<parquet::Column>>> = (0..jobs.len()).map(|_| None).collect();
    {
        // Two lanes even on one thread: the two files are read at once, as
        // the text path sweeps them and the index build below builds them --
        // a side to a thread is the floor `--threads 1` gets everywhere, the
        // C port's reading of it too. One lane read the four key columns of a
        // 2M pair one after another, 0.14 s against the C port's 0.04 s.
        let work = |&(from_b, j): &(bool, usize)| {
            if from_b {
                b_meta.expanded[b_slots[j]]
            } else {
                a_meta.expanded[a_slots[j]]
            }
        };
        let work = jobs.iter().map(work).fold(0u64, u64::saturating_add);
        let lanes = parallel::worth(threads.max(2).clamp(1, jobs.len().max(1)), work);
        let gathered: Vec<Vec<(usize, Result<parquet::Column>)>> = std::thread::scope(|scope| {
            // One lane runs here rather than waiting on a thread of its own.
            let rest: Vec<_> = (1..lanes)
                .map(|_| parallel::spawn(scope, &read_keys))
                .collect();
            let mut all = vec![read_keys()];
            // A lane that panicked returns nothing, which leaves its jobs
            // `None` below -- so a panic is raised as an error rather than
            // silently dropping a column.
            all.extend(rest.into_iter().map(|h| h.join().unwrap_or_default()));
            all
        });
        for got in gathered {
            for (at, col) in got {
                read[at] = Some(col);
            }
        }
    }
    let mut a_key_cols: Vec<parquet::Column> = Vec::with_capacity(key_size);
    let mut b_key_cols: Vec<parquet::Column> = Vec::with_capacity(key_size);
    for (&(from_b, _), got) in jobs.iter().zip(read) {
        let col = got.unwrap_or_else(|| Err(panicked()))?;
        if from_b {
            b_key_cols.push(col);
        } else {
            a_key_cols.push(col);
        }
    }

    phases.mark("key columns (par)");

    let mut a_keys = KeySide {
        col: a_key_cols
            .into_iter()
            .zip(&a_slots)
            .map(|(c, &at)| Col::new(c, &a_map, a_kinds[at]))
            .collect(),
        id: vec![Vec::new(); key_size],
        rows: 0,
    };
    let mut b_keys = KeySide {
        col: b_key_cols
            .into_iter()
            .zip(&b_slots)
            .map(|(c, &at)| Col::new(c, &b_map, b_kinds[at]))
            .collect(),
        id: vec![Vec::new(); key_size],
        rows: 0,
    };
    a_keys.rows = a_keys.col.first().map(|c| c.rows()).unwrap_or(0);
    b_keys.rows = b_keys.col.first().map(|c| c.rows()).unwrap_or(0);
    for j in 0..key_size {
        if a_keys.col[j].rows() != a_keys.rows || b_keys.col[j].rows() != b_keys.rows {
            return Err(Error::new(
                "parquet columns disagree about how many rows the file has",
            ));
        }
    }

    let mut as_id = vec![false; key_size];
    for (j, coded) in as_id.iter_mut().enumerate() {
        if !a_keys.col[j].c.dictionary || !b_keys.col[j].c.dictionary {
            continue;
        }
        *coded = true;
        let (a_map_j, b_map_j) = {
            let (a, b) = (&a_keys.col[j], &b_keys.col[j]);
            shared_ids(a, b, true, opt)?
        };
        let apply = |col: &Col<'_>, m: &[i32]| -> Result<Vec<i32>> {
            let mut out = alloc::sized(col.c.index.len(), "one key id per row")?;
            out.extend(
                col.c
                    .index
                    .iter()
                    .map(|&k| if k < 0 { -1 } else { m[k as usize] }),
            );
            Ok(out)
        };
        a_keys.id[j] = apply(&a_keys.col[j], &a_map_j)?;
        b_keys.id[j] = apply(&b_keys.col[j], &b_map_j)?;
    }

    phases.mark("intern dicts (serial)");

    // --- the join ---------------------------------------------------------
    let per_side = (threads / 2).max(1);
    let build_b = || build_index(&as_id, &b_keys, opt, per_side);
    let (ai, bi) = if b_keys.rows < OWN_ROWS {
        (build_index(&as_id, &a_keys, opt, per_side), build_b())
    } else {
        std::thread::scope(|scope| {
            let bh = parallel::spawn(scope, &build_b);
            let a = build_index(&as_id, &a_keys, opt, per_side);
            (a, bh.join().unwrap_or_else(|_| Err(panicked())))
        })
    };
    let (mut ai, mut bi) = (ai?, bi?);
    phases.mark("index build (2 ways)");

    // Both directions split over contiguous ranges of one side's distinct keys.
    // Each range accumulates into its own lists, and the ranges merge in order,
    // so which rows survive the report cap is the same as one thread would have
    // kept: the least keys, a tie to the earlier row.
    #[derive(Default)]
    struct Part {
        pa: Vec<i32>,
        pb: Vec<i32>,
        held: Vec<i32>,
        /// The most that choosing them held of their keys.
        keys: u64,
        total: i64,
        /// Every unmatched row, not only the first `cap + 1`, for the export.
        all: Vec<i32>,
    }
    let split = |keys_here: usize| {
        if keys_here < (1 << 14) {
            1
        } else {
            threads.max(1)
        }
    };
    let a_ways = split(ai.firsts.len());
    // The B pass is a second full random-probed pass over A's table, and it is
    // not what the counts come from: a key matches from either side or from
    // neither, so the number of B's keys with an A counterpart is exactly the
    // pair count the A pass produces, and `added` is B's distinct keys minus
    // it. What the pass is for is the *sample* -- the report's added section
    // names rows -- so it runs when something will read them and not otherwise.
    //
    // `compara.cpp` has followed that rule since it was measured there, and
    // `pqdiff.cpp` since #106. This path never asked. On a 2M Parquet pair it
    // is the whole of the join's gap against the C port: 0.108s against 0.047s
    // for the same answer.
    let b_ways = if opt.row_lists || exporting {
        split(bi.firsts.len())
    } else {
        0
    };
    // The two sweeps run concurrently in one scope, so a_ways + b_ways is the
    // live thread count; uncapped that is twice the budget whenever both
    // passes are active. Share the budget between the passes in proportion
    // to their key counts, keeping one way per active pass.
    let budget = threads.max(1);
    let (a_ways, b_ways) = if budget < 2 || a_ways + b_ways <= budget {
        (a_ways, b_ways)
    } else {
        let total = (ai.firsts.len() + bi.firsts.len()).max(1);
        let a = ((ai.firsts.len() * budget / total).max(1)).min(budget - 1);
        (a, budget - a)
    };

    // B's rows against A's, and A's against B's: the table's side first.
    let a_probes_b = KeyEq::new(&as_id, &b_keys, &a_keys, opt);
    let b_probes_a = KeyEq::new(&as_id, &a_keys, &b_keys, opt);
    // A row's key, for the lists that keep the least keys: a report's, where
    // it shows rows. An export's lists are every row, and `--summary` keeps
    // the first rows it meets, which nothing reads.
    let a_key = |r: &i32, out: &mut Vec<u8>| encode_key(&a_keys, key_size, *r as usize, opt, out);
    let b_key = |r: &i32, out: &mut Vec<u8>| encode_key(&b_keys, key_size, *r as usize, opt, out);
    // Under a stated budget no more of the lists choose at once than are
    // counted below, however many threads there are.
    let gate = stated.map(|_| Gate::new(CHOOSING_AT_ONCE));
    let least_of = |what| {
        let list = || Least::gated(cap.saturating_add(1), what, gate.as_ref());
        opt.row_lists.then(list)
    };
    let a_range = |p: usize| -> Result<Part> {
        let mut out = Part::default();
        let mut least = least_of(REMOVED_LIST);
        let mut key = a_key;
        let lo = ai.firsts.len() * p / a_ways;
        let hi = ai.firsts.len() * (p + 1) / a_ways;
        alloc::grow(&mut out.pa, hi - lo, "one matched row per key, A side")?;
        alloc::grow(&mut out.pb, hi - lo, "one matched row per key, B side")?;
        for at in lo..hi {
            if let Some(&soon) = ai.hashes.get(at + PREFETCH_AHEAD) {
                prefetch_slot(&bi.slots, bi.mask, soon);
            }
            if let Some(&near) = ai.hashes.get(at + PREFETCH_AHEAD / 2) {
                a_probes_b.prefetch_mate(&bi, near);
            }
            let row = ai.firsts[at];
            let mate = lookup(&bi, &a_probes_b, row as usize, ai.hashes[at]);
            if mate < 0 {
                out.total += 1;
                // Without a report nothing shows the rows, so none is held.
                if let Some(least) = &mut least {
                    least.offer(row, &mut key)?;
                }
                if exporting {
                    alloc::push(&mut out.all, row, "the removed rows")?;
                }
                continue;
            }
            out.pa.push(row);
            out.pb.push(mate);
        }
        if let Some(least) = least {
            (out.held, out.keys) = least.finish_counted(&mut key)?;
        }
        Ok(out)
    };
    let b_range = |p: usize| -> Result<Part> {
        let mut out = Part::default();
        let mut least = least_of(ADDED_LIST);
        let mut key = b_key;
        let lo = bi.firsts.len() * p / b_ways;
        let hi = bi.firsts.len() * (p + 1) / b_ways;
        for at in lo..hi {
            if let Some(&soon) = bi.hashes.get(at + PREFETCH_AHEAD) {
                prefetch_slot(&ai.slots, ai.mask, soon);
            }
            if let Some(&near) = bi.hashes.get(at + PREFETCH_AHEAD / 2) {
                b_probes_a.prefetch_mate(&ai, near);
            }
            let row = bi.firsts[at];
            if lookup(&ai, &b_probes_a, row as usize, bi.hashes[at]) >= 0 {
                continue;
            }
            out.total += 1;
            if let Some(least) = &mut least {
                least.offer(row, &mut key)?;
            }
            if exporting {
                alloc::push(&mut out.all, row, "the added rows")?;
            }
        }
        if let Some(least) = least {
            (out.held, out.keys) = least.finish_counted(&mut key)?;
        }
        Ok(out)
    };

    let (a_parts, b_parts) = std::thread::scope(|scope| {
        // A's first range runs here, as a lane does, and B's one of few keys.
        let ah: Vec<_> = (1..a_ways)
            .map(|p| parallel::spawn_at(scope, &a_range, p))
            .collect();
        let bh: Vec<_> = if b_ways == 1 && bi.firsts.len() < OWN_ROWS {
            vec![parallel::Task::Done(b_range(0))]
        } else {
            (0..b_ways)
                .map(|p| parallel::spawn_at(scope, &b_range, p))
                .collect()
        };
        let first = parallel::Task::Done(a_range(0));
        (
            std::iter::once(first)
                .chain(ah)
                .map(|h| h.join().unwrap_or_else(|_| Err(panicked())))
                .collect::<Result<Vec<_>>>(),
            bh.into_iter()
                .map(|h| h.join().unwrap_or_else(|_| Err(panicked())))
                .collect::<Result<Vec<_>>>(),
        )
    });
    let (a_parts, b_parts) = (a_parts?, b_parts?);
    // The indexes with the rows of the keys that repeat, and the lists of the
    // rows that match none, which only the join tells.
    let (mut need, mut lanes) = (need, lanes);
    let rows = |list: &Vec<i32>| list_bytes(list.capacity(), size_of::<i32>());
    let parts = || a_parts.iter().chain(&b_parts);
    let listed_rows = (parts().map(|p| rows(&p.held) + rows(&p.all))).sum::<u64>();
    // A part a thread, or at one thread A's and B's, both at once.
    let choosing = most_at_once(parts().map(|p| p.keys), CHOOSING_AT_ONCE);
    need.before = (need.held)
        .saturating_add(ai.bytes().saturating_add(bi.bytes()))
        .saturating_add(listed_rows.saturating_add(choosing))
        .max(need.before);
    // Every column is read beside what is left of the indexes from here on.
    ai.joined();
    bi.joined();

    phases.mark("match sweep (par)");

    let mut added = Capped::merged(
        cap,
        ADDED_LIST,
        b_parts.iter().map(|p| (p.held.as_slice(), p.total)),
        b_key,
    )?;
    let mut added_found: Vec<usize> = Vec::new();
    for p in &b_parts {
        alloc::room(&mut added_found, p.all.len(), "the added rows")?;
        added_found.extend(p.all.iter().map(|&r| r as usize));
    }

    let mut pair_a: Vec<i32> = Vec::new();
    let mut pair_b: Vec<i32> = Vec::new();
    let removed = Capped::merged(
        cap,
        REMOVED_LIST,
        a_parts.iter().map(|p| (p.held.as_slice(), p.total)),
        a_key,
    )?;
    let mut removed_found: Vec<usize> = Vec::new();
    {
        let total: usize = a_parts.iter().map(|p| p.pa.len()).sum();
        alloc::grow(&mut pair_a, total, "one matched pair per key, A side")?;
        alloc::grow(&mut pair_b, total, "one matched pair per key, B side")?;
        for p in &a_parts {
            pair_a.extend_from_slice(&p.pa);
            pair_b.extend_from_slice(&p.pb);
            alloc::room(&mut removed_found, p.all.len(), "the removed rows")?;
            removed_found.extend(p.all.iter().map(|&r| r as usize));
        }
    }
    drop(a_parts);
    drop(b_parts);

    // Derived rather than counted when B was not walked. `held` stays empty,
    // which is what `row_lists` being false means: the count is exact either
    // way, and nothing will print the sample.
    if b_ways == 0 {
        added.total = bi.unique - pair_a.len() as i64;
    }

    // The added and removed rows an export lists are known from the join, so
    // their cells are written out by the column pass below while each column
    // is in memory for its comparison anyway.
    let export_lists = if exporting {
        Some((
            Listed::new(added_found, &b_keys, |r| r, opt)?,
            Listed::new(removed_found, &a_keys, |r| r, opt)?,
        ))
    } else {
        None
    };
    let lists = export_lists.as_ref().map_or(0, |(added, removed)| {
        let ordering = added.ordering.max(removed.ordering);
        let lists = added.bytes().saturating_add(removed.bytes());
        need.before = (need.held)
            .saturating_add(lists)
            .saturating_add(ordering)
            .max(need.before);
        lists
    });

    let matched = pair_a.len();
    let words = matched.div_ceil(64);

    // --- the keys that repeat ---------------------------------------------
    //
    // Their rows are compared as groups, not pair by pair. Taken out of the
    // pairs here, those that differ come back behind the others, as the pair
    // each shows, once every column is read.
    let repeats = Repeats::of(&mut ai, &mut bi, &mut pair_a, &mut pair_b)?;
    // Within a tolerance the groups' rows are paired off from a copy of them.
    let within = opt.tolerance > 0.0 && repeats.is_some();
    if let Some(repeats) = &repeats {
        // What each column came to is held twice while the groups that differ
        // are added to it, and a copy has its place.
        let place = if within { repeats::Kept::PLACE } else { 0 };
        let column = size_of::<Mutex<ColOut>>() as u64 + place;
        need.held = need
            .held
            .saturating_add(repeats.bytes())
            .saturating_add(column.saturating_mul(nc as u64));
        phases.mark("repeated keys");
    }
    // Those the report shows are chosen a file at a time, by how often each
    // repeats and its key.
    let most = ai.dup_keys.max(bi.dup_keys) as u64;
    if opt.row_lists && cap > 0 {
        let choosing = least::most_choosing(cap, most, need.key.saturating_add(4));
        need.before = need.before.max(need.held.saturating_add(choosing));
    }
    if let Some(budget) = stated {
        if need.at(1) > budget {
            let and = match repeats {
                Some(_) => ", the rows of the repeated keys",
                None => ", the rows that match none",
            };
            return Err(over_budget(&need, budget, and));
        }
        lanes = need.lanes_in(budget, threads);
    }
    let floor = need.at(1);
    let npairs = pair_a.len();
    let a_shown = repeated_shown(&a_keys, key_size, &ai, cap, opt)?;
    let b_shown = repeated_shown(&b_keys, key_size, &bi, cap, opt)?;

    // --- the compared columns, one at a time ------------------------------
    //
    // Each worker owns whole columns, so nothing is shared but the pair arrays
    // and the two mappings, which are read-only from here on. How many are in
    // flight is a memory choice, not a parallelism one: a column of ten million
    // values costs a couple of hundred megabytes on each side while it is being
    // read, and it is released before the next is asked for. `lanes` is that
    // choice, made above.
    //
    // Fewer columns than threads would leave threads idle, with the largest
    // column -- read one side and then the other -- as the whole of the
    // phase. Each column in flight gets `per` threads instead: both sides read
    // at once, and each side's row groups split among its half. That can mean
    // fewer columns in flight than the budget allows, never more, and the
    // largest columns are taken first so that the last to finish is a small
    // one.
    //
    // Under a heap limit (`ulimit -d`, or the one a container sets) `lanes`
    // is planned again here, from the room the limit leaves now. The budget
    // above is what the machine has free, which a heap limit does not lower,
    // so under one every thread took a column: which columns were then in
    // flight together was the scheduler's choice, and so was the room the run
    // needed. The 200,000-row Parquet pair that changes in every row was
    // refused on some draws and answered on others from 48 to 60 MB, at 4
    // threads and at 16. Here the
    // costliest columns are counted as if they all overlap, and no more go at
    // once than half the room holds, so the answer at a given limit no longer
    // depends on the draw; one column always goes, as one did when the room
    // was short of everything.
    let lanes = match memory::headroom() {
        Some(room) => lanes.min(lanes_in_room(room, &need.costs)),
        None => lanes,
    };
    let fit = lanes.clamp(1, nc.max(1));
    // On one thread, a column's two sides are read at once, by the same floor
    // as the key columns above. With two threads or more, two columns at a
    // time read a side after the other measured faster than one column with
    // its sides at once.
    let per = if threads <= 1 {
        2
    } else {
        threads.div_ceil(fit)
    };
    let lanes = fit.min(threads.max(1).div_ceil(per)).max(1);
    // The work of a column is the bytes its pages expand to, not what it
    // holds: a dictionary column holds a handle per row and decodes almost
    // nothing.
    let (a_slots, b_slots) = (&a_slots[key_size..], &b_slots[key_size..]);
    let mut order: Vec<(std::cmp::Reverse<u64>, usize)> = listed(
        nc,
        (0..nc).map(|c| {
            let work = a_meta.expanded[a_slots[c]] + b_meta.expanded[b_slots[c]];
            (std::cmp::Reverse(work), c)
        }),
    )?;
    // In place, columns of as much work in their own order.
    order.sort_unstable();
    let compared = &resolved.compared;
    let (pa, pb) = (pair_a.as_slice(), pair_b.as_slice());
    let (added_held, removed_held) = (&added.held, &removed.held);
    // A matched pair's key, A's row's, for the lists that keep the least keys.
    let pair_key =
        |p: &usize, out: &mut Vec<u8>| encode_key(&a_keys, key_size, pa[*p] as usize, opt, out);
    // The export's changed rows need every compared column's cell at the pairs
    // that changed, which are known only after every column is compared. Two
    // ways to have them then: read each column a second time, or keep the
    // decoded columns from the first pass. The second costs roughly rows × 8
    // bytes × 2 sides per word column while it is held, so it is taken only
    // when the memory budget leaves room for it with margin; otherwise the
    // export falls back to the second read.
    let own = alloc::block(size_of::<(Col<'_>, Col<'_>)>()) as u64;
    let stash_bytes: u64 = need.each.iter().map(|c| c.read.saturating_add(own)).sum();
    let stash = exporting
        && memory::available(opt.memory).saturating_sub(floor) >= stash_bytes + stash_bytes / 4;
    // A place for each column's two sides, where they are kept.
    let kept = if stash { nc } else { 0 };
    let stashed: Vec<Stashed<'_>> = listed(kept, (0..kept).map(|_| Mutex::new(Vec::new())))?;
    // A copy of the repeated keys' cells. Within a tolerance the rows are paired
    // off from it: it takes what the budget leaves. Else it only saves reading
    // columns again, so it is as much as the columns in flight at most, and
    // none beside columns kept whole, under a stated budget, or where a heap
    // limit leaves less than four times that.
    let room = match &repeats {
        None => 0,
        Some(_) if within => stated.map_or(u64::MAX, |b| b.saturating_sub(need.at(lanes))),
        Some(_) if stash || stated.is_some() => 0,
        Some(_) => {
            let in_flight = need.at(lanes).saturating_sub(need.held);
            let ample = memory::headroom().is_none_or(|room| in_flight <= room / 4);
            if ample { in_flight } else { 0 }
        }
    };
    let kept_rows = Kept::new(if within || room > 0 { nc } else { 0 }, room)?;
    let read_a =
        |c: usize, ways: usize| parquet::read_column(&a_map, &a_fm, a_slots[c], &a_name, ways);
    let read_b =
        |c: usize, ways: usize| parquet::read_column(&b_map, &b_fm, b_slots[c], &b_name, ways);
    let read_pair = |c: usize| -> Result<(Col<'_>, Col<'_>)> {
        let (a, b) = if per < 2 || b_meta.expanded[b_slots[c]] < parallel::OWN_THREAD {
            (read_a(c, 1), read_b(c, 1))
        } else {
            let b_side = || read_b(c, per / 2);
            std::thread::scope(|scope| {
                let b = parallel::spawn(scope, &b_side);
                let a = read_a(c, per - per / 2);
                (a, b.join().unwrap_or_else(|_| Err(panicked())))
            })
        };
        let a_col = Col::new(a?, &a_map, a_kinds[a_slots[c]]);
        let b_col = Col::new(b?, &b_map, b_kinds[b_slots[c]]);
        if a_col.rows() != a_keys.rows || b_col.rows() != b_keys.rows {
            return Err(Error::new(
                "parquet columns disagree about how many rows the file has",
            ));
        }
        Ok((a_col, b_col))
    };

    // Each thread is counted as the budget has the arenas chosen from the
    // planning estimate, so the count is the same on every machine and in a
    // library call.
    let mut report_room = ReportRoom::new(&need, threads, plan, opt);
    report_room.budget = stated.filter(|_| opt.row_lists || exporting);
    report_room.base = report_room.base.saturating_add(lists);
    report_room.lists = lists;
    report_room.fixed = need::FIXED.saturating_add(columns);
    // The rows of a repeated key are told apart later, beside the pairs.
    let rows = match &repeats {
        Some(_) => a_rows.min(b_rows),
        None => npairs as u64,
    };
    report_room.choosing = choosing_room(&need, rows, opt);
    report_room.repeated = section_bytes(&a_keys, key_size, &a_shown)
        .saturating_add(section_bytes(&b_keys, key_size, &b_shown));
    if stash {
        *report_room.kept.get_mut() = stash_bytes;
    }
    let report_room = report_room;
    for (side, held) in [(&b_keys, added_held), (&a_keys, removed_held)] {
        report_room.list(side, key_size, held.iter().map(|&row| row as usize), opt)?;
    }
    // The columns the export keeps are let go.
    let let_go = || {
        for slot in &stashed {
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Vec::new();
        }
    };
    // Whether the export's changed cells are to be counted.
    let gathering = exporting && report_room.budget.is_some();
    // The pairs that changed in any column so far: one list for the run, where
    // each column's own was a bit a pair for every column of a wide table.
    let any = Mutex::new(alloc::filled(0u64, words, "one bit per pair")?);
    let phase_start = std::time::Instant::now();
    // What each column takes in flight, beside the columns kept: the cells kept
    // of it too, by how many rows the report and the export have of them.
    let listed_rows = |found: &Listed| found.found.len() as u64;
    let written = export_lists.as_ref();
    let written = written.map_or((0, 0), |(added, removed)| {
        (listed_rows(added), listed_rows(removed))
    });
    let shown = if opt.row_lists {
        npairs.min(cap.saturating_add(1))
    } else {
        0
    } as u64;
    let of_a = (shown + removed_held.len() as u64).saturating_add(written.1);
    let of_b = (shown + added_held.len() as u64).saturating_add(written.0);
    let cost = |c: usize| {
        let of = &need.each[c];
        let [a, b] = of.text.map(|text| text.saturating_add(8));
        let (a, b) = (of_a.saturating_mul(a), of_b.saturating_mul(b));
        let copy = if exporting { a.max(b) } else { 0 };
        let cells = kept_cells(a.saturating_add(b), copy);
        let read = if report_room.keeps() { of.read } else { 0 };
        (of.cost.saturating_sub(read)).saturating_add(cells)
    };
    // One column, read and compared.
    let column = |c: usize| -> Result<ColOut> {
        let _turn = report_room.turn(cost(c));
        {
            let mut out = ColOut::default();
            let began = std::time::Instant::now();
            let (a_col, b_col) = read_pair(c)?;
            let read_done = std::time::Instant::now();

            let way = Way::of(&a_col, &b_col, repeats.is_some() && !within, opt)?;
            let pairs = Pairs {
                xs: pa,
                ys: pb,
                from: 0,
                ways: per,
            };
            let bits = tell(
                (&a_col, &b_col),
                &way,
                &pairs,
                opt,
                pair_key,
                &report_room,
                &mut out,
            )?;
            if out.changed > 0 {
                let mut any = any.lock().unwrap_or_else(|e| e.into_inner());
                for (w, v) in any.iter_mut().zip(&bits) {
                    *w |= *v;
                }
            }
            if let Some(repeats) = &repeats {
                if !within {
                    let cells = repeats::Cells2 {
                        a: &a_col,
                        b: &b_col,
                        way: &way,
                        opt,
                    };
                    repeats.split(c, &cells)?;
                }
                match kept_rows.keep(c, repeats, &a_col, &b_col) {
                    Some(bytes) if within => {
                        report_room.copied.fetch_add(bytes, AtomicOrdering::Relaxed);
                    }
                    // `turbo`, which holds every row, pairs them off instead.
                    None if within => {
                        return Err(Error::unsupported(
                            "the rows of the repeated keys do not fit beside the columns, \
                             to be paired off within --tolerance",
                        ));
                    }
                    _ => {}
                }
            }

            // The rows that reach the report as added or removed need every
            // column's value, and this is the only time this column is in
            // memory.
            let added_rows = added_held.iter().map(|&r| r as usize);
            out.added_vals = cells_at(&b_col, added_rows, opt, REPORT_CELL)?;
            let removed_rows = removed_held.iter().map(|&r| r as usize);
            out.removed_vals = cells_at(&a_col, removed_rows, opt, REPORT_CELL)?;
            if let Some((added_list, removed_list)) = &export_lists {
                let ((added, once), (removed, twice)) = (
                    added_list.cells(&b_col, |r| r, opt)?,
                    removed_list.cells(&a_col, |r| r, opt)?,
                );
                (out.export_added, out.export_removed) = (added, removed);
                report_room.copied_once(once.max(twice));
            }
            let exported = cells_bytes(&out.export_added) + cells_bytes(&out.export_removed);
            out.fit();
            let fits = report_room.add(out.cells_held(), exported, let_go);
            if gathering {
                let ((a, long_a), (b, long_b)) = (a_col.written_most(opt), b_col.written_most(opt));
                (out.written, out.longest) = (a + b, long_a.max(long_b));
            }
            if !fits {
                out.let_go();
            }
            // Kept for the export's gather below instead of dropped: with the
            // changed pairs known, their cells come out of these columns with
            // no second read of the file.
            if stash && fits {
                let mut slot = stashed[c].lock().unwrap_or_else(|e| e.into_inner());
                // Asked with the slot in hand: let go since, it stays empty, as
                // it does where there is no room for it: it is read again then.
                if report_room.keeps() {
                    *slot = listed(1, std::iter::once((a_col, b_col))).unwrap_or_default();
                }
            }
            out.began = (began - phase_start).as_secs_f64();
            out.read = (read_done - began).as_secs_f64();
            out.compare = read_done.elapsed().as_secs_f64();
            Ok(out)
        }
    };
    // No more lanes than there is a thread's work for.
    let work = (order.iter()).fold(0u64, |sum, (work, _)| sum.saturating_add(work.0));
    let lanes = parallel::worth(lanes, work);
    // The lanes take the columns in `order`.
    let mut cols: Vec<ColOut> = on_lanes(nc, lanes, |at| order[at].1, column)?;
    let mut any = any.into_inner().unwrap_or_else(|e| e.into_inner());
    phases.mark("compared columns (par)");

    // --- the groups that differ -------------------------------------------
    //
    // Each is one more changed pair, behind the others. Which rows it shows is
    // known only now, so its cells are compared here, out of what the pass
    // kept of them or of the column read again.
    let copied = report_room.copied.load(AtomicOrdering::Relaxed);
    let whole = repeats::Whole {
        columns: &kept_rows,
        opt,
        holds: &|bytes| {
            let held = need.held.saturating_add(copied).saturating_add(bytes);
            match stated.filter(|&budget| held > budget) {
                Some(budget) => Err(Error::input(format!(
                    "pairing off the rows of the key that repeats most within --tolerance needs \
                     about {} here, more than the {} budget",
                    crate::source::human(held),
                    crate::source::human(budget)
                ))
                .with_hint(budget_hint(held, opt))),
                None => Ok(()),
            }
        },
        key: &|row| {
            let cells = a_keys.col.iter();
            let cells: Vec<Val> = cells.map(|c| value_of(c.at(row as usize), opt)).collect();
            crate::groups::named(cells.iter().map(Option::as_deref))
        },
    };
    let differing = match &repeats {
        Some(repeats) => repeats.differing(threads, within.then_some(&whole))?,
        None => Vec::new(),
    };
    if let Some(repeats) = repeats.filter(|_| !differing.is_empty()) {
        let split = |side: fn(&(i32, i32)) -> i32| {
            let mut out = alloc::sized(differing.len(), crate::groups::ROWS)?;
            out.extend(differing.iter().map(side));
            Ok::<Vec<i32>, Error>(out)
        };
        // The rows shown, by their places among the groups', and as rows.
        let (at_a, at_b) = (split(|at| at.0)?, split(|at| at.1)?);
        // No more than were taken out, so in the room those left.
        pair_a.extend(at_a.iter().map(|&at| repeats.a[at as usize]));
        pair_b.extend(at_b.iter().map(|&at| repeats.b[at as usize]));
        for p in npairs..pair_a.len() {
            any[p >> 6] |= 1 << (p & 63);
        }
        let pair_key = |p: &usize, out: &mut Vec<u8>| {
            encode_key(&a_keys, key_size, pair_a[*p] as usize, opt, out)
        };
        let told: Vec<Mutex<ColOut>> = listed(nc, cols.into_iter().map(Mutex::new))?;
        let again = |c: usize| -> Result<ColOut> {
            let _turn = report_room.turn(cost(c));
            let mut out = std::mem::take(&mut *told[c].lock().unwrap_or_else(|e| e.into_inner()));
            let before = out.cells_held();
            let mut compare = |a: &Col<'_>, b: &Col<'_>, xs: &[i32], ys: &[i32]| -> Result<()> {
                let pairs = Pairs {
                    xs,
                    ys,
                    from: npairs,
                    ways: per,
                };
                tell(
                    (a, b),
                    &Way::of_few(a, b, opt)?,
                    &pairs,
                    opt,
                    pair_key,
                    &report_room,
                    &mut out,
                )
                .map(|_| ())
            };
            let (xs, ys) = (&pair_a[npairs..], &pair_b[npairs..]);
            let slot = stashed.get(c);
            let slot = slot.map(|slot| slot.lock().unwrap_or_else(|e| e.into_inner()));
            if let Some((a, b)) = slot.as_ref().and_then(|slot| slot.first()) {
                compare(a, b, xs, ys)?;
            } else if let Some((a, b)) = kept_rows.at(c) {
                compare(a, b, &at_a, &at_b)?;
            } else {
                let (a, b) = read_pair(c)?;
                compare(&a, &b, xs, ys)?;
            }
            drop(slot);
            out.fit();
            if !report_room.add(out.cells_held().saturating_sub(before), 0, let_go) {
                out.let_go();
            }
            Ok(out)
        };
        cols = on_lanes(nc, lanes, |at| order[at].1, again)?;
        phases.mark("repeated keys that differ");
    }
    drop(kept_rows);
    let (pa, pb) = (pair_a.as_slice(), pair_b.as_slice());
    let pair_key =
        |p: &usize, out: &mut Vec<u8>| encode_key(&a_keys, key_size, pa[*p] as usize, opt, out);
    *stage = Stage::Comparing;
    if phases.on() {
        phases.detail(&format!("{lanes} at once, {per} thread(s) each"));
        for &(_, c) in &order {
            let o = &cols[c];
            phases.detail(&format!(
                "{:<20} from {:.3}s  read {:.3}s  compare {:.3}s",
                compared[c], o.began, o.read, o.compare
            ));
        }
    }

    let mut columns: Vec<ColumnStat> = alloc::sized(nc, alloc::COLUMN_TALLIES)?;
    for (name, c) in compared.iter().zip(&cols) {
        columns.push(alloc::column_stat(name, c.changed, c.blanked, c.filled)?);
    }

    // --- which pairs changed ---------------------------------------------
    // The changed pairs the report shows, in pair order: the first cap+1, or
    // where there are more, the cap+1 with the least keys. Each of those is
    // among the least of a column it differs in, which that column holds, so
    // they are chosen from what the columns hold, not from every changed pair.
    let changed_total: i64 = any.iter().map(|w| w.count_ones() as i64).sum();
    let mut keep: Vec<usize> = Vec::new();
    if opt.row_lists && changed_total > cap as i64 + 1 {
        const SHOWN: &str = "the changed rows the report shows";
        let each: usize = cols.iter().map(|c| c.held.len()).sum();
        let mut held: Vec<usize> = alloc::sized(each + pa.len() - npairs, SHOWN)?;
        for c in &cols {
            held.extend_from_slice(&c.held);
        }
        // A repeated key's pair may differ in no column: one file has the row
        // once more.
        held.extend(npairs..pa.len());
        held.sort_unstable();
        held.dedup();
        let mut least = Least::new(cap.saturating_add(1), SHOWN);
        let mut key = |p: &usize, out: &mut Vec<u8>| pair_key(p, out);
        for p in held {
            least.offer(p, &mut key)?;
        }
        keep = report_room.chosen(least, &mut key)?;
    } else {
        for (w, &word) in any.iter().enumerate() {
            let mut bits = word;
            while bits != 0 && keep.len() <= cap {
                let bit = bits.trailing_zeros() as usize;
                alloc::push(&mut keep, w * 64 + bit, "the changed rows the report shows")?;
                bits &= bits - 1;
            }
        }
    }
    report_room.list(&a_keys, key_size, keep.iter().map(|&p| pa[p] as usize), opt)?;
    // Every list that chose is counted. An export's changed cells are still to
    // be: refused now, the run would name a budget that they are refused under.
    if !exporting {
        report_room.check(opt)?;
    }

    // --- the export -------------------------------------------------------
    if let Some((added_list, removed_list)) = &export_lists {
        *stage = Stage::Export;
        // Which pairs changed is known only now, after every column.
        let mut changed_found: Vec<usize> =
            alloc::sized(changed_total as usize, "the changed pairs")?;
        for (w, &word) in any.iter().enumerate() {
            let mut bits = word;
            while bits != 0 {
                changed_found.push(w * 64 + bits.trailing_zeros() as usize);
                bits &= bits - 1;
            }
        }
        // The columns kept go before the list is made, if they do not fit
        // beside it.
        let a_row = |p: usize| pair_a[p] as usize;
        if report_room.budget.is_some() && report_room.keeps() {
            report_room.make_room(
                Listed::before(&changed_found, &a_keys, key_size, a_row),
                let_go,
            );
        }
        let changed_list = Listed::new(changed_found, &a_keys, a_row, opt)?;
        report_room.copied_once(changed_list.ordering);
        report_room.add(0, changed_list.bytes(), let_go);
        // Each column's cells at the changed pairs, out of the column as the
        // first pass kept it, or read again where there was no room to keep it:
        // on as many lanes as the first pass had, or as a stated budget has
        // room for beside the cells.
        let gathered = |c: usize| -> Result<Sides> {
            let kept = stashed.get(c).and_then(|slot| {
                let mut slot = slot.lock().unwrap_or_else(|e| e.into_inner());
                std::mem::take(&mut *slot).pop()
            });
            let (a_col, b_col) = match kept {
                Some(pair) => pair,
                None => read_pair(c)?,
            };
            let (a, once) = changed_list.cells(&a_col, |p| pa[p] as usize, opt)?;
            let (b, twice) = changed_list.cells(&b_col, |p| pb[p] as usize, opt)?;
            report_room.copied_once(once.max(twice));
            // Past the budget the rest is counted and not kept, and the run
            // refused with a budget that holds it all.
            let cells = cells_bytes(&a).saturating_add(cells_bytes(&b));
            let fits = report_room.add(0, cells, let_go);
            Ok(if fits { (a, b) } else { Sides::default() })
        };
        let sides: Vec<Sides> = if changed_list.found.is_empty() {
            listed(nc, (0..nc).map(|_| Sides::default()))?
        } else {
            let pairs = changed_list.found.len() as u64;
            let most = |c: &ColOut| {
                let text = c.longest.saturating_mul(2 * pairs).min(c.written);
                text.saturating_add(16 * pairs)
            };
            // Under a heap limit, as many of the kept columns at once as it has
            // ample room for.
            let lanes = match memory::headroom() {
                Some(room) if report_room.keeps() => {
                    lanes.min(gather_in_room(room, cols.iter().map(most)))
                }
                _ => lanes,
            };
            let lanes = report_room.gather_lanes(lanes, cols.iter().map(most), let_go);
            on_lanes(nc, lanes, |at| at, gathered)?
        };
        report_room.check(opt)?;
        phases.mark("export cells");

        let dir = ExportDir::of(opt)?;
        let row = ExportHeader::row(&opt.key, compared);
        let added_cols: Vec<&Cells> = listed(nc, cols.iter().map(|c| &c.export_added))?;
        added_list.write(&dir, "added.csv", row, &added_cols, threads)?;
        let removed_cols: Vec<&Cells> = listed(nc, cols.iter().map(|c| &c.export_removed))?;
        removed_list.write(&dir, "removed.csv", row, &removed_cols, threads)?;
        let changed_cols: Vec<&Cells> = listed(2 * nc, sides.iter().flat_map(|(a, b)| [a, b]))?;
        let changed = ExportHeader::changed(&opt.key, compared);
        changed_list.write(&dir, "changed.csv", changed, &changed_cols, threads)?;
        phases.mark("export write");
    }
    drop(export_lists);
    for c in &mut cols {
        c.export_added = Cells::default();
        c.export_removed = Cells::default();
    }

    // --- the report -------------------------------------------------------
    *stage = Stage::Report;
    // Every list below is sized before it is filled and every value is
    // checked: these are the report's rows, up to `cap + 1` a section, and at
    // a heap limit the last of them is where the ceiling is met.
    // Nothing is decoded when the caller asked for no rows. The counts above are
    // already final -- `changed_total` is the population count of the mismatch
    // mask, not the length of anything kept -- so this only drops what a report
    // would have shown.
    //
    // The lists are held packed, as sortmerge holds its own: a row's cells
    // are copied into one buffer of text, not made a heap string each. Each
    // list's key order is found from its keys first and its rows are held
    // in that order, so the list is made once, sized from the cells it is
    // made of, and never copied to sort it.
    let keep: &[usize] = if opt.row_lists { &keep } else { &[] };
    // The keys of the rows at `rows` of one side, a column each.
    let keys_of = |s: &KeySide<'_>, rows: &mut dyn ExactSizeIterator<Item = usize>| {
        let rows: Vec<usize> = {
            let mut all = alloc::sized(rows.len(), REPORT_KEY)?;
            all.extend(rows);
            all
        };
        s.col[..key_size]
            .iter()
            .map(|col| cells_at(col, rows.iter().copied(), opt, REPORT_KEY))
            .collect::<Result<Vec<Cells>>>()
    };
    let text_of = |cells: &mut dyn Iterator<Item = &Cells>| cells.map(|c| c.text.len()).sum();
    let mut changed = ReportList::changed(cap, key_size);
    {
        let keys = keys_of(&a_keys, &mut keep.iter().map(|&p| pair_a[p] as usize))?;
        changed.reserve(keep.len(), text_of(&mut keys.iter()));
        // Each row's differing cells, found in pair order: each column's
        // held pairs are in that order too, and every changed pair the report
        // shows where the column differs is among them, so a cursor a column
        // finds them all in one pass. A cell is its column and its place in
        // that column's held pairs.
        const DIFFS: &str = "the changed cells the report shows";
        let mut at = alloc::filled(0usize, cols.len(), DIFFS)?;
        let mut cells: Vec<(u32, u32)> = Vec::new();
        let mut ends: Vec<usize> = alloc::sized(keep.len() + 1, DIFFS)?;
        ends.push(0);
        let mut text = 0;
        for &p in keep {
            for (c, out) in cols.iter().enumerate() {
                let j = &mut at[c];
                while *j < out.held.len() && out.held[*j] < p {
                    *j += 1;
                }
                if *j < out.held.len() && out.held[*j] == p {
                    alloc::push(&mut cells, (c as u32, *j as u32), DIFFS)?;
                    let len = |side: &Cells| side.get(*j).map_or(0, <[u8]>::len);
                    text += len(&out.held_a) + len(&out.held_b);
                }
            }
            ends.push(cells.len());
        }
        changed.reserve_diffs(cells.len(), text);
        for i in ordered(keep.len(), "the changed rows the report shows", |i, j| {
            by_key(&keys, i, j)
        })? {
            let i = i as usize;
            let diffs = cells[ends[i]..ends[i + 1]].iter().map(|&(c, j)| {
                let (out, j) = (&cols[c as usize], j as usize);
                (c as usize, out.held_a.text(j), out.held_b.text(j))
            });
            changed.hold_changed_cells(keys.iter().map(|k| k.text(i)), diffs)?;
        }
    }
    changed.set_total(changed_total);
    for out in &mut cols {
        out.held = Vec::new();
        out.held_a = Cells::default();
        out.held_b = Cells::default();
    }

    const NONE: &[i32] = &[];
    let (keep_added, keep_removed) = if opt.row_lists {
        (added.held.as_slice(), removed.held.as_slice())
    } else {
        (NONE, NONE)
    };
    // An added or removed row whole: its key, then each compared column's
    // cell, which `cols` holds for these rows in this order.
    let mut full_rows = |s: &KeySide<'_>, held: &[i32], from_b: bool| -> Result<ReportList> {
        let what = if from_b { ADDED } else { REMOVED };
        let mut list = ReportList::new(cap, false, what, key_size + nc);
        let keys = keys_of(s, &mut held.iter().map(|&r| r as usize))?;
        fn vals(c: &ColOut, from_b: bool) -> &Cells {
            if from_b {
                &c.added_vals
            } else {
                &c.removed_vals
            }
        }
        let text = text_of(&mut keys.iter()) + text_of(&mut cols.iter().map(|c| vals(c, from_b)));
        list.reserve(held.len(), text);
        for i in ordered(held.len(), what[0], |i, j| by_key(&keys, i, j))? {
            let i = i as usize;
            let values = cols.iter().map(|c| vals(c, from_b).text(i));
            list.hold_cells(keys.iter().map(|k| k.text(i)).chain(values))?;
        }
        for c in cols.iter_mut() {
            if from_b {
                c.added_vals = Cells::default();
            } else {
                c.removed_vals = Cells::default();
            }
        }
        Ok(list)
    };
    let mut added_rows = full_rows(&b_keys, keep_added, true)?;
    let mut removed_rows = full_rows(&a_keys, keep_removed, false)?;
    added_rows.set_total(added.total);
    removed_rows.set_total(removed.total);
    let lists = [changed, added_rows, removed_rows];
    // The rest of the run keeps the columns' names and tallies.
    drop(cols);

    let dup_section = |s: &KeySide<'_>, ix: &Index, shown: &[u32]| -> Result<Section> {
        let more = |i: u32| ix.extra[shown[i as usize] as usize];
        let keys = keys_of(s, &mut shown.iter().map(|&row| row as usize))?;
        let order = ordered(shown.len(), REPEATED, |i, j| {
            (more(j).cmp(&more(i))).then_with(|| by_key(&keys, i, j))
        })?;
        drop(keys);
        let mut cols_out = opt.key.clone();
        cols_out.push("count".to_string());
        let mut rows = alloc::sized(shown.len(), REPEATED)?;
        for i in order {
            let mut row = alloc::sized(key_size + 1, REPEATED)?;
            for col in &s.col[..key_size] {
                let cell = col.at(shown[i as usize] as usize);
                row.push(Cell::Value(value_checked(cell, opt, REPORT_KEY)?));
            }
            row.push(Cell::Count(1 + i64::from(more(i))));
            rows.push(row);
        }
        Ok(Section {
            cols: cols_out,
            rows,
            truncated: ix.dup_keys > cap as i64,
        })
    };
    let empty_dups = || {
        let mut cols_out = opt.key.clone();
        cols_out.push("count".to_string());
        Section::capped(cols_out, Vec::new(), cap)
    };
    let (dup_a, dup_b) = if opt.row_lists {
        (
            dup_section(&a_keys, &ai, &a_shown)?,
            dup_section(&b_keys, &bi, &b_shown)?,
        )
    } else {
        (empty_dups(), empty_dups())
    };

    let counts = Counts {
        a_rows: ai.rows,
        b_rows: bi.rows,
        a_keys: ai.unique,
        b_keys: bi.unique,
        matched: matched as i64,
        unchanged: matched as i64 - changed_total,
        changed: changed_total,
        added: added.total,
        removed: removed.total,
        a_dup_keys: ai.dup_keys,
        a_dup_rows: ai.dup_rows,
        b_dup_keys: bi.dup_keys,
        b_dup_rows: bi.dup_rows,
        changed_dup_keys: differing.len() as i64,
    };

    let packed = PackedReport::new(counts, columns, lists, &opt.key, &resolved.compared)?;
    phases.mark("assemble");
    let meta = resolved.meta(&opt.key, a_meta.names.len(), b_meta.names.len())?;
    packed_result(meta, packed, dup_a, dup_b, opt, want_packed)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// While a column's cells are written out they take no more past their text
    /// than they are counted at: past that, a run held more than its budget.
    #[test]
    fn cells_grow_by_no_more_than_they_count() {
        let opt = Options::with_key(["k"]);
        for long in [1, 30, 5_000, 100_000] {
            let text = vec![b'x'; long];
            let cell = Look {
                bytes: &text,
                null: false,
                kind: None,
            };
            let mut cells = Cells::with_room(0, REPORT_CELL).unwrap();
            let mut past = 0;
            while cells.text.len() < 3 << 20 {
                cells.push(cell, &opt).unwrap();
                let counted = memory_sixteenths(cells.text.len() as u64, KEPT_16);
                past = past.max((cells.text.capacity() as u64).saturating_sub(counted));
            }
            // A few of them, or a few KB, are not in it.
            assert!(
                past <= (alloc::BY_A_QUARTER + long) as u64,
                "{long}: {past}"
            );
        }
    }

    #[test]
    fn the_costliest_columns_go_at_once_while_half_the_room_holds_them() {
        // Taken costliest first, whatever order they are listed in.
        assert_eq!(lanes_in_room(100, &[40, 20, 10, 5]), 1);
        assert_eq!(lanes_in_room(120, &[40, 20, 10, 5]), 2);
        assert_eq!(lanes_in_room(140, &[40, 20, 10, 5]), 3);
        assert_eq!(lanes_in_room(1000, &[40, 20, 10, 5]), 4);
        // One goes whatever the room: refusing is the allocation's to do.
        assert_eq!(lanes_in_room(0, &[40, 10]), 1);
        assert_eq!(lanes_in_room(10, &[]), 1);
        assert_eq!(lanes_in_room(u64::MAX, &[u64::MAX, u64::MAX]), 1);
    }

    #[test]
    fn the_need_counts_the_costliest_columns_in_flight_or_the_report() {
        let need = Need {
            held: 100,
            before: 0,
            threads: 0,
            report: 30,
            costs: vec![40, 20, 10, 5],
            each: Vec::new(),
            row: [0; 2],
            key: 0,
        };
        assert_eq!(need.at(1), 140);
        assert_eq!(need.at(2), 160);
        assert_eq!(need.at(4), 175);
        assert_eq!(need.at(9), 175);
        // No fewer than one column, and the report's rows when they are more.
        assert_eq!(need.at(0), 140);
        let report = Need {
            held: 100,
            before: 0,
            threads: 0,
            report: 70,
            costs: vec![40, 20],
            each: Vec::new(),
            row: [0; 2],
            key: 0,
        };
        assert_eq!(report.at(1), 170);
        assert_eq!(report.at(2), 170);
        // Or what was there before a column was read, where that is the most.
        let before = Need {
            before: 200,
            ..report
        };
        assert_eq!(before.at(1), 200);
        // As many columns as the room holds, up to the most asked, one always.
        assert_eq!(need.lanes_in(160, 8), 2);
        assert_eq!(need.lanes_in(1000, 3), 3);
        assert_eq!(need.lanes_in(0, 8), 1);
        assert_eq!(need.lanes_in(1000, 0), 1);
    }

    /// The figures a run plans its arenas on are the command line's of the
    /// same file.
    #[test]
    fn a_footer_s_figures_are_the_command_line_s() {
        use crate::gendata::{Compression, Format, generate_as};
        let dir = std::env::temp_dir().join(format!("compara-figures-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (a, b) = (dir.join("a.parquet"), dir.join("b.parquet"));
        generate_as(20_000, &a, &b, 7, Format::Parquet, Compression::Zstd).unwrap();
        for path in [&a, &b] {
            let data = std::fs::read(path).unwrap();
            let fm = parquet::read_file_meta(&data, "a file").unwrap();
            let ours = figures(&parquet::read_meta(&fm).unwrap());
            assert_eq!(Ok(ours), memory::input(&path.to_string_lossy()));
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A room with nothing in it.
    fn bare() -> ReportRoom {
        let none = || std::sync::atomic::AtomicU64::new(0);
        ReportRoom {
            budget: None,
            base: 0,
            report: 0,
            threads: 0,
            plan: 0,
            kept: none(),
            in_flight: 0,
            column: 0,
            flying: Mutex::default(),
            landed: Default::default(),
            cells: none(),
            changed: none(),
            copy: none(),
            copied: none(),
            choosing: 0,
            chose: none(),
            lists: 0,
            keys: Default::default(),
            most_keys: Default::default(),
            repeated: 0,
            fixed: 0,
            asked: Some(1),
            what: "the report's rows",
        }
    }

    /// Each thread counts an arena of its own only under a budget at least
    /// twice the planning estimate, where the command line gives it one;
    /// under any smaller budget, one shared, however far the budget is past
    /// what the run holds.
    #[test]
    fn threads_count_an_arena_each_only_where_the_plan_gives_them_one() {
        let plan = 538 << 20;
        let room = ReportRoom {
            budget: Some(240 << 20),
            base: 150 << 20,
            threads: 16,
            plan,
            what: "the export's rows",
            ..bare()
        };
        let threads = |budget: u64| room.need_at(budget, 0, 0, 0) - (150 << 20);
        for budget in [0, 200 << 20, 240 << 20, 2 * plan - 1] {
            assert_eq!(
                threads(budget),
                16 * memory::need::THREAD_SHARED,
                "{budget}"
            );
        }
        assert_eq!(threads(2 * plan), 16 * memory::need::THREAD);
    }

    #[test]
    fn a_report_past_a_stated_budget_is_refused_naming_one_that_holds_it() {
        let mut opt = Options::with_key(["id"]);
        opt.memory = Some(20 << 20);
        let room = |budget| ReportRoom {
            budget,
            base: 10 << 20,
            threads: 1,
            // Planned at 14 MB, so a budget of 28 MB or more gives the thread
            // an arena of its own.
            plan: 14 << 20,
            what: "the report's rows",
            ..bare()
        };
        // No budget stated: nothing is weighed.
        let free = room(None);
        for _ in 0..4 {
            assert!(free.add(1 << 30, 0, || ()));
        }
        assert!(free.check(&opt).is_ok());
        // A thread under one shared arena counts 0.5 MB, and 2 MB of cells
        // 5.25 MB: within 20 MB twice, not a third time; every column is
        // still counted.
        let tight = room(Some(20 << 20));
        assert!(tight.add(2 << 20, 0, || ()));
        assert!(tight.add(1 << 20, 0, || ()));
        assert!(!tight.add(2 << 20, 0, || ()));
        assert!(!tight.add(2 << 20, 0, || ()));
        let said = tight.check(&opt).unwrap_err().to_string();
        assert!(said.contains("more than the 20.0 MB budget"), "{said}");
        // 7 MB of cells count 18.4 MB, on the 10.5 MB the run holds: 29M,
        // where the thread would have an arena of its own (4 MB), so 33M.
        assert!(said.contains("`--memory 33M`"), "{said}");
        // The same counts in another order say the same.
        let other = room(Some(20 << 20));
        for cells in [2 << 20, 2 << 20, 1 << 20, 2 << 20] {
            other.add(cells, 0, || ());
        }
        assert_eq!(other.check(&opt).unwrap_err().to_string(), said);
    }

    /// What a run needs is the more of two moments: a column in flight beside
    /// the cells kept, or the report made of them. Under a stated budget a
    /// column waits for the room it takes, unless it is the only one.
    #[test]
    fn columns_go_at_once_where_the_budget_holds_them_beside_the_cells_kept() {
        let room = |budget: Option<u64>| ReportRoom {
            budget: budget.map(|mb| mb << 20),
            base: 10 << 20,
            report: 2 << 20,
            plan: 1 << 30,
            column: 16 << 20,
            what: "the report's rows",
            ..bare()
        };
        let need = |cells: u64, changed: u64| room(None).need_at(0, cells << 20, changed << 20, 0);
        assert_eq!(need(0, 0), 26 << 20);
        // 1.25 times 4 MB beside the column; 2.625 times 16 MB beside the rows.
        assert_eq!(need(4, 0), 31 << 20);
        assert_eq!(need(16, 0), 54 << 20);
        // The export's are gathered beside a column read again and the rows.
        assert_eq!(need(0, 8), 38 << 20);

        let tight = room(Some(60));
        let one = tight.turn(16 << 20);
        let two = tight.turn(16 << 20);
        assert!(tight.holds((32 + 18) << 20) && !tight.holds((32 + 19) << 20));
        drop(two);
        tight.add(16 << 20, 0, || ());
        // 20 MB of cells now: a second one would take 62 MB.
        assert!(!tight.holds(32 << 20));
        let went = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let _turn = tight.turn(16 << 20);
                went.store(true, AtomicOrdering::Relaxed);
            });
            std::thread::sleep(std::time::Duration::from_millis(20));
            assert!(!went.load(AtomicOrdering::Relaxed), "it did not wait");
            drop(one);
        });
        assert!(went.load(AtomicOrdering::Relaxed));
        assert_eq!(*tight.flying.lock().unwrap(), Flying::default());
        // Alone it goes, however little room there is; and none waits without
        // a budget.
        drop(room(Some(1)).turn(u64::MAX));
        let free = room(None);
        let _turns = [free.turn(1 << 40), free.turn(u64::MAX), free.turn(1 << 40)];
    }

    /// A list that chooses the report's rows waits for the room it takes beside
    /// the columns in flight, unless it is the only one; a column goes only
    /// where one list still has room beside it; and the largest of them counts
    /// while the last column is compared, not once the report is made.
    #[test]
    fn a_list_chooses_beside_others_where_the_budget_holds_them() {
        let tight = ReportRoom {
            budget: Some(60 << 20),
            base: 10 << 20,
            report: 2 << 20,
            plan: 1 << 30,
            column: 16 << 20,
            choosing: 10 << 20,
            ..bare()
        };
        let waits = |other: &(dyn Fn() + Sync), then: &mut dyn FnMut()| {
            let went = std::sync::atomic::AtomicBool::new(false);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    other();
                    went.store(true, AtomicOrdering::Relaxed);
                });
                std::thread::sleep(std::time::Duration::from_millis(20));
                assert!(!went.load(AtomicOrdering::Relaxed), "it did not wait");
                then();
            });
        };
        let mut one = Some(tight.turn(16 << 20));
        let _two = tight.turn(16 << 20);
        // 42 MB, and 10 for a list: no room for a third column of 9.
        waits(&|| drop(tight.turn(9 << 20)), &mut || one = None);
        let _again = tight.turn(16 << 20);
        let mut first = Some(tight.choose());
        waits(&|| drop(tight.choose()), &mut || first = None);
        assert_eq!(tight.flying.lock().unwrap().choosing, 0);

        let before = tight.need_at(0, 0, 0, 0);
        tight.chose.store(7 << 20, AtomicOrdering::Relaxed);
        assert_eq!(tight.need_at(0, 0, 0, 0), before + (7 << 20));
        let told = 16 << 20;
        assert_eq!(tight.need_at(0, told, 0, 0), 54 << 20);

        // Alone it goes, however little room there is, and without a budget
        // none waits.
        let small = ReportRoom {
            budget: Some(1),
            choosing: u64::MAX,
            ..bare()
        };
        drop(small.choose());
        let free = ReportRoom {
            choosing: u64::MAX,
            ..bare()
        };
        let _all = [free.choose(), free.choose(), free.choose()];
    }

    /// A cell of any bytes is written as [`text_of`] reads it, normalised, and
    /// in no more than [`text_most`] says.
    #[test]
    fn a_cell_is_written_as_it_reads_and_no_longer_than_counted() {
        let mut opt = Options::with_key(["id"]);
        // ASCII, characters of two to four bytes, two that lowercase to more,
        // and bytes that are no UTF-8, whole characters among them or not.
        const PARTS: [&[u8]; 10] = [
            b"aZ ",
            b"\xC3\x89",
            "\u{130}".as_bytes(),
            "\u{23A}".as_bytes(),
            "\u{20AC}".as_bytes(),
            b"\xF0\x9F\x98\x80",
            b"\xFF",
            b"\xE2\x82",
            b"\xF0\x9F\x98",
            b"\x80",
        ];
        let mut state = 1u32;
        for i in 0..20_000 {
            (opt.ignore_case, opt.trim) = (i % 2 == 0, i % 3 == 0);
            let bytes: Vec<u8> = (0..i % 9)
                .flat_map(|_| {
                    state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                    PARTS[(state >> 16) as usize % PARTS.len()]
                })
                .copied()
                .collect();
            let cell = Look {
                bytes: &bytes,
                null: false,
                kind: None,
            };
            let mut out = Vec::new();
            let there = render(cell, &opt, &mut out, "a cell").unwrap();
            assert_eq!(
                there.then(|| String::from_utf8(out.clone()).unwrap()),
                value_of(cell, &opt)
            );
            assert!(out.len() as u64 <= text_most(&bytes, &opt), "{bytes:?}");
        }
    }

    /// The columns an export keeps from the first pass are held where the cells
    /// fit beside them, and let go where the cells need their room; the budget
    /// a refusal names is without them.
    #[test]
    fn an_export_s_kept_columns_are_let_go_for_its_cells() {
        let budget = 100u64 << 20;
        let room = |kept: u64| ReportRoom {
            budget: Some(budget),
            base: 10 << 20,
            plan: 1 << 40,
            kept: std::sync::atomic::AtomicU64::new(kept),
            in_flight: EXPORT_IN_FLIGHT as u64,
            column: 2 << 20,
            what: "the export's rows",
            ..bare()
        };
        // None kept: the last column compared, one read again, or blocks as
        // large as the cells they are written from, and no more than are in
        // flight at once.
        let none = |changed: u64| room(0).need_at(budget, 0, changed, 0) - (10 << 20);
        assert_eq!(none(0), 2 << 20);
        assert_eq!(none(1 << 20), (20 << 20) / 16 + (2 << 20));
        assert_eq!(none(64 << 20), (80 << 20) + EXPORT_IN_FLIGHT as u64);
        // Kept, they are there beside a column in flight, and gone by the
        // write, where their room holds the blocks.
        let kept = room(32 << 20);
        assert_eq!(kept.need_at(budget, 0, 32 << 20, 32 << 20), 84 << 20);
        let gone = std::cell::Cell::new(0);
        let let_go = || gone.set(gone.get() + 1);
        assert!(kept.add(0, 32 << 20, let_go) && kept.keeps());
        // 32 MB more do not fit beside them, and do without them.
        assert!(kept.add(0, 24 << 20, let_go) && !kept.keeps());
        assert_eq!(gone.get(), 1);
        assert!(!kept.add(0, 32 << 20, let_go));
        assert_eq!(gone.get(), 1);
        let mut opt = Options::with_key(["id"]);
        opt.memory = Some(budget);
        let least = kept.need_at(0, 0, 88 << 20, 0).div_ceil(1 << 20);
        let said = kept.check(&opt).unwrap_err().to_string();
        assert!(said.contains(&format!("`--memory {least}M`")), "{said}");
        // Weighed at the most the cells can be before they are gathered.
        let kept = room(32 << 20);
        assert_eq!(kept.gather_lanes(4, [8 << 20; 4].into_iter(), let_go), 2);
        assert!(kept.keeps());
        assert_eq!(kept.gather_lanes(4, [16 << 20; 4].into_iter(), let_go), 1);
        assert!(!kept.keeps() && gone.get() == 2);
    }

    /// Under a heap limit too: one lane near it, and all of them where there
    /// is ample room, which a container's limit mostly leaves.
    #[test]
    fn an_export_s_cells_are_gathered_on_the_lanes_a_heap_limit_has_room_for() {
        // Four columns of 4 MB of cells: 20 MB kept, and 8 MB for a lane, in
        // half the room.
        for (room, held) in [
            (0u64, 1),
            (40, 1),
            (71, 1),
            (72, 2),
            (88, 3),
            (104, 4),
            (14 << 10, 893),
        ] {
            let lanes = gather_in_room(room << 20, [4 << 20; 4].into_iter());
            assert_eq!(lanes, held, "{room} MB");
        }
        assert_eq!(gather_in_room(u64::MAX, [u64::MAX; 2].into_iter()), 1);
        assert_eq!(gather_in_room(0, std::iter::empty()), 1);
    }

    /// The cells of an export's changed rows are gathered from columns read
    /// again: one beside all of the cells is in the count, and more go at once
    /// only where a stated budget has room for them.
    #[test]
    fn an_export_s_cells_are_gathered_on_the_lanes_a_budget_has_room_for() {
        let room = |budget: Option<u64>| ReportRoom {
            budget,
            base: 10 << 20,
            plan: 1 << 40,
            column: 6 << 20,
            what: "the export's rows",
            ..bare()
        };
        assert_eq!(room(None).need_at(0, 0, 0, 0), (10 + 6) << 20);
        assert_eq!(room(None).need_at(0, 0, 16 << 20, 0), (10 + 20 + 6) << 20);
        // Four columns of 4 MB of cells: 36 MB with one lane, and 10 MB, the
        // column and its cells, for each one more.
        let lanes = |budget, most| room(budget).gather_lanes(most, [4 << 20; 4].into_iter(), || ());
        for (budget, held) in [
            (1u64, 1),
            (36, 1),
            (45, 1),
            (46, 2),
            (65, 3),
            (66, 4),
            (900, 8),
        ] {
            assert_eq!(lanes(Some(budget << 20), 8), held, "{budget} MB");
        }
        assert_eq!(lanes(Some(900 << 20), 3), 3);
        assert_eq!(lanes(None, 8), 8);
    }

    /// Two entries have one id exactly where their values are one, by what
    /// `--trim` and `--ignore-case` leave of them: of two files always, and of
    /// one file with `every`. Both dictionaries have entries that repeat, as
    /// the chunks of a column do.
    #[test]
    fn two_dictionaries_ids_tell_their_values_apart() {
        let dictionary = |values: &[String]| {
            let mut c = parquet::Column {
                dictionary: true,
                dict: Vec::new(),
                index: Vec::new(),
                values: Vec::new(),
                owned: b"-".to_vec(),
                words: None,
            };
            for v in values {
                c.dict
                    .push(parquet::Slice::at(c.owned.len() as u64, v.len() as u32));
                c.owned.extend_from_slice(v.as_bytes());
            }
            Col::new(c, &[], None)
        };
        let values = |n: usize, from: usize, of: usize| -> Vec<String> {
            let value = |i: usize| match (from + i * 7) % of {
                0 => String::new(),
                v if i % 3 == 0 => format!(" Straße {v}"),
                v => format!("STRASSE {v}").replace("SS", if i % 2 == 0 { "ß" } else { "SS" }),
            };
            (0..n).map(value).collect()
        };
        for (trim, ignore_case) in [(false, false), (true, false), (false, true), (true, true)] {
            let mut opt = Options::with_key(["k"]);
            (opt.trim, opt.ignore_case) = (trim, ignore_case);
            let read = |v: &String| match ignore_case {
                true => normal::of(v.as_bytes(), &opt).to_ascii_lowercase(),
                false => normal::of(v.as_bytes(), &opt).to_vec(),
            };
            for (a, b) in [
                (values(40, 0, 23), values(90, 11, 60)),
                (values(90, 11, 60), values(40, 0, 23)),
                (values(50, 0, 31), values(50, 0, 31)),
                (values(0, 0, 1), values(9, 0, 5)),
            ] {
                let (a_col, b_col) = (dictionary(&a), dictionary(&b));
                for every in [false, true] {
                    let (of_a, of_b) = shared_ids(&a_col, &b_col, every, &opt).expect("ids");
                    let all = |values: &[String], ids: &[i32]| -> Vec<(Vec<u8>, i32)> {
                        values.iter().map(&read).zip(ids.iter().copied()).collect()
                    };
                    let (a, b) = (all(&a, &of_a), all(&b, &of_b));
                    let told = |xs: &[(Vec<u8>, i32)], ys: &[(Vec<u8>, i32)]| {
                        for (x, y) in xs.iter().flat_map(|x| ys.iter().map(move |y| (x, y))) {
                            assert_eq!(x.0 == y.0, x.1 == y.1, "{x:?} {y:?}, {every}");
                        }
                    };
                    told(&a, &b);
                    for one in [&a, &b] {
                        if every {
                            told(one, one);
                        }
                        assert!(one.iter().all(|(v, id)| v.is_empty() == (*id == -1)));
                    }
                }
            }
        }
    }

    #[test]
    fn the_id_table_estimate_covers_the_table_ids_reserves() {
        for n in [
            1usize,
            7,
            8,
            100,
            4_999,
            52_841,
            80_336,
            114_688,
            114_689,
            1 << 20,
        ] {
            let mut m: HashMap<&[u8], i32, BuildHasherDefault<FoldHasher>> = HashMap::default();
            m.try_reserve(n).unwrap();
            // A table holds at most seven eighths of its buckets.
            let buckets = (m.capacity() as u64 * 8).div_ceil(7);
            let entry = size_of::<(&[u8], i32)>() as u64 + 1;
            assert!(
                id_table_bytes(n as u64) >= buckets * entry,
                "{n}: {} < {} buckets",
                id_table_bytes(n as u64),
                buckets
            );
            assert!(id_table_bytes(n as u64) <= 4 * buckets * entry, "{n}");
        }
    }

    #[test]
    fn fold_word_is_fold_bytes_of_the_word() {
        let k = keyhash::from_seed(7);
        for (h, w) in [
            (k.start, [0u8; 8]),
            (1, [1, 2, 3, 4, 5, 6, 7, 8]),
            (u64::MAX, [0xff; 8]),
        ] {
            assert_eq!(fold_word(h, &w, k.mul), fold_bytes(h, &w, k.mul));
        }
    }

    #[test]
    fn tail_word_is_the_zero_padded_tail() {
        let buf: Vec<u8> = (0..40u32).map(|i| (0x21 + i * 7 % 200) as u8).collect();
        for n in 1..=buf.len() {
            let v = &buf[..n];
            let rem = n % 8;
            if rem == 0 {
                continue;
            }
            let mut padded = [0u8; 8];
            padded[..rem].copy_from_slice(&v[n - rem..]);
            assert_eq!(tail_word(v, rem), u64::from_le_bytes(padded), "length {n}");
        }
    }

    /// Cells differ as their values do, whichever form each side has them in and
    /// however long they are; an absent one and an empty one do not.
    #[test]
    fn cells_differ_in_any_form_as_their_values_do() {
        let long = "x".repeat(40);
        let mut values: Vec<Option<String>> = vec![None, Some(String::new())];
        for n in [1, 3, 7, 8, 9, 15, 16, 17, 40] {
            values.push(Some(long[..n].to_string()));
            for at in [0, n / 2, n - 1] {
                let mut other = long[..n].to_string();
                other.replace_range(at..at + 1, "y");
                values.push(Some(other));
            }
        }
        let text: String = values.iter().flatten().map(String::as_str).collect();
        let mut at = 0;
        let slices: Vec<_> = (values.iter())
            .map(|v| match v {
                None => parquet::Slice::null(),
                Some(v) => {
                    at += v.len();
                    parquet::Slice::at((at - v.len()) as u64, v.len() as u32)
                }
            })
            .collect();
        // A dictionary has no entry for a null, whose index is negative.
        let forms = [false, true].map(|dictionary| {
            let mut c = parquet::Column {
                dictionary,
                ..Default::default()
            };
            if dictionary {
                c.dict = slices.clone();
                c.index = (0..values.len() as i32).collect();
                c.index[0] = -1;
            } else {
                c.values = slices.clone();
            }
            Col::new(c, text.as_bytes(), None)
        });
        // Every value beside every other, and rows enough to fetch ahead.
        let n = values.len() as i32;
        let (xs, ys): (Vec<i32>, Vec<i32>) = (0..n * n).map(|i| (i / n, i % n)).unzip();
        let of = |row: i32| values[row as usize].as_deref().unwrap_or_default();
        let want: Vec<u8> = (xs.iter().zip(&ys))
            .map(|(&x, &y)| (of(x) != of(y)) as u8)
            .collect();
        for a in &forms {
            for b in &forms {
                let mut neq = vec![7; xs.len()];
                bytes_differ(a, &xs, b, &ys, &mut neq);
                assert_eq!(neq, want, "{} {}", a.c.dictionary, b.c.dictionary);
            }
        }
    }

    /// The word-at-a-time key compare agrees with slice equality at every
    /// length, for equal pairs and pairs differing in any one byte.
    #[test]
    fn bytes_eq_is_slice_equality() {
        let mut seed = 0x1234_5678_9abc_def1u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for n in 0..40usize {
            for _ in 0..200 {
                let p: Vec<u8> = (0..n).map(|_| (next() % 4) as u8 + b'a').collect();
                let mut q = p.clone();
                assert!(bytes_eq(&p, &q), "{p:?}");
                if n > 0 {
                    let at = (next() % n as u64) as usize;
                    q[at] = (next() % 4) as u8 + b'a';
                    assert_eq!(bytes_eq(&p, &q), p == q, "{p:?} {q:?}");
                }
                let longer = [p.as_slice(), b"a"].concat();
                assert!(!bytes_eq(&p, &longer));
            }
        }
    }

    /// Where `neq` holds a byte that is not zero, a byte at a time.
    fn nonzero_at(neq: &[u8], base: usize) -> Vec<usize> {
        (0..neq.len())
            .filter(|&i| neq[i] != 0)
            .map(|i| base + i)
            .collect()
    }

    fn scanned(neq: &[u8], base: usize) -> Vec<usize> {
        let mut hits = Vec::new();
        scan_mask(neq, base, |p| hits.push(p));
        hits
    }

    /// The mismatch scan reports every byte that is not zero, once and in
    /// order, as a walk a byte at a time does: at every length up to four of
    /// the widest register and past it, with one changed cell in every
    /// position, and at densities from none to all. The bytes end where an
    /// unreadable page begins, so a register read past them faults. A build
    /// for a vector unit (`-C target-cpu=x86-64-v3` or `-v4`) runs
    /// `vector_nonzero` here; a baseline build, the eight-byte and byte loops.
    #[test]
    fn scan_mask_finds_what_a_walk_a_byte_at_a_time_finds() {
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let base = 3 * BLOCK + 5;
        for n in (0..=4 * 64 + 9).chain([BLOCK - 1, BLOCK]) {
            let mut g = crate::guarded::Guarded::ending(&vec![0u8; n]);
            assert!(scanned(&g, base).is_empty(), "length {n}, all zero");
            // One changed cell in each position, of each kind of byte: the
            // AVX2 mask is the sign bit of a compare, so a byte with its own
            // top bit set is a case of its own.
            for at in 0..n {
                for v in [1u8, 0x7f, 0x80, 0xff] {
                    g.as_mut()[at] = v;
                    assert_eq!(scanned(&g, base), [base + at], "length {n}, {v:#x} at {at}");
                }
                g.as_mut()[at] = 0;
            }
            g.as_mut().fill(1);
            assert_eq!(
                scanned(&g, base),
                nonzero_at(&g, base),
                "length {n}, all set"
            );
            for one_in in [2u64, 7, 64, 300] {
                for b in g.as_mut().iter_mut() {
                    let r = next();
                    *b = if r.is_multiple_of(one_in) {
                        (r >> 32) as u8 | 1
                    } else {
                        0
                    };
                }
                assert_eq!(
                    scanned(&g, base),
                    nonzero_at(&g, base),
                    "length {n}, one in {one_in}: {:?}",
                    &g[..]
                );
            }
        }
    }

    /// The register the scan reads gives bit `j` for byte `at + j` not being
    /// zero: at every offset of the bytes, the last flush against an
    /// unreadable page, and for every byte value in every lane.
    #[cfg(all(
        target_arch = "x86_64",
        any(target_feature = "avx2", target_feature = "avx512bw")
    ))]
    #[test]
    fn vector_nonzero_is_the_mask_a_byte_at_a_time() {
        let mask = |neq: &[u8], at: usize| -> u64 {
            (0..MASK_WIDTH)
                .filter(|&j| neq[at + j] != 0)
                .fold(0, |m, j| m | 1 << j)
        };
        let n = 3 * MASK_WIDTH + 7;
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let bytes: Vec<u8> = (0..n)
            .map(|_| {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                if seed.is_multiple_of(3) {
                    (seed >> 40) as u8
                } else {
                    0
                }
            })
            .collect();
        let g = crate::guarded::Guarded::ending(&bytes);
        for at in 0..=n - MASK_WIDTH {
            assert_eq!(vector_nonzero(&g, at), mask(&g, at), "at {at}");
        }
        let mut g = crate::guarded::Guarded::ending(&[0u8; MASK_WIDTH]);
        assert_eq!(vector_nonzero(&g, 0), 0);
        for lane in 0..MASK_WIDTH {
            for v in 1..=255u8 {
                g.as_mut()[lane] = v;
                assert_eq!(vector_nonzero(&g, 0), 1 << lane, "{v:#x} in lane {lane}");
            }
            g.as_mut()[lane] = 0;
        }
    }
}
