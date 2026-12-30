//! The byte-level engine: map the file, index it in place, build no string for a
//! cell unless that cell reaches the report.
//!
//! Every other in-memory engine here reads a row into owned `String`s and hashes
//! one of them into a map. On twenty columns and a million rows that is twenty
//! million allocations, and all but the few thousand the report embeds are
//! thrown away. This engine keeps a field as an offset and a length into the
//! mapped bytes; hashing and comparison read those bytes in place, and only the
//! capped report sections are ever decoded.
//!
//! That is the same design as the Java `turbo` engine and the C, C++ and Zig
//! ports, and it exists here for a specific reason: Java `turbo` beats Rust
//! `native` by nearly six times on time and four on memory, which reads as a
//! language result and is not one. With both designs in one language the
//! comparison is honest.
//!
//! Three things are layered on that base, and each is worth a sentence:
//!
//! - **Three input formats.** CSV, newline-delimited JSON and Parquet all reduce
//!   to the same field word, so the two sides of a comparison need not be in the
//!   same format: a CSV export compares against the Parquet a warehouse emits.
//!   See [`text`] and [`parquet`].
//! - **Every core.** Each file is split at row boundaries, parsed and hashed in
//!   parallel, and inserted into its index in file order; the join then splits
//!   over contiguous ranges of A's keys. Ordering is preserved where it is
//!   load-bearing, so the answer does not depend on the thread count.
//! - **Normalisation where the bytes lie.** Two cells of the same bytes are the
//!   same under `--trim`, `--ignore-case` and a tolerance, and are told so
//!   first; a cell or a key that differs is read by [`crate::normal`], which
//!   makes a string only of one that `--ignore-case` changes past ASCII.
//!
//! Hashing and equality always read the same bytes by the same route — the
//! property whose absence produced two silently wrong answers in the Java port.

pub(crate) mod codec;
mod encoding;
mod field;
pub(crate) mod parquet;
mod repeats;
mod slab;
mod stops;
mod text;
mod thrift;

use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Write;
use std::ops::Range;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use field::{ABSENT, Field, MAX_FIELD_LEN, TOO_LONG, Widest, count_byte, count_lines, next_of1};
pub(crate) use field::{Scan, Wide};
use repeats::{Groups, Repeats};
use slab::{
    Dialect, Slab, push_checked, same_as_written, same_bytes, text_into_checked, text_of_checked,
};
use stops::{CsvText, Stops};
pub(crate) use text::refuse_non_text;
pub(crate) use text::{DELIMITERS, detect_delimiter, json_framed};
use text::{
    KeyBudget, LaterKeys, Names, RowParser, Runs, bare_span, csv_header, guard_span,
    json_array_row_starts, json_header, json_later_keys, json_row_indent, json_rows_match,
    json_rows_match_at, shared_tail, sniff_dialect,
};

use crate::alloc;
use crate::columns::{Resolved, Typed, resolve};
use crate::contract::{Cell, Counts, EngineResult, Section, Uneven, Val};
use crate::engine::Stage;
use crate::engine::in_order::{Most, by_row, made_in_order};
use crate::engine::key_order::KeyOrder;
use crate::engine::room::{self, Lists, ReportRoom};
use crate::engine::sortmerge::{
    ADDED, Capped as ReportList, Filling, PackedReport, REMOVED, RowList,
};
use crate::error::{Error, Result};
use crate::groups;
use crate::keyhash;
use crate::least::{self, CHOOSING_AT_ONCE, Gate, Least, most_at_once};
use crate::normal;
use crate::options::{Engine, Options};
use crate::parallel;
use crate::phases::Phases;
use crate::rowstore::Packed;
use crate::sections::{ExportDir, ExportHeader, csv_record, packed_result};

/// Below this there is nothing to divide: finding the chunk boundaries would
/// cost more than the parsing it splits.
const CHUNKING_THRESHOLD: usize = 4 << 20;

/// How many keys make the join worth splitting.
const JOIN_THRESHOLD: usize = 1 << 14;

/// How many rows ahead a table probe is started. Enough misses in flight to
/// cover the latency of one, and not so many that the lines are evicted before
/// the loop reaches them.
const PREFETCH_AHEAD: usize = 32;

/// Bytes a sweep reads between releases of what it has read, where it
/// releases them (`Slab::release_as_read`): about one call per millisecond of
/// a sweep thread, and at most this much read and still mapped per thread.
const RELEASE_STEP: usize = 8 << 20;

/// Proofs between the insertion's releases of its file, where it releases.
///
/// The sweep has released every row it read, and the insertion reads some
/// back: a key whose stored hash and check byte match an earlier key's is
/// proved against that row's bytes -- every repeated key, and the distinct
/// keys whose 40 stored bits collide, about 100 a side on 10M generated rows
/// (`check_of`).
/// A read maps a whole folio of the page cache, often a few hundred
/// kilobytes, so that many scattered reads would map most of the file back.
/// Releasing the file every so many proofs bounds that at about this many
/// folios; the call costs microseconds when little is mapped.
const PROOF_RELEASE: usize = 64;

/// B is counted in blocks of `1 << RELEASE_BLOCK_SHIFT` bytes: see `Releases`.
const RELEASE_BLOCK_SHIFT: u32 = 21;

/// The share of a block's rows still to be matched when the block is released,
/// as a divisor: a sixteenth. B's added rows are never matched, so a block
/// waiting for all of its rows would never be released where they are spread
/// through the file, as they are in every generated pair.
const RELEASE_SLACK: i32 = 16;

/// Keys per join chunk.
///
/// Sized in rows rather than in threads so that the chunk boundaries -- and so
/// which rows a capped section keeps -- are the same at any `--threads`. Small
/// enough that no single chunk can be the last thing four cores are waiting on:
/// at ten million keys this is a couple of hundred chunks of a few hundredths
/// of a second each.
const JOIN_CHUNK: usize = 1 << 16;

// ---------------------------------------------------------------------------
// One file, read into the representation the join works on
// ---------------------------------------------------------------------------

/// How a file's rows are addressed.
enum Rows {
    /// Text: a row is an offset into the mapping, re-parsed on demand. The index
    /// stores where a row starts rather than its fields, because an offset is
    /// eight bytes where the fields would be twenty times that, and re-parsing is
    /// cheap because the parser stops at the last needed column.
    Text {
        parser: RowParser,
        /// The same parser configured with the key columns alone, for the sweep.
        ///
        /// The sweep reads every row of the file and wants two things from each:
        /// its hash, which is computed from the key columns, and where the next
        /// row starts. It has never wanted the other seventeen, and packing them
        /// was most of what it cost -- a parser stops at the last column it was
        /// asked for, and asking for less makes the rest of the row a plain scan
        /// for the newline rather than a field-by-field walk.
        keys: RowParser,
        from: usize,
        /// The delimiter, where the key columns are the row's first fields,
        /// in order ([`RowParser::leading_fields`]).
        lead: Option<u8>,
    },
    /// Parquet: there is no row to re-read, so the fields are materialised once,
    /// row-major, and a row is an index into them.
    Columnar { fields: Vec<Field>, rows: usize },
}

/// One file: the bytes its fields point into, and how to get a row's fields.
struct Side {
    slab: Slab,
    rows: Rows,
    width: usize,
    stored: Stored,
    /// What both files' repeated keys may hold while the files are indexed,
    /// under a stated budget.
    dups: Option<Arc<DupRoom>>,
    /// Under a stated budget, the rows a text file's key index was planned
    /// for ([`TextRoom`]): its sweep takes room for no more ahead of them.
    planned: Option<u64>,
    /// The file a text was read from, for the sweep to name with a bad row.
    path: std::path::PathBuf,
}

/// Per compared column, what a side stores (a typed Parquet column renders one
/// canonical spelling of each value; text is just text), by runs of rows. One
/// run, except where a Parquet side was joined from files that do not store a
/// column alike: a cell is compared by what its own file stores.
struct Stored {
    /// How many columns there are.
    width: usize,
    /// The columns of the first run, then those of the next.
    typed: Vec<Typed>,
    /// The row each run after the first starts at.
    from: Vec<u64>,
}

impl Stored {
    fn new(width: usize, typed: impl Iterator<Item = Typed>) -> Result<Stored> {
        let mut first = alloc::sized(width, STORED)?;
        first.extend(typed);
        Ok(Stored {
            width,
            typed: first,
            from: Vec::new(),
        })
    }

    /// The rows from row `from` on, which come after those it has.
    fn run(&mut self, from: u64, typed: impl Iterator<Item = Typed> + Clone) -> Result<()> {
        let last = &self.typed[self.typed.len() - self.width..];
        if last.iter().copied().eq(typed.clone()) {
            return Ok(());
        }
        alloc::room(&mut self.typed, self.width, STORED)?;
        self.typed.extend(typed);
        alloc::push(&mut self.from, from, STORED)
    }

    /// Whether it depends on the row what a column is.
    fn by_row(&self) -> bool {
        !self.from.is_empty()
    }

    /// The columns of the row addressed by `at`. A side with one run has them
    /// for any address, a text side's byte offsets included.
    fn at(&self, at: u64) -> &[Typed] {
        let run = self.from.partition_point(|&from| from <= at);
        &self.typed[run * self.width..][..self.width]
    }
}

/// What a refused list of the columns' types says it was for.
const STORED: &str = "one type per column";

impl Side {
    /// The bytes this side holds of its file: a Parquet file's fields and
    /// decoded values, a spooled or decompressed text's bytes; nothing of a
    /// mapped text file.
    fn held(&self) -> u64 {
        let fields = match &self.rows {
            Rows::Text { .. } => 0,
            Rows::Columnar { fields, .. } => (fields.capacity() * size_of::<Field>()) as u64,
        };
        self.slab.held().saturating_add(fields)
    }

    /// The fields of the row addressed by `at` — a byte offset for a text file,
    /// a row number for a columnar one.
    fn fields_at(&self, at: u64, out: &mut [Field]) {
        match &self.rows {
            Rows::Text { parser, .. } => {
                let data = self.slab.data();
                parser.parse(data, at as usize, data.len(), out);
            }
            Rows::Columnar { fields, .. } => {
                let from = at as usize * self.width;
                out.copy_from_slice(&fields[from..from + self.width]);
            }
        }
    }

    /// The row parser, when rows are text and there is one.
    fn parser(&self) -> Option<&RowParser> {
        match &self.rows {
            Rows::Text { parser, .. } => Some(parser),
            Rows::Columnar { .. } => None,
        }
    }

    /// The key columns of that row, and nothing else.
    ///
    /// The whole row is eighteen more fields than a key comparison reads, and a
    /// parser stops at the last column it was asked for -- so asking for the two
    /// key columns turns the rest of the row into one scan for the newline
    /// instead of eighteen field boundaries packed into words nobody looks at.
    /// This is the same saving the sweep already takes, in the other half of the
    /// engine that only ever wanted a key.
    ///
    /// Fills `out[..key_size]` and leaves the rest of the buffer as it was:
    /// every caller reads the key columns alone.
    fn keys_at(&self, at: u64, key_size: usize, out: &mut [Field]) {
        match &self.rows {
            Rows::Text { keys, .. } => {
                let data = self.slab.data();
                keys.parse(data, at as usize, data.len(), out);
            }
            Rows::Columnar { fields, .. } => {
                let from = at as usize * self.width;
                out[..key_size].copy_from_slice(&fields[from..from + key_size]);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Values: raw bytes on the fast path, the shared functions on the slow one
// ---------------------------------------------------------------------------

/// Whether the options ask for anything the raw bytes cannot answer.
fn needs_normalising(opt: &Options) -> bool {
    normal::rewrites(opt) || opt.tolerance > 0.0
}

/// The field's bytes as the options leave them ([`normal::of`]).
#[inline]
fn normalised<'s>(slab: &'s Slab, f: Field, opt: &Options) -> Cow<'s, [u8]> {
    if field::is_escaped(f) {
        let decoded: Vec<u8> = slab.logical(f).collect();
        return normal::of(&decoded, opt).into_owned().into();
    }
    normal::of(slab.raw(f), opt)
}

/// [`normalised`] of a text cell read as JSON where it is one JSON object or
/// array, for a pair of JSON and CSV or Parquet: what it is compared with a
/// nested value and hashed as. Read as JSON before its case goes: an escape in
/// it names a letter that has one.
fn normalised_json<'s>(slab: &'s Slab, f: Field, opt: &Options) -> Cow<'s, [u8]> {
    if slab.is_nested(f) {
        return normalised(slab, f, opt);
    }
    let decoded: Cow<[u8]> = if field::is_escaped(f) {
        slab.logical(f).collect()
    } else {
        slab.raw(f).into()
    };
    match slab::bytes_as_json(normal::trimmed(&decoded, opt)) {
        Some(json) => normal::of(&json, opt).into_owned().into(),
        None => normalised(slab, f, opt),
    }
}

/// The field as the `Val` a report holds of it. It refuses rather than
/// aborting when there is no room.
fn value_checked(slab: &Slab, f: Field, opt: &Options, what: &str) -> Result<Val> {
    if f == ABSENT {
        return Ok(None);
    }
    let s = text_of_checked(slab, f, what)?;
    if s.is_empty() {
        return Ok(None);
    }
    if !normal::rewrites(opt) {
        return Ok(Some(s));
    }
    let trimmed = if opt.trim { s.trim() } else { s.as_str() };
    if trimmed.is_empty() {
        return Ok(None);
    }
    if opt.ignore_case {
        // `to_lowercase` allocates on its own and can grow the string, so it
        // gets its own checked buffer rather than being done in place.
        let lower = trimmed.to_lowercase();
        return alloc::val(Some(lower.as_str()), what);
    }
    if opt.trim {
        return alloc::val(Some(trimmed), what);
    }
    Ok(Some(s))
}

fn is_absent(slab: &Slab, f: Field, opt: &Options) -> bool {
    // Nothing but `--trim` empties a value.
    plain_absent(f) || (opt.trim && normalised(slab, f, opt).is_empty())
}

// Out of line, as the compiler kept it before the JSON reading of a text
// cell was added: inlined into `RowIndex::lookup`, its key check took 3.3M
// more instructions there than the 1.0M of its calls on the perf gate's
// 200k-row CSV pair (callgrind, one thread), +0.55% of the compare.
#[inline(never)]
fn same(a: &Slab, x: Field, b: &Slab, y: Field, opt: &Options) -> bool {
    if !normal::rewrites(opt) {
        // Fast path: `plain_absent` is the field-word check without what
        // `is_absent` asks of the options.
        let (xa, yb) = (plain_absent(x), plain_absent(y));
        if xa || yb {
            return xa && yb;
        }
        return same_bytes(a, x, b, y);
    }
    same_normalised(a, x, b, y, opt)
}

/// [`same`] with `--trim` or `--ignore-case`. Out of line, so that the fast
/// path above does not pay for the values this one may hold.
#[inline(never)]
fn same_normalised(a: &Slab, x: Field, b: &Slab, y: Field, opt: &Options) -> bool {
    same_as_written(a, x, b, y) || {
        let (p, q) = both_normalised(a, x, b, y, opt);
        normal::same(&p, &q, opt)
    }
}

/// The bytes the normalising route compares: as [`normalised`] reads each, but
/// a CSV or Parquet text cell against a nested JSON value read as JSON where
/// it is one (`slab::text_as_json`), as `same_bytes` reads it.
fn both_normalised<'s>(
    a: &'s Slab,
    x: Field,
    b: &'s Slab,
    y: Field,
    opt: &Options,
) -> (Cow<'s, [u8]>, Cow<'s, [u8]>) {
    let read = |s: &'s Slab, f: Field, other: &Slab, of: Field| {
        if s.dialect() != Dialect::Json && other.is_nested(of) {
            normalised_json(s, f, opt)
        } else {
            normalised(s, f, opt)
        }
    };
    (read(a, x, b, y), read(b, y, a, x))
}

/// Whether a field is absent, when nothing has to be normalised first.
///
/// The general `is_absent` may decode the value; with no normalising it is two
/// bit tests on the field word, and the join asks it three times per compared
/// cell -- once inside `same`, then twice more for the blanked and filled
/// counters, having thrown the first answer away.
#[inline]
fn plain_absent(f: Field) -> bool {
    !field::is_real(f) || field::len_of(f) == 0
}

/// `cell_differs` for the common case, with each side's absence already known.
/// Both absent is not a difference; exactly one is.
#[inline]
fn plain_differs(a: &Slab, x: Field, xa: bool, b: &Slab, y: Field, yb: bool) -> bool {
    if xa || yb {
        return xa != yb;
    }
    !same_bytes(a, x, b, y)
}

/// Whether two present cells, unequal as text, hold the same typed value.
fn same_value(kind: Typed, a: &Slab, x: Field, b: &Slab, y: Field) -> bool {
    fn bytes(slab: &Slab, f: Field) -> std::borrow::Cow<'_, [u8]> {
        if field::is_escaped(f) {
            slab.logical(f).collect::<Vec<u8>>().into()
        } else {
            slab.raw(f).into()
        }
    }
    kind.same_value(&bytes(a, x), &bytes(b, y))
}

/// Whether two cells of a column of `kind` differ under the options that
/// normalise, their bytes as written not the same ([`same_as_written`]).
#[inline(never)]
fn differs_normalised(kind: Typed, a: &Slab, x: Field, b: &Slab, y: Field, opt: &Options) -> bool {
    let (p, q) = both_normalised(a, x, b, y, opt);
    // Two numbers are asked for their distance where there is a tolerance.
    let by_value = match kind {
        Typed::Text => false,
        Typed::Number => opt.tolerance == 0.0,
        Typed::Instant => true,
    };
    !(by_value && kind.same_value(&p, &q)) && normal::differ(&p, &q, opt)
}

/// FNV-1a over eight bytes at a time.
///
/// A hash is internal — nothing outside this engine can see one — so the only
/// property it owes anyone is that the index build and the join probe compute
/// the same number for the same bytes. That is what lets the common path read a
/// word at a time: a key of twenty-six bytes costs four multiplies instead of
/// twenty-six, and the key hash is computed four times over at every row (both
/// files, indexed then probed), which made byte-at-a-time FNV about a billion
/// dependent multiply-xor steps of a ten-million-row run.
fn hash_bytes(bytes: &[u8], seed: u64, mul: u64) -> u64 {
    let mut h = seed;
    let mut chunks = bytes.as_chunks::<8>().0.iter();
    for chunk in &mut chunks {
        // Folded by a secret multiplier: see `keyhash`.
        h = keyhash::word(h, u64::from_le_bytes(*chunk), mul);
    }
    let rem = bytes.len() % 8;
    if rem != 0 {
        // The Parquet path's `tail_word`: the zero-padded tail from loads that
        // stay inside the bytes, rather than a copy of a run-time length --
        // a `memcpy` call per key column of every row of both files. It is the
        // word the escaped branch of `hash_field` assembles byte by byte.
        h = keyhash::word(h, keyhash::tail_word(bytes, rem), mul);
    }
    h
}

/// A hash of the bytes equality would compare, so the two cannot disagree.
///
/// In line, or each key column of each row of both files calls it: 1.5 to 4.4%
/// more instructions on the perf gate's pairs once the groups' rows
/// ([`repeats`]) are hashed with it too.
#[inline(always)]
fn hash_field(
    slab: &Slab,
    f: Field,
    opt: &Options,
    normalise: bool,
    json_text: bool,
    seed: u64,
    mul: u64,
) -> u64 {
    let mut h = seed;
    if plain_absent(f) {
        return keyhash::word(h, keyhash::ABSENT, mul);
    }
    // Hash exactly the bytes equality compares, by the same route, so the two
    // cannot disagree: the Java port shipped two silently wrong answers when a
    // field reached the hash by one path and the comparison by another.
    let mut len = 0u64;
    if normalise {
        let v = if json_text {
            normalised_json(slab, f, opt)
        } else {
            normalised(slab, f, opt)
        };
        return if v.is_empty() {
            keyhash::word(h, keyhash::ABSENT, mul)
        } else {
            normal::hash(&v, h, mul, opt)
        };
    } else if let Some((json, json_len)) = json_text
        .then(|| slab::hash_as_json(slab, f, h, mul))
        .flatten()
    {
        // A pair of JSON and CSV or Parquet: a text cell that is one JSON
        // object or array may equal a nested value, which is read past its
        // spacing, so it is hashed as read that way; see `same_bytes`.
        h = json;
        len = json_len;
    } else if !field::is_escaped(f) {
        // Nothing to unescape, so the bytes are the value and eight of them can
        // be taken at a time. See `hash_bytes`.
        //
        // The field word is asked directly rather than through `logical()`,
        // which answers the same question by building an iterator over the slab
        // -- the cost `same_bytes` used to pay, in the one function that runs
        // for every key column of every row of both files.
        let raw = slab.raw(f);
        h = hash_bytes(raw, h, mul);
        len = raw.len() as u64;
    } else {
        // Decoded, then folded by the same word-at-a-time loop as the branch
        // above. Folding the decoded bytes one at a time gave a different hash
        // for the same value, so a key a JSON writer escaped (`a\/b`, `\u0041`)
        // never found the same key written literally in the other file: the row
        // came out added and removed instead of matched.
        //
        // The words are assembled from the decoded bytes as they come, which
        // is `hash_bytes` over them without a buffer: a field may be megabytes.
        let (mut word, mut have) = (0u64, 0u32);
        for b in slab.logical(f) {
            word |= (b as u64) << (8 * have);
            have += 1;
            len += 1;
            if have == 8 {
                h = keyhash::word(h, word, mul);
                (word, have) = (0, 0);
            }
        }
        if have > 0 {
            h = keyhash::word(h, word, mul);
        }
    }
    keyhash::word(h, len, mul)
}

/// Each occupied slot's row becomes its key's position: the marks in `words`
/// before the row, which is `before` for the whole words and a popcount for the
/// rest.
///
/// That is one popcount per key, ten million of them at 10M rows, and a baseline
/// x86-64 build has no POPCNT instruction: `count_ones` becomes a dozen
/// instructions instead of one. So, as the row parse does for AVX2, the loop is
/// compiled a second time for POPCNT and chosen once per call where the CPU has
/// it -- every x86-64 CPU since 2008 does. A build for such a CPU compiles the
/// one loop.
fn rows_to_positions(part: &mut [u32], pos_mask: u32, words: &[u64], before: &[u32]) {
    #[cfg(all(target_arch = "x86_64", not(target_feature = "popcnt")))]
    if std::arch::is_x86_feature_detected!("popcnt") {
        // Safety: the CPU has POPCNT, which is all the copy assumes.
        return unsafe { rows_to_positions_popcnt(part, pos_mask, words, before) };
    }
    rows_to_positions_with(part, pos_mask, words, before)
}

/// [`rows_to_positions_with`] compiled for POPCNT.
///
/// # Safety
/// The CPU has POPCNT.
#[cfg(all(target_arch = "x86_64", not(target_feature = "popcnt")))]
#[target_feature(enable = "popcnt")]
unsafe fn rows_to_positions_popcnt(part: &mut [u32], pos_mask: u32, words: &[u64], before: &[u32]) {
    rows_to_positions_with(part, pos_mask, words, before)
}

#[inline(always)]
fn rows_to_positions_with(part: &mut [u32], pos_mask: u32, words: &[u64], before: &[u32]) {
    for word in part.iter_mut() {
        if *word != EMPTY_SLOT {
            let row = ((*word & pos_mask) - 1) as usize;
            let w = row >> 6;
            let below = words[w] & ((1u64 << (row & 63)) - 1);
            let position = (before[w] + below.count_ones()) as usize;
            *word = (*word & !pos_mask) | (position as u32 + 1);
        }
    }
}

/// [`key_hash`] for the common case, read straight off the mapped bytes: no
/// normalising option and no test hook, which the sweep asks once rather than
/// once a row. The same number by the same steps; `None` for an escaped key,
/// which goes through `key_hash` and its decoder.
///
/// With `JSON_TEXT`, also `None` for a key that may be a JSON object or array
/// (its first byte a bracket or space): `key_hash` hashes it as read as JSON.
#[inline(always)]
fn key_hash_plain<const JSON_TEXT: bool>(
    data: &[u8],
    keys: &[Field],
    k: keyhash::Keys,
) -> Option<u64> {
    let mut h = k.start;
    for &f in keys {
        if !field::is_real(f) || field::len_of(f) == 0 {
            h = keyhash::word(h, keyhash::ABSENT, k.mul);
            continue;
        }
        if field::is_escaped(f) {
            return None;
        }
        let (at, len) = (field::offset_of(f), field::len_of(f));
        if JSON_TEXT
            && matches!(
                data.get(at),
                Some(b'{' | b'[' | b' ' | b'\t' | b'\n' | b'\r')
            )
        {
            return None;
        }
        h = hash_bytes(data.get(at..at + len)?, h, k.mul);
        h = keyhash::word(h, len as u64, k.mul);
    }
    Some(h)
}

fn key_hash(slab: &Slab, fields: &[Field], key_size: usize, opt: &Options) -> u64 {
    let k = keyhash::keys();
    let mut h = k.start;
    // Hoisted from per-field: the options do not change mid-sweep.
    let normalise = normal::rewrites(opt);
    let json_text = slab.json_text();
    for f in &fields[..key_size] {
        h = hash_field(slab, *f, opt, normalise, json_text, h, k.mul);
    }
    match narrow_hash() {
        Some(mask) => {
            let x = ((h & mask) + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            x ^ (x >> 29)
        }
        None => h,
    }
}

/// The stored hash: the full hash's high half XOR its low half.
#[inline(always)]
fn fold(hash: u64) -> u32 {
    (hash ^ (hash >> 32)) as u32
}

/// Eight more bits of the full hash, kept beside the folded one for the
/// equality filter of the insertion and of the join's probe. The fold leaves the high half free -- for a
/// given fold, the high half can be anything -- so its top byte is
/// independent of the fold and rejects 255 in 256 of the keys whose folds
/// collide.
///
/// Those collisions grow with the square of the rows: among `n` distinct keys
/// about `n * n / 2^33` pairs share a 32-bit fold, 11,600 at 10M rows a side
/// and 1.16M at 100M. Each one used to be proved by reading both rows' keys
/// back from the file, at random; at 100M those reads were 21s and 50s of
/// the two insertions on a 15 GB host, where the pair (10 GB) and its
/// indexes (6 GB) no longer fit in memory together and every read went to
/// the disk. With the byte, 4,500 are left at 100M.
#[inline(always)]
fn check_of(hash: u64) -> u8 {
    (hash >> 56) as u8
}

/// `COMPARA_NARROW_HASH=<bits>` folds every key's hash into one of `1 << bits`
/// values, still spread over the table, so that different keys share a full
/// hash. It is how the tests reach the code that tells such keys apart, which
/// real 64-bit hashes reach about never. Read once.
fn narrow_hash() -> Option<u64> {
    static MASK: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();
    *MASK.get_or_init(|| {
        let bits: u32 = std::env::var("COMPARA_NARROW_HASH").ok()?.parse().ok()?;
        (bits < 64).then(|| (1u64 << bits) - 1)
    })
}

// ---------------------------------------------------------------------------
// The index
// ---------------------------------------------------------------------------

/// What a caller offers as a byte proof that a candidate row needs no parsing.
///
/// Both forms carry A's row from its start through the end of the last value
/// either file wants — **including the keys**, which is what lets the proof stand
/// in for the key comparison as well as the column comparison, and therefore run
/// before the mate is parsed at all. Where they differ is what makes the run a
/// whole number of values rather than a truncation of one.
#[derive(Clone, Copy)]
enum Proof<'b> {
    /// A column sits at a fixed offset, so the run has to end on a field
    /// boundary: `delimiter` or a newline. Without that, `12,3` would match a row
    /// opening `12,34`.
    Csv { bytes: &'b [u8], delimiter: u8 },
    /// A value is found by name and a name repeated in one object takes its last
    /// value, so the run ends one byte past the last value — its closing quote —
    /// and the mate's remaining bytes must name nothing this run tracks.
    Json { bytes: &'b [u8] },
}

/// How many failures in a row before the byte proof is only tried every
/// `PROOF_BACKOFF` rows. A power of two: the loop masks against it.
const PROOF_BACKOFF: usize = 64;

/// Where a row ends: the next row's start, or the end of the file.
///
/// Rows are inserted in the order they were swept and the sweep runs the chunks
/// in file order, so `row_at` ascends and row `n + 1` begins where row `n` stops.
fn row_end(ix: &RowIndex, row: i32, size: usize) -> usize {
    let next = row as usize + 1;
    if next < ix.row_at.len() {
        ix.row_at.get(next) as usize
    } else {
        size
    }
}

/// The fewest slots a region of a parallel insertion is given.
const MIN_REGION: usize = 64;

/// Whether the key index is built on every thread (`RowIndex::insert_parallel`).
/// Serial insertion measured faster than parallel (0.948x wall, -14% CPU at
/// 4 threads on 10M rows, CI A/B median of 7), so it is the default;
/// `COMPARA_PARALLEL_INSERT` set and not "0" opts back into the parallel
/// insertion.
fn parallel_insert(threads: usize) -> bool {
    if threads < 2 {
        return false;
    }
    std::env::var("COMPARA_PARALLEL_INSERT")
        .map(|v| !v.is_empty() && v != "0")
        .unwrap_or(false)
}

/// One region's outcome in a parallel insertion: repeated keys' counts and
/// values by their first row, the rows that repeated a key each under that
/// row ([`repeats::word`]), and whether the region filled past what its probe
/// can be trusted to end in.
#[derive(Default)]
struct Region {
    counts: HashMap<i32, u32>,
    dups: DupKeys,
    later: Vec<u64>,
    dup_keys: i64,
    dup_rows: i64,
    overfull: bool,
    /// A pair of rows whose hashes matched turned out to hold different keys:
    /// the region took one for the other, so its insertion is not the answer.
    unproven: bool,
}

/// Starts the fetch of `list[at]` from memory, if there is one, without waiting
/// for it.
#[inline]
fn fetch<T>(list: &[T], at: usize) {
    #[cfg(target_arch = "x86_64")]
    if let Some(soon) = list.get(at) {
        // Safety: the address is that of an element, and a prefetch has no
        // architectural effect in any case.
        unsafe {
            use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
            _mm_prefetch::<_MM_HINT_T0>(std::ptr::from_ref(soon).cast());
        }
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = (list, at);
}

/// Starts the fetch of `part[slot]`, as `RowIndex::prefetch` does for a whole
/// table.
#[inline]
fn prefetch_slot(part: &[u32], slot: usize) {
    // Checked where tests run with debug assertions: a prefetch shows
    // nothing a test could see.
    debug_assert!(slot < part.len());
    #[cfg(target_arch = "x86_64")]
    // Safety: the caller masks `slot` into `part`, and a prefetch has no
    // architectural effect in any case.
    unsafe {
        use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
        _mm_prefetch::<_MM_HINT_T0>(part.as_ptr().add(slot) as *const i8);
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = (part, slot);
}

/// Appends `parts` to `out`, in order, copying each on a thread of its own
/// into the room `out` already has for all of them, and releasing each as soon
/// as it is copied. Errs, `out` untouched, if that room is short or a copy
/// cannot finish.
fn append_in_parallel<T: Copy + Send>(out: &mut Vec<T>, parts: Vec<Vec<T>>) -> Result<()> {
    let adding: usize = parts.iter().map(Vec::len).sum();
    if out.capacity() - out.len() < adding {
        return Err(Error::new("no room to join the sweep's chunks"));
    }
    if parts.len() <= 1 {
        for part in parts {
            out.extend_from_slice(&part);
        }
        return Ok(());
    }
    let len = out.len();
    {
        let mut room = &mut out.spare_capacity_mut()[..adding];
        let mut tasks = Vec::with_capacity(parts.len());
        for part in parts {
            let (into, tail) = room.split_at_mut(part.len());
            tasks.push(std::sync::Mutex::new(Some((into, part))));
            room = tail;
        }
        let done = in_parallel(tasks.len(), |t| {
            let (into, part) = tasks[t]
                .lock()
                .ok()
                .and_then(|mut task| task.take())
                .ok_or_else(|| Error::new("a chunk taken twice"))?;
            for (slot, value) in into.iter_mut().zip(&part) {
                slot.write(*value);
            }
            Ok(())
        })?;
        for d in done {
            d?;
        }
    }
    // Safety: every one of the `adding` slots after `len` was written above --
    // the parts were laid end to end over exactly that room, and each task
    // wrote all of its part -- and a task that failed returned before here.
    unsafe { out.set_len(len + adding) };
    Ok(())
}

/// Slots in the key index for `rows` rows: a power of two at about a two-thirds
/// load, at least four thousand (see [`RowIndex::build`] for why).
fn table_slots(rows: usize) -> usize {
    let mut cap: usize = 1 << 12;
    while cap * 2 < rows.saturating_mul(3).saturating_add(16) {
        cap <<= 1;
    }
    cap
}

/// The heap one side's key index reserves for `rows` rows, at the least: an
/// offset (`width` bytes: 4 below 4 GiB, 5 below 1 TiB, 8 above), a hash (4),
/// its check (1), a first row (4) and a count (4) per row, and a 4-byte slot per
/// table entry. The report, the changed cells and the sweep's own buffers come
/// on top, so a pair this says does not fit cannot.
fn index_bytes(rows: u64, width: u8) -> u64 {
    rows.saturating_mul(13 + u64::from(width))
        .saturating_add((table_slots(rows as usize) as u64).saturating_mul(4))
}

/// Refuses, as out of memory, a pair whose two key indexes alone need more
/// than `heap`; `about` says whether the other side's count is an estimate.
/// `rows_w` and `theirs_w` are the offset widths of the two files.
fn refuse_over(
    heap: u64,
    rows: u64,
    theirs: u64,
    rows_w: u8,
    theirs_w: u8,
    about: &str,
) -> Result<()> {
    let need = index_bytes(rows, rows_w).saturating_add(index_bytes(theirs, theirs_w));
    if need <= heap {
        return Ok(());
    }
    Err(Error::out_of_memory(format!(
        "out of memory: indexing {} rows here and {about}{} in the other file needs at least {}",
        grouped(rows),
        grouped(theirs),
        crate::source::human(need)
    )))
}

/// No side has finished its sweep yet.
const UNCOUNTED: u64 = u64::MAX;

/// For the in-memory join under a heap limit (a container's, or `ulimit -d`).
/// Both files are swept at once, and the second sweep to finish has both row
/// counts: before its index takes any memory, it checks what the two indexes
/// reserve at the least against the heap, and a pair that cannot fit is refused
/// as out of memory there, so `--engine auto` goes to the engine that spills to
/// disk without building an index it must throw away. The counts are exact, so
/// a refused pair is one whose indexes could not have been built. The first
/// side to finish records its count and builds while the other still reads.
///
/// The offset width is the wider of the two files': the closure is shared by
/// both sides and cannot tell which one is asking, so the wider is used for
/// both, which overstates the need rather than understates it.
fn fits_counted(
    heap: Option<u64>,
    first: &AtomicU64,
    width: u8,
) -> Option<impl Fn(usize) -> Result<()> + Sync + '_> {
    let heap = heap?;
    Some(move |rows: usize| {
        let rows = rows as u64;
        match first.compare_exchange(UNCOUNTED, rows, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => Ok(()),
            Err(theirs) => refuse_over(heap, rows, theirs, width, width, ""),
        }
    })
}

/// Windows read from a file to estimate its row count, and their size.
const LINE_WINDOWS: usize = 32;
const LINE_WINDOW: usize = 64 << 10;

/// The windows a stated budget weighs two text files by before they are
/// read ([`plan_text`]), and their size: 128 KB a file, a sixteenth of
/// [`rows_about`]'s, so the weighing costs a percent of a 50,000-row pair's
/// compare where reading 2 MB a file cost a fifth. gen-data's 10,000- to
/// 1M-row files were estimated within 0.4% of their rows.
const BUDGET_WINDOWS: usize = 16;
const BUDGET_WINDOW: usize = 8 << 10;

/// About how many rows the CSV `text` has, from `LINE_WINDOWS` windows spread
/// evenly across it (the whole of a small file): a few megabytes read, however
/// large the file. A row ends in `\n`, or in `\r` where a file has no `\n` at
/// all, outside quotes: a quoted field that spans lines is one row, so a file
/// whose rows span lines is not taken for more rows than it has. A window
/// starts in an unknown quote state, which [`settled_after`] finds; its rows
/// are counted from there, and a window whose quotes never settle it is
/// passed over.
fn rows_about(text: &[u8], delimiter: u8) -> u64 {
    rows_in_windows(text, delimiter, LINE_WINDOWS, LINE_WINDOW)
}

/// [`rows_about`] from `count` windows of `size` bytes.
fn rows_in_windows(text: &[u8], delimiter: u8, count: usize, size: usize) -> u64 {
    let (mut rows, mut read) = (0u64, 0u64);
    for (of_window, bytes) in window_rows(text, delimiter, count, size) {
        rows += of_window;
        read += bytes;
    }
    (rows as u128 * text.len() as u128 / read.max(1) as u128).min(u64::MAX as u128) as u64
}

/// The rows of each of [`rows_in_windows`]'s windows, and the bytes they were
/// counted in.
fn window_rows(
    text: &[u8],
    delimiter: u8,
    count: usize,
    size: usize,
) -> impl Iterator<Item = (u64, u64)> {
    let windows = windows_of(text.len(), count, size);
    let end = if windows
        .iter()
        .any(|&(lo, hi)| count_byte(text, lo, hi, b'\n') > 0)
    {
        b'\n'
    } else {
        b'\r'
    };
    windows.into_iter().filter_map(move |(lo, hi)| {
        // A window without a quote is outside a field throughout: each line
        // end is a row's, counted a word at a time rather than a byte.
        if !text[lo..hi].contains(&b'"') {
            return Some((count_byte(text, lo, hi, end) as u64, (hi - lo) as u64));
        }
        let from = if lo == 0 {
            0
        } else {
            settled_after(text, lo, hi, delimiter)?
        };
        let rows = row_ends(text, from, hi, delimiter, end) as u64;
        Some((rows, (hi - from) as u64))
    })
}

/// `count` windows of `size` bytes spread evenly over `len` bytes, or the
/// whole of them where that is less.
fn windows_of(len: usize, count: usize, size: usize) -> Vec<(usize, usize)> {
    if len <= size * count {
        vec![(0, len)]
    } else {
        let step = (len - size) / (count - 1);
        (0..count).map(|i| (i * step, i * step + size)).collect()
    }
}

/// What a refusal before the reading takes a file's rows for, from a sample
/// of them ([`sample_rows`]) or from a Parquet file's page headers.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Reckoned {
    /// One row in [`room::FEW`], to the nearest, and one at the least.
    few: u64,
    /// The bytes of a row's wanted cells, on average, rounded up.
    cells: u64,
    /// The same of the longest of `few` rows, and that row's own bytes, line
    /// end included.
    longest_cells: u64,
    longest: u64,
}

impl Reckoned {
    /// `rows` rows as long as each other.
    fn alike(rows: u64, row: u64) -> Reckoned {
        Reckoned {
            few: (rows.saturating_add(room::FEW / 2) / room::FEW).max(1),
            cells: row,
            longest_cells: row,
            longest: row,
        }
    }
}

/// How far past its windows [`sample_rows`] reads for a file whose rows are
/// longer than those, in all of them: with 16 MB the budgets named are no
/// nearer, and a refusal of rows of 3 MB takes twice as long, 0.04 s.
const REACH: usize = 4 << 20;

/// The rows that start in [`rows_in_windows`]'s windows of the text file
/// `input`, and what their `wanted` cells take: what the lists and the
/// changed-row export hold of a row ([`changed_keys_held`]), weighed before
/// the file is read. Counted as the file has them, quotes and escapes
/// included, which is no less than a cell decoded. A CSV window's first row
/// starts past the first line end its quotes settle ([`settled_after`]); a
/// JSON window's at the first line that opens an object where the file's
/// first one opens ([`json_row_indent`]). A window no row starts in, as most
/// are where rows are longer than one, is read on to the first row past it,
/// `reach` bytes at the most in all the windows. The longest row is taken for
/// the sampled one with one in `few + 1` past it: the longest sampled named up
/// to seven times the least budget that answers where one row in many is far
/// longer than the rest. `None` for a Parquet file, and where no window gives a
/// row (a JSON array laid out on one line).
fn sample_rows(
    input: &Input,
    wanted: &[&String],
    count: usize,
    size: usize,
    mut reach: usize,
) -> Result<Option<Reckoned>> {
    let Input::Text {
        slab,
        delimiter,
        from,
        header,
        objects,
        ..
    } = input
    else {
        return Ok(None);
    };
    let data = slab.data();
    let text = data.get(*from..).unwrap_or_default();
    let json = slab.dialect() == Dialect::Json;
    let indent = match (json, json_row_indent(data)) {
        (true, None) => return Ok(None),
        (_, indent) => indent.filter(|_| json),
    };
    let place = crate::columns::places(header, wanted.iter().copied())?;
    let parser = if json {
        let mut names = alloc::sized(wanted.len(), alloc::COLUMN_NAMES)?;
        for (name, at) in wanted.iter().zip(&place) {
            names.push(at.map(|_| alloc::name(name)).transpose()?);
        }
        RowParser::json(names, wanted.len(), json_framed(data))?
    } else {
        RowParser::csv(*delimiter, place, header.len())?
    };
    let windows = windows_of(text.len(), count, size);
    let end = if json
        || windows
            .iter()
            .any(|&(lo, hi)| count_byte(text, lo, hi, b'\n') > 0)
    {
        b'\n'
    } else {
        b'\r'
    };
    let start = |lo: usize, hi: usize| {
        if lo == 0 {
            Some(0)
        } else if let Some(indent) = indent {
            json_row_after(text, lo, hi, indent)
        } else if !text[lo..hi].contains(&b'"') {
            // Outside a field throughout, as below, but a word at a time.
            Some(next_of1(text, lo, hi, end) + 1).filter(|&at| at <= hi)
        } else {
            settled_after(text, lo, hi, *delimiter)
                .and_then(|at| row_start_after(text, at, hi, *delimiter, end))
        }
    };
    let mut fields = alloc::filled(ABSENT, wanted.len(), "a row's fields")?;
    // Each row's own bytes and its wanted cells'.
    let mut sample: Vec<[u64; 2]> = Vec::new();
    // Seven windows on each time, all of them once: spread over the file
    // however soon `reach` is used up.
    for i in 0..windows.len() {
        let (lo, mut hi) = windows[i * 7 % windows.len()];
        let mut first = start(lo, hi);
        let mut span = size;
        while first.is_none() && hi < text.len() && span <= reach {
            reach -= span;
            hi = hi.saturating_add(span).min(text.len());
            span *= 2;
            first = start(lo, hi);
        }
        let Some(mut at) = first else { continue };
        while at < hi {
            let next = parser
                .parse(data, from + at, data.len(), &mut fields)
                .saturating_sub(*from);
            if next <= at {
                break;
            }
            let cells = fields
                .iter()
                .map(|&f| match f {
                    TOO_LONG => MAX_FIELD_LEN,
                    f if field::is_real(f) => field::len_of(f) as u64,
                    _ => 0,
                })
                .sum::<u64>();
            alloc::room(&mut sample, 1, "a sample of the rows")?;
            sample.push([(next - at) as u64, cells]);
            // Read on for: one row, so that a long window has no more say.
            if span > size {
                break;
            }
            at = next;
        }
    }
    if sample.is_empty() {
        return Ok(None);
    }
    sample.sort_unstable();
    let read = sample.len() as u64;
    let mean = |of: usize| sample.iter().map(|row| row[of]).sum::<u64>().div_ceil(read);
    let rows = if json {
        *objects as u64
    } else {
        text.len() as u64 / mean(0).max(1)
    };
    let reckoned = Reckoned::alike(rows, mean(1));
    let [longest, longest_cells] = sample[(read - read.div_ceil(reckoned.few + 1)) as usize];
    Ok(Some(Reckoned {
        longest_cells,
        longest,
        ..reckoned
    }))
}

/// Where the first row starting past `from` in `text[..hi]` starts: just
/// past the first `end` outside quotes, `from` being outside a field.
fn row_start_after(text: &[u8], from: usize, hi: usize, delimiter: u8, end: u8) -> Option<usize> {
    let (mut inside, mut at) = (false, from);
    while at < hi {
        let c = text[at];
        if inside {
            if c == b'"' {
                if text.get(at + 1) == Some(&b'"') {
                    at += 1;
                } else {
                    inside = false;
                }
            }
        } else if c == end {
            return Some(at + 1);
        } else if c == b'"'
            && (at == 0 || text[at - 1] == delimiter || matches!(text[at - 1], b'\n' | b'\r'))
        {
            inside = true;
        }
        at += 1;
    }
    None
}

/// Where the first line of `text[lo..hi]` that opens an object `indent`
/// spaces in starts: a JSON row, as [`json_row_indent`] reads a file's rows.
fn json_row_after(text: &[u8], lo: usize, hi: usize, indent: usize) -> Option<usize> {
    let mut at = lo;
    while at < hi {
        let line = next_of1(text, at, hi, b'\n') + 1;
        let open = line + indent;
        if open < hi
            && text[line..open].iter().all(|&b| b == b' ' || b == b'\t')
            && text[open] == b'{'
        {
            return Some(line);
        }
        at = line;
    }
    None
}

/// Where in `text[lo..hi]`, `lo` past the file's start, the quote state is
/// known to be outside a field: `lo` when the window holds no quote, else just
/// past the first run of quotes that cannot open a field and is odd. A run
/// that starts inside a field (after a byte that is not a delimiter or a line
/// end) leaves a quoted field when odd -- its pairs are quotes, the last one
/// closes it -- and an unquoted one as it was, so outside a field either way.
/// `None` when no run in the window settles it.
fn settled_after(text: &[u8], lo: usize, hi: usize, delimiter: u8) -> Option<usize> {
    let mut at = lo;
    let mut quoted = false;
    while let Some(q) = text[at..hi].iter().position(|&c| c == b'"').map(|i| at + i) {
        quoted = true;
        let mut start = q;
        while start > 0 && text[start - 1] == b'"' {
            start -= 1;
        }
        let mut end = q;
        while end < text.len() && text[end] == b'"' {
            end += 1;
        }
        let inside_a_field =
            start > 0 && text[start - 1] != delimiter && !matches!(text[start - 1], b'\n' | b'\r');
        if end >= hi {
            break;
        }
        if inside_a_field && (end - start) % 2 == 1 {
            return Some(end);
        }
        at = end;
    }
    (!quoted).then_some(lo)
}

/// Rows ending in `text[from..hi]`, `from` being outside any field: `end`
/// bytes outside quotes. A quote opens a field only at its start, after a
/// delimiter or a line end; inside one, a doubled quote is a quote and any
/// other closes it.
fn row_ends(text: &[u8], from: usize, hi: usize, delimiter: u8, end: u8) -> usize {
    let (mut rows, mut inside, mut at) = (0usize, false, from);
    while at < hi {
        let c = text[at];
        if inside {
            if c == b'"' {
                if text.get(at + 1) == Some(&b'"') {
                    at += 1;
                } else {
                    inside = false;
                }
            }
        } else if c == end {
            rows += 1;
        } else if c == b'"'
            && (at == 0 || text[at - 1] == delimiter || matches!(text[at - 1], b'\n' | b'\r'))
        {
            inside = true;
        }
        at += 1;
    }
    rows
}

/// For the fused join under a heap limit. B's index is built before A is read,
/// so the check after B's sweep has B's count and only A's bytes: A's rows are
/// estimated two ways, in proportion to the files' sizes and from its sampled
/// row ends ([`rows_about`]), and the pair is refused as out of memory only
/// when both say the two indexes cannot fit. The size alone assumes rows of
/// the same length in both files: a 2M-row file against a 200k-row file of the
/// same size was taken for 2M rows a side, and refused under 108 MB though
/// turbo finishes it in 80. The row ends see the difference. Lines alone did
/// not: a 200k-row A whose quoted notes span ten lines read as 2M rows, and
/// was refused under 110 MB though turbo finishes it in 75. Still an estimate:
/// a pair whose row lengths differ only where no window reads can be refused
/// early, and is then compared by sortmerge, to the same answer (only that:
/// see [`estimate_may_refuse`]). At ten million rows a side under a 512 MB
/// limit, the refusal saves B's index build and A's sweep, five of the run's
/// eighteen seconds.
fn fits_estimated<'t>(
    heap: Option<u64>,
    own_len: u64,
    other: &'t [u8],
    delimiter: u8,
) -> Option<impl Fn(usize) -> Result<()> + Sync + 't> {
    let heap = heap?;
    let (own_w, other_w) = (Offsets::width(own_len), Offsets::width(other.len() as u64));
    Some(move |rows: usize| {
        let rows = rows as u64;
        let by_size = (rows as u128 * other.len() as u128 / own_len.max(1) as u128)
            .min(u64::MAX as u128) as u64;
        if refuse_over(heap, rows, by_size, own_w, other_w, "about ").is_ok() {
            return Ok(());
        }
        refuse_over(
            heap,
            rows,
            by_size.min(rows_about(other, delimiter)),
            own_w,
            other_w,
            "about ",
        )
    })
}

/// Whether the fused join may refuse a pair on [`fits_estimated`]'s estimate.
/// An estimate can be wrong -- A's rows spanning more lines than B's and longer
/// than them read as more rows than A has -- so it is acted on only where the
/// refusal is not the answer: under `--engine auto`, with both files CSV and
/// the heap at sortmerge's floor or above, the pair goes to sortmerge, which
/// gives the same counts. JSON and Parquet have no other reader, a named engine
/// is the one that answers, and below the floor the refusal is the error the
/// run ends with; there the pair is tried, as before the check.
fn estimate_may_refuse(engine: Option<Engine>, dialects: [Dialect; 2], heap: Option<u64>) -> bool {
    engine == Some(Engine::Auto)
        && dialects.iter().all(|d| *d == Dialect::Csv)
        && heap.is_some_and(|h| h >= crate::engine::SORTMERGE_FLOOR)
}

/// `2000200` as `2,000,200`, as the summary line writes counts.
fn grouped(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// An empty table of `cap` slots, with the zeroes written rather than taken from
/// the kernel.
///
/// `vec![EMPTY_SLOT; cap]` compiles to a calloc, and a fresh anonymous mapping is
/// one shared page of zeroes until something writes to it. Nothing reads this
/// table before the inserts start, so each of its thirty-odd thousand pages would
/// be touched first by a random probe -- a page fault landing in the middle of
/// the dependent load chain the prefetch is there to hide. Faulting them in order
/// instead is work the kernel is far better at: at ten million rows it halves the
/// insert, 1.55s to 0.74s.
fn empty_table(cap: usize) -> Result<Vec<u32>> {
    let mut table = alloc::sized(cap, "the key index")?;
    table.resize(cap, EMPTY_SLOT);
    Ok(table)
}

/// A slot holds the top bits of its key's hash above `pos_bits` and the
/// position in `first_row` plus one in the low `pos_bits`, so zero means
/// empty.
///
/// Carrying the tag is what makes a failed probe cheap: the word already loaded
/// settles it. A table of bare positions has to follow each one into
/// `first_row` and then into `row_hash` -- two dependent random loads, over
/// arrays far too big to cache at ten million keys -- only to reject it.
///
/// The width is chosen from the row count rather than fixed, so the slot stays
/// four bytes: at ten million rows the index needs 24 bits and the tag gets
/// the other 8; at fifty million it needs 26 and the tag gets 6. A narrower tag
/// lets more probes through to the key comparison behind it, which is
/// unchanged -- the answer cannot change, only how often the bytes are
/// re-examined. Past four billion keys there are no bits left for a position;
/// `build` refuses that rather than truncating it.
const EMPTY_SLOT: u32 = 0;

/// One chunk's rows, in the order they appear in it.
struct Chunk {
    at: Vec<u64>,
    // The key hash folded to 32 bits (high half XOR low half): the tag is
    // taken from the top bits and hash equality is only ever a filter --
    // the byte proof or the key comparison behind it decides -- so the
    // low half on its own buys nothing. Folding, rather than keeping the
    // high half, keeps the slot function below identical to the 64-bit
    // build's: the slot was the folded hash masked, and the fold is the
    // stored value now.
    hash: Vec<u32>,
    // The full hash's top byte (see `check_of`).
    check: Vec<u8>,
    /// Its rows of fewer or more fields than the header.
    uneven: Uneven,
    /// Whether any is so, one whose fields past the header's last are all empty
    /// too, which `uneven` leaves out.
    ragged: bool,
}

impl Chunk {
    /// Pushes a row's offset and hash with a single capacity check, instead of
    /// two separate fallible pushes. The sweep does this for every row, so the
    /// doubled branch and `Result` handling was measurable. Inlined: called
    /// from each of the sweep's two copies (`sweep_chunks_as`), the compiler
    /// kept it out of line, 13M instructions of calls on the perf gate's
    /// 200k-row CSV pair.
    #[inline(always)]
    fn push(&mut self, at: u64, hash: u32, check: u8) -> Result<()> {
        if self.at.len() == self.at.capacity() {
            alloc::room(&mut self.at, 1, "one offset per row")?;
            alloc::room(&mut self.hash, 1, "one hash per row")?;
            alloc::room(&mut self.check, 1, "one hash check per row")?;
        }
        self.at.push(at);
        self.hash.push(hash);
        self.check.push(check);
        Ok(())
    }
}

/// The low bits of a slot that hold a position (see `EMPTY_SLOT`) for an
/// index of `rows` rows: every key index plus the +1 that keeps 0 for empty.
/// Past four billion keys no width fits, and that is refused rather than
/// truncated.
fn pos_bits_for(rows: usize) -> Result<u32> {
    if rows as u64 + 2 > 1u64 << 32 {
        return Err(Error::new("too many rows for the 32-bit key index"));
    }
    let mut pos_bits: u32 = 1;
    while pos_bits < 32 && (1u64 << pos_bits) < rows as u64 + 2 {
        pos_bits += 1;
    }
    Ok(pos_bits)
}

fn pos_mask_of(pos_bits: u32) -> u32 {
    if pos_bits >= 32 {
        u32::MAX
    } else {
        (1u32 << pos_bits) - 1
    }
}

/// About how many bytes of a file each chunk of a streamed sweep covers
/// (`RowIndex::build_streamed`): the insertion trails the sweep by a chunk or
/// a few, so the run ends that much after the file's last byte is read.
const STREAM_CHUNK: usize = 16 << 20;

/// [`STREAM_CHUNK`], or `COMPARA_STREAM_CHUNK` bytes where that is set: the
/// tests stream files far smaller than a chunk.
fn stream_chunk() -> usize {
    std::env::var("COMPARA_STREAM_CHUNK")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(STREAM_CHUNK)
}

/// Where each row starts, as a byte offset into the mapped file, in the
/// narrowest width the file's size allows: `u32` below 4 GiB, five bytes below
/// 1 TiB, `u64` above. The width is chosen once, from the mapping's length, so
/// a row's offset never overflows its width; a file that grows past a width
/// while it is being read cannot happen (the mapping is fixed).
///
/// A row offset is 8 bytes in the old build, one per row a side; at a hundred
/// million rows that is 800 MB a side, and the five-byte width halves most of
/// it. The offset is not in the probe's chain (the slot, the tag and the check
/// byte are), so narrowing it costs the warm path nothing.
#[derive(Debug)]
enum Offsets {
    Narrow(Vec<u32>),
    Mid(Vec<u8>),
    Wide(Vec<u64>),
}

impl Offsets {
    /// The width for a file `len` bytes long.
    fn width(len: u64) -> u8 {
        if len <= u64::from(u32::MAX) {
            4
        } else if len <= 1 << 40 {
            5
        } else {
            8
        }
    }

    /// Room for `n` offsets of width `width`, or an error if it cannot be had.
    fn sized(width: u8, n: usize, what: &str) -> Result<Self> {
        let v = match width {
            4 => Offsets::Narrow(alloc::sized(n, what)?),
            5 => Offsets::Mid(alloc::sized(n * 5, what)?),
            _ => Offsets::Wide(alloc::sized(n, what)?),
        };
        Ok(v)
    }

    fn len(&self) -> usize {
        match self {
            Offsets::Narrow(v) => v.len(),
            Offsets::Mid(v) => v.len() / 5,
            Offsets::Wide(v) => v.len(),
        }
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        match self {
            Offsets::Narrow(v) => v.capacity(),
            Offsets::Mid(v) => v.capacity() / 5,
            Offsets::Wide(v) => v.capacity(),
        }
    }

    /// The offset of row `row`.
    #[inline]
    fn get(&self, row: usize) -> u64 {
        match self {
            Offsets::Narrow(v) => u64::from(v[row]),
            Offsets::Mid(v) => {
                let b = &v[row * 5..row * 5 + 5];
                u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], 0, 0, 0])
            }
            Offsets::Wide(v) => v[row],
        }
    }

    /// Where row `row` begins and ends, as [`row_end`] has it, with one look at
    /// the width.
    #[inline]
    fn span(&self, row: usize, size: usize) -> (usize, usize) {
        let (from, to) = match self {
            Offsets::Narrow(v) => (u64::from(v[row]), v.get(row + 1).map(|&to| u64::from(to))),
            Offsets::Wide(v) => (v[row], v.get(row + 1).copied()),
            Offsets::Mid(_) => {
                let next = (row + 1 < self.len()).then(|| self.get(row + 1));
                (self.get(row), next)
            }
        };
        (from as usize, to.map_or(size, |to| to as usize))
    }

    /// Starts the fetch of row `row`'s offset ([`fetch`]).
    #[inline]
    fn fetch(&self, row: usize) {
        match self {
            Offsets::Narrow(v) => fetch(v, row),
            Offsets::Mid(v) => fetch(v, row * 5),
            Offsets::Wide(v) => fetch(v, row),
        }
    }

    /// Appends `at`, which must fit the width (the caller chose the width from
    /// the same file the offsets come from).
    #[cfg(test)]
    #[inline]
    fn push(&mut self, at: u64) -> Result<()> {
        debug_assert!(self.capacity() > self.len(), "offsets have room");
        match self {
            Offsets::Narrow(v) => v.push(at as u32),
            Offsets::Mid(v) => {
                let i = v.len();
                v.extend_from_slice(&at.to_le_bytes()[..5]);
                debug_assert_eq!(v.len(), i + 5);
            }
            Offsets::Wide(v) => v.push(at),
        }
        Ok(())
    }

    /// Appends `ats`, which must fit the width (the caller chose the width from
    /// the same file the offsets come from). One match for the whole slice, so
    /// a chunk's rows are narrowed without a dispatch a row.
    #[inline]
    fn extend(&mut self, ats: &[u64]) {
        match self {
            Offsets::Narrow(v) => v.extend(ats.iter().map(|&at| at as u32)),
            Offsets::Mid(v) => {
                for &at in ats {
                    v.extend_from_slice(&at.to_le_bytes()[..5]);
                }
            }
            Offsets::Wide(v) => v.extend_from_slice(ats),
        }
    }

    /// [`alloc::room`] for the offsets.
    fn room(&mut self, extra: usize, what: &str) -> Result<()> {
        match self {
            Offsets::Narrow(v) => alloc::room(v, extra, what),
            Offsets::Mid(v) => alloc::room(v, extra * 5, what),
            Offsets::Wide(v) => alloc::room(v, extra, what),
        }
    }
}

impl PartialEq for Offsets {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && (0..self.len()).all(|r| self.get(r) == other.get(r))
    }
}

/// An open-addressing index over one file's rows, keyed on the composite key.
///
/// Everything is a primitive array: where each row is, its key hash, and a table
/// of key numbers masked into a power-of-two slot count. Collisions are resolved
/// by comparing the key bytes, so the hash only has to be fast and spread.
struct RowIndex {
    row_at: Offsets,
    // One stored hash per row: the full hash folded to 32 bits (see `Chunk`).
    row_hash: Vec<u32>,
    /// One more byte of each row's hash, for the insertion and the probe
    /// (`check_of`).
    row_check: Vec<u8>,
    table: Vec<u32>,
    /// Low bits of a slot holding `first_row` positions plus one; the high
    /// bits hold the top of the key's hash as a tag. Chosen from the row count
    /// in `build`, so the slot stays four bytes at any scale this port runs.
    pos_bits: u32,
    pos_mask: u32,
    mask: usize,
    /// The slots a probe walks before it wraps: the whole table, or for an
    /// index whose insertion ran in parallel, the region of the table its
    /// key's home slot is in (`insert_parallel`).
    region_mask: usize,
    /// The row that first carried each distinct key, in first-appearance order.
    first_row: Vec<i32>,
    occurrences: Vec<u32>,
    rows: i64,
    /// The rows of fewer or more fields than the header.
    uneven: Uneven,
    /// Whether any is so ([`Chunk::ragged`]).
    ragged: bool,
    dup_keys: i64,
    dup_rows: i64,
    /// Rows that repeated an already-seen key, in file order, each under its
    /// key's position ([`repeats::word`]): compared with the key's other rows
    /// as a group ([`Repeats`]), which takes them out of here.
    later: Vec<u64>,
    /// The most bytes its lists had room for at once, where rows repeat a key:
    /// 0 where none does ([`RowIndex::fit_keys`]).
    most: u64,
    /// Whether the fused join's sweep joined the rows as it found them.
    swept: bool,
    /// Each repeated key's values, decoded when the insertion found the
    /// repeat: the key was just read to prove it, and the duplicate section
    /// would otherwise read it again, from disk once the file is past page
    /// cache. Only kept when the report has row lists.
    dups: DupKeys,
    keep_dup_keys: bool,
    /// Rows the insertion has read back to prove a match: see `PROOF_RELEASE`.
    proofs: usize,
}

impl RowIndex {
    /// The bytes this index holds, from its lists' capacities: a count, the
    /// same wherever the same file is indexed on the same threads.
    fn held(&self) -> u64 {
        // A row that repeats a key takes a word in `later` and leaves its
        // places in the two lists of keys, as much together, untouched: the
        // larger of what they have and what the three of them use.
        let keys = (self.first_row.capacity() + self.occurrences.capacity()) * 4;
        let used = (self.first_row.len() + self.occurrences.len()) * 4 + self.later.capacity() * 8;
        (self.of_rows() + keys.max(used)) as u64
    }

    /// The bytes of its lists of rows, and of its table.
    fn of_rows(&self) -> usize {
        let offsets = match &self.row_at {
            Offsets::Narrow(v) => v.capacity() * 4,
            Offsets::Mid(v) => v.capacity(),
            Offsets::Wide(v) => v.capacity() * 8,
        };
        offsets
            + self.row_hash.capacity() * 4
            + self.row_check.capacity()
            + self.table.capacity() * 4
    }

    /// Gives back the room of the lists of keys, a place a row, that the rows
    /// that repeat a key left unused: the groups' own lists are made next.
    /// `later` was made beside all of it, which is the most the index holds.
    fn fit_keys(&mut self) {
        if !self.later.is_empty() {
            let keys = (self.first_row.capacity() + self.occurrences.capacity()) * 4;
            // The parallel insertion has left what its lists of them took.
            let later = self.most.max((self.later.capacity() * 8) as u64);
            self.most = (self.of_rows() + keys) as u64 + later;
            crate::rowstore::fit(&mut self.first_row);
            crate::rowstore::fit(&mut self.occurrences);
        }
    }

    /// Packs a slot: the top `32 - pos_bits` bits of the hash above the
    /// position plus one. Zero tag bits (past two billion rows) degrades to
    /// no tag rather than a wrong answer.
    fn slot_for(&self, hash: u32, pos: usize) -> u32 {
        let pos = pos as u32 + 1;
        let tag_bits = 32 - self.pos_bits;
        if tag_bits == 0 {
            pos
        } else {
            // The tag is the stored hash's top `tag_bits` bits: `32 -
            // tag_bits` is `pos_bits`. The folded hash's top bits mix the
            // full hash's top bits with its middle bits, so the tag still
            // rejects the same share of collisions.
            ((hash >> self.pos_bits) << self.pos_bits) | pos
        }
    }

    /// Whether the slot's tag matches the hash's top bits.
    fn tag_is(&self, word: u32, hash: u32) -> bool {
        let tag_bits = 32 - self.pos_bits;
        if tag_bits == 0 {
            return true;
        }
        (word >> self.pos_bits) == (hash >> self.pos_bits)
    }

    /// The `first_row` position a non-empty slot holds.
    fn pos_of(&self, word: u32) -> usize {
        ((word & self.pos_mask) - 1) as usize
    }

    /// Finds and hashes every row in parallel, then inserts them in file order.
    ///
    /// The split is safe because the two halves need different things: parsing a
    /// row depends on nothing but where it starts, while the table depends on the
    /// order rows arrive — first occurrence of a key wins, and the duplicate
    /// counts follow from that. Handing rows to threads as they come would make
    /// the answer depend on thread scheduling; when the parallel insertion is
    /// opted into, the insertion is split by key instead (`insert_parallel`), each thread taking
    /// every row of its own keys in file order, which leaves the answer the
    /// serial one.
    #[allow(clippy::too_many_arguments)]
    fn build(
        side: &Side,
        key_size: usize,
        opt: &Options,
        threads: usize,
        tag: &'static str,
        sink: Option<&RowSink<'_>>,
        after_sweep: Option<&(dyn Fn(usize) + Sync)>,
        fits: Option<&(dyn Fn(usize) -> Result<()> + Sync)>,
    ) -> Result<(Self, Vec<SweptPart>)> {
        let mut phases = Phases::new(tag);
        let (mut chunks, fparts) = sweep(side, key_size, opt, threads, sink)?;
        phases.mark("sweep (parallel)");

        // Each fused part is its chunk's, and its picks hold row ids within
        // the chunk: the chunks before it are counted only now. One part per
        // chunk, in chunk order, or none at all.
        debug_assert!(fparts.is_empty() || fparts.len() == chunks.len());
        let mut first = 0usize;
        let fparts: Vec<SweptPart> = fparts
            .into_iter()
            .zip(&chunks)
            .map(|(mut part, chunk)| {
                let base = first as i32;
                for pick in part.changed.iter_mut().chain(part.removed.iter_mut()) {
                    pick.row += base;
                }
                for kept in &mut part.kept.a_rows {
                    kept.0 += base;
                }
                first += chunk.at.len();
                SweptPart {
                    part,
                    rows: base as usize..first,
                }
            })
            .collect();

        let total: usize = chunks.iter().map(|c| c.at.len()).sum();
        let mut uneven = Uneven::default();
        chunks.iter().for_each(|c| uneven.add(c.uneven));
        let ragged = chunks.iter().any(|c| c.ragged);
        // Sized once for the rows about to be inserted, at about a two-thirds
        // load. Starting at four thousand and doubling meant twelve rehashes at
        // ten million rows, each one a full random-access pass over a table
        // already too big to cache -- work that grows with the file and is
        // entirely avoidable, since the row count is known before the first
        // insert.
        //
        // Two thirds and not a half: sizing for a half load doubles the table,
        // and at ten million keys the 268 MB that costs per side is worth more
        // than the probes it saves. Measured both ways, the denser table wins the
        // insert by 27% and the join by 6%. `first_row` and `occurrences` are sized the same way: they end
        // up one entry per distinct key, and every key is distinct until proven
        // otherwise.
        if let Some(fits) = fits {
            fits(total)?;
        }
        let cap = table_slots(total);
        // Wide enough to hold every key index plus the +1 that keeps 0 for
        // empty, narrow enough to leave the rest of the 32-bit slot for the
        // hash tag: 24 position bits at ten million rows, 26 at fifty. Past
        // four billion keys no width fits, and that is refused rather than
        // truncated.
        if total as u64 + 2 > 1u64 << 32 {
            return Err(Error::new("too many rows for the 32-bit key index"));
        }
        let mut pos_bits: u32 = 1;
        while pos_bits < 32 && (1u64 << pos_bits) < total as u64 + 2 {
            pos_bits += 1;
        }
        let pos_mask = if pos_bits >= 32 {
            u32::MAX
        } else {
            (1u32 << pos_bits) - 1
        };
        // A chunk's lists hold its rows' offsets, hashes and checks in file
        // order, so each list of the index is the chunks' lists end to end. Each
        // is made at its exact size and filled one list at a time, every chunk's
        // part released as soon as it is copied, the offsets first: they are
        // the widest part of a chunk, so the build holds at most the new offsets
        // beside the whole sweep, never two of its lists beside it. Copied, not
        // the first chunk's lists reallocated to the total: whether a
        // reallocation extends in place or moves depends on where the allocator
        // finds room, which made the threaded instruction count wobble by 0.4%.
        // The offsets are narrowed to the file's width (`Offsets`) as they are
        // copied, in file order on this thread; the hashes and checks are copied
        // by a thread a chunk, as before.
        let width = Offsets::width(side.slab.data().len() as u64);
        let mut row_at = Offsets::sized(width, total, "one offset per row")?;
        for c in &mut chunks {
            row_at.extend(&std::mem::take(&mut c.at));
        }
        let mut row_hash = alloc::sized(total, "one hash per row")?;
        append_in_parallel(
            &mut row_hash,
            chunks
                .iter_mut()
                .map(|c| std::mem::take(&mut c.hash))
                .collect(),
        )?;
        let mut row_check = alloc::sized(total, "one hash check per row")?;
        append_in_parallel(
            &mut row_check,
            chunks
                .iter_mut()
                .map(|c| std::mem::take(&mut c.check))
                .collect(),
        )?;
        drop(chunks);
        let mut idx = RowIndex {
            row_at,
            row_hash,
            row_check,
            table: empty_table(cap)?,
            pos_bits,
            pos_mask,
            mask: cap - 1,
            region_mask: cap - 1,
            first_row: Vec::new(),
            occurrences: Vec::new(),
            rows: 0,
            uneven,
            ragged,
            dup_keys: 0,
            dup_rows: 0,
            later: Vec::new(),
            most: 0,
            swept: sink.is_some(),
            dups: DupKeys::new(key_size),
            keep_dup_keys: opt.row_lists,
            proofs: 0,
        };
        // The file has been read and what is left is the insertion. `after_sweep`
        // starts reading the next file ahead, which fills memory with its
        // pages; so it waits until this index has the memory it will write --
        // the lists and the table above, and for the parallel insertion its
        // key arrays too -- or every page the insertion touched would first
        // have to be taken back from that reading. Called before them, B's
        // insertion at 150M rows took 11.1s where it takes 5.9s alone.
        let parallel = parallel_insert(threads);
        let arrays = if parallel {
            Some((
                alloc::filled(0i32, total, "one row per distinct key")?,
                alloc::filled(1u32, total, "one count per distinct key")?,
            ))
        } else {
            None
        };
        if let Some(hook) = after_sweep {
            hook(total);
        }
        if let Some(arrays) = arrays {
            if idx.insert_parallel(side, key_size, opt, threads, arrays)? {
                idx.fit_keys();
                side.slab.release_all();
                phases.mark("index insert (parallel)");
                return Ok((idx, fparts));
            }
            // Equal stored hashes over different keys, or a region filled past
            // its probe: the serial insertion below has the answer. Marked, so
            // the phases tell a parallel run that fell back from a serial one.
            phases.mark("index insert (parallel, abandoned)");
        }
        idx.first_row = alloc::sized(total, "one row per distinct key")?;
        idx.occurrences = alloc::sized(total, "one count per distinct key")?;
        idx.rows = total as i64;
        let mut probe = alloc::filled(ABSENT, side.width, ROW_SCRATCH)?;
        let mut mine = alloc::filled(ABSENT, side.width, ROW_SCRATCH)?;
        for row in 0..total {
            if let Some(&soon) = idx.row_hash.get(row + PREFETCH_AHEAD) {
                idx.prefetch(soon);
            }
            idx.insert(side, row as i32, key_size, opt, &mut probe, &mut mine)?;
        }
        idx.fit_keys();
        side.slab.release_all();
        phases.mark("index insert (serial)");
        Ok((idx, fparts))
    }

    /// [`RowIndex::build`], with the insertion trailing the sweep where it
    /// can (`build_streamed`): for the fused join, whose plan otherwise
    /// waits on each side's serial insertion after its last byte is read.
    #[allow(clippy::too_many_arguments)]
    fn build_trailing(
        side: &Side,
        key_size: usize,
        opt: &Options,
        threads: usize,
        tag: &'static str,
        sink: Option<&RowSink<'_>>,
        after_sweep: Option<&(dyn Fn(usize) + Sync)>,
        fits: Option<&(dyn Fn(usize) -> Result<()> + Sync)>,
    ) -> Result<(Self, Vec<SweptPart>)> {
        // The parallel insertion is opted into whole.
        if !parallel_insert(threads)
            && let Some(built) = Self::build_streamed(
                side,
                key_size,
                opt,
                threads,
                tag,
                sink,
                after_sweep,
                fits,
                stream_chunk(),
            )?
        {
            return Ok(built);
        }
        Self::build(side, key_size, opt, threads, tag, sink, after_sweep, fits)
    }

    /// Sweeps a CSV file in chunks of about `chunk` bytes, taken in
    /// file order by `threads` workers, and inserts each chunk's rows on this
    /// thread as soon as it and every chunk before it are swept. The insertion
    /// is serial and in file order, as in `build`, so the index is the same
    /// one -- first rows, counts, repeats -- only its table may be sized from
    /// an estimate (the first chunk's rows per byte) rather than the count. On
    /// a file read from disk the sweep waits on the reads, and the insertion
    /// that `build` runs after the last byte runs during them instead.
    ///
    /// The chunks start at guessed row starts, checked in order as in
    /// `sweep_checked`: a chunk is inserted only once the one before it ended
    /// where it began. `None` when a guess was wrong (a quoted newline at a
    /// split), or no worker could be started: the caller builds the index as
    /// before, what this run joined is dropped unread, and what it marked in
    /// B is taken back (`RowSink::undo`).
    ///
    /// Under a heap limit or a stated budget, `fits` refuses on the count as
    /// in `build`, once the last chunk is in; asked first about the estimate,
    /// and under a budget about lists that would grow past it, it is not
    /// acted on, but the index is left to `build`, which counts first.
    ///
    /// Under a budget no more than [`chunks_out`] chunks are swept and not yet
    /// inserted, what [`fused_lists`] counts before the reading. The picks of
    /// those inserted and the rows that repeat a key are counted here as they
    /// come, in the room the budget leaves the repeated keys ([`DupRoom`]):
    /// past it, an error of the budget has the ordinary join answer
    /// ([`compare_joined`]). The join a test forced goes on, to name the
    /// budget it needs.
    #[allow(clippy::too_many_arguments)]
    fn build_streamed(
        side: &Side,
        key_size: usize,
        opt: &Options,
        threads: usize,
        tag: &'static str,
        sink: Option<&RowSink<'_>>,
        after_sweep: Option<&(dyn Fn(usize) + Sync)>,
        fits: Option<&(dyn Fn(usize) -> Result<()> + Sync)>,
        chunk: usize,
    ) -> Result<Option<(Self, Vec<SweptPart>)>> {
        let Rows::Text {
            parser: whole,
            keys,
            from,
            ..
        } = &side.rows
        else {
            return Ok(None);
        };
        let (data, from) = (side.slab.data(), *from);
        let chunk = chunk.max(1);
        if side.slab.dialect() != Dialect::Csv || data.len() <= from + chunk {
            return Ok(None);
        }
        let mut phases = Phases::new(tag);
        // Chunk `k` starts at the first row start guessed at or past
        // `from + k * chunk`: just past the next newline. Each worker guesses
        // its own chunk's start and end, so no pass over the file comes first.
        let parts = (data.len() - from).div_ceil(chunk);
        let guess = |k: usize| -> usize {
            if k == 0 {
                return from;
            }
            let nominal = from + k * chunk;
            if k >= parts || nominal >= data.len() {
                return data.len();
            }
            (next_of1(data, nominal, data.len(), b'\n') + 1).min(data.len())
        };
        let next = AtomicUsize::new(0);
        let stop = AtomicBool::new(false);
        let budgeted = crate::memory::stated(opt.memory).is_some();
        let out = budgeted.then(|| Gate::new(chunks_out(threads)));
        let room = side.dups.as_deref();
        let before = room.map_or(0, |room| room.held.load(Ordering::Relaxed));
        let counted = room.filter(|_| !fused_forced());
        let past = || Error::input("the swept rows' lists are past the budget").of_budget();
        // A chunk, and whether it ended where the next one was guessed to
        // start: if not, the next started inside a row (`sweep_checked`).
        type Swept = Result<(Chunk, bool, Option<Part>)>;
        // Each with its turn, given back once the chunk is inserted.
        type Sent<'g> = (usize, Swept, Option<least::Turn<'g>>);
        let (send, swept) = std::sync::mpsc::channel::<Sent>();
        let work = |send: std::sync::mpsc::Sender<_>| {
            while !stop.load(Ordering::Relaxed) {
                // The turn before the number: the lowest chunk not inserted
                // has one, or every turn is free.
                let turn = out.as_ref().map(Gate::enter);
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= parts {
                    break;
                }
                let (begin, end) = (guess(i), guess(i + 1).max(guess(i)));
                // One chunk, on this worker: `sweep_chunks` runs a single
                // pair of bounds on the calling thread. A panic is sent as this
                // chunk's error: with the chunk only missing, those after it
                // would hold every turn and the insertion wait for it for ever.
                let one = catch_unwind(AssertUnwindSafe(|| {
                    #[cfg(test)]
                    stream_tests::panic_at(&data[begin..end]);
                    sweep_chunks(side, keys, whole, &[begin, end], key_size, opt, sink)
                        .and_then(|mut one| one.pop().expect("one result for one chunk"))
                }))
                .unwrap_or_else(|_| Err(Error::new("a comparison worker panicked")));
                let one = one.map(|(rows, at, part)| (rows, at == end, part));
                if send.send((i, one, turn)).is_err() {
                    break;
                }
            }
        };
        let built = std::thread::scope(|scope| -> Result<Option<(Self, Vec<SweptPart>)>> {
            // Dropped with this closure, and the turns of what is still in it:
            // a worker that waits for one would keep the scope from its end.
            let swept = swept;
            let work = &work;
            let mut started = 0;
            // The whole budget sweeps; this thread inserts, and mostly waits
            // on the sweep. Three workers instead of four were slower on the
            // 10M pair read at 1.8 GB/s, where the sweep is the CPU's.
            for _ in 0..threads.max(1) {
                let send = send.clone();
                if parallel::spawn_scoped(scope, move || work(send)).is_ok() {
                    started += 1;
                }
            }
            drop(send);
            if started == 0 {
                return Ok(None);
            }
            let stopped = |out| {
                stop.store(true, Ordering::Relaxed);
                out
            };
            let mut held: Vec<Option<(Swept, Option<least::Turn>)>> =
                (0..parts).map(|_| None).collect();
            let (mut arrived, mut inserted, mut held_rows) = (0, 0, 0usize);
            let mut idx: Option<RowIndex> = None;
            let mut fparts = Vec::new();
            let scratch = || alloc::filled(ABSENT, side.width, ROW_SCRATCH);
            let (mut probe, mut mine) = match (scratch(), scratch()) {
                (Ok(probe), Ok(mine)) => (probe, mine),
                (Err(e), _) | (_, Err(e)) => return stopped(Err(e)),
            };
            while inserted < parts {
                let Ok((i, one, turn)) = swept.recv() else {
                    // Every worker gone with chunks unswept: a worker panicked.
                    return stopped(Err(Error::new("a comparison worker panicked")));
                };
                if let Ok((chunk, _, _)) = &one {
                    held_rows += chunk.at.len();
                }
                held[i] = Some((one, turn));
                arrived += 1;
                if arrived == parts
                    && let Some(hook) = after_sweep
                {
                    hook(held_rows);
                }
                while inserted < parts
                    && let Some((one, _turn)) = held[inserted].take()
                {
                    let (chunk, ended_right, fpart) = match one {
                        Ok(swept) => swept,
                        Err(e) => return stopped(Err(e)),
                    };
                    if inserted + 1 < parts && !ended_right {
                        return stopped(Ok(None));
                    }
                    held_rows -= chunk.at.len();
                    let idx = match &mut idx {
                        Some(idx) => idx,
                        None => {
                            // The first chunk's rows per byte, for the rest.
                            let swept = guess(1) - from;
                            let rows = (chunk.at.len() as u128 * (data.len() - from) as u128
                                / swept.max(1) as u128)
                                as usize;
                            // Or a budget's plan, from windows of the whole.
                            let rows = side.planned.map_or(rows, |most| rows.min(most as usize));
                            if fits.is_some_and(|fits| fits(rows).is_err()) {
                                return stopped(Ok(None));
                            }
                            idx.insert(RowIndex::trailing(
                                rows,
                                Offsets::width(data.len() as u64),
                                key_size,
                                sink.is_some(),
                                opt.row_lists,
                            )?)
                        }
                    };
                    // Past the first chunk's estimate the lists double. Under a
                    // stated budget they do so only where it holds them so, or
                    // `build` counts the rows and makes them once.
                    if budgeted
                        && let (Some(fits), Some(grown)) = (fits, idx.grown_for(chunk.at.len()))
                        && fits(grown).is_err()
                    {
                        return stopped(Ok(None));
                    }
                    let base = idx.row_at.len();
                    let mut picked = 0;
                    let later = idx.later.capacity();
                    if let Some(mut part) = fpart {
                        picked = part.picked();
                        for pick in part.changed.iter_mut().chain(part.removed.iter_mut()) {
                            pick.row += base as i32;
                        }
                        for kept in &mut part.kept.a_rows {
                            kept.0 += base as i32;
                        }
                        fparts.push(SweptPart {
                            part,
                            rows: base..base + chunk.at.len(),
                        });
                    }
                    if let Err(e) =
                        idx.insert_chunk(side, chunk, key_size, opt, &mut probe, &mut mine)
                    {
                        return stopped(Err(e));
                    }
                    inserted += 1;
                    // The last chunks' picks are the ones counted before the
                    // reading.
                    if inserted + chunks_out(threads) > parts {
                        picked = 0;
                    }
                    let later = (idx.later.capacity() - later) * size_of::<u64>();
                    if counted.is_some_and(|room| !room.hold(picked + later as u64)) {
                        return stopped(Err(past()));
                    }
                }
            }
            let Some(mut idx) = idx else {
                return Ok(None);
            };
            if let Some(fits) = fits {
                fits(idx.row_at.len())?;
            }
            idx.rows = idx.row_at.len() as i64;
            idx.fit_keys();
            Ok(Some((idx, fparts)))
        })?;
        match (&built, sink) {
            (Some(_), _) => {
                side.slab.release_all();
                phases.mark("sweep + index insert (streamed)");
            }
            // `build` sweeps again from the start, and what this sweep
            // joined, from a wrong guess too, is taken back first: every
            // worker has finished with the scope.
            (None, Some(sink)) => sink.undo(),
            (None, None) => {}
        }
        if let (None, Some(room)) = (&built, room) {
            room.held.store(before, Ordering::Relaxed);
            // It holds every part's picks at once, and counts no row that
            // repeats a key.
            let rows = side.planned.unwrap_or(0);
            let mut whole = rows.saturating_mul(size_of::<u64>() as u64);
            if sink.is_some() {
                whole = whole.saturating_add(picks_most(rows, threads as u64, opt));
            }
            if counted.is_some_and(|room| !room.hold(whole)) {
                return Err(past());
            }
        }
        Ok(built)
    }

    /// An empty index for about `rows` rows, which [`RowIndex::insert_chunk`]
    /// fills: the table, the position width and the lists sized as `build`
    /// sizes them for that many, and grown if there turn out to be more.
    fn trailing(
        rows: usize,
        width: u8,
        key_size: usize,
        swept: bool,
        keep_dup_keys: bool,
    ) -> Result<Self> {
        let cap = table_slots(rows);
        let pos_bits = pos_bits_for(rows)?;
        // A few percent over the estimate, so a close one does not double
        // the lists for their last rows.
        let room = rows + rows / 16;
        Ok(RowIndex {
            row_at: Offsets::sized(width, room, "one offset per row")?,
            row_hash: alloc::sized(room, "one hash per row")?,
            row_check: alloc::sized(room, "one hash check per row")?,
            table: empty_table(cap)?,
            pos_bits,
            pos_mask: pos_mask_of(pos_bits),
            mask: cap - 1,
            region_mask: cap - 1,
            first_row: alloc::sized(room, "one row per distinct key")?,
            occurrences: alloc::sized(room, "one count per distinct key")?,
            rows: 0,
            uneven: Uneven::default(),
            ragged: false,
            dup_keys: 0,
            dup_rows: 0,
            later: Vec::new(),
            most: 0,
            swept,
            dups: DupKeys::new(key_size),
            keep_dup_keys,
            proofs: 0,
        })
    }

    /// The rows whose index takes what this one holds while it grows for
    /// `more` rows, each a key of its own at the most: its lists doubled, or
    /// its table with the one twice as large made from it. `None` where both
    /// have room.
    fn grown_for(&self, more: usize) -> Option<usize> {
        let lists = self.row_hash.capacity();
        let total = self.row_hash.len().saturating_add(more);
        let keys = self.first_row.len().saturating_add(more);
        let grows = total > lists;
        let rehashes = keys.saturating_mul(3) > self.table.len().saturating_mul(2);
        (grows || rehashes).then(|| {
            let lists = if grows {
                total.max(lists.saturating_mul(2))
            } else {
                lists
            };
            lists.max(if rehashes { self.table.len() } else { 0 })
        })
    }

    /// Appends a chunk's rows, the next in file order, and inserts them.
    fn insert_chunk(
        &mut self,
        side: &Side,
        chunk: Chunk,
        key_size: usize,
        opt: &Options,
        probe: &mut [Field],
        mine: &mut [Field],
    ) -> Result<()> {
        let base = self.row_at.len();
        let total = base + chunk.at.len();
        // More rows than the estimate gave positions for: the slots are
        // packed again, wider, as `build` would have packed them for this
        // count.
        let bits = pos_bits_for(total)?;
        if bits > self.pos_bits {
            self.pos_bits = bits;
            self.pos_mask = pos_mask_of(bits);
            self.retable(self.table.len())?;
        }
        self.row_at.room(chunk.at.len(), "one offset per row")?;
        alloc::room(&mut self.row_hash, chunk.hash.len(), "one hash per row")?;
        alloc::room(
            &mut self.row_check,
            chunk.check.len(),
            "one hash check per row",
        )?;
        self.row_at.extend(&chunk.at);
        self.row_hash.extend_from_slice(&chunk.hash);
        self.row_check.extend_from_slice(&chunk.check);
        self.uneven.add(chunk.uneven);
        self.ragged |= chunk.ragged;
        drop(chunk);
        for row in base..total {
            if let Some(&soon) = self.row_hash.get(row + PREFETCH_AHEAD) {
                self.prefetch(soon);
            }
            self.insert(side, row as i32, key_size, opt, probe, mine)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    /// Indexes row `row`, which is already in `row_at` and `row_hash`. The
    /// caller counts the rows (`self.rows`): this runs once a row, serially,
    /// and is inlined into its loop.
    #[inline(always)]
    fn insert(
        &mut self,
        side: &Side,
        row: i32,
        key_size: usize,
        opt: &Options,
        probe: &mut [Field],
        mine: &mut [Field],
    ) -> Result<()> {
        let at = self.row_at.get(row as usize);
        let hash = self.row_hash[row as usize];

        let mut slot = self.slot(hash);
        let mut mine_parsed = false;
        loop {
            debug_assert!(slot < self.table.len());
            // Safety: `slot` and `next` mask into the table, whose length is
            // a power of two at least `mask + 1`.
            let word = unsafe { *self.table.get_unchecked(slot) };
            if word == EMPTY_SLOT {
                let fresh = self.slot_for(hash, self.first_row.len());
                // Safety: as above.
                unsafe { *self.table.get_unchecked_mut(slot) = fresh };
                self.first_row.push(row);
                self.occurrences.push(1);
                // Two thirds, which is what `build` sizes the table for. Half was
                // the wrong number in the wrong place: a file whose keys are
                // nearly all distinct crossed it and doubled a table that had
                // been sized precisely so it would not have to.
                if self.first_row.len() * 3 > self.table.len() * 2 {
                    self.rehash()?;
                }
                return Ok(());
            }
            // The tag rejects almost every collision without leaving this word.
            if self.tag_is(word, hash) {
                let key = self.pos_of(word);
                let candidate = self.first_row[key];
                if self.row_hash[candidate as usize] == hash
                    && self.row_check[candidate as usize] == self.row_check[row as usize]
                {
                    self.proofs += 1;
                    if self.proofs.is_multiple_of(PROOF_RELEASE) {
                        side.slab.release_all();
                    }
                    // This row's fields are re-parsed rather than carried over from
                    // the sweep because the sweep produced ten million of them and
                    // this branch wants one.
                    if !mine_parsed {
                        side.keys_at(at, key_size, mine);
                        mine_parsed = true;
                    }
                    self.keys_of(side, candidate, key_size, probe);
                    if (0..key_size).all(|i| same(&side.slab, probe[i], &side.slab, mine[i], opt)) {
                        self.occurrences[key] += 1;
                        if self.occurrences[key] == 2 {
                            self.dup_keys += 1;
                            self.dup_rows += 1; // the first occurrence counts once the key repeats
                            if self.keep_dup_keys {
                                self.dups
                                    .decode(side, key as u32, &probe[..key_size], opt)?;
                            }
                        }
                        self.dup_rows += 1;
                        let later = repeats::word(key, row);
                        alloc::push(&mut self.later, later, groups::ROWS)?;
                        return Ok(());
                    }
                }
            }
            slot = self.next(slot);
        }
    }

    /// Indexes every row on `threads` threads, each owning one region of the
    /// table: a key's region is fixed by its home slot, so each thread sees
    /// all the rows of its own keys, in file order, and the first occurrence
    /// still wins -- the answer is the serial insertion's, `first_row` and
    /// `occurrences` included. Only the probe changes: it wraps at the end of
    /// its region (`next`).
    ///
    /// During the insertion a slot holds its key's first row rather than a
    /// position in `first_row`, so the threads need no list of their own; the
    /// rows that start a key are marked in a bitmap, and once every thread is
    /// done a key's position is how many marks come before its row -- which
    /// gives `first_row` in file order, and each slot its position.
    ///
    /// Returns `false`, the table emptied again, if a region filled past nine
    /// tenths: the keys' hashes are not spread, and the serial insertion,
    /// which can grow the table, takes over.
    fn insert_parallel(
        &mut self,
        side: &Side,
        key_size: usize,
        opt: &Options,
        threads: usize,
        (mut first_row, mut occurrences): (Vec<i32>, Vec<u32>),
    ) -> Result<bool> {
        let total = self.row_hash.len();
        let cap = self.table.len();
        let mut regions = 1usize;
        while regions * 2 <= threads && cap / (regions * 2) >= MIN_REGION {
            regions *= 2;
        }
        if regions < 2 {
            return Ok(false);
        }
        let size = cap / regions;
        let shift = size.trailing_zeros();
        let firsts: Vec<AtomicU64> = std::iter::repeat_with(|| AtomicU64::new(0))
            .take(total.div_ceil(64))
            .collect();

        let mut table = std::mem::take(&mut self.table);
        let outs = {
            let parts: Vec<std::sync::Mutex<Option<&mut [u32]>>> = table
                .chunks_mut(size)
                .map(|c| std::sync::Mutex::new(Some(c)))
                .collect();
            let this = &*self;
            let firsts = &firsts;
            in_parallel(regions, |r| {
                let part = parts[r]
                    .lock()
                    .ok()
                    .and_then(|mut p| p.take())
                    .ok_or_else(|| Error::new("an index region taken twice"))?;
                this.insert_region(side, key_size, opt, r, regions, shift, part, firsts)
            })?
        };
        let mut regions_out = Vec::with_capacity(outs.len());
        for out in outs {
            regions_out.push(out?);
        }
        if regions_out.iter().any(|r| r.overfull || r.unproven) {
            table.fill(EMPTY_SLOT);
            self.table = table;
            return Ok(false);
        }

        // A key's position: the marks before its first row.
        let words: Vec<u64> = firsts.into_iter().map(AtomicU64::into_inner).collect();
        let mut before: Vec<u32> = alloc::sized(words.len() + 1, "the key positions")?;
        let mut keys = 0u32;
        for w in &words {
            before.push(keys);
            keys += w.count_ones();
        }
        before.push(keys);
        let position = |row: usize| -> usize {
            let w = row >> 6;
            let below = words[w] & ((1u64 << (row & 63)) - 1);
            (before[w] + below.count_ones()) as usize
        };

        // `first_row` in file order: each thread fills the positions of a run
        // of bitmap words, which are a run of positions.
        // `first_row` and `occurrences` came in one per row, written; there is a
        // key per row at most.
        first_row.truncate(keys as usize);
        occurrences.truncate(keys as usize);
        {
            let ways = threads.max(1);
            let mut rest: &mut [i32] = &mut first_row;
            let mut runs = Vec::with_capacity(ways);
            let mut lo = 0usize;
            for t in 0..ways {
                let hi = words.len() * (t + 1) / ways;
                let len = (before[hi] - before[lo]) as usize;
                let (run, tail) = rest.split_at_mut(len);
                runs.push(std::sync::Mutex::new(Some((lo, hi, run))));
                rest = tail;
                lo = hi;
            }
            let words = &words;
            let done = in_parallel(ways, |t| {
                let (lo, hi, run) = runs[t]
                    .lock()
                    .ok()
                    .and_then(|mut r| r.take())
                    .ok_or_else(|| Error::new("a run of keys taken twice"))?;
                let mut at = 0usize;
                for (w, &bits) in words[lo..hi].iter().enumerate() {
                    let mut bits = bits;
                    while bits != 0 {
                        let bit = bits.trailing_zeros() as usize;
                        run[at] = (((lo + w) << 6) | bit) as i32;
                        at += 1;
                        bits &= bits - 1;
                    }
                }
                Ok(())
            })?;
            for d in done {
                d?;
            }
        }

        // Each slot's row becomes its key's position.
        {
            let pos_mask = self.pos_mask;
            let ways = threads.max(1);
            let span = cap.div_ceil(ways);
            let parts: Vec<std::sync::Mutex<Option<&mut [u32]>>> = table
                .chunks_mut(span)
                .map(|c| std::sync::Mutex::new(Some(c)))
                .collect();
            let done = in_parallel(parts.len(), |t| {
                let part = parts[t]
                    .lock()
                    .ok()
                    .and_then(|mut p| p.take())
                    .ok_or_else(|| Error::new("an index region taken twice"))?;
                rows_to_positions(part, pos_mask, &words, &before);
                Ok(())
            })?;
            for d in done {
                d?;
            }
        }

        // Made once, beside the regions' own, which doubled as they filled.
        // Counted by the rows alone: how these are spread over the regions,
        // and which region comes first, is another matter on every run.
        let rows: usize = regions_out.iter().map(|r| r.later.len()).sum();
        let mut later: Vec<u64> = alloc::sized(rows, groups::ROWS)?;
        let most = 3 * rows;
        for region in regions_out {
            for (row, n) in region.counts {
                occurrences[position(row as usize)] = n;
            }
            for (i, &row) in region.dups.at.iter().enumerate() {
                let cells = (0..key_size).map(|c| region.dups.values.cell(i, c));
                let room = side.dups.as_deref();
                self.dups.push(position(row as usize) as u32, cells, room)?;
            }
            self.dup_keys += region.dup_keys;
            self.dup_rows += region.dup_rows;
            later.extend(region.later.into_iter().map(|later| {
                let (first, row) = repeats::parts(later);
                repeats::word(position(first), row)
            }));
        }

        self.table = table;
        self.region_mask = size - 1;
        self.first_row = first_row;
        self.occurrences = occurrences;
        self.later = later;
        self.most = (most * 8) as u64;
        self.rows = total as i64;
        Ok(true)
    }

    /// One region's share of `insert_parallel`: every row whose key's home
    /// slot is in region `r` (of `regions`, each `1 << shift` slots), in file
    /// order, into `part`, that region's slots. A slot holds its key's first
    /// row; `firsts` marks those rows.
    #[allow(clippy::too_many_arguments)]
    fn insert_region(
        &self,
        side: &Side,
        key_size: usize,
        opt: &Options,
        r: usize,
        regions: usize,
        shift: u32,
        part: &mut [u32],
        firsts: &[AtomicU64],
    ) -> Result<Region> {
        let mut out = Region {
            dups: DupKeys::new(key_size),
            ..Region::default()
        };
        let region_mask = part.len() - 1;
        let full = part.len() / 10 * 9;
        let mut keys = 0usize;
        let mut probe = alloc::filled(ABSENT, side.width, ROW_SCRATCH)?;
        let mut mine = alloc::filled(ABSENT, side.width, ROW_SCRATCH)?;
        // Rows whose hash matched an earlier key's in full, each with that
        // key's first row, and the first rows whose key has just repeated.
        // Proving a match reads both rows' keys from the file, and a repeated
        // key is anywhere in it -- past memory, a read from the disk each. So
        // their pages are asked for when the match is found and the keys
        // compared after the loop, when those reads have long finished,
        // rather than the region waiting on each in turn: with the next
        // file's read-ahead queued on the disk, 7,500 such waits took B's
        // insertion at 150M rows from 4.6s to 10.2s.
        let mut repeated: Vec<usize> = Vec::new();
        // Only one row in `regions` is this region's, so look that much
        // further ahead for the next line to fetch.
        let ahead = PREFETCH_AHEAD * regions;
        for row in 0..self.row_hash.len() {
            let hash = self.row_hash[row];
            let home = self.slot(hash);
            if let Some(&soon) = self.row_hash.get(row + ahead) {
                let s = self.slot(soon);
                if s >> shift == r {
                    prefetch_slot(part, s & region_mask);
                }
            }
            if home >> shift != r {
                continue;
            }
            let mut slot = home & region_mask;
            loop {
                let word = part[slot];
                if word == EMPTY_SLOT {
                    part[slot] = self.slot_for(hash, row);
                    firsts[row >> 6].fetch_or(1 << (row & 63), Ordering::Relaxed);
                    keys += 1;
                    if keys > full {
                        out.overfull = true;
                        return Ok(out);
                    }
                    break;
                }
                if self.tag_is(word, hash) {
                    let candidate = self.pos_of(word);
                    if self.row_hash[candidate] == hash
                        && self.row_check[candidate] == self.row_check[row]
                    {
                        // Taken as the same key now, proved below.
                        side.slab.will_need(self.row_at.get(row) as usize, PAGE);
                        side.slab
                            .will_need(self.row_at.get(candidate) as usize, PAGE);
                        let later = repeats::word(candidate, row as i32);
                        alloc::push(&mut out.later, later, groups::ROWS)?;
                        let n = out.counts.entry(candidate as i32).or_insert(1);
                        *n += 1;
                        if *n == 2 {
                            out.dup_keys += 1;
                            out.dup_rows += 1; // the first occurrence counts once the key repeats
                            if self.keep_dup_keys {
                                alloc::push(&mut repeated, candidate, "a repeated key")?;
                            }
                        }
                        out.dup_rows += 1;
                        break;
                    }
                }
                slot = (slot + 1) & region_mask;
            }
        }

        // Equal stored hashes over different keys: common now that the
        // stored hash is 32 bits, and then the serial insertion, which
        // proves each match before it takes it, has the answer.
        for &later in &out.later {
            let (candidate, row) = repeats::parts(later);
            side.keys_at(self.row_at.get(row as usize), key_size, &mut mine);
            side.keys_at(self.row_at.get(candidate), key_size, &mut probe);
            if !(0..key_size).all(|i| same(&side.slab, probe[i], &side.slab, mine[i], opt)) {
                out.unproven = true;
                return Ok(out);
            }
        }
        for candidate in repeated {
            side.keys_at(self.row_at.get(candidate), key_size, &mut probe);
            // Weighed once they are the index's (`insert_parallel`).
            let row = &mut out.dups.row;
            row.clear();
            if row
                .push_row(&side.slab, &probe[..key_size], opt, DUP_VALUES)
                .is_ok()
            {
                let row = std::mem::take(row);
                out.dups
                    .push(candidate as u32, row.cells(0, key_size), None)?;
                out.dups.row = row;
            }
        }
        Ok(out)
    }

    fn fields_of(&self, side: &Side, row: i32, out: &mut [Field]) {
        side.fields_at(self.row_at.get(row as usize), out);
    }

    fn keys_of(&self, side: &Side, row: i32, key_size: usize, out: &mut [Field]) {
        side.keys_at(self.row_at.get(row as usize), key_size, out);
    }

    fn slot(&self, hash: u32) -> usize {
        // The stored hash is already the folded hash the 64-bit build
        // masked here, so the slot -- and the whole probe order -- is
        // unchanged by the narrowing.
        (hash as usize) & self.mask
    }

    /// The slot a probe tries after `slot`: the next one, wrapping at the end
    /// of `slot`'s region rather than the table's. One region is the table.
    #[inline]
    fn next(&self, slot: usize) -> usize {
        (slot & !self.region_mask) | ((slot + 1) & self.region_mask)
    }

    /// Starts the fetch of the slot `hash` will land in, without waiting for it.
    ///
    /// Every probe of this table is a random access into tens of megabytes, so
    /// it misses to memory, and the row after it needs a different line: the loop
    /// spends most of its time waiting on a load whose address was known long
    /// before it was issued. Asking for the line `PREFETCH_AHEAD` rows early
    /// turns that serial chain of misses into overlapping ones.
    #[inline]
    fn prefetch(&self, hash: u32) {
        // Checked where tests run with debug assertions: a prefetch shows
        // nothing a test could see.
        debug_assert!(self.slot(hash) < self.table.len());
        #[cfg(target_arch = "x86_64")]
        // Safety: `slot` masks into the table's length, so the pointer is in
        // bounds, and a prefetch has no architectural effect in any case.
        unsafe {
            use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
            _mm_prefetch::<_MM_HINT_T0>(self.table.as_ptr().add(self.slot(hash)) as *const i8);
        }
        #[cfg(not(target_arch = "x86_64"))]
        let _ = hash;
    }

    /// Only reached if the row count was underestimated: `build` sizes the table
    /// for the rows it is about to insert, so the common path never grows it.
    fn rehash(&mut self) -> Result<()> {
        self.retable(self.table.len() * 2)
    }

    /// Lays every distinct key out again in a table of `size` slots.
    fn retable(&mut self, size: usize) -> Result<()> {
        self.table = empty_table(size)?;
        self.mask = size - 1;
        self.region_mask = self.mask;
        for key in 0..self.first_row.len() {
            let row = self.first_row[key];
            let hash = self.row_hash[row as usize];
            let mut slot = self.slot(hash);
            while self.table[slot] != EMPTY_SLOT {
                slot = self.next(slot);
            }
            self.table[slot] = self.slot_for(hash, key);
        }
        Ok(())
    }

    /// The row carrying `fields`' key in this index, or `None`. `other` is the
    /// side those fields live in, which is the opposite file when this is a join
    /// probe. `probe` is scratch the caller owns: the join runs several ranges
    /// at once, and a buffer hanging off the index would be shared between them.
    ///
    /// On `Some`, `probe` holds that row's fields — it is what the key columns
    /// were compared against. The join used to parse the row
    /// again on the line after this one returned, which is a second parse of
    /// every matched row in the file.
    ///
    #[allow(clippy::too_many_arguments)]
    fn lookup(
        &self,
        side: &Side,
        other: &Slab,
        fields: Option<&[Field]>,
        hash: u32,
        check: u8,
        key_size: usize,
        opt: &Options,
        span: Option<Proof<'_>>,
        probe: &mut [Field],
    ) -> Option<(i32, bool)> {
        let mut slot = self.slot(hash);
        loop {
            let word = self.table[slot];
            if word == EMPTY_SLOT {
                return None;
            }
            if self.tag_is(word, hash) {
                let candidate = self.first_row[self.pos_of(word)];
                if self.row_hash[candidate as usize] == hash
                    && self.row_check[candidate as usize] == check
                {
                    // The bytes first, where the caller offered them. A candidate
                    // whose row opens with the same bytes as far as either file
                    // reads has the same keys and the same columns, and neither
                    // row needs parsing to say so. A candidate the tag let
                    // through with a different key fails this on its first few
                    // bytes, so the cost of being wrong is a handful of them.
                    let proved = match span {
                        Some(Proof::Csv { bytes, delimiter }) => {
                            self.row_matches(side, candidate, bytes, delimiter)
                        }
                        Some(Proof::Json { bytes }) => self.json_matches(side, candidate, bytes),
                        None => false,
                    };
                    if proved {
                        return Some((candidate, true));
                    }
                    // No fields: the caller has the span but has not parsed the
                    // row. A candidate the bytes do not settle is returned
                    // unproven; the caller parses and re-looks-up with the key
                    // check, which also covers the hash collision this skips.
                    let fields = match fields {
                        Some(f) => f,
                        None => return Some((candidate, false)),
                    };
                    self.fields_of(side, candidate, probe);
                    if (0..key_size).all(|i| same(&side.slab, probe[i], other, fields[i], opt)) {
                        return Some((candidate, false));
                    }
                }
            }
            slot = self.next(slot);
        }
    }

    /// Whether `candidate`'s row opens with exactly `bytes` and names nothing this
    /// run tracks in what follows.
    ///
    /// The second half is the whole difference from CSV. A byte-equal prefix says
    /// the two rows hold the same values *written in the prefix*; it cannot say
    /// the mate does not name one of them again further on, and in JSON a repeated
    /// name takes its last value. What is left to scan is the trailing ignored
    /// columns, which is the only reason this is cheaper than parsing the row.
    fn json_matches(&self, side: &Side, candidate: i32, bytes: &[u8]) -> bool {
        let Some(parser) = side.parser() else {
            return false;
        };
        let data = side.slab.data();
        let lo = self.row_at.get(candidate as usize) as usize;
        let end = row_end(self, candidate, data.len());
        json_rows_match(parser, bytes, data, lo, end)
    }

    /// Whether `candidate`'s row opens with exactly `bytes` and ends that run on
    /// a field boundary.
    ///
    /// The boundary is what makes the run a whole number of columns rather than
    /// a truncation of one: without it `12,3` would match a row opening `12,34`.
    #[inline(always)]
    fn row_matches(&self, side: &Side, candidate: i32, bytes: &[u8], delimiter: u8) -> bool {
        let data = side.slab.data();
        let from = self.row_at.get(candidate as usize) as usize;
        let Some(to) = from.checked_add(bytes.len()) else {
            return false;
        };
        if to > data.len() {
            return false;
        }
        if to < data.len() && data[to] != delimiter && data[to] != b'\n' {
            return false;
        }
        data[from..to] == *bytes
    }

    fn unique_keys(&self) -> i64 {
        self.first_row.len() as i64
    }
}

// ---------------------------------------------------------------------------
// The sweep: finding and hashing every row, in parallel
// ---------------------------------------------------------------------------

fn sweep(
    side: &Side,
    key_size: usize,
    opt: &Options,
    threads: usize,
    sink: Option<&RowSink<'_>>,
) -> Result<(Vec<Chunk>, Vec<Part>)> {
    match &side.rows {
        Rows::Text {
            parser, keys, from, ..
        } => sweep_text(side, keys, parser, *from, key_size, opt, threads, sink),
        Rows::Columnar { rows, .. } => {
            debug_assert!(sink.is_none(), "the fused join is text only");
            sweep_columnar(side, *rows, key_size, opt, threads).map(|c| (c, Vec::new()))
        }
    }
}

/// A fused sweep worker's part, with the rows of the chunk it joined.
struct SweptPart {
    part: Part,
    rows: std::ops::Range<usize>,
}

/// What the sweep hands each row to, when the join runs inside it.
///
/// Each sweep worker owns its part's `Part` and `RowScratch`; the sink only
/// carries the shared join state, so `&RowSink` is `Sync` and no row takes a
/// lock. The worker returns its `Part` with its chunk, and the parts are
/// folded after the sweep.
struct RowSink<'a> {
    ctx: &'a JoinCtx<'a>,
    /// B's seen bitmap: rows the sweep matched set their bit here, with a
    /// plain atomic OR — the one shared write, and it is idempotent.
    seen: &'a [AtomicU64],
    nc: usize,
    /// Whether each worker's part copies the rows the report may show.
    keep_rows: bool,
    /// The room those copies may take, all the parts together.
    kept_room: std::sync::Arc<KeptRoom>,
}

impl RowSink<'_> {
    /// Takes back what a sweep wrote outside its own parts: B's seen bits and
    /// the release counts. For a sweep from a guessed chunk start that turned
    /// out to be inside a row: its parts are dropped, but a row it read from
    /// the middle of a quoted field may carry a key B has, and that B row,
    /// marked seen, would never be added.
    ///
    /// Everything is reset rather than only the wrong chunks' marks: the sweep
    /// that is undone is the first and only one to write either, so the reset
    /// is to the state the join started from, and the sweep that follows marks
    /// every real row again. Called only after a wrong guess, and once every
    /// worker of the undone sweep has finished; a sweep whose guesses were
    /// right pays nothing.
    fn undo(&self) {
        for word in self.seen {
            word.store(0, Ordering::Relaxed);
        }
        self.ctx.releases.restart();
    }

    /// A worker's own join state: its part's counts and its row scratch.
    fn worker(&self) -> Result<(Part, RowScratch)> {
        let runs_len = self.ctx.runs.as_ref().map_or(0, Runs::len);
        let mut part = Part::blank(self.nc)?;
        part.kept.on = self.keep_rows;
        part.kept.room = Some(std::sync::Arc::clone(&self.kept_room));
        Ok((part, RowScratch::new(self.ctx.width, runs_len)?))
    }

    /// Joins one row into the worker's own part: its index in its chunk
    /// (the pick id until `build` makes it the file's, and the proof backoff's
    /// counter), its byte range, key hash, and the next row's hash for the
    /// lookup prefetch (`None` at a chunk's end).
    #[allow(clippy::too_many_arguments)]
    fn row(
        &self,
        part: &mut Part,
        scratch: &mut RowScratch,
        j: usize,
        from: u64,
        end: u64,
        hash: u32,
        check: u8,
        next_hash: Option<u32>,
    ) {
        if let Some(next) = next_hash {
            self.ctx.bi.prefetch(next);
        }
        let mate = join_row(
            self.ctx,
            part,
            scratch,
            j as i32,
            from as usize,
            end as usize,
            hash,
            check,
            j,
            self.seen,
        );
        if mate >= 0 {
            matched_b(self.ctx, scratch, mate);
        }
    }
}

/// Runs `each` over `0..parts` on that many threads, collecting what they return
/// in order. A thread that cannot be spawned is not a failure: it is the same
/// work, done here.
///
/// Both lists -- the threads started and what they return -- are sized before
/// the first thread starts. Grown as the results came in, the list of results
/// was the first allocation after every part's work was done, and at 16
/// threads under a heap limit its growth from one entry to four ("memory
/// allocation of 1568 bytes failed") aborted the process with the sweep's
/// chunks in hand (the 200,000-row pair at `ulimit -d` 6.3 MB). Sized first, a
/// heap limit refuses them with no thread running, so nothing is left to join.
pub(crate) fn in_parallel<T, F>(parts: usize, each: F) -> Result<Vec<Result<T>>>
where
    T: Send,
    F: Fn(usize) -> Result<T> + Sync,
{
    let mut out: Vec<Result<T>> = alloc::sized(parts.max(1), "the list of the threads' results")?;
    if parts <= 1 {
        out.push(each(0));
        return Ok(out);
    }
    std::thread::scope(|scope| -> Result<()> {
        let mut handles = alloc::sized(parts - 1, "the list of the threads started")?;
        for i in 1..parts {
            handles.push(parallel::spawn_at(scope, &each, i));
        }
        out.push(each(0));
        for handle in handles {
            out.push(
                handle
                    .join()
                    .unwrap_or_else(|_| Err(Error::new("a comparison worker panicked"))),
            );
        }
        Ok(())
    })?;
    Ok(out)
}

/// Parses and hashes every row of a mapped text file, in `threads` chunks.
///
/// A CSV split has to land on a row boundary, and a newline inside a quoted
/// field is not one. `chunk_bounds` can settle that by counting the quotes
/// before each split -- but that count is a pass over the front of the file on
/// one thread before any chunk starts, and at two chunks a file it read half the
/// file: 0.13-0.16s a side on a 4M-row pair, as long as a chunk's own sweep.
///
/// So the split is guessed first -- the next newline, as for JSON -- and
/// checked after. The first chunk starts at a real row, so the row it finishes
/// on ends at the first real row start past its boundary; if that is where the
/// next chunk began, the boundary was real, and the same holds down the line.
/// Only if a guess was wrong -- a quoted newline at the split -- is the sweep
/// run again on counted bounds, which is exactly what it did before, and
/// those are checked the same way: the count is right only while every quote
/// in the file opens or closes a field. A chunk that started on a wrong
/// bound parsed garbage, so its rows *and its errors* are discarded unread.
///
/// A top-level JSON array is checked the same way. Pretty-printed, it spreads
/// a row over lines, and a line that opens an object may open one nested in a
/// row; a chunk started there read half rows and dropped the rest, so a
/// 200k-row array counted as 100,718 at four threads. Its counted bounds come
/// from a walk that keeps the depth. Newline-delimited JSON needs no check: a
/// newline cannot sit inside a JSON value, so every line is a row.
#[allow(clippy::too_many_arguments)]
fn sweep_text(
    side: &Side,
    keys: &RowParser,
    whole: &RowParser,
    from: usize,
    key_size: usize,
    opt: &Options,
    threads: usize,
    sink: Option<&RowSink<'_>>,
) -> Result<(Vec<Chunk>, Vec<Part>)> {
    let data = side.slab.data();
    if from >= data.len() {
        return Ok((Vec::new(), Vec::new()));
    }
    let dialect = side.slab.dialect();
    if dialect == Dialect::Csv || (dialect == Dialect::Json && json_framed(data)) {
        let guessed = chunk_bounds(data, from, threads, dialect, false)?;
        if let Some(swept) = sweep_checked(side, keys, whole, &guessed, key_size, opt, sink)? {
            return Ok(swept);
        }
        // A wrong guess joined garbage rows; the garbage parts are dropped,
        // what they marked in B is taken back, and the counted sweep re-joins
        // the real rows into fresh ones.
        if let Some(sink) = sink {
            sink.undo();
        }
        if dialect == Dialect::Csv {
            // The count is by quote parity, which a quote that is content
            // (`5" nail`) throws off, so its bounds are checked like the
            // guess's: a pair with one such quote ahead of a quoted field
            // of many lines at a split read 203,217 rows of a 200,000-row
            // file at four threads. Where they don't hold either, the file
            // is swept as one chunk, which starts at a real row and so
            // needs no bound.
            let counted = chunk_bounds(data, from, threads, dialect, true)?;
            if let Some(swept) = sweep_checked(side, keys, whole, &counted, key_size, opt, sink)? {
                return Ok(swept);
            }
            if let Some(sink) = sink {
                sink.undo();
            }
            return sweep_all(side, keys, whole, &[from, data.len()], key_size, opt, sink);
        }
    }
    let bounds = chunk_bounds(data, from, threads, dialect, true)?;
    sweep_all(side, keys, whole, &bounds, key_size, opt, sink)
}

/// The lists a sweep's chunks and joined parts are gathered into, one entry a
/// chunk, sized before the sweep starts. Made after it, they were the first
/// allocations with every chunk in hand, the heap at its fullest, and at 16
/// threads under a heap limit the parts' list ("memory allocation of 2496
/// bytes failed") aborted the process where the sweep itself had fitted.
fn swept_lists(parts: usize) -> Result<(Vec<Chunk>, Vec<Part>)> {
    Ok((
        alloc::sized(parts, "the list of a sweep's chunks")?,
        alloc::sized(parts, "the list of a sweep's joined parts")?,
    ))
}

/// Sweeps the chunks `bounds` gives, taking each bound as a real row start.
fn sweep_all(
    side: &Side,
    keys: &RowParser,
    whole: &RowParser,
    bounds: &[usize],
    key_size: usize,
    opt: &Options,
    sink: Option<&RowSink<'_>>,
) -> Result<(Vec<Chunk>, Vec<Part>)> {
    let (mut chunks, mut fparts) = swept_lists(bounds.len() - 1)?;
    for r in sweep_chunks(side, keys, whole, bounds, key_size, opt, sink)? {
        let (chunk, _, fpart) = r?;
        chunks.push(chunk);
        if let Some(p) = fpart {
            fparts.push(p);
        }
    }
    Ok((chunks, fparts))
}

/// Sweeps the chunks `bounds` gives and checks each bound was a real row
/// start: the first chunk starts at one, so the row it finishes on ends at
/// the first real row start past its boundary, and if that is where the next
/// chunk began, that bound was real too, and so on down the line. `None`
/// when one was not: a chunk that started there parsed garbage, so its rows
/// *and its errors* are discarded unread.
fn sweep_checked(
    side: &Side,
    keys: &RowParser,
    whole: &RowParser,
    bounds: &[usize],
    key_size: usize,
    opt: &Options,
    sink: Option<&RowSink<'_>>,
) -> Result<Option<(Vec<Chunk>, Vec<Part>)>> {
    let parts = bounds.len() - 1;
    let (mut chunks, mut fparts) = swept_lists(parts)?;
    let mut swept = sweep_chunks(side, keys, whole, bounds, key_size, opt, sink)?.into_iter();
    for i in 0..parts {
        // Chunk i started at a real row: chunk 0 by construction, and every
        // later one because the loop only gets here past the check below.
        let (chunk, end, fpart) = swept.next().expect("one result per chunk")?;
        chunks.push(chunk);
        if let Some(p) = fpart {
            fparts.push(p);
        }
        if i + 2 < bounds.len() && end != bounds[i + 1] {
            return Ok(None);
        }
    }
    Ok(Some((chunks, fparts)))
}

/// A cheap estimate of how many rows start in `data[begin..stop]`, to pre-size
/// a chunk's lists so the sweep's per-row push does not reallocate (see the
/// sweep). Lines in a bounded sample of the range, scaled to the whole range,
/// then a sixteenth on top for sampling noise on data whose rows are not all
/// one size; a quoted field may hold a newline, so the sample overcounts
/// rather than under. The exact count is what the sweep pushes; this only
/// sizes the buffers. The margin is small because it is reserved by both
/// files' sweeps at once and is still held while the first index is built:
/// half again on top was 6.5 bytes more a row on each side, and under a heap
/// limit that was the difference between the fit check's early refusal and
/// running out inside the first build. A range whose rows run shorter than its
/// sample grows by doubling, as an unsized list would.
///
/// Empty lines are not rows (the sweep skips them), and a directory's parts are
/// joined with every header after the first blanked to newlines, an empty line
/// for each byte it had (`many::placed`). Counted as rows, a sample crowded
/// with small parts sized a chunk at many times its rows: a directory of 500
/// parts, half of them one row each, peaked at 251 MB where the same rows as
/// one file took 18. So the sample is of bytes on lines that hold something:
/// empty lines are neither counted nor scaled, and the sample reads on past
/// them until it has its 32 KiB of them or the range ends. Past the sample, the
/// range is taken to be as full as the sample's lines, which is an overcount
/// wherever more empty lines follow, as before.
///
/// Kept out of the sweep: inlined, it moved the sweep loop's own code, and a
/// comparison of 50k rows a side took 0.27-0.44% more instructions, where
/// out of line this count takes 0.09%.
#[inline(never)]
fn chunk_rows_estimate(data: &[u8], begin: usize, stop: usize) -> usize {
    // 32 KiB settles a row size to a few percent on any file big enough to be
    // chunked, and costs far less than the reallocs it prevents.
    const SAMPLE: usize = 32 << 10;
    let len = stop.saturating_sub(begin);
    if len == 0 {
        return 0;
    }
    // Read a block at a time, each as long as the sample still wants: one
    // block where no line is empty. A block is never shorter than a few KiB,
    // so a long run of empty lines is read in few calls; all of it is at most
    // the range, which the sweep reads anyway.
    let (mut at, mut lines, mut empty) = (begin, 0usize, 0usize);
    while at < stop && (at - begin) - empty < SAMPLE {
        let want = SAMPLE - ((at - begin) - empty);
        let to = stop.min(at.saturating_add(want.max(SAMPLE / 8)));
        let (l, e) = count_lines(data, at, to);
        lines += l;
        empty += e;
        at = to;
    }
    let full = (at - begin) - empty;
    let rows = if full == 0 {
        0
    } else {
        (lines - empty)
            .saturating_mul(len - empty)
            .saturating_div(full)
    }
    .saturating_add(1);
    rows.saturating_add(rows / 16).saturating_add(1)
}

/// The rows bytes `begin..stop` of a text file's sweep takes room for ahead:
/// [`chunk_rows_estimate`], and under a stated budget no more than the file
/// was planned for ([`Side::planned`]).
///
/// The chunk's first bytes may be its shortest rows: 3,000 rows of 300 bytes
/// and 3 MB took room for 300,000, 4 MB of a budget of 8. A budget is planned
/// from windows of the whole file, and the lists of more rows than that gave
/// grow as they come. Out of line, as the estimate is and for its reason.
#[inline(never)]
fn chunk_rows_room(side: &Side, begin: usize, stop: usize) -> usize {
    let data = side.slab.data();
    let room = chunk_rows_estimate(data, begin, stop);
    let Some(rows) = side.planned else {
        return room;
    };
    let part = u128::from(rows) * (stop - begin) as u128 / data.len().max(1) as u128;
    let part = usize::try_from(part).unwrap_or(usize::MAX);
    room.min(part.saturating_add(part / 16).saturating_add(1))
}

/// One chunk per pair of `bounds`, each returned with the offset its sweep
/// stopped at (the start of the first row past its boundary, or the end of the
/// file) and, when the fused join is running, the worker's own joined part.
/// `Err` when the heap has no room for the list they are returned in.
#[allow(clippy::type_complexity)]
fn sweep_chunks(
    side: &Side,
    keys: &RowParser,
    whole: &RowParser,
    bounds: &[usize],
    key_size: usize,
    opt: &Options,
    sink: Option<&RowSink<'_>>,
) -> Result<Vec<Result<(Chunk, usize, Option<Part>)>>> {
    // Chosen once for the file, so that a pair with no JSON reading of text
    // keys asks nothing more of a row than it did.
    if side.slab.json_text() {
        sweep_chunks_as::<true>(side, keys, whole, bounds, key_size, opt, sink)
    } else {
        sweep_chunks_as::<false>(side, keys, whole, bounds, key_size, opt, sink)
    }
}

/// [`sweep_chunks`], `JSON_TEXT` being whether a text key cell that may be a
/// JSON object or array is hashed as one (`slab::text_as_json`).
#[allow(clippy::type_complexity)]
fn sweep_chunks_as<const JSON_TEXT: bool>(
    side: &Side,
    keys: &RowParser,
    whole: &RowParser,
    bounds: &[usize],
    key_size: usize,
    opt: &Options,
    sink: Option<&RowSink<'_>>,
) -> Result<Vec<Result<(Chunk, usize, Option<Part>)>>> {
    let data = side.slab.data();
    let parts = bounds.len() - 1;
    // Asked once for the file rather than once a row (see `key_hash_plain`).
    let plain_keys = !normal::rewrites(opt) && narrow_hash().is_none();
    let hash_keys = keyhash::keys();
    let widest = Widest::detect();
    in_parallel(parts, |i| {
        let (begin, stop) = (bounds[i], bounds[i + 1]);
        // Pre-sized from the chunk's own bytes so the per-row push never
        // reallocates. A growing Vec's realloc cost -- and whether the
        // allocator can extend it in place rather than copy -- depends on the
        // heap layout, which depends on how the threads interleaved; that was
        // the source of the threaded count's ~0.4% wobble at 50k. Sized from a
        // newline sample, the count no longer depends on the interleaving.
        let room = chunk_rows_room(side, begin, stop);
        let mut chunk = Chunk {
            at: alloc::sized(room, "one offset per row")?,
            hash: alloc::sized(room, "one hash per row")?,
            check: alloc::sized(room, "one hash check per row")?,
            uneven: Uneven::default(),
            ragged: false,
        };
        // The fused join's counts live in the worker that joined them: no
        // lock, no sharing, just returned with the chunk.
        let mut fused = sink.map(|s| s.worker()).transpose()?;
        let mut fields = vec![ABSENT; key_size.max(1)];
        let mut whole_fields = alloc::filled(ABSENT, side.width, ROW_SCRATCH)?;
        let mut pos = begin;
        // A carriage return that is all of the file's last line ends it, with
        // nothing on it. Asked in the loop it took five instructions a row.
        let last = data.len() - usize::from(data.ends_with(b"\n\r"));
        let stop = stop.min(last);
        // Where the sweep next has more to do than read a row, the release of
        // what it has read among it. One comparison a row; testing whether
        // the file is released and how far the sweep has come since took two
        // more instructions a row on the perf gate's 200k-row pair once the
        // presize moved out of the loop.
        let mut stops = Stops::new(side, keys.csv_delimiter(), widest, begin, stop);
        let mut next_stop = stops.next();
        // Rows that *start* in this chunk belong to it; the last one is finished
        // past the boundary rather than cut in half.
        while pos < stop {
            match data[pos] {
                // A line with nothing on it is not a row.
                b'\n' => {
                    pos += 1;
                    continue;
                }
                b'\r' if pos + 1 < data.len() && data[pos + 1] == b'\n' => {
                    pos += 2;
                    continue;
                }
                _ => {}
            }
            let (next, over) = keys.parse_as::<true>(widest, data, pos, data.len(), &mut fields);
            if over != 0 {
                uneven_row(&mut stops, keys, pos..next, over, opt, &mut chunk)?;
            }
            // A field cannot be longer than the row that holds it, so only a row
            // over the cap can hide an over-long column the key parser did not
            // look at. That row is re-read in full to find it. At a hundred and
            // eighty bytes a row this is one comparison and never taken; the
            // check it replaces walked twenty fields of every row of the file.
            let over = next.saturating_sub(pos) as u64 > MAX_FIELD_LEN;
            if fields.contains(&TOO_LONG)
                || (over && {
                    whole.parse(data, pos, data.len(), &mut whole_fields);
                    whole_fields.contains(&TOO_LONG)
                })
            {
                return Err(stops.too_long(pos..next));
            }
            let hash = match plain_keys
                .then(|| key_hash_plain::<JSON_TEXT>(data, &fields[..key_size], hash_keys))
            {
                Some(Some(h)) => h,
                _ => key_hash(&side.slab, &fields, key_size, opt),
            };
            // Folded here, once, at the sweep: every later use -- the
            // tag, the slot, the equality filter -- reads the stored
            // value, so a stored hash is always the same 32 bits.
            chunk.push(pos as u64, fold(hash), check_of(hash))?;
            // The row before this one ends where this one starts, and its
            // pages are still hot: the fused join takes it now, rather than
            // re-reading it after the sweep.
            if let (Some(s), Some((part, scratch))) = (sink, fused.as_mut())
                && chunk.at.len() >= 2
            {
                let j = chunk.at.len() - 2;
                s.row(
                    part,
                    scratch,
                    j,
                    chunk.at[j],
                    pos as u64,
                    chunk.hash[j],
                    chunk.check[j],
                    Some(chunk.hash[j + 1]),
                );
            }
            if next <= pos {
                break; // no progress: a malformed tail rather than an endless loop
            }
            // Everything behind `next` has been parsed and, in the fused join,
            // joined.
            if next >= next_stop {
                next_stop = stops.pass(pos..next)?;
            }
            pos = next;
        }
        // The chunk's last row ends where the sweep stopped.
        if let (Some(s), Some((part, scratch))) = (sink, fused.as_mut())
            && let Some(&lo) = chunk.at.last()
        {
            let j = chunk.at.len() - 1;
            s.row(
                part,
                scratch,
                j,
                lo,
                pos as u64,
                chunk.hash[j],
                chunk.check[j],
                None,
            );
        }
        if let (Some(s), Some((_, scratch))) = (sink, fused.as_mut()) {
            settle_b(s.ctx, scratch);
        }
        stops.finish(pos);
        let pos = if pos == last { data.len() } else { pos };
        Ok((chunk, pos, fused.map(|(part, _)| part)))
    })
}

/// Counts, or refuses, the row that is `row` of the file, with `over` fields
/// more than the header, or fewer where that is negative ([`Uneven::row`]):
/// for what else is wrong with it first, which may be why.
#[cold]
#[inline(never)]
fn uneven_row(
    stops: &mut Stops<'_>,
    keys: &RowParser,
    row: std::ops::Range<usize>,
    over: isize,
    opt: &Options,
    chunk: &mut Chunk,
) -> Result<()> {
    chunk.ragged = true;
    stops.row(row.clone())?;
    let side = stops.side;
    let data = side.slab.data();
    let extra = over > 0 && keys.extra_holds(&data[row.clone()], over.unsigned_abs());
    let line = || crate::source::line_of(data, row.start);
    chunk.uneven.row(over, extra, opt, &side.path, line)
}

/// Hashes every row of an already-materialised columnar file. There is nothing
/// to find — row `n` is row `n` — so this splits into equal ranges.
fn sweep_columnar(
    side: &Side,
    rows: usize,
    key_size: usize,
    opt: &Options,
    threads: usize,
) -> Result<Vec<Chunk>> {
    let parts = threads.clamp(1, rows.div_ceil(1 << 14).max(1));
    let results = in_parallel(parts, |i| {
        let lo = rows * i / parts;
        let hi = rows * (i + 1) / parts;
        let mut chunk = Chunk {
            at: alloc::sized(hi - lo, "one offset per row")?,
            hash: alloc::sized(hi - lo, "one hash per row")?,
            check: alloc::sized(hi - lo, "one hash check per row")?,
            uneven: Uneven::default(),
            ragged: false,
        };
        let mut fields = alloc::filled(ABSENT, side.width, ROW_SCRATCH)?;
        for row in lo..hi {
            side.fields_at(row as u64, &mut fields);
            chunk.at.push(row as u64);
            // Same fold and check as the text sweep.
            let h = key_hash(&side.slab, &fields, key_size, opt);
            chunk.hash.push(fold(h));
            chunk.check.push(check_of(h));
        }
        Ok(chunk)
    })?;
    results.into_iter().collect()
}

/// Where each chunk begins, as offsets of real row starts.
///
/// The nominal split is `size / threads`, walked forward to the next row. Walking
/// forward is the whole difficulty for CSV: a newline inside a quoted field is
/// not a row boundary, and a thread starting mid-file cannot tell whether it is
/// inside one. Parity settles it — every `"` toggles in-quote state, including
/// both halves of a doubled quote, which toggles twice and so correctly leaves
/// the state alone, so the count of quotes before a position says whether that
/// position is inside a field. Counting them is a scan for one byte, far cheaper
/// than parsing, and it splits across the same threads.
///
/// Newline-delimited JSON needs none of that: a raw newline inside a string is
/// not valid JSON, so every newline ends a record. A pretty-printed top-level
/// array does: its rows span lines, and objects nested in them open lines too.
/// The guess is the next line that opens an object at the column the first row
/// opened at; counted, it is the next object at the array's own depth.
fn chunk_bounds(
    data: &[u8],
    from: usize,
    threads: usize,
    dialect: Dialect,
    counted: bool,
) -> Result<Vec<usize>> {
    let end = data.len();
    // Uncounted, a CSV split is walked like a JSON one: to the next newline,
    // whatever the quotes say. That is a guess, and `sweep_text` checks it.
    let quoted = dialect == Dialect::Csv && counted;
    if threads <= 1 || end - from < CHUNKING_THRESHOLD {
        return Ok(vec![from, end]);
    }
    let nominal: Vec<usize> = (1..threads)
        .map(|i| from + (end - from) * i / threads)
        .collect();
    let array = dialect == Dialect::Json && json_framed(data);
    if array && counted {
        let mut bounds = vec![from];
        bounds.extend(
            json_array_row_starts(data, from, &nominal)
                .into_iter()
                .filter(|&at| at > from && at < end),
        );
        bounds.push(end);
        return Ok(bounds);
    }
    let indent = if array { json_row_indent(data) } else { None };

    // Quotes before each split point, counted once per byte rather than once per
    // byte per split point.
    //
    // Asking each task for the count from `from` to its own split reads the
    // first slice of the file in every task, the second in all but one, and so
    // on: `(threads - 1) / 2` passes over the file in total, and the last task
    // alone reads nearly all of it, so the step costs about a whole pass however
    // many threads run it. That grows with the thread count while the work it
    // parallelises shrinks -- at four threads it was a fifth of the sweep, and at
    // sixteen it would dominate it.
    //
    // Counting each slice on its own and running a prefix sum over the results
    // gives the same numbers for one pass split evenly.
    let quotes: Vec<usize> = if !quoted {
        vec![0; nominal.len()]
    } else {
        let mut edges = Vec::with_capacity(nominal.len() + 1);
        edges.push(from);
        edges.extend_from_slice(&nominal);
        let each = in_parallel(nominal.len(), |i| {
            Ok(count_byte(data, edges[i], edges[i + 1], b'"'))
        })?;
        let mut running = 0usize;
        each.into_iter()
            .map(|r| {
                running += r.unwrap_or(0);
                running
            })
            .collect()
    };

    let mut bounds = vec![from];
    for (i, &start) in nominal.iter().enumerate() {
        let mut in_quotes = quotes[i] % 2 == 1;
        let at = if dialect == Dialect::Json {
            json_row_start(data, start, end, indent)
        } else {
            let mut at = start;
            while at < end {
                match data[at] {
                    b'"' if quoted => in_quotes = !in_quotes,
                    b'\n' if !in_quotes => {
                        at += 1;
                        break;
                    }
                    _ => {}
                }
                at += 1;
            }
            at
        };
        if at > *bounds.last().expect("a first bound") && at < end {
            bounds.push(at);
        }
    }
    bounds.push(end);
    Ok(bounds)
}

/// The first JSON row start at or after `at`, as a guess: the next line whose
/// first byte that is not JSON space opens an object, at column `indent` when
/// that is known. ndjson rows are one to a line, but a pretty-printed top-level
/// array spreads one object over several lines, so only the line that opens
/// the object is a row start -- anything else, the array's own brackets and the
/// object's inner lines, belongs to the chunk already reading it. An object
/// nested in a row opens a line too, further in; at the rows' own column it
/// can still fool the guess, and `sweep_text` checks it. A compact array has no
/// newlines at all and so reads as one chunk.
fn json_row_start(data: &[u8], mut at: usize, end: usize, indent: Option<usize>) -> usize {
    while at < end {
        let stop = next_of1(data, at, end, b'\n');
        if stop >= end {
            return end;
        }
        let mut first = stop + 1;
        while first < end && matches!(data[first], b' ' | b'\t' | b'\r') {
            first += 1;
        }
        if first < end
            && data[first] == b'{'
            && indent.is_none_or(|column| first - (stop + 1) == column)
        {
            return first;
        }
        at = stop + 1;
    }
    end
}

// ---------------------------------------------------------------------------
// The join
// ---------------------------------------------------------------------------

/// A row chosen for a report section, with the row it matched on the other side.
#[derive(Clone, Copy)]
struct Pick {
    row: i32,
    mate: i32,
}

/// What a refusal names for each of the report's pick lists.
const CHANGED_PICKS: &str = "the report's list of changed rows";
const REMOVED_PICKS: &str = "the report's list of removed rows";
const ADDED_PICKS: &str = "the report's list of added rows";

/// A row list that stops growing at the report cap but keeps counting.
struct Capped {
    held: Vec<Pick>,
    cap: usize,
    unbounded: bool,
    total: i64,
    /// Whether to store picks at all. With `--summary` the lists are
    /// discarded (see the `row_lists` check at the end of `join`), so
    /// populating them is pure allocation -- and under a memory cap, the
    /// allocation that aborts instead of refusing.
    keep: bool,
    /// What a refusal to grow the list names.
    what: &'static str,
    /// The most the keys it chose its picks by took at once ([`Least::most`]).
    keys_most: u64,
}

impl Capped {
    fn new(cap: usize, unbounded: bool, keep: bool, what: &'static str) -> Self {
        Capped {
            held: Vec::new(),
            cap,
            unbounded,
            total: 0,
            keep,
            what,
            keys_most: 0,
        }
    }

    fn push(&mut self, pick: Pick) -> Result<()> {
        self.total += 1;
        if !self.keep {
            return Ok(());
        }
        // One past the cap, so a section can still report that it was truncated.
        if self.unbounded || self.held.len() <= self.cap {
            alloc::push_upto(
                &mut self.held,
                pick,
                most_picks(self.cap, self.unbounded),
                self.what,
            )?;
        }
        Ok(())
    }

    /// Several lists as one, in the order given: every list's total, and the
    /// first `cap + 1` of their picks (all of them when unbounded) -- what one
    /// list would hold had every pick been pushed to it. Sized once, from
    /// what the lists hold, rather than doubled into.
    ///
    /// Where they hold more than that, the list is the `cap + 1` with the
    /// least keys of them all ([`least`]), `key` giving a pick's.
    fn merged<'p>(
        cap: usize,
        unbounded: bool,
        keep: bool,
        what: &'static str,
        lists: impl Iterator<Item = (&'p [Pick], i64)> + Clone,
        mut key: impl FnMut(&Pick, &mut Vec<u8>) -> Result<()>,
    ) -> Result<Capped> {
        let held: usize = lists.clone().map(|(picks, _)| picks.len()).sum();
        let mut out = Capped::new(cap, unbounded, keep, what);
        if keep && !unbounded && held > most_picks(cap, false) {
            let mut least = Least::new(cap.saturating_add(1), what);
            for (picks, total) in lists {
                for pick in picks {
                    least.offer(*pick, &mut key)?;
                }
                out.total += total;
            }
            (out.held, out.keys_most) = least.finish_counted(&mut key)?;
            return Ok(out);
        }
        let most = if keep {
            held.min(most_picks(cap, unbounded))
        } else {
            0
        };
        out.held = alloc::sized(most, what)?;
        for (picks, total) in lists {
            let room = most - out.held.len();
            out.held.extend_from_slice(&picks[..picks.len().min(room)]);
            out.total += total;
        }
        Ok(out)
    }
}

/// The most picks a list holds: one past the cap, or every one.
fn most_picks(cap: usize, unbounded: bool) -> usize {
    if unbounded {
        usize::MAX
    } else {
        cap.saturating_add(1)
    }
}

/// The most picks a part's list holds while it is joined: twice what it
/// keeps, so that it is trimmed to the least keys once per `cap + 1` picks
/// ([`least`]), or every one for an export.
fn held_picks(cap: usize, unbounded: bool) -> usize {
    if unbounded {
        usize::MAX
    } else {
        least::held_most(cap.saturating_add(1))
    }
}

/// What a refusal to hold the report rows' keys names.
const PICK_KEYS: &str = "the keys of the report's rows";

/// Appends the key of `side`'s row at `at` (as [`Side::keys_at`] addresses
/// it) to `out`, encoded for [`least`]: each key cell as the report holds it,
/// [`value_checked`]'s reading, so that the rows a list keeps are the rows its
/// section, sorted by key, starts with.
fn encode_key(
    side: &Side,
    at: usize,
    key_size: usize,
    opt: &Options,
    out: &mut Vec<u8>,
) -> Result<()> {
    // Key columns that are the row's first fields, plain, are read straight
    // from the row: what the field walk and the checks below would make of
    // them is their bytes, and the walk would go on to find where the row
    // ends, which a key does not need.
    if let Rows::Text {
        lead: Some(delimiter),
        ..
    } = side.rows
    {
        let mut ends = [0usize; 8];
        if key_size <= ends.len() && !normal::rewrites(opt) {
            let data = side.slab.data();
            let ends = &mut ends[..key_size];
            if field::plain_leading_fields(data, at, delimiter, ends) {
                let starts = std::iter::once(at).chain(ends.iter().map(|&end| end + 1));
                let cells = starts.zip(ends.iter()).map(|(from, &to)| &data[from..to]);
                return least::encode_plains(out, cells, PICK_KEYS);
            }
        }
    }
    let mut few = [ABSENT; 8];
    let mut many: Vec<Field>;
    let fields: &mut [Field] = if key_size <= few.len() {
        &mut few[..key_size]
    } else {
        many = alloc::filled(ABSENT, key_size, PICK_KEYS)?;
        &mut many
    };
    side.keys_at(at as u64, key_size, fields);
    // `value_checked`'s answer without its copy, for a cell with nothing to
    // decode or normalise; where every key cell is such, with one check for
    // room for them all.
    let plain = |f: Field| {
        field::is_real(f) && !field::is_escaped(f) && {
            let raw = side.slab.raw(f);
            !raw.is_empty() && least::plain_ascii(raw)
        }
    };
    if !normal::rewrites(opt) && fields.iter().all(|&f| plain(f)) {
        let cells = fields.iter().map(|&f| side.slab.raw(f));
        return least::encode_plains(out, cells, PICK_KEYS);
    }
    for &f in fields.iter() {
        if field::is_real(f) && !field::is_escaped(f) && !normal::rewrites(opt) {
            let raw = side.slab.raw(f);
            if !raw.is_empty() && least::plain_ascii(raw) {
                least::encode_plain(out, raw, PICK_KEYS)?;
                continue;
            }
            if std::str::from_utf8(raw).is_ok() {
                least::encode_cell(out, (!raw.is_empty()).then_some(raw), PICK_KEYS)?;
                continue;
            }
        }
        let v = value_checked(&side.slab, f, opt, PICK_KEYS)?;
        least::encode_cell(out, v.as_deref().map(str::as_bytes), PICK_KEYS)?;
    }
    Ok(())
}

/// What keeps one of a part's pick lists to the least keys: once the list
/// has been trimmed, each held pick's key and the greatest key kept, at or
/// past which no row is taken; and in the fused sweep, where A has no index
/// to find a row through yet, where in A each held pick's row is, as
/// [`Side::keys_at`] addresses it. Unused for an export, whose lists hold
/// every pick.
#[derive(Default)]
struct PickKeys {
    at: Vec<usize>,
    keys: least::Keys,
    bound: Option<Vec<u8>>,
    /// The key of the row being offered, reused.
    key: Vec<u8>,
    /// The most the keys took at once, choosing included ([`PickKeys::most`]).
    most: u64,
}

impl PickKeys {
    /// The bytes the keys and where their rows are take: their room.
    fn held(&self) -> u64 {
        self.keys.held() + (self.at.capacity() * size_of::<usize>()) as u64
    }

    /// The most bytes the keys took at once, while the list chose among
    /// them included: a count of what the part held, the same on every run.
    fn most(&self) -> u64 {
        self.most.max(self.held())
    }
}

/// Where in A the `i`-th pick of a part's list is: found through A's index,
/// or in the fused sweep, kept in `at`.
fn pick_at(ctx: &JoinCtx, at: &[usize], i: usize, pick: Pick) -> usize {
    match ctx.ai {
        Some(ai) => ai.row_at.get(pick.row as usize) as usize,
        None => at[i],
    }
}

/// Offers `pick`, A's row at `at`, to one of a part's lists, and says
/// whether the list took it. An export's list takes every pick. A report's
/// keeps the `cap + 1` least keys: it holds up to twice that, and when full
/// keeps the least ([`least_takes`]), and from then on turns away every row
/// whose key is at or past the greatest it kept. Until a list first fills,
/// this costs [`add_pick`] (and a push, in the fused sweep).
#[inline]
#[allow(clippy::too_many_arguments)]
fn take_pick(
    ctx: &JoinCtx,
    list: &mut Vec<Pick>,
    keys: &mut PickKeys,
    refused: &mut Option<Error>,
    pick: Pick,
    at: usize,
    what: &'static str,
) -> bool {
    if ctx.exporting {
        return add_pick(list, refused, pick, ctx, what);
    }
    let bounded = keys.bound.is_some() || list.len() >= held_picks(ctx.cap, false);
    if bounded && !least_takes(ctx, list, keys, refused, at, what) {
        return false;
    }
    if !add_pick(list, refused, pick, ctx, what) {
        return false;
    }
    if bounded || ctx.ai.is_none() {
        return keep_pick_key(ctx, list, keys, refused, at, what);
    }
    true
}

/// What [`take_pick`] keeps beside a pick it took: its key, once the list
/// keeps keys, and in the fused sweep where its row is.
#[cold]
#[inline(never)]
fn keep_pick_key(
    ctx: &JoinCtx,
    list: &mut Vec<Pick>,
    keys: &mut PickKeys,
    refused: &mut Option<Error>,
    at: usize,
    what: &'static str,
) -> bool {
    let kept = (|| {
        if keys.bound.is_some() && ctx.gate.is_none() {
            keys.keys.push(&keys.key, what)?;
        }
        if ctx.ai.is_none() {
            alloc::push_upto(&mut keys.at, at, held_picks(ctx.cap, false), what)?;
        }
        Ok(())
    })();
    match kept {
        Ok(()) => true,
        Err(e) => {
            list.pop();
            *refused = Some(e);
            false
        }
    }
}

/// [`take_pick`]'s comparisons, out of its line: trims a full list to its
/// `cap + 1` least keys, and says whether the row at `at` comes before the
/// greatest of them, its key left in `keys.key`.
#[cold]
#[inline(never)]
fn least_takes(
    ctx: &JoinCtx,
    list: &mut Vec<Pick>,
    keys: &mut PickKeys,
    refused: &mut Option<Error>,
    at: usize,
    what: &'static str,
) -> bool {
    if refused.is_some() {
        return false;
    }
    match least_takes_checked(ctx, list, keys, at, what) {
        Ok(takes) => takes,
        Err(e) => {
            *refused = Some(e);
            false
        }
    }
}

fn least_takes_checked(
    ctx: &JoinCtx,
    list: &mut Vec<Pick>,
    keys: &mut PickKeys,
    at: usize,
    what: &'static str,
) -> Result<bool> {
    if list.len() >= held_picks(ctx.cap, false) {
        trim_picks(ctx, list, keys, what)?;
    }
    let Some(bound) = &keys.bound else {
        return Ok(true);
    };
    keys.key.clear();
    encode_key(ctx.a, at, ctx.key_size, ctx.opt, &mut keys.key)?;
    Ok(keys.key < *bound)
}

/// Keeps the `cap + 1` picks of `list` with the least keys, in the order
/// they were taken, and remembers the greatest of them as the list's bound.
/// The keys are encoded the first time, and kept from then on.
fn trim_picks(
    ctx: &JoinCtx,
    list: &mut Vec<Pick>,
    keys: &mut PickKeys,
    what: &'static str,
) -> Result<()> {
    let want = ctx.cap.saturating_add(1);
    if list.len() <= want {
        return Ok(());
    }
    let _turn = ctx.gate.as_deref().map(Gate::enter);
    // The keys are every pick's or none: encoding them may have stopped part
    // way, refused room, and a later choice starts them again.
    if keys.keys.len() != list.len() {
        keys.keys = least::Keys::default();
        for (i, &pick) in list.iter().enumerate() {
            let at = pick_at(ctx, &keys.at, i, pick);
            keys.keys.push_with(what, |out| {
                encode_key(ctx.a, at, ctx.key_size, ctx.opt, out)
            })?;
        }
    }
    keys.most = keys
        .most
        .max(keys.held() + least::choosing(list.len(), &keys.keys));
    if let Some((order, bound)) = least::least_of(&keys.keys, want, what)? {
        least::compact(list, &order);
        keys.keys.compact(&order);
        if !keys.at.is_empty() {
            least::compact(&mut keys.at, &order);
        }
        keys.bound = Some(bound);
    }
    if ctx.gate.is_some() {
        keys.keys = least::Keys::default();
    }
    Ok(())
}

/// Trims a joined part's lists to their `cap + 1` least keys where their
/// keys are at hand, and lets go of the keys, noting the most they took
/// ([`Part::keys_most`]). A list whose keys are not at hand -- it never
/// filled, or a stated budget has its keys held only while it chooses
/// ([`JoinCtx::gate`]) -- is left as the join left it, up to twice what it
/// keeps: the merge keeps the `cap + 1` least keys of every part's together
/// ([`Capped::merged`]), the same rows. Encoding every pick's key here to
/// trim it held them all at once in each part, at moments that turned on the
/// other threads: at 16 threads the sixteen parts of a 1M-row pair, every
/// row changed, did so together in some runs and apart in others, and the
/// run's peak moved by 16 MB.
fn settle_picks(ctx: &JoinCtx, part: &mut Part) -> Result<()> {
    for (list, keys, what) in [
        (&mut part.changed, &mut part.changed_keys, CHANGED_PICKS),
        (&mut part.removed, &mut part.removed_keys, REMOVED_PICKS),
    ] {
        if !ctx.exporting && keys.keys.len() == list.len() {
            trim_picks(ctx, list, keys, what)?;
        }
        part.keys_most += keys.most();
        *keys = PickKeys::default();
    }
    Ok(())
}

/// Adds `pick` to one of a part's lists, and says whether it did.
///
/// The join's inner loop calls this, so it costs what `Vec::push` costs until
/// the list is full; growing it is [`alloc::room_upto`], out of line. A list
/// that cannot grow records the refusal in `refused` and takes nothing more:
/// the part's counts are still kept, and whoever folds the part returns the
/// refusal. Returning it from here instead would make every row's join return
/// a `Result`, for an event that happens once a run if at all.
#[inline]
fn add_pick(
    list: &mut Vec<Pick>,
    refused: &mut Option<Error>,
    pick: Pick,
    ctx: &JoinCtx,
    what: &str,
) -> bool {
    if list.len() == list.capacity() {
        if refused.is_some() {
            return false;
        }
        if let Err(e) = alloc::room_upto(list, held_picks(ctx.cap, ctx.exporting), what) {
            *refused = Some(e);
            return false;
        }
    }
    list.push(pick);
    true
}

/// One chunk of A's keys.
///
/// Each chunk keeps its own counts, column stats and capped lists; because the
/// chunks are contiguous and merged in chunk order, the result is identical to
/// one thread's, including which rows survive the cap.
struct Part {
    matched: i64,
    changed_per: Vec<i64>,
    blanked_per: Vec<i64>,
    filled_per: Vec<i64>,
    changed: Vec<Pick>,
    removed: Vec<Pick>,
    /// What keeps `changed` and `removed` to their least keys.
    changed_keys: PickKeys,
    removed_keys: PickKeys,
    /// The most both lists' keys took at once while the part was joined
    /// ([`settle_picks`]).
    keys_most: u64,
    changed_total: i64,
    /// How many of those are in a file more than once ([`repeats::settle`]).
    changed_dup_keys: i64,
    removed_total: i64,
    /// The rows the report may show, copied while the fused sweep has them in
    /// memory. Empty unless `Kept::on`.
    kept: Kept,
    /// Set when a pick list could not grow ([`add_pick`]): the join's answer
    /// is then this refusal, returned where the part is folded.
    refused: Option<Error>,
}

/// Rows the report may show, copied as the fused sweep joins them.
///
/// Past page cache the report's rows are otherwise read back after the sweep,
/// one at a time: at 150M rows tens of thousands of reads scattered over both
/// files, 24s of a 287s run, where the sweep had every one of those pages in
/// memory and let them go. So each row a pick list takes is copied as it is
/// joined -- A's row, and for a changed row its mate in B -- and so are the
/// rows of B that the matches skip over, which is where B's added rows are
/// when the two files are in the same order. All of it is bounded by the
/// pick cap, and a row nothing kept is read back as it always was.
#[derive(Default)]
struct Kept {
    /// Whether this part keeps rows: the fused sweep's own parts, when the
    /// report has row lists. Off for the parts that take repeats back, and
    /// switched off for good if memory for a copy cannot be had -- the rows
    /// are then read from the file, as they would have been.
    on: bool,
    /// Row bytes, each row's from its start to the next row's.
    a: Vec<u8>,
    b: Vec<u8>,
    /// A's rows by id -- within the chunk until `build` numbers them for the
    /// file -- and where each starts in `a`.
    a_rows: Vec<(i32, usize)>,
    /// B's rows by id, and where each starts in `b`.
    b_rows: Vec<(i32, usize)>,
    /// The last B row this part matched, and how many skipped rows it kept.
    last_mate: i32,
    skipped: usize,
    /// The room the copies may take, shared with the sweep's other parts.
    room: Option<std::sync::Arc<KeptRoom>>,
}

impl Kept {
    /// Appends `bytes` to `arena` and records `row` at its start, where there
    /// is room for it ([`Self::room`]); where there is not, the part copies
    /// nothing more and its rows are read from the file.
    fn copy(
        on: &mut bool,
        arena: &mut Vec<u8>,
        rows: &mut Vec<(i32, usize)>,
        row: i32,
        bytes: &[u8],
        room: &KeptRoom,
    ) {
        if (arena.capacity() - arena.len() <= bytes.len() || rows.len() == rows.capacity())
            && !Self::room(arena, rows, bytes.len(), room)
        {
            *on = false;
            return;
        }
        rows.push((row, arena.len()));
        arena.extend_from_slice(bytes);
        // A file's last row may end without a newline; the next copy must
        // not read as more of it.
        if bytes.last() != Some(&b'\n') {
            arena.push(b'\n');
        }
    }

    /// Room for a copy of `len` bytes, its newline and its row: [`Self::copy`]'s
    /// growth, out of its line. `false` where there is none, with the arena
    /// and the rows as they were.
    ///
    /// The copies only save reading a row back from its file, so they take
    /// only room nothing else is counting on. Each growth comes out of what
    /// [`kept_room`] leaves them, all parts together; under a stated budget,
    /// only while what the process holds stays within it; and beside the room
    /// promised to other work ([`crate::memory::beside_promises`]), as every
    /// checked allocation of 64 KB or more is: a growth that took promised
    /// room turns the promised growth, which cannot fail, into an abort.
    ///
    /// An arena starts at [`KEPT_FIRST`] and doubles, so a part holds about
    /// what it copied. Sized for the whole pick cap up front, every part
    /// holds that much whatever it copies: the three 16 MB chunks of a
    /// 200,000-row pair took 120 MB of heap for 4.5 MB of rows. Doubling
    /// costs no time that shows: on an 8M-row pair read from disk, the sweep
    /// and insertion took 1.41-1.54 s against 1.50-1.65 s with each arena
    /// sized up front, which held 3.97 GB at the run's peak against 0.72.
    #[cold]
    #[inline(never)]
    fn room(
        arena: &mut Vec<u8>,
        rows: &mut Vec<(i32, usize)>,
        len: usize,
        room: &KeptRoom,
    ) -> bool {
        let extra = len + 1;
        let arena_to = (arena.capacity() - arena.len() < extra).then(|| {
            let doubled = if arena.capacity() == 0 {
                KEPT_FIRST
            } else {
                arena.capacity().saturating_mul(2)
            };
            arena.len().saturating_add(extra).max(doubled)
        });
        let row_size = size_of::<(i32, usize)>();
        let rows_to =
            (rows.len() == rows.capacity()).then(|| rows.capacity().saturating_mul(2).max(4));
        let grow = arena_to
            .map_or(0, |to| to - arena.capacity())
            .saturating_add(
                rows_to.map_or(0, |to| (to - rows.capacity()).saturating_mul(row_size)),
            );
        if !take_kept(&room.left, grow) {
            return false;
        }
        let within = room.budget.is_none_or(|budget| {
            crate::memory::data_in_use()
                .is_none_or(|used| used.saturating_add(grow as u64) <= budget)
        });
        let (from_arena, from_rows) = (arena.capacity(), rows.capacity());
        let made = within
            && arena_to.is_none_or(|to| {
                let more = to - arena.len();
                crate::memory::beside_promises(to, || arena.try_reserve_exact(more).is_ok())
            })
            && rows_to.is_none_or(|to| {
                let more = to - rows.len();
                crate::memory::beside_promises(to.saturating_mul(row_size), || {
                    rows.try_reserve_exact(more).is_ok()
                })
            });
        // What was not made goes back; a growth that was made stays counted,
        // held until the copies are dropped.
        let held = (arena.capacity() - from_arena)
            .saturating_add((rows.capacity() - from_rows).saturating_mul(row_size));
        room.left
            .fetch_add(grow.saturating_sub(held), Ordering::AcqRel);
        made
    }
}

/// Takes `bytes` out of `left` and says yes where that much is left; leaves
/// it as it was and says no where it is not.
fn take_kept(left: &AtomicUsize, bytes: usize) -> bool {
    // A loop rather than `fetch_update`, which is deprecated in the pinned
    // compiler while its replacement is newer than the oldest supported one.
    let mut was = left.load(Ordering::Acquire);
    loop {
        let Some(now) = was.checked_sub(bytes) else {
            return false;
        };
        match left.compare_exchange_weak(was, now, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return true,
            Err(actual) => was = actual,
        }
    }
}

/// The size a part's arena of copied rows starts at ([`Kept::room`]).
const KEPT_FIRST: usize = 64 << 10;

/// What the fused sweep's copies of report rows may take, all its parts
/// together: an eighth of a stated budget or of a heap limit, the less of the
/// two where there are both, and no bound with neither. A row not copied is
/// read from its file, as the ordinary join reads every one.
fn kept_room(opt: &Options) -> usize {
    [
        crate::memory::stated(opt.memory),
        crate::memory::heap_limit(),
    ]
    .into_iter()
    .flatten()
    .min()
    .map_or(usize::MAX, |bound| {
        usize::try_from(bound / KEPT_SHARE).unwrap_or(usize::MAX)
    })
}

/// The share of a budget or heap limit the fused sweep's copies may take
/// ([`kept_room`]).
const KEPT_SHARE: u64 = 8;

/// Runs `work` on `threads` threads and returns everything they produced.
///
/// Each worker pulls from a queue `work` closes over until it is empty, so the
/// split is by demand rather than by an even division: a chunk that turns out
/// expensive delays one worker rather than the whole round.
fn on_threads<T: Send>(threads: usize, work: impl Fn() -> Vec<T> + Sync) -> Vec<T> {
    std::thread::scope(|scope| {
        let handles: Vec<_> = (1..threads.max(1))
            .map(|_| parallel::spawn(scope, &work))
            .collect();
        let mut all = work();
        for handle in handles {
            all.extend(handle.join().expect("a join worker"));
        }
        all
    })
}

/// How many chunks `keys` divides into. One below the threshold, where finding
/// the boundaries would cost more than the join it splits.
fn ways_for(keys: usize) -> usize {
    if keys < JOIN_THRESHOLD {
        1
    } else {
        keys.div_ceil(JOIN_CHUNK).max(1)
    }
}

#[allow(clippy::too_many_arguments)]
/// Everything one row's join needs beyond the row itself and the part its
/// counts land in. Built once per join and shared by every part; the fused join
/// builds one too, so both paths join a row with the same code.
struct JoinCtx<'a> {
    a: &'a Side,
    /// A's index, where the join runs after it is built: a pick's row is
    /// then found through it. `None` in the fused sweep, which builds it.
    ai: Option<&'a RowIndex>,
    b: &'a Side,
    bi: &'a RowIndex,
    opt: &'a Options,
    key_size: usize,
    nc: usize,
    width: usize,
    cap: usize,
    keep_picks: bool,
    exporting: bool,
    plain: bool,
    span_tail: Option<(usize, u8, usize)>,
    guard: Option<(u8, usize)>,
    runs: Option<Runs>,
    json_proof: bool,
    /// The JSON proof offered after A's parse, through A's last value. Not
    /// where a name may repeat in an object: a later `null` of a name read
    /// before that value clears it in A, past the run. The proof over A's
    /// whole row, before its parse, holds whatever repeats.
    json_span_proof: bool,
    /// Per compared column, whether either file stores it typed: then two
    /// cells that differ as text but hold the same value are the same, because
    /// a typed value has no spelling of its own to compare (`31.40` in a CSV is
    /// the 31.4 a Parquet file stores). Empty where that goes by the row
    /// ([`JoinCtx::by_row`]).
    typed: Vec<Typed>,
    /// B's rows still to be matched, where B is released as it is read.
    releases: Releases,
    /// Under a stated budget, where a part's list waits its turn to choose its
    /// least keys, holding them only then ([`Least::gated`]); `None` without
    /// one, each list keeping its picks' keys once it has chosen. Boxed: held
    /// here, its lock reordered the fields the join's inner loop reads, and
    /// the loop took 1% more instructions on a 200,000-row pair's report.
    gate: Option<Box<Gate>>,
}

impl JoinCtx<'_> {
    /// Whether a side stores a column one way in some rows and another way in
    /// others ([`Stored`]).
    fn by_row(&self) -> bool {
        self.a.stored.by_row() || self.b.stored.by_row()
    }

    /// Per compared column, what the row of A at `from` and the row of B at
    /// `mate` store in it.
    fn stored_at(&self, from: u64, mate: u64) -> impl Fn(usize) -> Typed {
        let (a, b) = (self.a.stored.at(from), self.b.stored.at(mate));
        |i| Typed::of_pair(a[i], b[i])
    }
}

/// The room the fused sweep's copies of report rows may take, all its parts
/// together ([`Kept::room`]).
struct KeptRoom {
    /// What is left of [`kept_room`]'s share.
    left: AtomicUsize,
    /// A stated budget (`--memory`, `COMPARA_MEMORY`), which the copies keep
    /// within.
    budget: Option<u64>,
}

/// B's rows still to be matched, a count per block of the file, so that where
/// B is released as it is read (`Slab::release_as_read`) a block the join is
/// done with is released, rather than held to the end of the run.
///
/// A's rows are read once, in file order, by its own sweep, which releases
/// them behind it. B's are read in whatever order A's keys find them: in the
/// same order when the two files are, at random when they are not. So each
/// block counts the first rows of B's keys that start in it, less a sixteenth
/// (`RELEASE_SLACK`), and the report that takes the count to zero releases
/// the block. A row read after its block was released is faulted back in: the
/// count decides what a later read costs, never what it reads, and a block is
/// released once. Empty where B is not released.
struct Releases {
    left: Vec<BlockLeft>,
    /// Each block's count as `of` set it, for `restart`.
    start: Vec<i32>,
}

/// One block's count, on a cache line of its own: the sweep threads that
/// report to it run at once.
#[repr(align(64))]
struct BlockLeft(std::sync::atomic::AtomicI32);

impl Releases {
    fn none() -> Releases {
        Releases {
            left: Vec::new(),
            start: Vec::new(),
        }
    }

    /// Counts the first row of each of `bi`'s keys into its block. Counts that
    /// cannot be allocated release nothing: they are an economy, not something
    /// the answer needs.
    fn of(bi: &RowIndex, len: usize) -> Releases {
        let blocks = (len >> RELEASE_BLOCK_SHIFT) + 1;
        let Ok(mut counts) = alloc::filled(0i32, blocks, "the join's release counts") else {
            return Releases::none();
        };
        for &row in &bi.first_row {
            counts[(bi.row_at.get(row as usize) as usize) >> RELEASE_BLOCK_SHIFT] += 1;
        }
        let Ok(mut left) = alloc::sized::<BlockLeft>(blocks, "the join's release counts") else {
            return Releases::none();
        };
        for n in &mut counts {
            *n -= *n / RELEASE_SLACK;
        }
        left.extend(
            counts
                .iter()
                .map(|&n| BlockLeft(std::sync::atomic::AtomicI32::new(n))),
        );
        Releases {
            left,
            start: counts,
        }
    }

    /// Sets every block's count back to where `of` started it: a sweep from a
    /// wrong guess counted rows that are not A's. A block it released stays
    /// released; its rows are faulted back in when read.
    fn restart(&self) {
        for (left, &n) in self.left.iter().zip(&self.start) {
            left.0.store(n, Ordering::Relaxed);
        }
    }
}

/// Counts B's row `mate` as matched, in the worker's running count for its
/// block. A worker reports a block's count when it moves on to another, so two
/// files in the same order cost one atomic operation a block, not one a row.
fn matched_b(ctx: &JoinCtx, scratch: &mut RowScratch, mate: i32) {
    if ctx.releases.left.is_empty() {
        return;
    }
    let block = (ctx.bi.row_at.get(mate as usize) as usize) >> RELEASE_BLOCK_SHIFT;
    if block != scratch.block {
        settle_b(ctx, scratch);
        scratch.block = block;
    }
    scratch.matched += 1;
}

/// Reports the worker's running count to its block, releasing the block if
/// that takes the count to zero. Only one report can: counts only fall.
fn settle_b(ctx: &JoinCtx, scratch: &mut RowScratch) {
    let n = std::mem::take(&mut scratch.matched);
    if n == 0 {
        return;
    }
    let Some(left) = ctx.releases.left.get(scratch.block) else {
        return;
    };
    let before = left.0.fetch_sub(n, Ordering::Relaxed);
    if before > 0 && before <= n {
        let from = scratch.block << RELEASE_BLOCK_SHIFT;
        ctx.b.slab.release(from, from + (1 << RELEASE_BLOCK_SHIFT));
    }
}

/// One row-join's scratch: the two rows' fields, the runs' spans, and the proof
/// backoff. The normal join builds one per part; the fused join carries one per
/// part across the sweep.
struct RowScratch {
    fa: Vec<Field>,
    fb: Vec<Field>,
    spans: Vec<(usize, usize)>,
    refused: usize,
    /// The block of B this worker's matches are being counted in, and how
    /// many it has matched there since it last reported (`matched_b`).
    block: usize,
    matched: i32,
}

impl RowScratch {
    /// Two rows' fields, a column each: asked for with a check, once per
    /// part, so a header of hundreds of thousands of columns is refused.
    fn new(width: usize, runs_len: usize) -> Result<RowScratch> {
        Ok(RowScratch {
            fa: alloc::filled(ABSENT, width, ROW_SCRATCH)?,
            fb: alloc::filled(ABSENT, width, ROW_SCRATCH)?,
            spans: alloc::filled((0usize, 0usize), runs_len, ROW_SCRATCH)?,
            refused: 0,
            block: usize::MAX,
            matched: 0,
        })
    }
}

/// What a refused row scratch says it was for.
const ROW_SCRATCH: &str = "a joined row's fields";

/// What a refused tally of the columns says it was for.
const TALLIES: &str = crate::alloc::COLUMN_TALLIES;

impl Part {
    /// The bytes the part's picks take, and what is beside them.
    fn picked(&self) -> u64 {
        let picks = (self.changed.capacity() + self.removed.capacity()) * size_of::<Pick>();
        picks as u64 + self.changed_keys.held() + self.removed_keys.held()
    }

    fn blank(nc: usize) -> Result<Part> {
        Ok(Part {
            matched: 0,
            changed_per: alloc::filled(0, nc, TALLIES)?,
            blanked_per: alloc::filled(0, nc, TALLIES)?,
            filled_per: alloc::filled(0, nc, TALLIES)?,
            changed: Vec::new(),
            removed: Vec::new(),
            changed_keys: PickKeys::default(),
            removed_keys: PickKeys::default(),
            keys_most: 0,
            changed_total: 0,
            changed_dup_keys: 0,
            removed_total: 0,
            kept: Kept {
                last_mate: -1,
                ..Kept::default()
            },
            refused: None,
        })
    }

    /// The refusal this part met growing a pick list, if it met one.
    fn refusal(&mut self) -> Result<()> {
        self.refused.take().map_or(Ok(()), Err)
    }

    /// Folds another part's counts into this one. Only the counts: the fused
    /// path settles its picks in `fused_picks`, and the ordinary fold in
    /// `join_tail` keeps its own pick merging.
    fn add(&mut self, other: &Part) {
        self.matched += other.matched;
        for i in 0..self.changed_per.len() {
            self.changed_per[i] += other.changed_per[i];
            self.blanked_per[i] += other.blanked_per[i];
            self.filled_per[i] += other.filled_per[i];
        }
        self.changed_total += other.changed_total;
        self.changed_dup_keys += other.changed_dup_keys;
        self.removed_total += other.removed_total;
    }

    /// Takes another part's counts back out: those of the rows of repeated
    /// keys, which the fused sweep joined as though each were a key's one row.
    /// The picks are not touched; those rows' are dropped in `fused_picks`.
    fn sub(&mut self, other: &Part) {
        self.matched -= other.matched;
        for i in 0..self.changed_per.len() {
            self.changed_per[i] -= other.changed_per[i];
            self.blanked_per[i] -= other.blanked_per[i];
            self.filled_per[i] -= other.filled_per[i];
        }
        self.changed_total -= other.changed_total;
        self.removed_total -= other.removed_total;
    }
}

/// Records a matched B row in the seen bitmap. Idempotent: the fused sweep may
/// mark the same row from a duplicate key. What a sweep from a wrong split
/// guess marked is taken back before the sweep is run again (`RowSink::undo`).
fn mark_seen(seen: &[AtomicU64], row: i32) {
    let bit = row as usize;
    // An empty bitmap is a join that keeps no rows: see `join`.
    if let Some(word) = seen.get(bit >> 6) {
        word.fetch_or(1 << (bit & 63), Ordering::Relaxed);
    }
}

/// Joins one row of A's against B's index: the join's inner loop as a function,
/// shared by the normal join (over each key's first row) and the fused join
/// (over every row as the sweep finds it, then again over the repeated keys,
/// whose results are subtracted).
///
/// `row` is the row's id for the pick lists, `from`/`end` its byte range in
/// A's slab, `hash` its sweep-computed key hash, and `k` its index in the part,
/// for the proof backoff. `seen` records the mate in B's seen bitmap. Returns
/// the mate's row, or -1 for a row B does not have.
#[allow(clippy::too_many_arguments)]
fn join_row(
    ctx: &JoinCtx,
    out: &mut Part,
    scratch: &mut RowScratch,
    row: i32,
    from: usize,
    end: usize,
    hash: u32,
    check: u8,
    k: usize,
    seen: &[AtomicU64],
) -> i32 {
    enum Fast {
        Proved(i32),
        Unproven,
        Missed,
        Skipped,
    }
    // The byte proof is worth its scan where rows repeat themselves; where
    // they really differ every attempt fails and costs a scan, a probe and a
    // compare before the parse that was always coming. So after
    // `PROOF_BACKOFF` failures in a row it is tried once every
    // `PROOF_BACKOFF` rows, and a success resumes it -- as C, C++ and Zig do.
    let attempt = scratch.refused < PROOF_BACKOFF || k & (PROOF_BACKOFF - 1) == 0;
    let fast = if !attempt {
        Fast::Skipped
    } else if let (Some(runs), Some((delimiter, _))) = (&ctx.runs, ctx.guard) {
        let data = ctx.a.slab.data();
        if runs.of_row(data, from, end, delimiter, &mut scratch.spans) {
            // No fields and no span: the first candidate whose whole
            // hash matches, unproven, which the runs then settle.
            match ctx.bi.lookup(
                ctx.b,
                &ctx.a.slab,
                None,
                hash,
                check,
                ctx.key_size,
                ctx.opt,
                None,
                &mut scratch.fb,
            ) {
                Some((mate, _)) => {
                    let bd = ctx.b.slab.data();
                    let b_lo = ctx.bi.row_at.get(mate as usize) as usize;
                    let b_hi = row_end(ctx.bi, mate, bd.len());
                    if runs.matches(data, &scratch.spans, bd, b_lo, b_hi, delimiter) {
                        Fast::Proved(mate)
                    } else {
                        Fast::Unproven
                    }
                }
                None => Fast::Missed,
            }
        } else {
            Fast::Skipped
        }
    } else if ctx.json_proof {
        // JSON: the proof over A's whole row, before A is parsed at all. The
        // row through its last wanted value is what the parse below would
        // offer, and finding that end is a parse of every member; the whole
        // row holds the same values and the walk skips the untracked ones that
        // differ -- the `updated_at` that differs on every row -- the same
        // way. The candidate is the first row of B whose hash matches; a
        // different key under the same hash fails on the key's bytes.
        let data = ctx.a.slab.data();
        let (Some(pa), Some(_)) = (ctx.a.parser(), ctx.b.parser()) else {
            unreachable!("a JSON pair has two text parsers")
        };
        match ctx.bi.lookup(
            ctx.b,
            &ctx.a.slab,
            None,
            hash,
            check,
            ctx.key_size,
            ctx.opt,
            None,
            &mut scratch.fb,
        ) {
            Some((mate, _)) => {
                let bd = ctx.b.slab.data();
                let b_lo = ctx.bi.row_at.get(mate as usize) as usize;
                let b_hi = row_end(ctx.bi, mate, bd.len());
                if json_rows_match_at(pa, data, from, end, bd, b_lo, b_hi) {
                    Fast::Proved(mate)
                } else {
                    // Not proved is not disproved: the parse below decides,
                    // with the narrower proof it can offer.
                    Fast::Skipped
                }
            }
            None => Fast::Missed,
        }
    } else if let Some((delimiter, commas)) = ctx.guard {
        let data = ctx.a.slab.data();
        match guard_span(data, from, end, delimiter, commas) {
            Some(len) => {
                let span = Some(Proof::Csv {
                    bytes: &data[from..from + len],
                    delimiter,
                });
                match ctx.bi.lookup(
                    ctx.b,
                    &ctx.a.slab,
                    None,
                    hash,
                    check,
                    ctx.key_size,
                    ctx.opt,
                    span,
                    &mut scratch.fb,
                ) {
                    Some((mate, true)) => Fast::Proved(mate),
                    Some(_) => Fast::Unproven,
                    None => Fast::Missed,
                }
            }
            None => Fast::Skipped,
        }
    } else {
        Fast::Skipped
    };
    match fast {
        Fast::Proved(_) => scratch.refused = 0,
        Fast::Unproven => scratch.refused = (scratch.refused + 1).min(PROOF_BACKOFF),
        Fast::Missed | Fast::Skipped => {}
    }
    // An unproven candidate has had its bytes compared already, over the
    // same span the parsed row would offer: asking again cannot succeed.
    let proof_again = attempt && !matches!(fast, Fast::Unproven);
    match fast {
        Fast::Proved(mate) => {
            out.matched += 1;
            mark_seen(seen, mate);
            if out.kept.on {
                keep_skipped(ctx, out, mate);
            }
            return mate;
        }
        Fast::Missed => {
            out.removed_total += 1;
            if ctx.keep_picks
                && take_pick(
                    ctx,
                    &mut out.removed,
                    &mut out.removed_keys,
                    &mut out.refused,
                    Pick { row, mate: -1 },
                    from,
                    REMOVED_PICKS,
                )
                && out.kept.on
            {
                keep_a(ctx, out, row, from, end);
            }
            return -1;
        }
        Fast::Unproven | Fast::Skipped => {}
    }

    ctx.a.fields_at(from as u64, &mut scratch.fa);
    // `scratch.fb` is the lookup's scratch, and on a hit it already holds the
    // mate's fields: that is what the key columns were matched against.
    // A's row up to the end of the last column either file wants. The
    // end has to be a boundary in A as well: a quoted field ends on its
    // closing quote, and what follows is not part of the run.
    let csv_span = ctx
        .span_tail
        .filter(|_| proof_again)
        .and_then(|(slot, delimiter, _)| {
            let f = scratch.fa[slot];
            if !field::is_real(f) {
                return None;
            }
            let data = ctx.a.slab.data();
            let at = field::offset_of(f);
            let to = at + field::len_of(f);
            if to < from || to > data.len() {
                return None;
            }
            if to < data.len() && data[to] != delimiter && data[to] != b'\n' {
                return None;
            }
            // A quoted field the file ends in was ended by the file, not by
            // a quote and a delimiter: after the same bytes in B the field
            // may run on, so they prove nothing about it.
            if to == data.len() && at > from && data[at - 1] == b'"' {
                return None;
            }
            Some(Proof::Csv {
                bytes: &data[from..to],
                delimiter,
            })
        });
    // Through the byte that closes the last value either file wants --
    // whichever it turns out to be, since two objects need not list their
    // names in the same order. `ctx.width` and not `ctx.nc`: the keys have to be
    // inside the run for it to stand in for the key comparison.
    let span = csv_span.or_else(|| {
        if !ctx.json_span_proof {
            return None;
        }
        if scratch.refused >= PROOF_BACKOFF && k & (PROOF_BACKOFF - 1) != 0 {
            return None;
        }
        let data = ctx.a.slab.data();
        let mut t = from;
        for &f in scratch.fa.iter().take(ctx.width) {
            if !field::is_real(f) {
                continue;
            }
            let e = field::offset_of(f) + field::len_of(f);
            if e > t {
                t = e;
            }
        }
        if t >= end || t < from {
            return None;
        }
        Some(Proof::Json {
            bytes: &data[from..t + 1],
        })
    });
    let Some((mate, same_bytes)) = ctx.bi.lookup(
        ctx.b,
        &ctx.a.slab,
        Some(&scratch.fa),
        hash,
        check,
        ctx.key_size,
        ctx.opt,
        span,
        &mut scratch.fb,
    ) else {
        out.removed_total += 1;
        if ctx.keep_picks
            && take_pick(
                ctx,
                &mut out.removed,
                &mut out.removed_keys,
                &mut out.refused,
                Pick { row, mate: -1 },
                from,
                REMOVED_PICKS,
            )
            && out.kept.on
        {
            keep_a(ctx, out, row, from, end);
        }
        return -1;
    };
    out.matched += 1;
    mark_seen(seen, mate);
    if out.kept.on {
        keep_skipped(ctx, out, mate);
    }
    // `same_bytes` is the proof's own verdict, so it is what the backoff
    // counts. A run of failures means two files where the rows really do
    // differ, and scanning them is work for nothing.
    if ctx.json_proof && span.is_some() {
        if same_bytes {
            scratch.refused = 0;
        } else if scratch.refused < PROOF_BACKOFF {
            scratch.refused += 1;
        }
    }
    // The two rows carry the same bytes across every column either file
    // wants, so no column differs and the mate was never read.
    if same_bytes {
        return mate;
    }

    let mut any = false;
    // A loop of its own rather than a flag inside one: `ctx.plain` cannot
    // change between columns or between rows, and this is the innermost
    // loop of the whole comparison.
    if ctx.plain {
        for i in 0..ctx.nc {
            let (x, y) = (scratch.fa[ctx.key_size + i], scratch.fb[ctx.key_size + i]);
            let (xa, yb) = (plain_absent(x), plain_absent(y));
            if plain_differs(&ctx.a.slab, x, xa, &ctx.b.slab, y, yb)
                && !(ctx.typed[i] != Typed::Text
                    && !xa
                    && !yb
                    && same_value(ctx.typed[i], &ctx.a.slab, x, &ctx.b.slab, y))
            {
                any = true;
                out.changed_per[i] += 1;
                // Absence is already known rather than asked for again.
                if yb {
                    out.blanked_per[i] += 1;
                }
                if xa {
                    out.filled_per[i] += 1;
                }
            }
        }
    } else {
        any = join_cells(ctx, out, scratch, from as u64, mate);
    }
    if any {
        out.changed_total += 1;
        if ctx.keep_picks
            && take_pick(
                ctx,
                &mut out.changed,
                &mut out.changed_keys,
                &mut out.refused,
                Pick { row, mate },
                from,
                CHANGED_PICKS,
            )
            && out.kept.on
        {
            keep_a(ctx, out, row, from, end);
            keep_b(ctx, out, mate);
        }
    }
    mate
}

/// The compared columns of a matched pair under the options that normalise, or
/// whose kinds go by its rows ([`JoinCtx::by_row`]): counts the cells that
/// differ as `join_row`'s loop does, and says whether one does. A loop of its
/// own, asked of each cell as the report asks it, so that the other one stays
/// as it is.
#[inline(never)]
fn join_cells(ctx: &JoinCtx, out: &mut Part, scratch: &RowScratch, from: u64, mate: i32) -> bool {
    let by_row = ctx
        .by_row()
        .then(|| ctx.stored_at(from, ctx.bi.row_at.get(mate as usize)));
    let mut any = false;
    for i in 0..ctx.nc {
        let (x, y) = (scratch.fa[ctx.key_size + i], scratch.fb[ctx.key_size + i]);
        // Most cells are the same bytes in both files, and equal whatever
        // stores them and under every option: told here, in place.
        if same_as_written(&ctx.a.slab, x, &ctx.b.slab, y) {
            continue;
        }
        let kind = by_row
            .as_ref()
            .map_or_else(|| ctx.typed[i], |typed| typed(i));
        if cell_changed(kind, &ctx.a.slab, x, &ctx.b.slab, y, ctx.opt) {
            any = true;
            out.changed_per[i] += 1;
            out.blanked_per[i] += i64::from(is_absent(&ctx.b.slab, y, ctx.opt));
            out.filled_per[i] += i64::from(is_absent(&ctx.a.slab, x, ctx.opt));
        }
    }
    any
}

/// The most rows of one side a part copies: a list that keeps the least keys
/// takes a row it later drops, and a row not copied is read from the file.
fn kept_most(cap: usize) -> usize {
    held_picks(cap, false).saturating_mul(2)
}

/// Copies A's row `row`, bytes `from..end`, into the part's kept rows.
fn keep_a(ctx: &JoinCtx, out: &mut Part, row: i32, from: usize, end: usize) {
    let Kept {
        on,
        a,
        a_rows,
        room,
        ..
    } = &mut out.kept;
    let Some(room) = room.as_deref() else {
        return;
    };
    if a_rows.len() >= kept_most(ctx.cap) {
        return;
    }
    let bytes = &ctx.a.slab.data()[from..end];
    Kept::copy(on, a, a_rows, row, bytes, room);
}

/// Copies B's row `row` into the part's kept rows.
fn keep_b(ctx: &JoinCtx, out: &mut Part, row: i32) {
    let data = ctx.b.slab.data();
    let (from, end) = (
        ctx.bi.row_at.get(row as usize) as usize,
        row_end(ctx.bi, row, data.len()),
    );
    let Kept {
        on,
        b,
        b_rows,
        room,
        ..
    } = &mut out.kept;
    let Some(room) = room.as_deref() else {
        return;
    };
    if b_rows.len() >= kept_most(ctx.cap) {
        return;
    }
    Kept::copy(on, b, b_rows, row, &data[from..end], room);
}

/// How far apart two consecutive mates may be for the rows between them to be
/// kept. A wider gap is two files in different orders, where what lies between
/// is not where the added rows are.
const SKIPPED_SPAN: i32 = 8;

/// Keeps the rows of B between this part's last mate and `mate`: when both
/// files are in the same order, the rows a run of matches skips are B's added
/// rows (or its repeats), and their pages are the ones the mate was just read
/// from. Bounded like a pick list.
fn keep_skipped(ctx: &JoinCtx, out: &mut Part, mate: i32) {
    let last = out.kept.last_mate;
    out.kept.last_mate = mate;
    if last < 0 || mate <= last + 1 || mate - last > SKIPPED_SPAN {
        return;
    }
    for row in last + 1..mate {
        if out.kept.skipped > ctx.cap || !out.kept.on {
            return;
        }
        out.kept.skipped += 1;
        keep_b(ctx, out, row);
    }
}

/// Everything both join paths build once: the row-join context and B's
/// seen bitmap.
fn join_setup<'a>(
    a: &'a Side,
    b: &'a Side,
    bi: &'a RowIndex,
    opt: &'a Options,
    nc: usize,
    exporting: bool,
) -> Result<(JoinCtx<'a>, Vec<AtomicU64>)> {
    let key_size = opt.key.len();
    let width = key_size + nc;
    let cap = opt.max_rows;
    // The pick lists are only read for the report (`row_lists`) or a full
    // export; with `--summary` they are discarded, so do not build them.
    let keep_picks = opt.row_lists || exporting;
    // A side whose files do not store every column alike: what a cell is
    // compared as is then asked per row ([`join_cells`]).
    let by_row = a.stored.by_row() || b.stored.by_row();
    // Nothing to normalise: the cell comparison is two bit tests and a memcmp,
    // and neither the absence checks nor the value decoding are reachable.
    let plain = !needs_normalising(opt) && !by_row;

    // Both sides are chunked into one queue and every thread pulls from it.
    //
    // Giving B a thread of its own looked right -- A reads both rows and every
    // compared column where B only asks whether each of its keys exists in A --
    // but measuring it says otherwise: B's four million probes on one thread took
    // 3.1s while A's three ranges took 1.6s each, so the join was waiting on B
    // with three cores idle. A key costs B about two thirds of what it costs A,
    // and B has just as many of them; nothing about that ratio makes a thread the
    // right unit. Chunks do not care which side they came from.
    // Where a byte comparison may stand in for a parse, when the two files are
    // the same shape; see `shared_tail`. `None` compares every pair column by
    // column, which is what a mixed pair, a columnar side or JSON gets.
    let span_tail = match (a.parser(), b.parser()) {
        (Some(pa), Some(pb)) => shared_tail(pa, pb),
        _ => None,
    };
    // The proof's delimiter and delimiter count, for the fast path in the join
    // below. `None` takes the old parse-first path.
    let guard = span_tail.map(|(_, delimiter, last_needed)| (delimiter, last_needed + 1));
    // The same fast path in runs, where an unwanted column sits among the
    // wanted ones; see `Runs`. `None` where there is no gap.
    let runs = span_tail.and_then(|_| a.parser().and_then(Runs::plan));
    // What JSON gets instead, since `shared_tail` cannot promise it an offset.
    // See `json_values_agree`.
    let json_proof =
        nc > 0 && a.slab.dialect() == Dialect::Json && b.slab.dialect() == Dialect::Json;
    let json_span_proof = json_proof
        && !a.parser().is_some_and(RowParser::names_repeat)
        && !b.parser().is_some_and(RowParser::names_repeat);
    // A byte a compared column: 100 KB at 100,000 columns, past what the
    // reserve covers, so it is asked for as the sides' own lists of types are.
    let mut typed = alloc::sized(nc, STORED)?;
    if !by_row {
        let pairs = a.stored.typed.iter().zip(&b.stored.typed);
        typed.extend(pairs.map(|(a, b)| Typed::of_pair(*a, *b)));
    }
    let releases = if b.slab.releasing() {
        Releases::of(bi, b.slab.data().len())
    } else {
        Releases::none()
    };
    // Which of B's rows some key of A matched.
    //
    // B's half of the join used to answer "is this key in A?" for every key in
    // B, which is ten million probes to find the ten thousand rows A never had.
    // A's half has already asked the same question of the same pairs, from the
    // other end, and thrown the answer away -- so it keeps it here instead, and
    // B's half becomes a walk over a bitmap: a key nobody matched is a key A
    // never had. One bit per row of B, 1.25 MB at ten million.
    //
    // A's chunks all finish before B's start, or the bitmap would be read while
    // it was still being written; the join is two rounds rather than one queue
    // for that reason alone.
    let words = bi.row_at.len().div_ceil(64);
    let mut seen: Vec<AtomicU64> = alloc::sized(words, "one bit per row of B")?;
    seen.extend(std::iter::repeat_with(|| AtomicU64::new(0)).take(words));

    let ctx = JoinCtx {
        a,
        ai: None,
        b,
        bi,
        opt,
        key_size,
        nc,
        width,
        cap,
        keep_picks,
        exporting,
        plain,
        span_tail,
        guard,
        runs,
        json_proof,
        json_span_proof,
        typed,
        releases,
        gate: crate::memory::stated(opt.memory).map(|_| Box::new(Gate::new(CHOOSING_AT_ONCE))),
    };
    Ok((ctx, seen))
}

/// Joins A's rows against B's index. `beside` is what the run holds that
/// this join neither made nor counts, for a stated budget's room: the fused
/// join's state and lists, where the forced fused join checks itself
/// against this one; nothing otherwise. `repeats` are both files' rows that
/// repeat a key, which are compared first, each key's as a group.
#[allow(clippy::too_many_arguments)]
fn join(
    a: &Side,
    ai: &RowIndex,
    b: &Side,
    bi: &RowIndex,
    opt: &Options,
    compared: &[String],
    exporting: bool,
    threads: usize,
    mut beside: Beside,
    repeats: Repeats,
) -> Result<PackedReport> {
    let (mut ctx, seen) = join_setup(a, b, bi, opt, compared.len(), exporting)?;
    ctx.ai = Some(ai);
    // With no rows to list, the bitmap only counts B's unmatched keys, and
    // that count is B's keys less the matched ones: a key of A matches at most
    // one key of B, and no two keys of A the same one. So nothing is marked.
    // Marking was a locked read-modify-write per matched row into lines every
    // thread shares, and the join stopped scaling on it: 0.92 s at one thread,
    // 0.41 s at four, on a 2M-row NDJSON pair.
    let seen = if ctx.keep_picks { seen } else { Vec::new() };
    let weighed = beside.weighed([(a, ai), (b, bi)], opt, exporting, &seen);
    let mut groups = repeats::settle(&ctx, ai, &seen, repeats, threads, weighed)?;
    beside.making = beside.making.max(groups.most);
    let grouped = std::mem::take(&mut groups.parts);

    let a_keys = ai.first_row.len();
    let a_ways = ways_for(a_keys);

    let nc = ctx.nc;
    let width = ctx.width;
    let data_len = a.slab.data().len();

    let a_range = |p: usize| -> Result<Part> {
        let mut out = Part::blank(nc)?;
        let mut scratch = RowScratch::new(width, ctx.runs.as_ref().map_or(0, Runs::len))?;
        let lo = a_keys * p / a_ways;
        let hi = a_keys * (p + 1) / a_ways;
        let keys = &ai.first_row[lo..hi];
        // Every key but those whose rows were compared as a group.
        for run in groups.between(keys) {
            for (i, &row) in run.clone().zip(&keys[run]) {
                if let Some(&soon) = keys.get(i + PREFETCH_AHEAD) {
                    bi.prefetch(ai.row_hash[soon as usize]);
                }
                // The hash is the one the sweep computed for this row: the same
                // bytes through the same function, so computing it again here
                // would be a second pass over every key in the file for the
                // same number.
                let hash = ai.row_hash[row as usize];
                join_row(
                    &ctx,
                    &mut out,
                    &mut scratch,
                    row,
                    ai.row_at.get(row as usize) as usize,
                    row_end(ai, row, data_len),
                    hash,
                    ai.row_check[row as usize],
                    i,
                    &seen,
                );
            }
        }
        settle_picks(&ctx, &mut out)?;
        Ok(out)
    };

    let next = AtomicUsize::new(0);
    let mut parts = on_threads(threads, || -> Vec<(usize, Result<Part>)> {
        let mut mine = Vec::new();
        loop {
            let t = next.fetch_add(1, Ordering::Relaxed);
            if t >= a_ways {
                return mine;
            }
            mine.push((t, a_range(t)));
        }
    });
    parts.sort_by_key(|(t, _)| *t);
    let parts: Vec<Part> = parts
        .into_iter()
        .map(|(_, part)| part)
        .chain(grouped.into_iter().map(Ok))
        .collect::<Result<_>>()?;
    join_tail(
        a, ai, b, bi, opt, compared, exporting, threads, &ctx, &seen, parts, None, beside,
    )
}

/// What a join's lists are made beside, for a stated budget's room: `held`
/// bytes it neither made nor counts, the columns' names among them; whether
/// the fused sweep's copies of report rows are held (`kept`), counted at the
/// share of the budget they may take ([`KEPT_SHARE`]) whatever they took,
/// which a heap limit also bounds; and whether a second join makes the same
/// lists again after it (`again`: the forced fused join's check).
#[derive(Clone, Copy, Default)]
struct Beside {
    held: u64,
    /// What the sections of repeated keys held while they were made
    /// ([`DupSections::making`]) or the rows of repeated keys while they were
    /// compared ([`Groups::most`]), and what their keys held while a fused
    /// sweep made its picks.
    making: u64,
    indexing: u64,
    /// The most the run held while the files were indexed, all of it, where
    /// rows repeat a key ([`Beside::indexed`]).
    indexed: u64,
    kept: bool,
    again: bool,
}

impl Beside {
    /// The most a run held while both files were indexed at once, `beside` with
    /// it, where rows of either repeat a key, else 0: each file's list of those
    /// rows was there before the places they left unused in the lists of keys
    /// were given back ([`RowIndex::fit_keys`]).
    fn indexed(sides: [(&Side, &RowIndex); 2], opt: &Options, beside: u64) -> u64 {
        if sides.iter().all(|(_, index)| index.most == 0) {
            return 0;
        }
        let of = |(side, index): (&Side, &RowIndex)| {
            side.held().saturating_add(index.most.max(index.held()))
        };
        let [a, b] = sides.map(of);
        let sweep = SWEEP_THREAD.saturating_mul(opt.thread_budget() as u64);
        let held = beside.saturating_add(a).saturating_add(b);
        room::Base::of(0, held.saturating_add(sweep.min(held / 4))).held
    }

    /// What the ordinary join of two text files held at the most until its
    /// rows are joined, as [`plan_text`] counts it, of their rows as read: the
    /// lists of keys with a place for every row, and none given back.
    fn swept(&self, sides: [(&Side, &RowIndex); 2], opt: &Options) -> Option<room::Base> {
        let mut indexes = 0u64;
        let mut read = self.held;
        for (side, index) in sides {
            if index.swept || matches!(side.rows, Rows::Columnar { .. }) {
                return None;
            }
            let rows = u64::try_from(index.rows).unwrap_or(0);
            let width = Offsets::width(side.slab.data().len() as u64);
            indexes = indexes.saturating_add(index_bytes(rows, width));
            read = read.saturating_add(side.slab.held());
        }
        let sweep = SWEEP_THREAD.saturating_mul(opt.thread_budget() as u64);
        let held = read
            .saturating_add(indexes)
            .saturating_add(sweep.min(indexes / 4));
        let mut base = report_base(sides, opt, false, 0);
        base.held = room::Base::of(0, held).held;
        base.retained = 0;
        Some(base)
    }

    /// What a group's lists are weighed beside ([`repeats::settle`]).
    fn weighed(
        &self,
        sides: [(&Side, &RowIndex); 2],
        opt: &Options,
        exporting: bool,
        seen: &[AtomicU64],
    ) -> repeats::Weighed {
        let held = self.held.saturating_add(size_of_val(seen) as u64);
        repeats::Weighed {
            base: report_base(sides, opt, exporting, held),
            swept: self.swept(sides, opt),
            keep_16: if self.kept { 16 / KEPT_SHARE } else { 0 },
        }
    }
}

/// Everything after A's parts are joined: B's walk over the seen bitmap,
/// the fold into counts and columns, and the report/export rows. Shared by the
/// normal join and the fused join, so both produce the same `Joined`.
#[allow(clippy::too_many_arguments)]
fn join_tail(
    a: &Side,
    ai: &RowIndex,
    b: &Side,
    bi: &RowIndex,
    opt: &Options,
    compared: &[String],
    exporting: bool,
    threads: usize,
    ctx: &JoinCtx,
    seen: &[AtomicU64],
    mut parts: Vec<Part>,
    kept: Option<&KeptRows>,
    beside: Beside,
) -> Result<PackedReport> {
    for part in &mut parts {
        part.refusal()?;
    }
    let key_size = ctx.key_size;
    let nc = ctx.nc;
    let cap = ctx.cap;
    let keep_picks = ctx.keep_picks;
    let matched_already = |row: i32| {
        let bit = row as usize;
        seen[bit >> 6].load(Ordering::Relaxed) & (1 << (bit & 63)) != 0
    };

    let b_keys = bi.first_row.len();
    let b_ways = if seen.is_empty() { 0 } else { ways_for(b_keys) };
    // What A's parts hold until they are merged: their lists, and while each
    // was joined, its keys. Which parts held their keys at the same moment
    // turns on the threads, so the keys count as the most that as many parts
    // as may hold them at once took together: as many as the gate lets
    // choose under a stated budget, if there are as many threads, and as
    // many as there are threads without one.
    let picks_of = |list: &Vec<Pick>| (list.capacity() * size_of::<Pick>()) as u64;
    let a_picks: u64 = parts
        .iter()
        .map(|p| picks_of(&p.changed) + picks_of(&p.removed))
        .sum();
    let at_once = ctx
        .gate
        .as_deref()
        .map_or(threads, |gate| gate.width().min(threads));
    let a_held_keys = most_at_once(parts.iter().map(|p| p.keys_most), at_once);

    // A pick's key, A's row's or B's, for the lists that keep the least keys.
    let a_key = |p: &Pick, out: &mut Vec<u8>| {
        encode_key(
            a,
            ai.row_at.get(p.row as usize) as usize,
            key_size,
            opt,
            out,
        )
    };
    let b_key = |p: &Pick, out: &mut Vec<u8>| {
        encode_key(
            b,
            bi.row_at.get(p.row as usize) as usize,
            key_size,
            opt,
            out,
        )
    };
    let b_range = |p: usize| -> Result<Capped> {
        let mut added = Capped::new(cap, exporting, keep_picks, ADDED_PICKS);
        // A report's list keeps the least keys; an export's, every row.
        let mut least = (keep_picks && !exporting)
            .then(|| Least::gated(cap.saturating_add(1), ADDED_PICKS, ctx.gate.as_deref()));
        let mut key = b_key;
        let lo = b_keys * p / b_ways;
        let hi = b_keys * (p + 1) / b_ways;
        // `first_row` is in file order, so the bits are read in ascending order
        // and this walk is sequential where the probe it replaces was random.
        for &row in &bi.first_row[lo..hi] {
            if !matched_already(row) {
                let pick = Pick { row, mate: -1 };
                match &mut least {
                    Some(least) => {
                        added.total += 1;
                        least.offer(pick, &mut key)?;
                    }
                    None => added.push(pick)?,
                }
            }
        }
        if let Some(least) = least {
            (added.held, added.keys_most) = least.finish_counted(&mut key)?;
        }
        Ok(added)
    };

    // B's round; A's parts arrived joined. B only reads the bitmap A's
    // writes finished before this call, so the two rounds stay ordered.
    let mut phases = Phases::new("");

    let next = AtomicUsize::new(0);
    let mut chunks = on_threads(threads, || -> Vec<(usize, Result<Capped>)> {
        let mut mine = Vec::new();
        loop {
            let t = next.fetch_add(1, Ordering::Relaxed);
            if t >= b_ways {
                return mine;
            }
            mine.push((t, b_range(t)));
        }
    });
    chunks.sort_by_key(|(t, _)| *t);
    let chunks = chunks
        .into_iter()
        .map(|(_, chunk)| chunk)
        .collect::<Result<Vec<Capped>>>()?;
    let b_picks: u64 = chunks.iter().map(|c| picks_of(&c.held)).sum();
    let b_held_keys = most_at_once(chunks.iter().map(|c| c.keys_most), at_once);

    let mut added = Capped::merged(
        cap,
        exporting,
        keep_picks,
        ADDED_PICKS,
        chunks.iter().map(|c| (c.held.as_slice(), c.total)),
        b_key,
    )?;
    drop(chunks);
    if seen.is_empty() {
        added.total = b_keys as i64 - parts.iter().map(|p| p.matched).sum::<i64>();
    }

    phases.mark("  join chunks (par)");
    // Merged in chunk order, so the rows kept under the cap are the same rows
    // one thread would have kept: the least keys, a tie to the earlier row.
    let changed = Capped::merged(
        cap,
        exporting,
        keep_picks,
        CHANGED_PICKS,
        parts
            .iter()
            .map(|p| (p.changed.as_slice(), p.changed_total)),
        a_key,
    )?;
    let removed = Capped::merged(
        cap,
        exporting,
        keep_picks,
        REMOVED_PICKS,
        parts
            .iter()
            .map(|p| (p.removed.as_slice(), p.removed_total)),
        a_key,
    )?;
    // The most the join held at once besides B's bitmap, in its rounds: A's
    // parts; B's chunks beside them; and each merge, one at a time, beside
    // what was merged before it.
    let joined = {
        let merged = |list: &Capped| picks_of(&list.held);
        [
            a_picks + a_held_keys,
            a_picks + b_picks + b_held_keys,
            a_picks + b_picks + merged(&added) + added.keys_most,
            a_picks + merged(&added) + merged(&changed) + changed.keys_most,
            a_picks + merged(&added) + merged(&changed) + merged(&removed) + removed.keys_most,
        ]
        .into_iter()
        .max()
        .unwrap_or(0)
    };
    if std::env::var_os("COMPARA_PHASES").is_some() {
        crate::tell!(
            "join held: {joined} (A picks {a_picks} keys {a_held_keys}, \
             B picks {b_picks} keys {b_held_keys}, merges {} {} {})",
            added.keys_most,
            changed.keys_most,
            removed.keys_most
        );
    }
    let (mut matched, mut changed_dup_keys) = (0i64, 0i64);
    let mut changed_per = alloc::filled(0i64, nc, TALLIES)?;
    let mut blanked_per = alloc::filled(0i64, nc, TALLIES)?;
    let mut filled_per = alloc::filled(0i64, nc, TALLIES)?;
    for part in &parts {
        matched += part.matched;
        changed_dup_keys += part.changed_dup_keys;
        for i in 0..nc {
            changed_per[i] += part.changed_per[i];
            blanked_per[i] += part.blanked_per[i];
            filled_per[i] += part.filled_per[i];
        }
    }
    drop(parts);

    let columns = alloc::tallies(compared, &changed_per, &blanked_per, &filled_per)?;

    // Only now does anything become a String, and only for the rows kept -- but
    // "only" is up to two hundred thousand rows over twenty columns, which was
    // the last serial second of every run that renders a report.
    //
    // Nothing is kept when the caller asked for no rows and no export. The
    // picks were still collected -- they are how each part reports what it
    // dropped, and the totals above are computed from that -- but none of
    // them becomes a string.
    phases.mark("  merge parts (serial)");
    const NONE: &[Pick] = &[];
    let (keep_removed, keep_added, keep_changed) = if opt.row_lists || exporting {
        (
            removed.held.as_slice(),
            added.held.as_slice(),
            changed.held.as_slice(),
        )
    } else {
        (NONE, NONE, NONE)
    };
    // Under a stated budget the lists' rows are counted as they are held,
    // beside what the run holds of the files ([`ReportRoom`]).
    let picks = [&removed, &added, &changed]
        .iter()
        .map(|list| list.held.capacity() * size_of::<Pick>())
        .sum::<usize>();
    let own = (picks + size_of_val(seen)) as u64;
    // A join the same lists are made again after counts them twice.
    let times = if beside.again { 2 } else { 1 };
    let held = beside.held.saturating_add(own * times);
    let base = report_base([(a, ai), (b, bi)], opt, exporting, held);
    let indexed = beside.indexed.saturating_sub(base.held);
    let room = ReportRoom::of(
        opt,
        base.joined(
            joined
                .saturating_sub(picks as u64)
                .saturating_add(beside.indexing)
                .max(beside.making)
                .max(indexed),
        ),
        if beside.kept { 16 / KEPT_SHARE } else { 0 },
        Lists::InParts(times),
        [false, exporting, exporting],
    );
    let room = room.as_ref();
    // Each row is decoded and copied straight into its list, packed: the
    // text of a row and an end per cell, rather than a `String` a cell in a
    // `Vec` a row. Decoded and then made cells, as they were, the 50,001
    // removed rows of a 100,000-row file against 10,000 took 77 MB at the
    // join's end, and malloc's overhead on their million small blocks 36 MB
    // more; packed, about 14 MB. The report is written from the lists.
    let mut removed_rows = pack_rows(
        keep_removed,
        threads,
        opt,
        || ReportList::new(cap, exporting, REMOVED, a.width).within(room),
        |p, list, text| {
            text.clear();
            text.push_side(a, ai, kept, true, p.row, opt)?;
            text.hold_in(list, a.width, opt)
        },
    )?;
    let mut added_rows = pack_rows(
        keep_added,
        threads,
        opt,
        || ReportList::new(cap, exporting, ADDED, b.width).within(room),
        |p, list, text| {
            text.clear();
            text.push_side(b, bi, kept, false, p.row, opt)?;
            text.hold_in(list, b.width, opt)
        },
    )?;
    // A changed row is shown as its key and the cells that differ, and only
    // an export wants the rest of it. So without one, a changed row decodes
    // its key and the columns whose bytes differ, and nothing else: a column
    // the two rows hold byte for byte is the same value whatever the options,
    // and is never a cell. Decoding both whole rows first was two strings
    // per column per kept row -- two million at fifty thousand rows of
    // twenty columns -- nearly all of them thrown away again unread.
    //
    // A row the sweep kept is decoded from its copy; anything else is read
    // from the file, which past page cache means from disk ([`RowText`]).
    let mut changed_rows = if exporting {
        ReportList::changed(cap, key_size).into()
    } else {
        pack_rows(
            keep_changed,
            threads,
            opt,
            || ReportList::changed(cap, key_size).within(room),
            |p, list, text| {
                text.changed(ctx, [(a, ai), (b, bi)], kept, p)?;
                list.hold_changed_text(text.cells(0, key_size), text.diffs(key_size))
            },
        )?
    };
    if let (Some(room), false) = (room, exporting) {
        room.check()?;
    }
    phases.mark("  row values (par)");
    put_in_key_order(
        [&mut removed_rows, &mut added_rows, &mut changed_rows],
        key_size,
        threads,
    )?;
    phases.mark("  sorts (par)");
    // With an export the changed rows are written from here, a few runs at a
    // time in key order, and only the report's share of them is kept.
    if exporting {
        changed_rows = export_changed(
            keep_changed,
            ExportSides {
                a,
                ai,
                b,
                bi,
                kept,
                compared,
            },
            ctx,
            opt,
            threads,
            room,
        )?;
        // Before a file is written from the lists, which hold no more rows
        // once the budget is passed.
        if let Some(room) = room {
            room.check()?;
        }
        // The added and removed rows are every row, in key order: their
        // export files are written from the lists.
        let dir = ExportDir::of(opt)?;
        let header = ExportHeader::row(&opt.key, compared);
        for (name, list) in [("added.csv", &added_rows), ("removed.csv", &removed_rows)] {
            export_list(&dir, name, header, list, threads)?;
        }
    }
    removed_rows.set_total(removed.total);
    added_rows.set_total(added.total);
    changed_rows.set_total(changed.total);

    phases.mark("  changed cells (par)");
    let counts = Counts {
        a_rows: ai.rows,
        b_rows: bi.rows,
        a_keys: ai.unique_keys(),
        b_keys: bi.unique_keys(),
        matched,
        unchanged: matched - changed.total,
        changed: changed.total,
        added: added.total,
        removed: removed.total,
        a_dup_keys: ai.dup_keys,
        a_dup_rows: ai.dup_rows,
        b_dup_keys: bi.dup_keys,
        b_dup_rows: bi.dup_rows,
        changed_dup_keys,
    };

    PackedReport::new(
        counts,
        columns,
        [changed_rows, added_rows, removed_rows],
        &opt.key,
        compared,
    )
}

/// What the run holds besides the report's and export's lists once both
/// files are read and joined, for a stated budget's [`ReportRoom`]: counted
/// from what it holds, so it is the same on every machine. Each file's
/// index and what it holds of the file (a Parquet file's fields and decoded
/// values; nothing of a mapped text file), what the join keeps for the lists
/// and anything else held beside them (`beside`), the program's own and
/// what the allocator keeps of the reading ([`room::Base`]), and with
/// an export its block of rows decoded and written. Nothing without a
/// stated budget.
fn report_base(
    sides: [(&Side, &RowIndex); 2],
    opt: &Options,
    exporting: bool,
    beside: u64,
) -> room::Base {
    if crate::memory::stated(opt.memory).is_none() {
        return room::Base::default();
    }
    let (rows, held) = sides
        .iter()
        .fold((0u64, beside), |(rows, held), (side, index)| {
            (
                rows.saturating_add(u64::try_from(index.rows).unwrap_or(0)),
                held.saturating_add(side.held())
                    .saturating_add(index.held()),
            )
        });
    let input = |(side, index): &(&Side, &RowIndex)| {
        let (rows, columns) = (u64::try_from(index.rows).unwrap_or(0), side.width as u64);
        let bytes = side.slab.data().len() as u64;
        match side.rows {
            Rows::Text { .. } => crate::memory::Input::Text {
                rows,
                fewest: rows,
                columns,
                bytes,
            },
            Rows::Columnar { .. } => crate::memory::Input::Parquet {
                rows,
                columns,
                bytes,
            },
        }
    };
    let mut base = room::Base::of(rows, held).planned(
        [input(&sides[0]), input(&sides[1])],
        crate::Engine::Turbo,
        opt,
    );
    base.decoding = opt.thread_budget() as u64;
    // The fused join makes its picks and copies of rows as it sweeps, in
    // the room the reading takes, rather than after it is given back: what
    // the allocator kept counts beside the lists there, not under them.
    if sides.iter().any(|(_, index)| index.swept) {
        base = base.and(base.retained);
    }
    if exporting {
        base.and(EXPORT_BLOCK_BYTES as u64)
    } else {
        base
    }
}

/// Whether the run's memory is bounded, by a stated budget or a heap limit.
fn tight(opt: &Options) -> bool {
    crate::memory::stated(opt.memory).is_some() || crate::memory::heap_limit().is_some()
}

/// Decodes `items`' rows into one list across `threads` threads, in `items`'
/// order: each thread fills a packed list of its own (`new`) with a run of
/// them (`each`), and those stay apart, one after another ([`RowList`]). The
/// lists are uneven -- fifty thousand rows against ten -- so each is split,
/// not dealt out whole.
fn pack_rows<T, N, F>(
    items: &[T],
    threads: usize,
    opt: &Options,
    new: N,
    each: F,
) -> Result<RowList>
where
    T: Sync,
    N: Fn() -> ReportList + Sync,
    F: Fn(&T, &mut ReportList, &mut RowText) -> Result<()> + Sync,
{
    let tight = tight(opt);
    let one = |slice: &[T]| -> Result<Vec<ReportList>> {
        let mut lists = Filling::new(slice.len(), tight, &new);
        let mut text = RowText::default();
        for item in slice {
            each(item, lists.list()?, &mut text)?;
        }
        lists.done()
    };
    let parts = threads.clamp(1, items.len().div_ceil(room::PART_ROWS as usize).max(1));
    if parts <= 1 {
        return RowList::of(one(items)?);
    }
    let chunk = items.len().div_ceil(parts);
    let slices: Vec<&[T]> = items.chunks(chunk).collect();
    let made = in_parallel(slices.len(), |p| one(slices[p]))?;
    let mut lists = Vec::new();
    // The first refusal is the one reported.
    for part in made {
        let part = part?;
        alloc::room(&mut lists, part.len(), "the list of the threads' rows")?;
        lists.extend(part);
    }
    RowList::of(lists)
}

/// Has each list's rows read in the order of their keys, on a thread for each
/// list where more than one is long and `threads` allows it, and the threads
/// there are more shared among them.
fn put_in_key_order(mut lists: [&mut RowList; 3], key_size: usize, threads: usize) -> Result<()> {
    // The longest first, which this thread takes.
    lists.sort_unstable_by_key(|list| std::cmp::Reverse(list.len()));
    let long = lists.iter().filter(|list| list.len() > 1 << 12).count();
    let parts = long.clamp(1, threads.max(1));
    let each = threads / parts;
    let mut orders = in_parallel(parts, |p| lists[p].key_order(key_size, each))?.into_iter();
    for list in lists {
        let order = orders.next().unwrap_or_else(|| list.key_order(key_size, 1));
        list.read_in(order?);
    }
    Ok(())
}

/// What the changed-row export reads its rows through.
struct ExportSides<'x> {
    a: &'x Side,
    ai: &'x RowIndex,
    b: &'x Side,
    bi: &'x RowIndex,
    /// The sweep's copies of rows, read before the files where they decode.
    kept: Option<&'x KeptRows>,
    compared: &'x [String],
}

/// The most rows of an export file made and not yet written ([`made_in_order`]):
/// the only place the export holds rows as written, so its memory does not
/// grow with the number of rows.
const EXPORT_ROWS: usize = 1 << 14;

/// What those rows hold under a stated budget ([`report_base`]), whatever they
/// are: their text ([`pair_text`]) is a quarter of it at the most
/// ([`EXPORT_TEXT`]). Their bytes grow by doubling, three times their text
/// at the most while the last doubling is copied. It does not grow with the
/// budget. Counted in rows of so many cells instead, rows of 20 cells of 500
/// bytes took 60 MB under a 14 MB budget.
const EXPORT_BLOCK_BYTES: usize = 4 << 20;

/// The most text of the rows made and not yet written, where it is bounded.
const EXPORT_TEXT: usize = EXPORT_BLOCK_BYTES / 4;

/// What a row whose text alone passes that holds, in times its text: it is
/// made alone, decoded into a buffer that doubles and from there into its
/// run's bytes, which do too. Measured 3.8 times with a pair of rows of 8 MB.
const EXPORT_ROW_TIMES: u64 = 4;

/// What the export holds of its longest pair of rows, `text` bytes, past the
/// block of rows it counts ([`EXPORT_BLOCK_BYTES`]).
fn long_pair_held(text: u64) -> u64 {
    text.saturating_mul(EXPORT_ROW_TIMES)
        .saturating_sub(EXPORT_BLOCK_BYTES as u64)
}

/// The text row `row` of `side` takes: as its file lays it out, or the bytes
/// of a Parquet row's cells.
fn row_text(side: &Side, idx: &RowIndex, row: i32) -> usize {
    let at = idx.row_at.get(row as usize) as usize;
    match &side.rows {
        Rows::Text { .. } => row_end(idx, row, side.slab.data().len()).saturating_sub(at),
        Rows::Columnar { fields, .. } => fields[at * side.width..][..side.width]
            .iter()
            .filter(|&&f| field::is_real(f))
            .map(|&f| field::len_of(f))
            .sum(),
    }
}

/// What a changed row weighs in the export ([`EXPORT_TEXT`]): the
/// text of its two rows, a comma or a line feed for each of its cells as
/// written, and the span of each of its key's cells, which are decoded
/// first.
fn pair_text(sides: &ExportSides, p: &Pick, key_size: usize, nc: usize) -> usize {
    row_text(sides.a, sides.ai, p.row)
        + row_text(sides.b, sides.bi, p.mate)
        + key_size * (1 + size_of::<Option<(usize, usize)>>())
        + 2 * nc
}

/// What the changed-row export holds of `rows` rows' keys of `cells` cells
/// each, `bytes` of key text between them, while it orders them and writes
/// the file ([`export_changed`]): eight bytes a cell (where each ends) and
/// eight a row (the order's words), with the text and the quarter it grows by
/// ([`alloc::text_room`]). Weighed before the
/// files are read too, for as many rows as the smaller file has
/// ([`plan_text`]).
fn changed_keys_held(rows: u64, cells: u64, bytes: u64) -> u64 {
    rows.saturating_mul(cells.saturating_add(1))
        .saturating_mul(8)
        .saturating_add(bytes)
        .saturating_add(bytes / 4)
}

/// Writes `changed.csv` from the picks without holding the rows.
///
/// The file is in key order, so the picks are ordered first from a compact
/// copy of their keys (the bytes of every key in one buffer, not a `String`
/// per cell; [`KeyOrder`]). Then the rows are decoded and formatted on all
/// threads, a run at a time, each run written in order and dropped
/// ([`made_in_order`]). Returns the report's share of the rows: the first
/// `max_rows + 1` in key order, packed, which is what the report keeps of an
/// uncapped list.
fn export_changed(
    picks: &[Pick],
    sides: ExportSides,
    ctx: &JoinCtx,
    opt: &Options,
    threads: usize,
    room: Option<&std::sync::Arc<ReportRoom>>,
) -> Result<RowList> {
    let dir = ExportDir::of(opt)?;
    let header = ExportHeader::changed(&opt.key, sides.compared);
    let mut out = ExportFile::open(&dir, "changed.csv", header)?;
    let (key_size, nc) = (ctx.key_size, ctx.nc);

    // The keys, in pick order: one buffer, and per key column where the
    // cell ends in it, the top bit set where the cell is absent (it holds no
    // bytes then). An absent key sorts last, as `compare_keys` has it.
    const ABSENT_KEY: u64 = 1 << 63;
    let mut bytes: Vec<u8> = Vec::new();
    let mut ends: Vec<u64> = alloc::sized(picks.len() * key_size, "the changed keys")?;
    let weigh = |p: &Pick| pair_text(&sides, p, key_size, nc);
    let most = Most {
        rows: EXPORT_ROWS,
        text: crate::memory::stated(opt.memory).map(|_| EXPORT_TEXT),
    };
    let keys_of = |rows: Range<usize>| -> Result<RowText> {
        let mut text = RowText::default();
        for pick in &picks[rows] {
            text.push_key(sides.a, sides.ai, pick.row, key_size, opt)?;
        }
        Ok(text)
    };
    let longest = made_in_order(
        picks.len(),
        most,
        threads,
        by_row(|r| weigh(&picks[r])),
        keys_of,
        |keys| {
            for v in keys.cells(0, keys.cells.len()) {
                match v {
                    None => ends.push(bytes.len() as u64 | ABSENT_KEY),
                    Some(s) => {
                        alloc::text_room(&mut bytes, s.len(), "the changed keys")?;
                        bytes.extend_from_slice(s.as_bytes());
                        ends.push(bytes.len() as u64);
                    }
                }
            }
            Ok(())
        },
    )?;
    if let Some(room) = room {
        room.hold(changed_keys_held(
            picks.len() as u64,
            key_size as u64,
            bytes.len() as u64,
        ));
        // A row that room does not hold is made alone.
        room.hold(long_pair_held(longest as u64));
    }
    // Past the budget already, the run is refused once its rows are counted
    // ([`ReportRoom::check`]): the report's are, and no row is formatted.
    let over = room.is_some_and(|room| room.over());
    let key_at = |_: usize, pick: usize, col: usize| {
        let at = pick * key_size + col;
        let end = ends[at];
        let start = at.checked_sub(1).map_or(0, |b| ends[b] & !ABSENT_KEY);
        (end & ABSENT_KEY == 0).then(|| &bytes[start as usize..end as usize])
    };
    let order = KeyOrder::of(&[0, picks.len()], key_size, key_at, threads, |bytes| {
        alloc::refuse("the changed-row order", bytes)
    })?;
    let pick_of = |pos: usize| picks[order.as_ref().map_or(pos, |order| order.row(pos).1)];

    // The report's share of the rows, and none without a report: an export
    // alone held fifty thousand changed rows nothing read.
    let report_rows = if opt.row_lists {
        opt.max_rows.saturating_add(1)
    } else {
        0
    };
    let mut shown_rows = Filling::new(picks.len().min(report_rows), tight(opt), || {
        ReportList::changed(opt.max_rows, key_size).within(room)
    });
    // An exported row is A's key, then each compared column's two sides.
    let a_width = sides.a.width;
    let listed = picks.len().min(if over { report_rows } else { usize::MAX });
    let part = |run: Range<usize>| -> Result<(Vec<u8>, ReportList)> {
        let mut rows = Vec::new();
        let mut shown = ReportList::changed(opt.max_rows, key_size).within(room);
        let mut text = RowText::default();
        for pos in run {
            let p = pick_of(pos);
            if !over {
                text.clear();
                text.push_side(sides.a, sides.ai, sides.kept, true, p.row, opt)?;
                text.push_side(sides.b, sides.bi, sides.kept, false, p.mate, opt)?;
                let cells = (0..key_size).map(|i| text.cell(i)).chain(
                    (key_size..key_size + nc).flat_map(|i| [text.cell(i), text.cell(a_width + i)]),
                );
                csv_record(&mut rows, &text.text, cells, "an exported row")?;
            }
            if pos < report_rows {
                let pair = [(sides.a, sides.ai), (sides.b, sides.bi)];
                text.changed(ctx, pair, sides.kept, &p)?;
                shown.hold_changed_text(text.cells(0, key_size), text.diffs(key_size))?;
            }
        }
        Ok((rows, shown))
    };
    made_in_order(
        listed,
        most,
        threads,
        by_row(|r| weigh(&pick_of(r))),
        part,
        |(rows, part_shown)| {
            out.write(&rows)?;
            shown_rows.append(&part_shown)
        },
    )?;
    let shown_rows = RowList::of(shown_rows.done()?)?;
    if !over {
        out.commit()?;
    }
    Ok(shown_rows)
}

/// The rows of a list brought into the cache at once ([`RowList::fetch`]):
/// enough that their misses overlap, few enough that they are still there
/// when they are formatted.
const FETCH_ROWS: usize = 64;

/// Writes `added.csv` or `removed.csv`: every row of `list`, in its order,
/// formatted on `threads` threads ([`made_in_order`]).
///
/// The rows' text is at hand, so what is made and not yet written is bounded
/// by it whatever the budget, and a run's bytes take their room at once. Under
/// a stated budget [`EXPORT_BLOCK_BYTES`] covers it, the changed rows' being
/// gone by now; a row that does not hold is held in the list once and counted
/// at three times its bytes, twice there and once for the buffers it was
/// decoded into ([`ReportRoom::count`]).
fn export_list(
    dir: &ExportDir,
    name: &str,
    header: ExportHeader<'_>,
    list: &RowList,
    threads: usize,
) -> Result<()> {
    let mut out = ExportFile::open(dir, name, header)?;
    // A comma or a line feed for each cell beside its text.
    let text = |r: usize| list.text(r).len() + header.width();
    let part = |run: Range<usize>| -> Result<Vec<u8>> {
        let mut rows = Vec::new();
        // What `csv_record` asks past a row's last byte, too, and for a row
        // alone, which may be megabytes, its quotes: grown for them, its
        // bytes would be there twice more.
        let mut bytes = run.clone().map(text).sum::<usize>() + 2;
        if run.len() == 1 {
            let quotes = list.text(run.start).bytes().filter(|&b| b == b'"');
            bytes += quotes.count() + 2 * header.width();
        }
        alloc::room(&mut rows, bytes, "exported rows")?;
        let mut few = alloc::sized(run.len().min(FETCH_ROWS), "exported rows")?;
        for from in run.clone().step_by(FETCH_ROWS) {
            list.fetch(from..run.end.min(from + FETCH_ROWS), &mut few);
            for &(held, at) in &few {
                let (cells, text) = held.row(at);
                csv_record(&mut rows, text, cells, "an exported row")?;
            }
        }
        Ok(rows)
    };
    made_in_order(
        list.len(),
        Most {
            rows: EXPORT_ROWS,
            text: Some(EXPORT_TEXT),
        },
        threads,
        by_row(text),
        part,
        |rows| out.write(&rows),
    )?;
    out.commit()
}

/// An export file whose rows are written as bytes the threads formatted
/// ([`csv_record`]), so that what is left in order is their copy to the file;
/// its header goes through the writer every export file is opened with.
struct ExportFile {
    out: crate::output::Output,
    path: std::path::PathBuf,
}

impl ExportFile {
    fn open(dir: &ExportDir, name: &str, header: ExportHeader<'_>) -> Result<Self> {
        let path = dir.path(name);
        let out = dir
            .file(name, header)?
            .into_inner()
            .map_err(|e| crate::output::write_failed(&path, e.error()))?;
        Ok(ExportFile { out, path })
    }

    fn write(&mut self, rows: &[u8]) -> Result<()> {
        self.out
            .write_all(rows)
            .map_err(|e| crate::output::write_failed(&self.path, &e))
    }

    fn commit(self) -> Result<()> {
        self.out.commit()
    }
}

// ---------------------------------------------------------------------------
// The fused join
// ---------------------------------------------------------------------------

/// Past page cache the join runs inside A's sweep instead of after it.
///
/// Where page cache ends is the machine's to say: [`crate::memory`] reads it
/// (the container's limit included) and draws the line at half of what is
/// available. Below it the join after the sweep is the faster plan -- on a 4M
/// pair in memory, 1.74s against 2.05s for the join inside the sweep. A stated
/// budget (`--memory`) does not move the line
/// ([`crate::memory::streaming_threshold`]).
///
/// Past memory every pass is a read from disk, and the join used to be the
/// fourth: both sweeps, then both files again for the rows to compare -- at
/// 150M rows as long as a cold read of both files. Built first, B's index is
/// all the join needs from B, so A's rows can be joined as A's sweep finds
/// them, while their pages are still hot, and A is read once.
///
/// The join compares a key's first row, and which row is first is only known
/// once the insertion has seen them all. So every row is joined as though it
/// were first, and the rows that turn out to repeat a key -- `later`, kept by
/// the insertion -- are joined again afterwards and subtracted. Counts are
/// sums, so that is exact. The C, C++, and Zig ports do the same (#241-#243).
///
/// The row lists (`--json`, the HTML report) come out the same as well: each
/// sweep part keeps its chunk's first rows, and `fused_picks` drops the
/// repeats among them and fills any place a repeat held.
///
/// Not with the normalisation flags: they refuse from inside a comparison, and
/// a repeat's refusal could not be taken back. Not with an export, which wants
/// every row, repeats taken back from lists that are not capped.
///
/// `COMPARA_FUSED_JOIN=1` takes this path at any size, which is how the tests
/// reach it. The ordinary join then runs too, and the two must agree -- the
/// counts, and with row lists the rows -- or the run fails. With an export the
/// ordinary join's rows are the ones written.
fn fused_active(a_bytes: Option<u64>, b_bytes: Option<u64>, opt: &Options, threads: usize) -> bool {
    if needs_normalising(opt) {
        return false;
    }
    if fused_forced() {
        return true;
    }
    if opt.export_dir.is_some() {
        return false;
    }
    match (a_bytes, b_bytes) {
        (Some(a), Some(b)) => {
            threads > 1 && a.saturating_add(b) > crate::memory::streaming_threshold()
        }
        _ => false,
    }
}

/// Whether a pair that fits in memory is on disk instead: then the fused join
/// is the faster plan too.
///
/// The ordinary plan reads both files at once and indexes and joins them
/// after the last byte is in, so on a cold page cache its run is the disk's
/// read plus the insertions and the join, none of which overlaps it. The
/// fused join reads B, then A, each indexed as it is read
/// (`RowIndex::build_streamed`), and joins A's rows as the sweep reads them:
/// the run ends a chunk or so after the last byte. On a 10M-row pair (3.7 GB)
/// read cold on 4 cores, the run past the read alone went from 0.64s to
/// 0.08s at 542 MB/s and from 0.58s to 0.23s at 1.8 GB/s, medians of 5. In
/// memory the two plans take about the same time, so a pair in the page cache
/// keeps the ordinary plan.
///
/// Cold means fewer than half of a sample of the pair's pages in the page
/// cache (`Slab::resident_pages`), with the conditions of the fused join past
/// memory -- more than one thread, no export and no normalisation -- and CSV
/// on both sides. Below `COLD_FLOOR` bytes the plan is left as it is: there
/// the read is short and the join shorter.
fn on_disk(a: &Input, b: &Input, opt: &Options, threads: usize) -> bool {
    if threads < 2 || needs_normalising(opt) || opt.export_dir.is_some() {
        return false;
    }
    let (Input::Text { slab: sa, .. }, Input::Text { slab: sb, .. }) = (a, b) else {
        return false;
    };
    // Measured on CSV only; JSON keeps its plan until it is measured too.
    if sa.dialect() != Dialect::Csv || sb.dialect() != Dialect::Csv {
        return false;
    }
    if (sa.data().len() as u64).saturating_add(sb.data().len() as u64) < cold_floor() {
        return false;
    }
    let (mut have, mut asked) = (0, 0);
    for slab in [sa, sb] {
        match slab.resident_pages(COLD_SAMPLES) {
            Some((h, n)) => {
                have += h;
                asked += n;
            }
            None => return false,
        }
    }
    asked > 0 && have * 2 < asked
}

/// Pages of each file [`on_disk`] asks the page cache about.
const COLD_SAMPLES: usize = 64;

/// The pair size below which [`on_disk`] does not ask: above every pair the
/// perf gate counts, so the plan it counts never turns on what the page
/// cache holds.
const COLD_FLOOR: u64 = 256 << 20;

/// [`COLD_FLOOR`], or `COMPARA_COLD_FLOOR` bytes where that is set: the tests
/// evict pairs far smaller.
fn cold_floor() -> u64 {
    std::env::var("COMPARA_COLD_FLOOR")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(COLD_FLOOR)
}

/// Whether `COMPARA_FUSED_JOIN` is set, and not to "0".
fn fused_forced() -> bool {
    std::env::var("COMPARA_FUSED_JOIN")
        .map(|v| !v.is_empty() && v != "0")
        .unwrap_or(false)
}

/// What the fused sweep hands on: the folded totals (repeated keys' rows
/// compared as groups), A's index, the row-join context the sweep ran under, and B's
/// seen bitmap, which the tail's B round reads.
struct FusedJoin<'x> {
    totals: Part,
    /// The rows the sweep copied for the report, if it kept any.
    kept: Option<KeptRows>,
    ai: RowIndex,
    ctx: JoinCtx<'x>,
    seen: Vec<AtomicU64>,
    /// The most the rows of repeated keys held while they were compared.
    grouping: u64,
    /// Those rows once more, for the join that checks a forced one.
    repeats: Repeats,
}

/// What the fused join's bitmap of B's matched rows holds, beside a join
/// after it. Its index is the join's own A index, counted there.
fn fused_held(seen: &[AtomicU64]) -> u64 {
    size_of_val(seen) as u64
}

/// Sweeps A and joins each row as the sweep finds it, while its pages are hot.
///
/// Each sweep worker owns its part's counts and picks, so no row takes a lock;
/// the parts come back with the chunks and are folded.
#[allow(clippy::too_many_arguments)]
fn fused_join<'x>(
    a: &'x Side,
    b: &'x Side,
    bi: &'x RowIndex,
    opt: &'x Options,
    nc: usize,
    threads: usize,
    b_later: Vec<u64>,
    names: u64,
    fits: Option<&(dyn Fn(usize) -> Result<()> + Sync)>,
) -> Result<FusedJoin<'x>> {
    let key_size = opt.key.len();
    let (ctx, seen) = join_setup(a, b, bi, opt, nc, false)?;
    let width = ctx.width;
    let runs_len = ctx.runs.as_ref().map_or(0, Runs::len);

    // The report's rows are copied as they are joined, while their pages are
    // in memory, rather than read back from disk afterwards. A Parquet file's
    // are in memory already, and are no stretch of a text to copy.
    let sink = RowSink {
        ctx: &ctx,
        seen: &seen,
        nc,
        keep_rows: ctx.keep_picks && matches!(b.rows, Rows::Text { .. }),
        kept_room: Arc::new(KeptRoom {
            left: AtomicUsize::new(kept_room(opt)),
            budget: crate::memory::stated(opt.memory),
        }),
    };
    let (mut ai, mut parts) =
        RowIndex::build_trailing(a, key_size, opt, threads, "A ", Some(&sink), None, fits)?;
    for swept in &mut parts {
        swept.part.refusal()?;
    }

    // The sweep joined every row as its key's only one. Those of the keys in
    // both files that are not are compared as groups, and joined again to be
    // taken back, as are the rows of A that repeat a key B has not. Marking the
    // same rows of B seen again changes nothing.
    let repeats = Repeats::of(&mut ai, b_later);
    let mut passed: Vec<i32> = Vec::new();
    alloc::grow(&mut passed, repeats.in_a().len(), groups::ROWS)?;
    passed.extend(repeats.in_a());
    let again = if fused_forced() {
        repeats.copied()?
    } else {
        Repeats::default()
    };
    // What the sweep's parts hold beside the groups' lists.
    let picked = parts.iter().map(|swept| swept.part.picked());
    let beside = Beside {
        // `again` is made in the room the reading took, counted beside it.
        held: names
            .saturating_add((passed.capacity() * size_of::<i32>()) as u64)
            .saturating_add(picked.sum()),
        kept: ctx.keep_picks,
        ..Beside::default()
    };
    let weighed = beside.weighed([(a, &ai), (b, bi)], opt, false, &seen);
    let groups = repeats::settle(&ctx, &ai, &seen, repeats, threads, weighed)?;
    alloc::grow(&mut passed, groups.firsts.len(), groups::ROWS)?;
    passed.extend(&groups.firsts);
    passed.sort_unstable();
    let mut neg = Part::blank(nc)?;
    {
        let mut scratch = RowScratch::new(width, runs_len)?;
        let data_len = a.slab.data().len();
        for (k, &row) in passed.iter().enumerate() {
            join_row(
                &ctx,
                &mut neg,
                &mut scratch,
                -1,
                ai.row_at.get(row as usize) as usize,
                row_end(&ai, row, data_len),
                ai.row_hash[row as usize],
                ai.row_check[row as usize],
                k,
                &seen,
            );
        }
    }
    // `neg` is only counts: its picks are of rows numbered -1 and never read,
    // so a list of them that could not grow is no loss.
    neg.refused = None;
    let mut totals = Part::blank(nc)?;
    for swept in &parts {
        totals.add(&swept.part);
    }
    totals.sub(&neg);
    for part in &groups.parts {
        totals.add(part);
    }
    // What the sweep's parts' keys took while they chose, as many at once as
    // the join's parts' ([`join_tail`]): the join after the sweep counts it.
    totals.keys_most = most_at_once(
        parts
            .iter()
            .map(|s| s.part.changed_keys.most() + s.part.removed_keys.most()),
        ctx.gate
            .as_deref()
            .map_or(threads, |gate| gate.width().min(threads)),
    );
    if ctx.keep_picks {
        let picks = |list| fused_picks(&ctx, &ai, &seen, &parts, &passed, &groups, list);
        totals.changed = picks(PickList::Changed)?;
        totals.removed = picks(PickList::Removed)?;
    }
    let kept = if ctx.keep_picks {
        KeptRows::new(a, b, parts)
    } else {
        None
    };
    Ok(FusedJoin {
        totals,
        ai,
        ctx,
        seen,
        kept,
        grouping: groups.most,
        repeats: again,
    })
}

/// What a refused copy of a report row's fields says it was for: a field a
/// column, kept for a moment per row the report shows.
const ROW_FIELDS: &str = "a report row's fields";

/// Whether a cell of a matched row differs, asked of its fields as the join's
/// loop asks it, so the report lists exactly the cells the join counted.
///
/// Not asked of the strings shown: a value is shown as written, a lone
/// surrogate as its escape (`slab::text_of_checked`), so a lone surrogate and a
/// string holding its six characters show alike, and a nested value and a
/// string holding its JSON do, though the compare tells each pair apart.
///
/// Spelled out rather than calling the helpers the join's loop inlines
/// (`plain_differs`, `same_value`): a second caller made the
/// compiler keep two of them out of line and shape `join_row` otherwise, and
/// a plain compare of the perf gate's CSV pair took 0.07% more instructions
/// (cachegrind, one thread), all of it in `join_row`.
#[inline(never)]
fn cell_changed(kind: Typed, a: &Slab, x: Field, b: &Slab, y: Field, opt: &Options) -> bool {
    if !needs_normalising(opt) {
        let (xa, yb) = (plain_absent(x), plain_absent(y));
        if xa || yb {
            return xa != yb;
        }
        if same_bytes(a, x, b, y) {
            return false;
        }
        let bytes = |s: &Slab, f: Field| s.logical(f).collect::<Vec<u8>>();
        return kind == Typed::Text || !kind.same_value(&bytes(a, x), &bytes(b, y));
    }
    !same_as_written(a, x, b, y) && differs_normalised(kind, a, x, b, y, opt)
}

/// One row's cells, decoded into buffers a thread keeps for every row it
/// copies into a list or a file.
///
/// The cells were a `String` each, held for a moment and freed: on the
/// 200,000-row pair whose every cell changed, the report's 50,001 changed rows
/// were 1.6 million of them. One malloc arena is shared by every thread under
/// a small stated budget ([`crate::memory::arenas_for`]), and its lock was
/// what four threads spent that step waiting on: 0.35 s against 0.11 s with
/// an arena each, 16,000 voluntary context switches against 130. Here a row
/// costs no allocation once the buffers have grown to the widest row.
#[derive(Default)]
struct RowText {
    /// The cells' text, end to end.
    text: String,
    /// Per cell, its span in `text`; `None` where it has no value.
    cells: Vec<Option<(usize, usize)>>,
    /// For a changed row, the compared column of each differing cell, whose
    /// two sides follow the key in `cells`.
    columns: Vec<usize>,
    /// The fields of the row on each side.
    fa: Vec<Field>,
    fb: Vec<Field>,
    /// An escaped field's bytes while they are decoded.
    scratch: Vec<u8>,
}

impl RowText {
    fn clear(&mut self) {
        self.text.clear();
        self.cells.clear();
        self.columns.clear();
    }

    /// Where the cells and their text end, for [`RowText::back_to`].
    fn mark(&self) -> (usize, usize) {
        (self.cells.len(), self.text.len())
    }

    /// Drops what was appended since `mark`.
    fn back_to(&mut self, (cells, text): (usize, usize)) {
        self.cells.truncate(cells);
        self.text.truncate(text);
    }

    /// Appends field `f` as the cell [`value_checked`] makes of it: the same
    /// text, absent where it gives `None`, refused where it refuses.
    fn push(&mut self, slab: &Slab, f: Field, opt: &Options, what: &str) -> Result<()> {
        alloc::room(&mut self.cells, 1, what)?;
        if f == ABSENT {
            self.cells.push(None);
            return Ok(());
        }
        let start = self.text.len();
        text_into_checked(slab, f, what, &mut self.text, &mut self.scratch)?;
        let s = &self.text[start..];
        let (from, to) = if !opt.trim {
            (start, self.text.len())
        } else {
            let lead = s.len() - s.trim_start().len();
            (start + lead, start + lead + s.trim().len())
        };
        if from == to {
            self.text.truncate(start);
            self.cells.push(None);
            return Ok(());
        }
        if opt.ignore_case {
            // `to_lowercase` can change the text's length, so it is made
            // apart and copied back over the cell's own.
            let lower = self.text[from..to].to_lowercase();
            self.text.truncate(start);
            push_checked(&mut self.text, &lower, what)?;
            self.cells.push(Some((start, self.text.len())));
            return Ok(());
        }
        self.cells.push(Some((from, to)));
        Ok(())
    }

    /// Appends row `row` of `side`'s key cells, and decodes no other: a whole
    /// row is what [`RowText::push_side`] is for.
    fn push_key(
        &mut self,
        side: &Side,
        idx: &RowIndex,
        row: i32,
        key_size: usize,
        opt: &Options,
    ) -> Result<()> {
        let mut fields = std::mem::take(&mut self.fa);
        fields.clear();
        let done = alloc::room(&mut fields, key_size, "a duplicated key").and_then(|()| {
            fields.resize(key_size, ABSENT);
            idx.keys_of(side, row, key_size, &mut fields);
            self.push_row(&side.slab, &fields, opt, "a duplicated key")
        });
        self.fa = fields;
        done
    }

    /// Appends the cells of every field in `fields`.
    fn push_row(&mut self, slab: &Slab, fields: &[Field], opt: &Options, what: &str) -> Result<()> {
        for &f in fields {
            self.push(slab, f, opt, what)?;
        }
        Ok(())
    }

    /// Holds the one row in it, `width` cells, in `list`. Its cells lie end to
    /// end, so its text goes as one, unless `--trim` left spaces between them.
    fn hold_in(&self, list: &mut ReportList, width: usize, opt: &Options) -> Result<()> {
        if opt.trim {
            return list.hold_text(self.text.len(), self.cells(0, width));
        }
        let ends = self.cells[..width]
            .iter()
            .map(|cell| cell.map(|(_, to)| to));
        list.hold_whole(&self.text, width, ends)
    }

    /// Cell `i`'s text.
    fn cell(&self, i: usize) -> Option<&str> {
        self.cells[i].map(|(from, to)| &self.text[from..to])
    }

    /// Cells `from..to`'s text.
    fn cells(&self, from: usize, to: usize) -> impl Iterator<Item = Option<&str>> + Clone {
        (from..to).map(|i| self.cell(i))
    }

    /// A changed row's differing cells, held after its `key_size` key cells:
    /// each one's compared column and its two sides.
    fn diffs(
        &self,
        key_size: usize,
    ) -> impl Iterator<Item = (usize, Option<&str>, Option<&str>)> + Clone {
        self.columns.iter().enumerate().map(move |(j, &column)| {
            let at = key_size + 2 * j;
            (column, self.cell(at), self.cell(at + 1))
        })
    }

    /// Appends row `row` of `side`'s cells, every column: from its sweep
    /// copy where there is one and all of it decodes, and from the file
    /// otherwise, which then gives the answer, refusal included.
    fn push_side(
        &mut self,
        side: &Side,
        idx: &RowIndex,
        kept: Option<&KeptRows>,
        is_a: bool,
        row: i32,
        opt: &Options,
    ) -> Result<()> {
        let at = self.mark();
        let mut fields = std::mem::take(&mut self.fa);
        let done = (|| {
            if let Some(slab) = kept.and_then(|k| k.fields_into(side, is_a, row, &mut fields)) {
                if self.push_row(slab, &fields, opt, "a report cell").is_ok() {
                    return Ok(());
                }
                self.back_to(at);
            }
            fields.clear();
            alloc::room(&mut fields, side.width, ROW_FIELDS)?;
            fields.resize(side.width, ABSENT);
            idx.fields_of(side, row, &mut fields);
            self.push_row(&side.slab, &fields, opt, "a report cell")
        })();
        self.fa = fields;
        done
    }

    /// The changed row of `a`'s row `pick.row` against `b`'s `pick.mate`: its
    /// key's cells, then the two sides of each column that differs, their
    /// columns in `columns`. A column whose two fields hold the same bytes is
    /// skipped undecoded: equal bytes are equal values under every option, so
    /// `differs` could only have said no. Every other column is asked as the
    /// join asked it ([`cell_changed`]), and decoded only where it differs.
    fn changed(
        &mut self,
        ctx: &JoinCtx,
        sides: [(&Side, &RowIndex); 2],
        kept: Option<&KeptRows>,
        pick: &Pick,
    ) -> Result<()> {
        let (key_size, opt) = (ctx.key_size, ctx.opt);
        let by_row = ctx.by_row().then(|| {
            let [from, mate] = [(sides[0].1, pick.row), (sides[1].1, pick.mate)]
                .map(|(idx, row)| idx.row_at.get(row as usize));
            ctx.stored_at(from, mate)
        });
        let (mut fa, mut fb) = (std::mem::take(&mut self.fa), std::mem::take(&mut self.fb));
        let mut build = |kept: Option<&KeptRows>| -> Result<()> {
            self.clear();
            let sa = fields_into(sides[0].0, sides[0].1, kept, true, pick.row, &mut fa)?;
            let sb = fields_into(sides[1].0, sides[1].1, kept, false, pick.mate, &mut fb)?;
            for &f in &fa[..key_size] {
                self.push(sa, f, opt, "a changed row's key")?;
            }
            for i in 0..ctx.nc {
                let (x, y) = (fa[key_size + i], fb[key_size + i]);
                if field::is_real(x) && field::is_real(y) && same_bytes(sa, x, sb, y) {
                    continue;
                }
                let kind = by_row
                    .as_ref()
                    .map_or_else(|| ctx.typed[i], |typed| typed(i));
                if cell_changed(kind, sa, x, sb, y, opt) {
                    self.push(sa, x, opt, "a changed cell")?;
                    self.push(sb, y, opt, "a changed cell")?;
                    alloc::room(&mut self.columns, 1, "a changed cell")?;
                    self.columns.push(i);
                }
            }
            Ok(())
        };
        let done = match kept {
            // A copy that does not decode leaves the file to answer.
            Some(_) => build(kept).or_else(|_| build(None)),
            None => build(None),
        };
        (self.fa, self.fb) = (fa, fb);
        done
    }
}

/// Row `row` of `side`'s fields, into `fields`, which a caller reuses row
/// after row, and the slab they point into: the sweep's copy where one was
/// kept, the file otherwise.
fn fields_into<'s>(
    side: &'s Side,
    idx: &RowIndex,
    kept: Option<&'s KeptRows>,
    is_a: bool,
    row: i32,
    fields: &mut Vec<Field>,
) -> Result<&'s Slab> {
    if let Some(slab) = kept.and_then(|k| k.fields_into(side, is_a, row, fields)) {
        return Ok(slab);
    }
    fields.clear();
    alloc::room(fields, side.width, ROW_FIELDS)?;
    fields.resize(side.width, ABSENT);
    idx.fields_of(side, row, fields);
    Ok(&side.slab)
}

/// Every part's kept rows, found by row id.
struct KeptRows {
    a: Vec<Slab>,
    b: Vec<Slab>,
    a_rows: HashMap<i32, (usize, usize)>,
    b_rows: HashMap<i32, (usize, usize)>,
}

impl KeptRows {
    /// The parts' copies, found by row id. `None` without room for the
    /// lookup: the rows are then read from the files, as a part that stopped
    /// copying has its rows read ([`Kept::on`]).
    fn new(a: &Side, b: &Side, parts: Vec<SweptPart>) -> Option<KeptRows> {
        let mut out = KeptRows {
            a: Vec::new(),
            b: Vec::new(),
            a_rows: HashMap::new(),
            b_rows: HashMap::new(),
        };
        let a_rows: usize = parts.iter().map(|s| s.part.kept.a_rows.len()).sum();
        let b_rows: usize = parts.iter().map(|s| s.part.kept.b_rows.len()).sum();
        // Taken beside the room promised to other work
        // ([`crate::memory::beside_promises`]), weighed as the two maps'
        // tables: a slot and a control byte each, at a load of 7/8 rounded
        // up to a power of two.
        let table = |n: usize| {
            n.saturating_mul(8)
                .div_ceil(7)
                .checked_next_power_of_two()
                .unwrap_or(usize::MAX)
                .saturating_mul(size_of::<(i32, (usize, usize))>() + 1)
        };
        let bytes = table(a_rows).saturating_add(table(b_rows));
        let made = crate::memory::beside_promises(bytes, || {
            out.a.try_reserve_exact(parts.len()).is_ok()
                && out.b.try_reserve_exact(parts.len()).is_ok()
                && out.a_rows.try_reserve(a_rows).is_ok()
                && out.b_rows.try_reserve(b_rows).is_ok()
        });
        if !made {
            return None;
        }
        for (i, swept) in parts.into_iter().enumerate() {
            let kept = swept.part.kept;
            for (row, at) in kept.a_rows {
                out.a_rows.entry(row).or_insert((i, at));
            }
            for (row, at) in kept.b_rows {
                out.b_rows.entry(row).or_insert((i, at));
            }
            out.a.push(Slab::owned(kept.a, a.slab.dialect()));
            out.b.push(Slab::owned(kept.b, b.slab.dialect()));
        }
        Some(out)
    }

    /// Row `row` of `side`'s fields in its copy, into `fields`, which a
    /// caller reuses row after row, and the copy they point into. `None`
    /// where no copy was kept, or without room for the fields.
    fn fields_into(
        &self,
        side: &Side,
        is_a: bool,
        row: i32,
        fields: &mut Vec<Field>,
    ) -> Option<&Slab> {
        let (slabs, rows) = if is_a {
            (&self.a, &self.a_rows)
        } else {
            (&self.b, &self.b_rows)
        };
        let &(part, at) = rows.get(&row)?;
        let slab = &slabs[part];
        let parser = side.parser()?;
        let data = slab.data();
        fields.clear();
        alloc::room(fields, side.width, ROW_FIELDS).ok()?;
        fields.resize(side.width, ABSENT);
        parser.parse(data, at, data.len(), fields);
        Some(slab)
    }
}

/// Which of a part's two pick lists.
#[derive(Clone, Copy)]
enum PickList {
    Changed,
    Removed,
}

impl PickList {
    fn of(self, part: &Part) -> (&[Pick], i64) {
        match self {
            PickList::Changed => (&part.changed, part.changed_total),
            PickList::Removed => (&part.removed, part.removed_total),
        }
    }

    fn what(self) -> &'static str {
        match self {
            PickList::Changed => CHANGED_PICKS,
            PickList::Removed => REMOVED_PICKS,
        }
    }

    fn take(self, part: &mut Part) -> Vec<Pick> {
        match self {
            PickList::Changed => {
                part.changed_keys = PickKeys::default();
                std::mem::take(&mut part.changed)
            }
            PickList::Removed => {
                part.removed_keys = PickKeys::default();
                std::mem::take(&mut part.removed)
            }
        }
    }
}

/// The rows one list of the report keeps, from the fused sweep's parts.
///
/// The ordinary join's list is the `cap + 1` rows with the least keys among
/// the keys' one rows and the pairs of the groups that differ. Each sweep part
/// kept its chunk's least `cap + 1`, the rows of repeated keys included, which
/// are `passed` over: dropping those leaves the least of the part's others
/// where the part kept every row it found, or kept none of them. Otherwise the
/// places they held may belong to rows the part turned away, so that part's
/// rows are joined again without them -- a part of A read twice, against all
/// of it.
fn fused_picks(
    ctx: &JoinCtx,
    ai: &RowIndex,
    seen: &[AtomicU64],
    parts: &[SweptPart],
    passed: &[i32],
    groups: &Groups,
    list: PickList,
) -> Result<Vec<Pick>> {
    let want = ctx.cap + 1;
    let repeat = |row: usize| passed.binary_search(&(row as i32)).is_ok();
    let data_len = ctx.a.slab.data().len();
    let runs_len = ctx.runs.as_ref().map_or(0, Runs::len);
    let mut key = |p: &Pick, out: &mut Vec<u8>| {
        encode_key(
            ctx.a,
            ai.row_at.get(p.row as usize) as usize,
            ctx.key_size,
            ctx.opt,
            out,
        )
    };
    let mut least = Least::new(want, list.what());
    for part in &groups.parts {
        for pick in list.of(part).0 {
            least.offer(*pick, &mut key)?;
        }
    }
    for swept in parts {
        let (held, total) = list.of(&swept.part);
        let turned_away = total > held.len() as i64;
        if !(turned_away && held.iter().any(|p| repeat(p.row as usize))) {
            for pick in held {
                if !repeat(pick.row as usize) {
                    least.offer(*pick, &mut key)?;
                }
            }
            continue;
        }
        let mut part = Part::blank(ctx.nc)?;
        let mut scratch = RowScratch::new(ctx.width, runs_len)?;
        for row in swept.rows.clone() {
            if repeat(row) {
                continue;
            }
            join_row(
                ctx,
                &mut part,
                &mut scratch,
                row as i32,
                ai.row_at.get(row) as usize,
                row_end(ai, row as i32, data_len),
                ai.row_hash[row],
                ai.row_check[row],
                row - swept.rows.start,
                seen,
            );
            part.refusal()?;
            for pick in list.take(&mut part) {
                least.offer(pick, &mut key)?;
            }
        }
    }
    least.finish(&mut key)
}

/// Bytes of A to read ahead per row of B while B's rows are inserted: the
/// insertion takes about 50ns a row at 150M rows, and the runners' disks read
/// 300-400 MB/s, so about 16 bytes a row is what the disk reads in the time
/// the insertion takes.
const READ_AHEAD_PER_ROW: usize = 16;

/// A page, the unit the read-ahead touches A in.
const PAGE: usize = 4096;

/// Reads the first bytes of each of A's sweep chunks into memory, as many as
/// the disk reads while `rows` rows are inserted, never more than half the
/// file, and nothing more once `stop` is set. The chunks are where
/// `chunk_bounds` will start them, near enough: the guessed split is the next
/// newline after each even division.
///
/// One thread per chunk touches a byte of every page, in order, as the sweep
/// would: each waits on its own faults, so a few readahead windows are in
/// flight rather than the whole budget. Asking for it all with
/// madvise(MADV_WILLNEED) (in 128 KB calls -- larger ones read only the
/// readahead window each) did shorten the 150M A sweep, 131.3s to 125.4s, but
/// queued 2.4 GB at once ahead of the insertion's own reads -- the repeated
/// keys it proves against the file -- and the insertion went from 7.5s to
/// 12.4s.
fn read_ahead(a: &Side, rows: usize, threads: usize, stop: &AtomicBool) {
    let Rows::Text { from, .. } = &a.rows else {
        return;
    };
    let size = a.slab.data().len();
    if *from >= size {
        return;
    }
    let ways = threads.max(1);
    let span = size - from;
    let budget = rows.saturating_mul(READ_AHEAD_PER_ROW).min(span / 2);
    let each = budget / ways;
    let data = a.slab.data();
    std::thread::scope(|scope| {
        for i in 0..ways {
            let start = from + span * i / ways;
            let end = (start + each).min(size);
            // Only a head start on reads the sweep makes anyway: a thread the
            // OS refuses (a process limit, or a data limit its stack counts
            // against) is one chunk not read ahead.
            let _ = crate::parallel::spawn_scoped(scope, move || {
                let mut seen = 0u8;
                let mut at = start;
                while at < end && !stop.load(Ordering::Relaxed) {
                    seen ^= data[at];
                    at += PAGE;
                }
                std::hint::black_box(seen);
            });
        }
    });
}

/// The columns read of each file: the key's, then the compared ones.
fn wanted_of<'n>(opt: &'n Options, resolved: &'n Resolved) -> Result<Vec<&'n String>> {
    let width = opt.key.len() + resolved.compared.len();
    let mut wanted = alloc::sized(width, alloc::COLUMN_NAMES)?;
    wanted.extend(opt.key.iter().chain(&resolved.compared));
    Ok(wanted)
}

/// The fused compare: B's index is built first on the full thread budget, then
/// A's sweep joins each row as it finds it.
#[allow(clippy::too_many_arguments)]
fn compare_fused(
    a_input: Input,
    b_input: Input,
    paths: [&Path; 2],
    opt: &Options,
    resolved: Resolved,
    key_size: usize,
    a_cols: usize,
    b_cols: usize,
    total: usize,
    release: bool,
    want_packed: bool,
    plan: &Plan,
    dup_room: Option<Arc<DupRoom>>,
    names: u64,
) -> Result<EngineResult> {
    let wanted = wanted_of(opt, &resolved)?;
    let nc = resolved.compared.len();
    let exporting = opt.export_dir.is_some();

    // B first, on the full budget: its index is all the join needs from B.
    // A projected on the full budget too; its sweep joins as it goes.
    let a_delimiter = match &a_input {
        Input::Text { delimiter, .. } => *delimiter,
        Input::Parquet { .. } => b',',
    };
    let json_text = a_input.is_json() != b_input.is_json();
    let mut b = b_input.project(&wanted, key_size, plan.lanes, plan.rooms[1].as_ref())?;
    let mut a = a_input.project(&wanted, key_size, plan.lanes, plan.rooms[0].as_ref())?;
    b.slab.set_json_text(json_text);
    a.slab.set_json_text(json_text);
    (a.dups, b.dups) = (dup_room.clone(), dup_room);
    [a.path, b.path] = paths.map(Path::to_path_buf);
    [a.planned, b.planned] = [0, 1].map(|at: usize| plan.texts[at].as_ref().map(|text| text.rows));
    // Past memory, each file's pages are let go of once read
    // (`Slab::release_as_read`). A pair that fits and is only on disk keeps
    // them: the join reads B's rows again, and a released page is a fault
    // each time.
    if release {
        b.slab.release_as_read();
        a.slab.release_as_read();
    }
    let heap = crate::memory::heap_limit();
    let fits = estimate_may_refuse(
        opt.engine_name().ok(),
        [a.slab.dialect(), b.slab.dialect()],
        heap,
    )
    .then(|| fits_estimated(heap, b.slab.data().len() as u64, a.slab.data(), a_delimiter))
    .flatten();
    // Under a stated budget each file's rows are weighed against what its
    // index was planned for, as on the ordinary join.
    let names_of = [&a, &b].map(|side| side.path.display().to_string());
    let widths = [&a, &b].map(|side| Offsets::width(side.slab.data().len() as u64));
    let planned = |at: usize, rows: usize| -> Result<()> {
        let room = plan.texts[at].as_ref();
        room.map_or(Ok(()), |room| room.check(&names_of[at], rows, widths[at]))
    };
    let fits_b = |rows: usize| {
        fits.as_ref()
            .map_or(Ok(()), |fits| fits(rows))
            .and(planned(1, rows))
    };
    let fits_a = |rows: usize| planned(0, rows);
    let asked = |at: usize| plan.texts[at].is_some();
    // While B's rows are inserted, on one thread, nothing reads the disk: A's
    // sweep cannot start until B's index is whole. So the reads A's sweep will
    // begin with are started then, by a thread that only asks for them.
    let stop = AtomicBool::new(false);
    let (mut bi, _) = std::thread::scope(|scope| {
        let (go, wait) = std::sync::mpsc::channel::<usize>();
        let (a, stop) = (&a, &stop);
        // Refused a thread, there is no read-ahead and `start` sends to no one.
        let _ = crate::parallel::spawn_scoped(scope, move || {
            if let Ok(rows) = wait.recv() {
                read_ahead(a, rows, total, stop);
            }
        });
        let start = move |rows: usize| {
            let _ = go.send(rows);
        };
        let built = RowIndex::build_trailing(
            &b,
            key_size,
            opt,
            total,
            "B ",
            None,
            Some(&start),
            (fits.is_some() || asked(1))
                .then_some(&fits_b as &(dyn Fn(usize) -> Result<()> + Sync)),
        );
        // A's sweep starts now and reads for itself; the read-ahead stops at
        // its next step rather than queue reads the sweep is already making.
        stop.store(true, Ordering::Relaxed);
        built
    })?;
    // B's repeated keys go to its duplicate section, which reads them while
    // the join still holds B's index.
    let b_dups = std::mem::take(&mut bi.dups);
    let b_later = std::mem::take(&mut bi.later);
    let fits_a = asked(0).then_some(&fits_a as &(dyn Fn(usize) -> Result<()> + Sync));
    let mut fused = fused_join(&a, &b, &bi, opt, nc, total, b_later, names, fits_a)?;

    let mut phases = Phases::new("");
    let kept_16 = if fused.kept.is_some() {
        16 / KEPT_SHARE
    } else {
        0
    };
    let keys = [std::mem::take(&mut fused.ai.dups), b_dups];
    let dups = duplicate_sections([(&a, &fused.ai), (&b, &bi)], keys, opt, names, kept_16)?;
    phases.mark("duplicate sections");
    let held = names.saturating_add(dups.held);
    let beside = Beside {
        held,
        making: dups.making.max(fused.grouping),
        indexing: dups.indexing,
        kept: fused.kept.is_some(),
        again: false,
        // What was given back counts beside the lists there ([`report_base`]).
        indexed: 0,
    };
    let joined = if exporting {
        // Only forced (`fused_active`): the ordinary join supplies the export,
        // and the fused totals must agree with it.
        let check = join(
            &a,
            &fused.ai,
            &b,
            &bi,
            opt,
            &resolved.compared,
            exporting,
            total,
            Beside {
                held: held.saturating_add(fused_held(&fused.seen)).saturating_add(
                    ((fused.totals.changed.capacity() + fused.totals.removed.capacity())
                        * size_of::<Pick>()) as u64,
                ),
                ..beside
            },
            std::mem::take(&mut fused.repeats),
        )?;
        let same = fused.totals.matched == check.counts.matched
            && fused.totals.changed_total == check.counts.changed
            && fused.totals.changed_dup_keys == check.counts.changed_dup_keys
            && fused.totals.removed_total == check.counts.removed
            && (0..nc).all(|i| {
                fused.totals.changed_per[i] == check.columns[i].changed
                    && fused.totals.blanked_per[i] == check.columns[i].blanked
                    && fused.totals.filled_per[i] == check.columns[i].filled
            });
        if !same {
            return Err(Error::new(
                "COMPARA_FUSED_JOIN: the join inside the sweep disagrees with the join after it",
            ));
        }
        check
    } else {
        // The fused totals and picks are the join's A round.
        let joined = join_tail(
            &a,
            &fused.ai,
            &b,
            &bi,
            opt,
            &resolved.compared,
            exporting,
            total,
            &fused.ctx,
            &fused.seen,
            vec![fused.totals],
            fused.kept.as_ref(),
            // The forced join's check makes the same lists again, beside
            // these: counted here too, so the budget a refusal names holds
            // both.
            Beside {
                again: fused_forced(),
                ..beside
            },
        )?;
        if fused_forced() {
            // How the tests reach this path: the ordinary join must agree,
            // row lists included.
            let check = join(
                &a,
                &fused.ai,
                &b,
                &bi,
                opt,
                &resolved.compared,
                exporting,
                total,
                Beside {
                    held: held
                        .saturating_add(fused_held(&fused.seen))
                        .saturating_add(joined.held()),
                    ..beside
                },
                std::mem::take(&mut fused.repeats),
            )?;
            if joined.counts != check.counts
                || joined.columns != check.columns
                || !joined.same_rows(&check)
            {
                return Err(Error::new(
                    "COMPARA_FUSED_JOIN: the join inside the sweep disagrees with the join after it",
                ));
            }
        }
        joined
    };
    phases.mark("fused join");

    let [dup_a, dup_b] = dups.sections([(&a, &fused.ai), (&b, &bi)], opt)?;
    // As in the classic path: `occurrences` is read only by the duplicate
    // sections, so both arrays go before the report is assembled.
    let uneven = (fused.ai.uneven, bi.uneven);
    drop(std::mem::take(&mut fused.ai.occurrences));
    drop(std::mem::take(&mut bi.occurrences));
    let mut meta = resolved.meta(&opt.key, a_cols, b_cols)?;
    (meta.a_uneven, meta.b_uneven) = uneven;
    let out = packed_result(meta, joined, dup_a, dup_b, opt, want_packed);
    phases.mark("assemble");
    out
}

/// Sorts `rows`, no two of which compare equal (each is a distinct key), so
/// a stable and an unstable sort put them in the same order.
///
/// The stable sort asks for a scratch copy with no refusal: with a report,
/// under a heap limit, it was what `turbo` aborted on ("memory allocation of
/// ... bytes failed", the 200k-row pair at 20-22 MB). Asking for that room
/// first, with `try_reserve`, and giving it back for the sort was no
/// guarantee: freeing a block that size raises the C library's mmap
/// threshold, so the sort's own request for it is served from the heap,
/// which needs more than the probe did, and it still aborted ("memory
/// allocation of 480000 bytes failed", the 100,000-row file against 10,000
/// at 68 MB). The unstable sort asks for nothing. Rows already in order, as a file's often are, are left as they
/// are.
fn sort_distinct<T>(rows: &mut [T], cmp: impl Fn(&T, &T) -> std::cmp::Ordering) {
    if rows.is_sorted_by(|x, y| cmp(x, y).is_lt()) {
        return;
    }
    rows.sort_unstable_by(cmp);
}

/// What a repeated key's values are, in a refusal.
const DUP_VALUES: &str = "a duplicated key's values";

/// What both files' repeated keys may hold while the files are indexed under a
/// stated budget: what the plan leaves of it. Past that no more are held, and
/// the ones held go, but they go on being counted, so that the refusal names a
/// budget that holds them ([`duplicate_sections`]).
struct DupRoom {
    most: u64,
    held: AtomicU64,
}

impl DupRoom {
    /// Counts `bytes` more, and says whether all counted so far may be held.
    fn hold(&self, bytes: u64) -> bool {
        self.held
            .fetch_add(bytes, Ordering::Relaxed)
            .saturating_add(bytes)
            <= self.most
    }
}

/// What a file's repeated keys hold in a [`DupKeys`], counted as it grows
/// whether they are held or not: the same on every run.
#[derive(Clone, Copy, Default)]
struct DupCount {
    keys: usize,
    /// Their text, the longest one's, and the room the text has.
    text: usize,
    longest: usize,
    text_room: usize,
    /// The room of the cells' ends, in cells, and of the rows, in rows.
    ends_room: usize,
    rows_room: usize,
}

impl DupCount {
    /// Counts a key of `cells` cells and `text` bytes of text.
    fn add(&mut self, cells: usize, text: usize) {
        self.keys += 1;
        self.text += text;
        self.longest = self.longest.max(text);
        if self.text > self.text_room {
            // By an eighth, not to twice as much: with long keys the text is
            // most of what a run with a report holds.
            self.text_room = (self.text + self.text / 8).max(32 << 10);
        }
        let doubled = |room: usize, n: usize| {
            if n > room {
                n.max(2 * room).max(4)
            } else {
                room
            }
        };
        self.ends_room = doubled(self.ends_room, self.keys * cells);
        self.rows_room = doubled(self.rows_room, self.keys);
    }

    fn held(&self) -> u64 {
        (self.text_room + self.ends_room * 4 + self.rows_room * (8 + 4)) as u64
    }

    /// What the section made of them holds, `shown` of them at most: as
    /// `sortmerge` counts its own, a block a row and one a cell, 16 bytes more
    /// than what is asked for.
    fn section(&self, cells: usize, shown: usize) -> u64 {
        let rows = self.keys.min(shown);
        let row = size_of::<Vec<Cell>>() + 16 + (cells + 1) * (size_of::<Cell>() + 16);
        rows.saturating_mul(row)
            .saturating_add(self.text.min(rows.saturating_mul(self.longest))) as u64
    }
}

/// A file's repeated keys, packed: a key held as a `Vec` of `String`s in a map
/// took about 125 bytes beside its text, where here it takes 12 and 4 a cell.
#[derive(Default)]
struct DupKeys {
    /// Each key's position in [`RowIndex::first_row`], in the order their
    /// repeats were met.
    at: Vec<u32>,
    values: Packed,
    count: DupCount,
    /// The budget was passed ([`DupRoom`]): the keys are counted, not held.
    over: bool,
    /// The key being decoded.
    row: RowText,
}

impl DupKeys {
    fn new(key_size: usize) -> DupKeys {
        DupKeys {
            values: Packed::new(key_size),
            ..DupKeys::default()
        }
    }

    /// Every repeated key of `idx`, read from the file: what the section is
    /// made from where the insertion did not hold them all.
    fn read(side: &Side, idx: &RowIndex, opt: &Options) -> Result<DupKeys> {
        let key_size = opt.key.len();
        let mut keys = DupKeys::new(key_size);
        let mut row = RowText::default();
        for (at, (&first, &n)) in idx.first_row.iter().zip(&idx.occurrences).enumerate() {
            if n > 1 {
                row.clear();
                row.push_key(side, idx, first, key_size, opt)?;
                keys.push(at as u32, row.cells(0, key_size), None)?;
            }
        }
        Ok(keys)
    }

    /// Decodes the key at `at` from its fields. One that does not decode is
    /// left to the section, which reports it.
    #[cold]
    #[inline(never)]
    fn decode(&mut self, side: &Side, at: u32, fields: &[Field], opt: &Options) -> Result<()> {
        let mut row = std::mem::take(&mut self.row);
        row.clear();
        let done = match row.push_row(&side.slab, fields, opt, DUP_VALUES) {
            Ok(()) => self.push(at, row.cells(0, fields.len()), side.dups.as_deref()),
            Err(_) => Ok(()),
        };
        self.row = row;
        done
    }

    /// Counts the key at `at`, and holds it unless that passes `room`.
    fn push<'a>(
        &mut self,
        at: u32,
        cells: impl Iterator<Item = Option<&'a str>> + Clone,
        room: Option<&DupRoom>,
    ) -> Result<()> {
        let key_size = self.values.width();
        let held = self.count.held();
        let text = cells.clone().flatten().map(str::len).sum();
        self.count.add(key_size, text);
        if room.is_some_and(|room| !room.hold(self.count.held() - held)) && !self.over {
            self.over = true;
            self.at = Vec::new();
            self.values = Packed::new(key_size);
        }
        if self.over {
            return Ok(());
        }
        self.values.bound_text(self.count.text_room);
        self.values.push_checked(cells, DUP_VALUES)?;
        alloc::push(&mut self.at, at, DUP_VALUES)
    }
}

/// Both files' sections of repeated keys, and what a stated budget counts for
/// them.
struct DupSections {
    /// `None` where the budget does not hold them: the join still counts what
    /// it lists, and its refusal names a budget for all of it.
    made: Option<[Section; 2]>,
    /// What the sections hold, to the end of the run.
    held: u64,
    /// The most held while they were made, beside that.
    making: u64,
    /// What the keys held while the files were indexed, beside that.
    indexing: u64,
}

impl DupSections {
    /// The sections, made now if they were not: the join was refused then,
    /// which counts what they were weighed by and more.
    fn sections(self, sides: [(&Side, &RowIndex); 2], opt: &Options) -> Result<[Section; 2]> {
        if let Some(made) = self.made {
            return Ok(made);
        }
        let make = |(side, index)| duplicate_section(side, index, DupKeys::default(), opt);
        Ok([make(sides[0])?, make(sides[1])?])
    }
}

/// Makes both files' sections of `dups`, their repeated keys, if a stated
/// budget holds them: beside `held` bytes that nothing else counts and
/// `kept_16` sixteenths of the budget. One is made after the other, its
/// packed keys going once it is.
fn duplicate_sections(
    [(a, ai), (b, bi)]: [(&Side, &RowIndex); 2],
    dups: [DupKeys; 2],
    opt: &Options,
    held: u64,
    kept_16: u64,
) -> Result<DupSections> {
    if !opt.row_lists {
        return Ok(DupSections {
            made: Some([empty_section(opt), empty_section(opt)]),
            held: 0,
            making: 0,
            indexing: 0,
        });
    }
    let counts = dups.each_ref().map(|keys| keys.count);
    let packed = counts.map(|count| count.held());
    let order = counts.map(|count| (count.keys * size_of::<u32>()) as u64);
    let made = counts.map(|count| count.section(opt.key.len(), opt.max_rows));
    let sections = made[0].saturating_add(made[1]);
    let first = packed[0] + packed[1] + order[0] + made[0];
    let then = packed[1] + order[1] + sections;
    let making = first.max(then).saturating_sub(sections);
    let fits = crate::memory::stated(opt.memory).is_none_or(|budget| {
        let exporting = opt.export_dir.is_some();
        let base = report_base(
            [(a, ai), (b, bi)],
            opt,
            exporting,
            held.saturating_add(sections),
        );
        let threads = opt.thread_budget() as u64;
        ReportRoom::floor_need(opt, base.joined(making), threads, kept_16) <= budget
    });
    let [da, db] = dups;
    Ok(DupSections {
        made: if fits {
            let first = duplicate_section(a, ai, da, opt)?;
            Some([first, duplicate_section(b, bi, db, opt)?])
        } else {
            None
        },
        held: sections,
        making,
        indexing: (packed[0] + packed[1]).saturating_sub(sections),
    })
}

/// The duplicate-key section a `--summary` run reports instead of building one.
///
/// Empty rather than absent: the section's columns are part of the contract and
/// a reader that walks the sections should find the same shape either way.
fn empty_section(opt: &Options) -> Section {
    let mut cols = opt.key.clone();
    cols.push("count".to_string());
    Section::capped(cols, Vec::new(), opt.max_rows)
}

/// The duplicate-key section: most duplicated first, then by key.
///
/// `keys` is the index's ([`RowIndex::dups`]), taken out of it. Ordered as row
/// numbers, and only the rows shown become cells.
fn duplicate_section(
    side: &Side,
    idx: &RowIndex,
    mut keys: DupKeys,
    opt: &Options,
) -> Result<Section> {
    let key_size = opt.key.len();
    if keys.at.len() as i64 != idx.dup_keys {
        keys = DupKeys::read(side, idx, opt)?;
    }
    let (at, values) = (&keys.at, &keys.values);
    let count = |row: u32| idx.occurrences[at[row as usize] as usize];
    // Keys are distinct, so the order is total.
    let before = |&x: &u32, &y: &u32| {
        count(y)
            .cmp(&count(x))
            .then_with(|| values.key_order(x as usize, values, y as usize, key_size))
    };
    let mut order: Vec<u32> = alloc::sized(at.len(), "a duplicated key")?;
    order.extend(0..at.len() as u32);
    if order.len() > opt.max_rows {
        order.select_nth_unstable_by(opt.max_rows, before);
        order.truncate(opt.max_rows);
    }
    sort_distinct(&mut order, before);

    let what = "a duplicate-section row";
    let mut rows: Vec<Vec<Cell>> = alloc::sized(order.len(), what)?;
    for &key in &order {
        let mut row: Vec<Cell> = alloc::sized(key_size + 1, what)?;
        for i in 0..key_size {
            row.push(Cell::Value(alloc::val(values.cell(key as usize, i), what)?));
        }
        row.push(Cell::Count(i64::from(count(key))));
        rows.push(row);
    }
    let mut cols = opt.key.clone();
    cols.push("count".to_string());
    Ok(Section {
        cols,
        rows,
        truncated: at.len() > opt.max_rows,
    })
}

// ---------------------------------------------------------------------------
// Opening a file, whatever format it is in
// ---------------------------------------------------------------------------

/// A file after its header has been read but before the comparison knows which
/// columns it wants. The two phases are separate because a Parquet file should
/// decode the columns being compared and no others, and that list is not known
/// until both headers have been resolved against each other.
enum Input {
    Text {
        slab: Slab,
        delimiter: u8,
        from: usize,
        header: Vec<String>,
        /// The objects of a JSON file, counted when its keys were read; 0 for
        /// CSV, whose rows nothing has counted yet.
        objects: usize,
        /// The pieces of a JSON file walked at once for its keys; 0 for CSV.
        walks: usize,
        /// No object of a JSON file names a member twice, so its key-only
        /// parse may stop at the keys (`RowParser::names_unique`). Read with
        /// its keys; false for CSV, where it means nothing.
        names_unique: bool,
    },
    Parquet {
        reader: parquet::Reader,
        header: Vec<String>,
    },
}

/// The keys a JSON file's later objects carry and its first does not, over the
/// first `rows` rows: every row for a comparison, and the rows shown for a
/// preview, which must not pay for the file.
///
/// The whole file is walked on every thread, each over its own run of rows;
/// the runs are taken in file order, so the names come out in the order a
/// reader of the file would meet them, whatever the thread count. The threads
/// share one budget for the names they hold, so the memory a file's names may
/// take is the same on one core as on sixty-four. Answers the runs walked at
/// once too, each of which holds lookups of the names ([`opening_held`]).
fn json_keys_after_the_first(
    slab: &Slab,
    first: &[String],
    rows: usize,
    opt: &Options,
) -> Result<(LaterKeys, usize)> {
    let data = slab.data();
    let array = json_framed(data);
    let budget = || {
        KeyBudget::new(
            crate::memory::stated(opt.memory),
            crate::memory::heap_limit(),
        )
    };
    if rows != usize::MAX {
        let walked = json_later_keys(slab, 0, data.len(), array, first, rows, &budget())?;
        return Ok((walked, 1));
    }
    let bounds = chunk_bounds(data, 0, opt.thread_budget(), Dialect::Json, true)?;
    let whole = || json_later_keys(slab, 0, data.len(), array, first, usize::MAX, &budget());
    let walks = bounds.len().saturating_sub(1).max(1);
    if walks == 1 {
        return Ok((whole()?, 1));
    }
    let shared = budget().for_pieces();
    let found = in_parallel(walks, |i| {
        json_later_keys(
            slab,
            bounds[i],
            bounds[i + 1],
            array,
            first,
            usize::MAX,
            &shared,
        )
    })?;
    // Each piece holds, and is charged for, the names new to it, so a name
    // that is in every piece is charged once a piece: were a piece to refuse
    // on that count, whether a file is refused would depend on the cores
    // reading it, and a sparse table compared on four would be refused on
    // sixteen. So a piece that finds the budget spent stops, and the names
    // the pieces found are counted once each. If those alone pass the
    // ceiling, so do the file's, and it is refused as one thread would refuse
    // it. If not, the pieces ran out only on the names they share: they are
    // let go and the file walked again as one piece, each name held and
    // charged once. Either way the answer is the one a single thread gives.
    if shared.spent() {
        let mut once = Names::new();
        let mut total = 0usize;
        let mut failed = false;
        for piece in found {
            let Ok(LaterKeys { names, .. }) = piece else {
                failed = true;
                continue;
            };
            for name in names {
                let cost = KeyBudget::cost(name.len());
                if once.add(name)? {
                    total += cost;
                }
            }
        }
        // A piece that failed for another reason may have failed before a
        // single thread would have met the ceiling: the walk as one piece
        // says which comes first.
        if !failed && shared.exceeded_by(total) {
            return Err(shared.refusal());
        }
        drop(once);
        return Ok((whole()?, walks));
    }
    // Each name moves from its piece into the list, or is dropped there as one
    // an earlier piece had: never copied.
    let mut later = Names::new();
    let mut objects = 0usize;
    let mut repeats = false;
    // A piece that failed fails the read: its columns would otherwise be
    // missing from the comparison without a word.
    for piece in found {
        let walked = piece?;
        objects += walked.rows;
        // Pieces start at rows, so an object's names are all in one piece.
        repeats |= walked.repeats;
        for name in walked.names {
            later.add(name)?;
        }
    }
    let found = LaterKeys {
        names: later.list,
        rows: objects,
        repeats,
    };
    Ok((found, walks))
}

/// The cells a JSON file's comparison may touch whatever the file's size.
///
/// A cell costs about 2 ns of one core where its row differs from its mate
/// and a tenth of that where the row's bytes are the same: 200,000 objects of
/// 2 of 80,000 keys (16 billion cells) took 2.7 s of CPU with one row in
/// twenty changed and 34 s with every row changed. 2^34 is that file: what a
/// sparse table may cost before a reason is asked for.
const JSON_CELLS_FLOOR: u128 = 1 << 34;

/// Past [`JSON_CELLS_FLOOR`], the cells a JSON file may ask for each of its
/// bytes, so that a larger file may cost more.
const JSON_CELLS_PER_BYTE: u128 = 256;

/// Refuses a JSON file whose comparison would touch more cells than a file of
/// its size may: `width` columns read and compared for each of its objects.
///
/// A table costs its cells. Each row is read into a slot for every column
/// compared, and each slot of a changed row is compared, absent or not. A
/// file's cells are in its bytes -- except in JSON, where an object can name
/// a column of its own in a few bytes and leave out every other: 400,000 such
/// objects, 14 MB, are 160 billion cells, minutes of work for no table. So
/// the cells are counted before any is touched, and what is refused is the
/// cost: a sparse table that compares in seconds is compared, however few of
/// its columns any one object has.
fn refuse_costly_json(input: &Input, width: usize, path: &Path) -> Result<()> {
    let Input::Text {
        slab,
        header,
        objects,
        ..
    } = input
    else {
        return Ok(());
    };
    if slab.dialect() != Dialect::Json {
        return Ok(());
    }
    let cells = (*objects as u128) * (width as u128);
    let most = JSON_CELLS_FLOOR.max(JSON_CELLS_PER_BYTE * slab.data().len() as u128);
    if cells <= most {
        return Ok(());
    }
    let billions = |n: u128| format!("{:.1} billion", n as f64 / 1e9);
    Err(Error::input(format!(
        "{}: comparing {} columns over its {} objects is {} cells to read and compare, most of \
         them absent (its objects hold {} different keys between them, few in any one), and a \
         file of its size may ask {}. Name the columns to compare with --compare (compara \
         columns lists them)",
        path.display(),
        grouped(width as u64),
        grouped(*objects as u64),
        billions(cells),
        grouped(header.len() as u64),
        billions(most)
    )))
}

impl Input {
    fn open(path: &Path, opt: &Options) -> Result<Input> {
        Input::open_rows(path, opt, usize::MAX)
    }

    /// [`Input::open`] for a reader of the first `rows` rows only.
    fn open_rows(path: &Path, opt: &Options, rows: usize) -> Result<Input> {
        // The format is decided by what is in the file, not by its name: a file
        // called `.parquet` that is really a CSV is read as a CSV.
        let probe = Slab::map(path)?;
        if parquet::looks_like_parquet(probe.data()) {
            drop(probe);
            let reader = parquet::Reader::open(path)?;
            let header = reader.column_names()?;
            return Ok(Input::Parquet { reader, header });
        }
        // A file that begins with the magic and does not end with it is a
        // truncated Parquet file. Reading it as a CSV would report a missing key
        // column, which sends the reader looking in the wrong place entirely.
        if probe.data().starts_with(b"PAR1") {
            return Err(Error::new(format!(
                "{} begins with a Parquet magic number but does not end with one: \
                 the file is truncated",
                path.display()
            )));
        }
        let mut slab = probe;
        let dialect = sniff_dialect(slab.data());
        slab.set_dialect(dialect);
        if dialect == Dialect::Json {
            let mut header = json_header(&slab, path)?;
            let (found, walks) =
                json_keys_after_the_first(&slab, &header, rows, opt).map_err(|e| {
                    // A file that is not what it is read as is the input's
                    // fault, and is said so, not as an engine that failed; a
                    // name with no room stays a refusal for want of memory.
                    if e.is_input() || e.is_out_of_memory() {
                        e.context(format!("{}: ", path.display()))
                    } else {
                        Error::new(format!("{}: {e}", path.display()))
                    }
                })?;
            let LaterKeys {
                names: later,
                rows: objects,
                repeats,
            } = found;
            alloc::grow(&mut header, later.len(), alloc::COLUMN_NAMES)?;
            header.extend(later);
            if header.is_empty() {
                return Err(Error::new(format!(
                    "no JSON object in the file has a key: {}",
                    path.display()
                )));
            }
            return Ok(Input::Text {
                slab,
                delimiter: b',',
                from: 0,
                header,
                objects,
                walks,
                names_unique: !repeats,
            });
        }
        let given = opt.delimiter_byte()?;
        let delimiter = match given.or_else(|| crate::source::joined_delimiter(path)) {
            Some(d) => d,
            None => crate::source::delimiter_of(slab.data()),
        };
        let (header, from) = csv_header(&slab, delimiter, path)?;
        Ok(Input::Text {
            slab,
            delimiter,
            from,
            header,
            objects: 0,
            walks: 0,
            names_unique: false,
        })
    }

    fn header(&self) -> &[String] {
        match self {
            Input::Text { header, .. } | Input::Parquet { header, .. } => header,
        }
    }

    /// Whether the file is JSON: a pair of one JSON and one CSV or Parquet
    /// file reads a text cell that holds one JSON object or array as that
    /// value against a nested one (`slab::text_as_json`).
    fn is_json(&self) -> bool {
        matches!(self, Input::Text { slab, .. } if slab.dialect() == Dialect::Json)
    }

    /// The mapped size, for the fused join's size gate. `None` for Parquet:
    /// the fused join is text only.
    fn text_bytes(&self) -> Option<u64> {
        match self {
            Input::Text { slab, .. } => Some(slab.data().len() as u64),
            Input::Parquet { .. } => None,
        }
    }

    /// Reads the file into the join's representation, keeping only `wanted`.
    /// `room` bounds what a Parquet file's decode may hold ([`Room`]).
    fn project(
        self,
        wanted: &[&String],
        key_size: usize,
        threads: usize,
        room: Option<&Room>,
    ) -> Result<Side> {
        let width = wanted.len();
        match self {
            Input::Text {
                slab,
                delimiter,
                from,
                header,
                names_unique,
                ..
            } => {
                // The first column of each name, found by lookup: a search of
                // the header for every wanted column is the square of a wide
                // table's width.
                let place = crate::columns::places(&header, wanted.iter().copied())?;
                let json = slab.dialect() == Dialect::Json;
                let array = json && json_framed(slab.data());
                let build = |names: &[&String]| -> Result<RowParser> {
                    let place = &place[..names.len()];
                    if json {
                        // The parser looks its columns up by name, so it
                        // holds a copy of each, taken with a check: a key is
                        // as long as its file allows.
                        let mut wanted = alloc::sized(names.len(), alloc::COLUMN_NAMES)?;
                        for (n, at) in names.iter().zip(place) {
                            wanted.push(at.map(|_| alloc::name(n)).transpose()?);
                        }
                        Ok(RowParser::json(wanted, key_size, array)?.names_unique(names_unique))
                    } else {
                        let mut source = alloc::sized(names.len(), alloc::COLUMN_LOOKUP)?;
                        source.extend_from_slice(place);
                        RowParser::csv(delimiter, source, header.len())
                    }
                };
                let parser = build(wanted)?;
                let keys = build(&wanted[..key_size.min(wanted.len())])?;
                let lead = keys.leading_fields(key_size);
                Ok(Side {
                    slab,
                    rows: Rows::Text {
                        parser,
                        keys,
                        from,
                        lead,
                    },
                    width,
                    stored: Stored::new(
                        width - key_size,
                        std::iter::repeat_n(Typed::Text, width - key_size),
                    )?,
                    dups: None,
                    planned: None,
                    path: std::path::PathBuf::new(),
                })
            }
            Input::Parquet { reader, header } => {
                let place = crate::columns::places(&header, wanted.iter().copied())?;
                let mut names: Vec<Option<&str>> = alloc::sized(width, alloc::COLUMN_LOOKUP)?;
                names.extend((wanted.iter().zip(&place)).map(|(n, at)| at.map(|_| n.as_str())));
                let rows = reader.rows();
                let stored = reader.stored(&place[key_size..])?;
                let (fields, arena) = reader.project(&names, threads, usize::MAX, room)?;
                // The mapping is finished with: everything the join reads now
                // lives in the arena, so the file's pages can be given back.
                drop(reader);
                Ok(Side {
                    slab: Slab::owned(arena, Dialect::Raw),
                    rows: Rows::Columnar { fields, rows },
                    width,
                    stored,
                    dups: None,
                    planned: None,
                    path: std::path::PathBuf::new(),
                })
            }
        }
    }
}

// ---------------------------------------------------------------------------
// A stated budget and a Parquet file
// ---------------------------------------------------------------------------

/// How a Parquet file is decoded under the run's budget ([`plan_parquet`]).
struct Plan {
    /// Columns a file decodes at once.
    lanes: usize,
    /// Per file, A then B: what its decode may hold, under a stated budget.
    rooms: [Option<Room>; 2],
    /// Per file, A then B: what a text file's key index may hold, under a
    /// stated budget ([`TextRoom`]).
    texts: [Option<TextRoom>; 2],
    /// What both files' repeated keys may hold while they are indexed, under
    /// a stated budget ([`DupRoom`]).
    dups: Option<u64>,
}

/// What one Parquet file's decode was planned to hold under a stated budget,
/// checked as it goes ([`parquet::Reader::project`]).
pub(super) struct Room {
    /// What it may hold to the end of the join.
    most: u64,
    /// What the file's key index takes once the decode is over: what is given
    /// back by then may take that too.
    later: u64,
    /// At most how many bytes of text each slot's column has
    /// ([`parquet::Need::text`]).
    text: Vec<u64>,
    budget: u64,
    /// Beside a text file, the least budget a refusal names, in megabytes:
    /// what the run was weighed to need with this decode at its bound, where
    /// that is more than the budget plus what the decode takes past its room,
    /// as when it is stopped with columns still to come. 0 for two Parquet
    /// files.
    least: u64,
    /// The smaller budget it names beside that ([`joined_budgets`]).
    smaller: Option<(u64, String)>,
    /// The budget came from `--memory`, not `COMPARA_MEMORY`.
    flag: bool,
    /// Beside a text file, what its index takes past its plan ([`Shared`]).
    shared: Option<Arc<Shared>>,
}

impl Room {
    /// What a decode counts that holds `held` to the end of the join and
    /// `beside` until it is over, when the file's key index takes its place.
    fn counted(&self, held: u64, beside: u64) -> u64 {
        held.saturating_add(beside.saturating_sub(self.later))
    }

    /// How much more than that it may hold to the end of the join.
    fn left(&self, held: u64, beside: u64) -> u64 {
        let index = self.shared.as_ref().map_or(0, |s| s.index());
        self.most
            .saturating_sub(index)
            .saturating_sub(self.counted(held, beside))
    }

    /// Refuses a decode that is to hold more than was planned for it: `held`
    /// to the end of the join and `beside` until it is over.
    pub(super) fn check(&self, path: &str, held: u64, beside: u64) -> Result<()> {
        let holding = self.counted(held, beside);
        let index = self.shared.as_ref().map_or(0, |s| s.decoded(holding));
        let most = self.most.saturating_sub(index);
        if holding <= most {
            return Ok(());
        }
        let least = self.budget.saturating_add(holding - most).div_ceil(1 << 20);
        let least = least.max(self.least);
        let human = crate::source::human;
        let said = if most >= self.budget {
            // The whole budget was this decode's: it alone is past it.
            format!(
                "{path}: its decoded columns take {}, more than the {} budget",
                human(holding),
                human(self.budget)
            )
        } else if self.least > 0 {
            // Beside a text file: the decode had what the rest left it.
            format!(
                "{path}: its decoded columns take {}, more than the {} of the {} budget left \
                 beside both files' key indexes",
                human(holding),
                human(most),
                human(self.budget)
            )
        } else {
            format!(
                "{path}: its decoded columns take {}, more than the {} of the {} budget \
                 planned for them (this file's pages decode to more than their size)",
                human(holding),
                human(most),
                human(self.budget)
            )
        };
        let hint = room::budget_hint(least, self.smaller.clone(), self.flag);
        Err(Error::new(said).with_hint(hint))
    }
}

/// What a Parquet file's decode and the key index of the text file beside it
/// took of what a stated budget leaves the two. Each says what it takes, then
/// reads what the other took, so whichever is second sees both, and a pair is
/// refused or not the same on every run.
#[derive(Default)]
struct Shared {
    /// The most the decode held at a check ([`Room::check`]).
    decoded: AtomicU64,
    /// What the index takes past its plan ([`TextRoom::check`]).
    index: AtomicU64,
}

impl Shared {
    /// Counts a decode `holding`, and answers what the index took.
    fn decoded(&self, holding: u64) -> u64 {
        self.decoded.fetch_max(holding, Ordering::SeqCst);
        self.index.load(Ordering::SeqCst)
    }

    /// What the index took past its plan.
    fn index(&self) -> u64 {
        self.index.load(Ordering::SeqCst)
    }

    /// Counts an index `more` than planned, and answers the most decoded.
    fn indexed(&self, more: u64) -> u64 {
        self.index.store(more, Ordering::SeqCst);
        self.decoded.load(Ordering::SeqCst)
    }
}

/// What a text file's key index may take past its plan, of what a budget has
/// over the least the pair is planned to need: all of it up to `first`, and
/// half of what is over `first` and `then`. A larger budget never gives it
/// less, but where one gives each thread an arena of its own, which
/// [`Spare::budget`] weighs.
#[derive(Clone, Copy, Debug)]
struct Spare {
    /// The least the pair is planned to need, but for its threads.
    from: u64,
    first: u64,
    then: u64,
    /// The threads counted, and the estimate their arenas are chosen by
    /// ([`crate::memory::thread_need_planned`]).
    threads: u64,
    plan: u64,
}

impl Spare {
    fn threads(&self, budget: u64) -> u64 {
        crate::memory::thread_need_planned(budget, self.plan).saturating_mul(self.threads)
    }

    /// What the index may take past its plan under `budget`.
    fn share(&self, budget: u64) -> u64 {
        let needs = self.from.saturating_add(self.threads(budget));
        let spare = budget.saturating_sub(needs);
        let more = spare.saturating_sub(self.first.saturating_add(self.then));
        spare.min(self.first).saturating_add(more / 2)
    }

    /// The least budget whose share is `more`, in whole megabytes: with an
    /// arena shared by every thread, or where a budget that large gives each
    /// its own, with those.
    fn budget(&self, more: u64) -> u64 {
        let spare = match more.checked_sub(self.first) {
            None | Some(0) => more,
            Some(past) => self
                .first
                .saturating_add(self.then)
                .saturating_add(past.saturating_mul(2)),
        };
        let at = |budget: u64| {
            let needs = self.from.saturating_add(self.threads(budget));
            needs
                .saturating_add(spare)
                .checked_next_multiple_of(1 << 20)
                .unwrap_or(u64::MAX)
        };
        let shared = at(0);
        if self.share(shared) >= more {
            shared
        } else {
            at(u64::MAX)
        }
    }
}

/// What a text file's key index may hold under a stated budget: its rows are
/// estimated from a sample before it is read ([`text_rows_planned`]), and
/// counted once its sweep has found them, before the index takes its memory
/// ([`TextRoom::check`]).
struct TextRoom {
    /// The rows it was planned for, and what it takes for them.
    rows: u64,
    planned: u64,
    spare: Spare,
    budget: u64,
    flag: bool,
    /// Beside a Parquet file, what its decode may hold with what the index
    /// takes past its plan ([`Room`]), and what the two took of it.
    decode: Option<(u64, Arc<Shared>)>,
}

impl TextRoom {
    /// Refuses a text file of `rows` rows whose key index needs more than its
    /// plan and its share of what the budget has left.
    fn check(&self, path: &str, rows: usize, width: u8) -> Result<()> {
        let need = index_bytes(rows as u64, width);
        let more = need.saturating_sub(self.planned);
        if more == 0 {
            return Ok(());
        }
        let share = self.spare.share(self.budget);
        // What the two hold over what is theirs, where a decode outgrew its
        // bound. An index refused for its own share is not counted: a decode
        // that saw it was refused too, naming a budget too small for it, on
        // the runs where the index came first.
        let taken = self.decode.as_ref().filter(|_| more <= share);
        let over = taken.map_or(0, |(most, shared)| {
            shared
                .indexed(more)
                .saturating_add(more)
                .saturating_sub(*most)
        });
        if more <= share && over == 0 {
            return Ok(());
        }
        let human = crate::source::human;
        let most = self
            .planned
            .saturating_add(share.min(more - over.min(more)));
        let least = self
            .spare
            .budget(more)
            .max(self.budget.saturating_add(over.max(1)));
        Err(Error::input(format!(
            "{path}: the key index of its {} rows needs {}, more than the {} of the {} budget \
             planned for it (its rows were estimated from a sample of the file)",
            grouped(rows as u64),
            human(need),
            human(most),
            human(self.budget)
        ))
        .with_hint(budget_hint(least, self.flag))
        .of_budget())
    }
}

/// [`room::budget_hint`] for `bytes`, rounded up to a megabyte.
fn budget_hint(bytes: u64, flag: bool) -> String {
    room::budget_hint(bytes.div_ceil(1 << 20).max(1), None, flag)
}

/// The rows a text file's key index is planned for, before the file is read:
/// a JSON file's objects, counted when its keys were read, and a CSV file's
/// rows estimated from `windows` windows of `size` bytes of it
/// ([`rows_in_windows`]) and a sixteenth more, for an estimate a little
/// short. The rows are counted once swept, before
/// the index is made ([`TextRoom::check`]).
fn text_rows_planned(input: &Input, windows: usize, size: usize) -> Option<u64> {
    match input {
        Input::Text {
            slab,
            delimiter,
            from,
            objects,
            ..
        } => Some(if slab.dialect() == Dialect::Json {
            *objects as u64
        } else {
            let text = slab.data().get(*from..).unwrap_or_default();
            let rows = rows_in_windows(text, *delimiter, windows, size);
            rows.saturating_add(rows / 16)
        }),
        Input::Parquet { .. } => None,
    }
}

/// The most rows a file planned for `rows` of them ([`text_rows_planned`]) is
/// likely to have: with few rows in the windows, as where they are long, the
/// count of them is off by its square root and more, so three of those over
/// it, and three rows where none was seen.
fn text_rows_likely(input: &Input, rows: u64, windows: usize, size: usize) -> u64 {
    let Input::Text { slab, objects, .. } = input else {
        return rows;
    };
    let (len, read) = (slab.data().len() as u64, (windows * size) as u64);
    if *objects > 0 || len <= read {
        return rows;
    }
    // The rows of the file for each one seen.
    let each = len.div_ceil(read);
    let off = rows.saturating_mul(each).isqrt().saturating_add(each);
    rows.max((rows - rows / 17).saturating_add(off.saturating_mul(3)))
}

/// What the names of the files' columns hold, counted from the names.
///
/// A name is held in its file's header and in the lists made of it, and what
/// is looked up by it takes a word or more a column. Measured under one arena
/// on pairs of one row, of 5,000 to 40,000 columns and names of 6 to 3,000
/// bytes, at 1 and 4 threads, with nothing written, a report and an export: a
/// column of both files took 3.8 to 4.3 copies of its name in CSV and Parquet
/// and up to 5.0 in newline-delimited JSON, whose parser looks its columns up
/// by name, and 230 to 440 B more. Counted are two copies for each file and one
/// where it is compared.
fn names_held(inputs: [&Input; 2], compared: &[String]) -> u64 {
    let block = |name: &String| alloc::block(name.len()).max(32) as u64;
    let each = |names: &[String], copies: u64, more: u64| {
        names.iter().fold(0u64, |sum, name| {
            sum.saturating_add(copies * block(name) + more)
        })
    };
    inputs.iter().fold(each(compared, 1, 145), |sum, input| {
        let more = match input {
            Input::Text { .. } => 110,
            Input::Parquet { .. } => 210,
        };
        sum.saturating_add(each(input.header(), 2, more))
    })
}

/// What opening the files held: their headers' names, and for a JSON file what
/// each thread walking a piece of it for its keys made of them
/// ([`LaterKeys::held`]), as many at once as there are pieces. All but the
/// names is given back before a row is read.
fn opening_held(inputs: [&Input; 2]) -> u64 {
    let walked = inputs.map(|input| match input {
        Input::Text { walks, header, .. } => {
            (*walks as u64).saturating_mul(LaterKeys::held(header))
        }
        Input::Parquet { .. } => 0,
    });
    // Half of what `names_held` counts of a header: one copy of its names.
    let names = names_held(inputs, &[]) / 2;
    names.saturating_add(walked[0].max(walked[1]))
}

/// The largest page that is expanded for a plan under any budget
/// ([`parquet::Reader::need`]): what the program holds whatever it is given.
/// Under a budget of a few megabytes none was, and prefix-shared text counted
/// at what its pages take stored in the budget named, which was refused again.
/// A compressed page past this still counts so there: writers end a page at
/// about a megabyte.
const LOOKED_AT: u64 = room::PROGRAM;

/// Plans the decode of the Parquet files among `inputs` under the budget
/// someone stated (`--memory`, `COMPARA_MEMORY`), and refuses, before a page
/// is read, a pair that budget cannot hold.
///
/// This engine decodes every compared cell of a Parquet file into memory --
/// a field word a cell and the values' text ([`parquet::Reader::need`]) --
/// and indexes its keys; that is what makes it the fast reader, and none of it
/// can wait for disk. So a budget under that is refused, with the budget that
/// would do; the columnar path (`--engine auto` on two Parquet files) is the
/// one that holds a column at a time. What is left over sets how many columns
/// a file decodes at once, down to one. With no budget stated, or no Parquet
/// file, nothing is weighed and every file decodes on `per_file` threads.
///
/// A Parquet file against a text one has no other path, so such a pair is
/// refused only for what it holds for certain: the program's own
/// ([`room::PROGRAM`], as measured, which a pair of a thousand rows a side
/// peaks just under), the Parquet file's decode as far as its pages say
/// exactly ([`parquet::Need::least`], with a column of it in flight), both
/// key indexes -- the text file's for the rows a sample of it gives
/// ([`text_rows_planned`]) -- and the threads. A refusal names the budget
/// the decode's bound needs ([`parquet::Need::held`]), which a typed column
/// can need, so that budget answers. Run, the decode may hold what the rest
/// leaves, checked as it goes ([`Room`]), and the text file's index what was
/// planned for it and a share of what the budget has over the decode's bound
/// ([`Spare`]), checked once its rows are counted ([`TextRoom`]).
fn plan_parquet(
    inputs: [&Input; 2],
    wanted: &[&String],
    opt: &Options,
    per_file: usize,
    threads: usize,
    names: u64,
) -> Result<Plan> {
    let mut plan = Plan {
        lanes: per_file,
        rooms: [None, None],
        texts: [None, None],
        dups: None,
    };
    let Some(budget) = crate::memory::stated(opt.memory) else {
        return Ok(plan);
    };
    let [a, b] = inputs.map(|input| match input {
        Input::Parquet { reader, header } => {
            let places = crate::columns::places(header, wanted.iter().copied())?;
            let most = budget.saturating_sub(room::PROGRAM + names);
            let need = reader.need(&places, most.max(LOOKED_AT))?;
            let rows = reader.rows() as u64;
            let index = index_bytes(rows, Offsets::width(need.held));
            Ok::<_, Error>(Some((need, index)))
        }
        Input::Text { .. } => Ok(None),
    });
    let needs = [a?, b?];
    let parquet = needs.iter().flatten().count() as u64;
    if parquet == 0 {
        return Ok(plan);
    }
    let flag = opt.memory.is_some();
    let human = crate::source::human;
    if parquet == 1 {
        return plan_one_sided(inputs, needs, wanted, opt, budget, per_file, names);
    }
    let program = room::PROGRAM + names;
    // What is there beside the decoded values: the columns in flight, and
    // once they are decoded the file's key index.
    let beside = |(need, index): &(parquet::Need, u64), lanes: u64| need.beside(lanes).max(*index);
    let held = |fixed: u64, beside: &dyn Fn(&(parquet::Need, u64)) -> u64| {
        needs.iter().flatten().fold(fixed, |sum, file| {
            sum.saturating_add(file.0.held).saturating_add(beside(file))
        })
    };
    // Each thread counts as the budget has the arenas chosen from the run's
    // planning estimate, as the command line chooses them, not as this
    // process chose them: a library call never chooses them, and a heap limit
    // also decides them, so the same files, budget and threads plan and
    // refuse the same everywhere.
    let count = threads;
    let planned = planned(inputs, opt);
    let threads = |budget: u64| {
        crate::memory::thread_need_planned(budget, planned).saturating_mul(count as u64)
    };
    let fixed = crate::memory::need::FIXED.max(program);
    let at = |lanes: u64| held(fixed, &|file| beside(file, lanes)).saturating_add(threads(budget));
    let floor = at(1);
    if floor > budget {
        // The rows a report and an export hold, which no count before the
        // join gives ([`unread_rows`]): the budget named holds them; the
        // decision does not. Joined, the decode's columns in flight are given
        // back.
        let unread = unread_rows(inputs, wanted, opt)?;
        let base = room::Base {
            held: held(program, &|(_, index)| *index),
            plan: planned,
            ..Default::default()
        };
        // The budget named may be one that gives each thread an arena.
        let floor = floor.max(floor - threads(budget) + threads(floor));
        let (least, smaller) = joined_budgets(floor, base, unread, opt);
        let what = lists_named(opt);
        return Err(Error::input(format!(
            "comparing these files with the turbo engine needs about {} MB here (every \
             compared column of both files decoded into memory, their key indexes, and one \
             column of each at a time{what}), more than the {} budget",
            least,
            human(budget)
        ))
        .with_hint(room::unread_hint(least, smaller, flag)));
    }
    let lanes = (2..=per_file as u64)
        .take_while(|&lanes| at(lanes) <= budget)
        .last()
        .unwrap_or(1);
    plan.dups = Some(budget.saturating_sub(at(lanes)));
    let spare = budget.saturating_sub(at(lanes)) / parquet;
    plan.lanes = lanes as usize;
    plan.rooms = needs.map(|file| {
        let file = file?;
        let beside = beside(&file, lanes);
        let (need, index) = file;
        Some(Room {
            most: need
                .held
                .saturating_add(beside - index)
                .saturating_add(spare),
            later: index,
            text: need.text,
            budget,
            least: 0,
            smaller: None,
            flag,
            shared: None,
        })
    });
    Ok(plan)
}

/// The planning estimate of a run on `inputs` ([`crate::memory::planned`]),
/// each as [`crate::memory::estimated_need`] has it from the file: a Parquet
/// file from its footer, a text file from its first and last bytes.
fn planned(inputs: [&Input; 2], opt: &Options) -> u64 {
    let input = |input: &Input| match input {
        Input::Parquet { reader, .. } => reader.figures(),
        Input::Text { slab, .. } => crate::memory::text_input(slab.data()),
    };
    crate::memory::planned(
        [input(inputs[0]), input(inputs[1])],
        crate::Engine::Turbo,
        opt,
    )
}

/// What a refusal's named budget holds of a report's and an export's rows
/// ([`unread_rows`]), in its text.
fn lists_named(opt: &Options) -> &'static str {
    match (opt.export_dir.is_some(), opt.row_lists) {
        (false, false) => "",
        (false, true) => ", and the rows the report holds where 1 in 100 differs",
        (true, _) => {
            ", and the export's changed rows' keys, as many as the smaller file has rows, or \
             the rows held where 1 in 100 differs"
        }
    }
}

/// The budgets a refusal before a Parquet file is read names
/// ([`room::ReportRoom::named`]): `floor` bytes, or what holds the pair once it
/// is joined: `base`, every thread, with an export a block of rows
/// ([`EXPORT_BLOCK_BYTES`]), and the lists, made in what the allocator kept of
/// the reading ([`room::RETAINED_ROW`]).
fn joined_budgets(
    floor: u64,
    mut base: room::Base,
    unread: Option<room::Unread>,
    opt: &Options,
) -> (u64, Option<(u64, String)>) {
    if opt.export_dir.is_some() {
        base = base.and(EXPORT_BLOCK_BYTES as u64);
    }
    base.retained = room::RETAINED_ROW.saturating_mul(unread.map_or(0, |unread| unread.rows));
    let floor = floor.div_ceil(1 << 20).max(1);
    room::ReportRoom::before(opt, base, 0, 0)
        .map_or((floor, None), |room| room.named(opt, unread, floor))
}

/// What a report and an export hold once their pair is joined, beside what
/// the plans before the reading weigh, bounded or reckoned from counts.
///
/// With every row changed, an export holds their keys while it orders them
/// ([`changed_keys_held`]), at most as many rows as the smaller file has,
/// their text as A's: a Parquet file's as its page headers have it
/// ([`parquet::Reader::text`]), a text file's as a sample of its rows does
/// ([`sample_rows`]); and the join's picks, one a row it lists, a changed
/// row's one for its two, with a bit a row of B ([`Pick`]).
///
/// With one row in [`room::FEW`] different, that for those rows, the longest
/// pair as the export makes it ([`long_pair_held`]), and what the lists count
/// of them, as long as the rows sampled: changed ones where a report shows
/// them, or as many added and removed. `None` without a report or an export,
/// or where a text file's rows cannot be planned.
fn unread_rows(
    inputs: [&Input; 2],
    wanted: &[&String],
    opt: &Options,
) -> Result<Option<room::Unread>> {
    let exporting = opt.export_dir.is_some();
    if !exporting && !opt.row_lists {
        return Ok(None);
    }
    let key_size = opt.key.len() as u64;
    let mut rows = [0u64; 2];
    for (at, input) in inputs.into_iter().enumerate() {
        rows[at] = match input {
            Input::Parquet { reader, .. } => reader.rows() as u64,
            Input::Text { .. } => match text_rows_planned(input, BUDGET_WINDOWS, BUDGET_WINDOW) {
                Some(rows) => rows,
                None => return Ok(None),
            },
        };
    }
    let least = rows[0].min(rows[1]);
    let budget = crate::memory::stated(opt.memory).unwrap_or(0);
    let most = budget.saturating_sub(room::PROGRAM).max(LOOKED_AT);
    // A row of file `at`, by its cells of `names`; `reach` as sampled.
    let reckoned = |at: usize, names: &[&String], reach: usize| {
        let bytes = match inputs[at] {
            Input::Parquet { reader, header } => reader.text(
                &crate::columns::places(header, names.iter().copied())?,
                most,
            ),
            input @ Input::Text { slab, .. } => {
                let sample = sample_rows(input, names, BUDGET_WINDOWS, BUDGET_WINDOW, reach)?;
                if let Some(sample) = sample {
                    return Ok::<_, Error>(sample);
                }
                // No row read: its cells are at most the row.
                slab.data().len() as u64
            }
        };
        Ok(Reckoned::alike(rows[at], bytes.div_ceil(rows[at].max(1))))
    };
    let a_key = reckoned(0, &wanted[..opt.key.len()], 0)?.cells;
    let held = |changed: u64, key: u64, listed: u64| {
        changed_keys_held(changed, key_size, changed.saturating_mul(key))
            .saturating_add(listed.saturating_mul(size_of::<Pick>() as u64))
            .saturating_add(rows[1].div_ceil(64) * 8)
    };
    let (a, b) = (reckoned(0, wanted, REACH)?, reckoned(1, wanted, REACH)?);
    let cells = wanted.len() as u64;
    let shown = (opt.max_rows as u64).saturating_add(1);
    // A row as the lists count it ([`room::row_bytes`]), and a changed one,
    // each of its cells different ([`room::diff_bytes`]).
    let apart = |of: Reckoned| {
        let row = |text: u64| text.saturating_add(cells * 4 + 8);
        room::List {
            rows: of.few.min(if exporting { u64::MAX } else { shown }),
            row: row(of.cells),
            longest: row(of.longest_cells),
        }
    };
    let pairs = a.few.max(b.few);
    let pair = |text: u64| text.saturating_add(cells * 20 + 8);
    // Each file's rows at that file's length: where the two samples differ,
    // the rows of the one at the length of the other are far more than either.
    let text = |of: Reckoned| of.few.saturating_mul(of.cells);
    let changed = room::List {
        rows: pairs.min(if opt.row_lists { shown } else { 0 }),
        row: pair(text(a).saturating_add(text(b)).div_ceil(pairs)),
        longest: pair(a.longest_cells.saturating_add(b.longest_cells)),
    };
    let none = room::List::default();
    let (every, few) = if exporting {
        let long = long_pair_held(a.longest.saturating_add(b.longest));
        let every = held(least, a_key, rows[0] + rows[1] - least);
        // The picks are in a list that doubles.
        let few = held(pairs, a_key, 2 * pairs);
        (every.saturating_add(long), few.saturating_add(long))
    } else {
        (0, held(0, 0, 2 * pairs))
    };
    Ok(Some(room::Unread {
        rows: rows[0] + rows[1],
        every,
        few: [
            (few, [changed, none, none]),
            (held(0, 0, 2 * (a.few + b.few)), [none, apart(b), apart(a)]),
        ],
    }))
}

/// [`plan_parquet`] for a Parquet file against a text one (`needs` holds the
/// Parquet file's decode and key index on its side, and nothing on the text
/// file's).
fn plan_one_sided(
    inputs: [&Input; 2],
    mut needs: [Option<(parquet::Need, u64)>; 2],
    wanted: &[&String],
    opt: &Options,
    budget: u64,
    per_file: usize,
    names: u64,
) -> Result<Plan> {
    let flag = opt.memory.is_some();
    let file = needs.iter().position(Option::is_some);
    let Some((file, (need, index))) = file.and_then(|at| Some((at, needs[at].take()?))) else {
        return Err(Error::new(
            "a one-sided Parquet plan without its Parquet file",
        ));
    };
    // The text file's index as planned, and as large as it is likely to be.
    let texts = inputs.map(|input| {
        let Input::Text { slab, .. } = input else {
            return None;
        };
        let rows = text_rows_planned(input, LINE_WINDOWS, LINE_WINDOW)?;
        let likely = text_rows_likely(input, rows, LINE_WINDOWS, LINE_WINDOW);
        let width = Offsets::width(slab.data().len() as u64);
        Some((rows, index_bytes(rows, width), index_bytes(likely, width)))
    });
    let (_, text, likely) = texts.iter().flatten().next().copied().unwrap_or_default();
    // What the run holds beside the Parquet file's decoded values: the
    // program's own, both key indexes, the columns' names.
    let beside = [room::PROGRAM, index, text, names]
        .into_iter()
        .fold(0, u64::saturating_add);
    // The columns in flight are gone when the Parquet file's index is made.
    let certain = beside
        .saturating_add(need.least)
        .saturating_add(need.least_first.saturating_sub(index));
    let bound = |lanes: u64| {
        beside
            .saturating_add(need.held)
            .saturating_add(need.beside(lanes).saturating_sub(index))
    };
    // As for two Parquet files: each thread as the budget has the arenas
    // chosen from the run's planning estimate.
    let count = opt.thread_budget();
    let plan = planned(inputs, opt);
    let threads = crate::memory::thread_need_planned(budget, plan).saturating_mul(count as u64);
    let floor = certain.saturating_add(threads);
    let named = bound(1).saturating_add(threads);
    // The most columns decoded at once: the threads, or the columns there are.
    let mut columns = 0;
    for input in inputs {
        if let Input::Parquet { header, .. } = input {
            columns = crate::columns::places(header, wanted.iter().copied())?
                .iter()
                .flatten()
                .count();
        }
    }
    let all = columns.min(per_file).max(1) as u64;
    // What the budget has over the decode's bound goes to the text file's
    // index first, up to as much again as its plan: its sample may be short,
    // and with nothing over the plan such a file was refused under every
    // budget. Then to the columns decoded at once, up to all of them, and what
    // is left to the index and the repeated keys, half each.
    let spare = Spare {
        from: bound(1),
        first: text,
        then: bound(all) - bound(1),
        threads: count as u64,
        plan,
    };
    let least = spare.budget(likely.saturating_sub(text));
    // Under the decode's bound the pair may be refused, before its pages are
    // read or while they are: as for two Parquet files, the budget named
    // counts the rows a report and an export hold ([`unread_rows`]), beside
    // what the run holds joined.
    let (least, smaller) = if budget < named {
        let unread = unread_rows(inputs, wanted, opt)?;
        let base = room::Base {
            held: beside.saturating_add(need.held),
            plan,
            ..Default::default()
        };
        joined_budgets(least, base, unread, opt)
    } else {
        (least.div_ceil(1 << 20), None)
    };
    if floor > budget {
        let what = lists_named(opt);
        return Err(Error::input(format!(
            "comparing these files with the turbo engine needs about {} MB here (the Parquet \
             file's compared columns decoded into memory, one column at a time, and both files' \
             key indexes{what}), more than the {} budget",
            least,
            crate::source::human(budget)
        ))
        .with_hint(room::unread_hint(least, smaller, flag)));
    }
    // Under the decode's bound, a column at a time.
    let over = budget.saturating_sub(named).saturating_sub(text);
    let lanes = (2..=all)
        .take_while(|&lanes| bound(lanes) - bound(1) <= over)
        .last()
        .unwrap_or(1);
    // The decode may hold what the rest leaves, the text file's index what was
    // planned for it, and past that what the decode does not take.
    let most = budget.saturating_sub(beside.saturating_add(threads));
    let shared = Arc::new(Shared::default());
    let whole = bound(lanes).saturating_add(threads);
    let held = whole.saturating_add(spare.share(budget));
    let mut rooms = [None, None];
    rooms[file] = Some(Room {
        most,
        later: index,
        text: need.text,
        budget,
        least: least.max(whole.div_ceil(1 << 20)),
        smaller,
        flag,
        shared: Some(shared.clone()),
    });
    Ok(Plan {
        lanes: lanes as usize,
        rooms,
        texts: texts.map(|t| {
            t.map(|(rows, planned, _)| TextRoom {
                rows,
                planned,
                spare,
                budget,
                flag,
                decode: Some((most, shared.clone())),
            })
        }),
        dups: Some(budget.saturating_sub(held)),
    })
}

/// What a stated budget leaves two text files: each one's key index, and both
/// ones' repeated keys, as [`Plan`] has them; nothing without a budget.
#[derive(Default)]
struct TextPlan {
    texts: [Option<TextRoom>; 2],
    dups: Option<u64>,
}

/// Weighs two text files against the budget someone stated (`--memory`,
/// `COMPARA_MEMORY`) before they are read, and refuses a pair it cannot
/// hold, naming the budget that does ([`room::ReportRoom::floor`]); answers
/// what each file's key index may hold, checked once its rows are counted,
/// and whether the pair is joined inside A's sweep (`fused`, as asked).
///
/// Mapped, a text file costs the run its key index: an offset, a hash and
/// its check, a first row and a count a row, and the table
/// ([`index_bytes`]), for the rows a sample of it gives
/// ([`text_rows_planned`]); a compressed or spooled file also the bytes it
/// was read into. Besides, the run holds the program's own ([`room::Base`],
/// whose measure has the main thread and the second file's reader in it),
/// each other thread as the budget has the arenas chosen for it, and the
/// sweep's lists beside the indexes ([`SWEEP_THREAD`]). With a report or an
/// export, its lists start in the room the allocator kept of the reading
/// ([`room::Base::retained`]), and an export's block of rows comes on top.
///
/// The fused join holds more: what the reading took and gave back while it
/// makes its picks, its copies of report rows a share of the budget
/// ([`KEPT_SHARE`]), and lists of its own ([`fused_lists`]). It is chosen for
/// the page cache or the memory the machine has free, which a stated budget
/// does not count, so a pair that the budget may hold only on the ordinary
/// join is joined there, a refusal weighs the ordinary join alone, and what no
/// count gives before the join (the text of the rows that differ) sends the
/// pair there too ([`compare_joined`]): the same files, budget and threads are
/// answered or refused the same whatever the machine holds.
/// `COMPARA_FUSED_JOIN` asks for the fused join whatever it holds, and is
/// weighed as that.
///
/// Each file's rows are counted once swept, before its index takes its memory
/// or more of it ([`TextRoom::check`]), so a sample that gave too few is
/// refused there rather than held past the budget.
fn plan_text(
    inputs: [&Input; 2],
    wanted: &[&String],
    opt: &Options,
    fused: bool,
    names: u64,
) -> Result<(TextPlan, bool)> {
    let Some(budget) = crate::memory::stated(opt.memory) else {
        return Ok((TextPlan::default(), fused));
    };
    let mut planned = [None, None];
    let mut sides = [crate::memory::Input::Text {
        rows: 0,
        fewest: 0,
        columns: 0,
        bytes: 0,
    }; 2];
    let (mut rows, mut indexes, mut read) = (0u64, 0u64, 0u64);
    for (at, input) in inputs.into_iter().enumerate() {
        let Input::Text { slab, header, .. } = input else {
            return Ok((TextPlan::default(), fused));
        };
        let Some(side_rows) = text_rows_planned(input, BUDGET_WINDOWS, BUDGET_WINDOW) else {
            return Ok((TextPlan::default(), fused));
        };
        let bytes = slab.data().len() as u64;
        let index = index_bytes(side_rows, Offsets::width(bytes));
        rows = rows.saturating_add(side_rows);
        indexes = indexes.saturating_add(index);
        read = read.saturating_add(slab.held());
        planned[at] = Some((side_rows, index));
        sides[at] = crate::memory::Input::Text {
            rows: side_rows,
            fewest: side_rows,
            columns: header.len() as u64,
            bytes,
        };
    }
    let threads = opt.thread_budget() as u64;
    let sweep = SWEEP_THREAD.saturating_mul(threads).min(indexes / 4);
    let held = [indexes, read, sweep, names]
        .into_iter()
        .fold(0, u64::saturating_add)
        .max(opening_held(inputs));
    let mut base = room::Base::of(rows, held).planned(sides, crate::Engine::Turbo, opt);
    if opt.export_dir.is_some() {
        base = base.and(EXPORT_BLOCK_BYTES as u64);
    } else if !opt.row_lists {
        base.retained = 0;
    }
    let lists = lists_named(opt);
    let what = format!("both files' key indexes, and the program and its threads{lists}");
    let others = threads.saturating_sub(2);
    // The fused join's own: what it holds of the reading, and with a report
    // its copies of rows.
    let mut fused_base = base.and(room::RETAINED_ROW.saturating_mul(rows));
    let kept = if opt.row_lists { 16 / KEPT_SHARE } else { 0 };
    let mut fused = fused;
    if fused && !fused_forced() {
        let rows = planned.map(|side| side.map_or(0, |(rows, _)| rows));
        fused_base = base.and(fused_lists(inputs, rows, wanted, opt)?);
        fused = room::ReportRoom::floor_need(opt, fused_base, others, kept) <= budget;
    }
    let (base, kept) = if fused { (fused_base, kept) } else { (base, 0) };
    // The rows a report and an export hold ([`unread_rows`]), which no count
    // before the join gives. The refusal's named budgets hold those; the
    // decision does not count them, so a pair is not refused for rows it
    // never holds.
    let unread = if room::ReportRoom::floor_need(opt, base, others, kept) > budget {
        unread_rows(inputs, wanted, opt)?
    } else {
        None
    };
    let need = room::ReportRoom::floor(opt, base, others, kept, "turbo", &what, unread);
    let need = need.map_err(|e| match unread {
        Some(_) => e,
        None => e.hint_after(room::unread(false)),
    })?;
    // Each index may take what was planned for it and half of what the
    // budget has left.
    let spare = Spare {
        from: need.saturating_sub(
            crate::memory::thread_need_planned(budget, base.plan).saturating_mul(others),
        ),
        first: 0,
        then: 0,
        threads: others,
        plan: base.plan,
    };
    let flag = opt.memory.is_some();
    let texts = planned.map(|p| {
        p.map(|(rows, planned)| TextRoom {
            rows,
            planned,
            spare,
            budget,
            flag,
            decode: None,
        })
    });
    // The repeated keys may take that, and the room the lists start in: no
    // list is made before their sections are.
    let lists = base.retained.max(room::REPORT_WRITER);
    let dups = Some(budget.saturating_sub(need).saturating_add(lists));
    Ok((TextPlan { texts, dups }, fused))
}

/// How many chunks of a file a stated budget has swept and not yet inserted at
/// once, at the most ([`RowIndex::build_streamed`]).
fn chunks_out(threads: usize) -> usize {
    threads.max(1).saturating_mul(2)
}

/// The most the pick lists of `parts` parts of a sweep hold that joined `rows`
/// rows, whatever is in them: every row a pick, with where it is beside it
/// ([`PickKeys::at`]), in lists that double up to the most they hold.
fn picks_most(rows: u64, parts: u64, opt: &Options) -> u64 {
    if !opt.row_lists {
        return 0;
    }
    let full = held_picks(opt.max_rows, false) as u64;
    let each = (size_of::<Pick>() + size_of::<usize>()) as u64;
    rows.min(parts.saturating_mul(full))
        .saturating_mul(2 * each)
}

/// The most the join inside A's sweep holds at once of lists of its own that no
/// later count has, beside the indexes, for files planned for `rows` rows:
/// those of the chunks swept and not yet inserted ([`chunks_out`]), their
/// offsets, hashes and checks, a sixteenth more than they take
/// ([`chunk_rows_room`]), and with a report their picks ([`picks_most`]) and
/// the keys of the lists that choose at once ([`Gate`]); or after the sweep,
/// those of the one list made of them all, or what is kept of the room that
/// all of it took and gave back ([`room::RETAINED_ROW`]).
///
/// A joins each row as though it were its key's first, so with 3,000 rows
/// that differ among 150,000 of 50 keys nearly all were picks: 8 MB of a
/// budget of 22 that no count had.
fn fused_lists(
    inputs: [&Input; 2],
    rows: [u64; 2],
    wanted: &[&String],
    opt: &Options,
) -> Result<u64> {
    const SWEPT: u64 = (size_of::<u64>() + size_of::<u32>() + size_of::<u8>()) as u64;
    let threads = opt.thread_budget();
    // The rows of a chunk and the chunks out at once, by the window with the
    // most rows, and what a row takes. A file swept whole is out whole, a chunk
    // a thread, and the rows that repeat a key are counted here
    // ([`RowIndex::later`]).
    let out = |at: usize| {
        let row = SWEPT + SWEPT.div_ceil(16);
        let whole = (
            rows[at].div_ceil(threads as u64),
            threads as u64,
            row + size_of::<u64>() as u64,
        );
        let Input::Text {
            slab,
            delimiter,
            from,
            ..
        } = inputs[at]
        else {
            return whole;
        };
        let text = slab.data().get(*from..).unwrap_or_default();
        let chunk = stream_chunk();
        if slab.dialect() != Dialect::Csv || text.len() <= chunk {
            return whole;
        }
        let each = window_rows(text, *delimiter, BUDGET_WINDOWS, BUDGET_WINDOW)
            .map(|(rows, read)| (rows + 1).saturating_mul(chunk as u64) / read.max(1))
            .max();
        let chunks = text.len().div_ceil(chunk).min(chunks_out(threads));
        (each.unwrap_or(whole.0).min(rows[at]), chunks as u64, row)
    };
    let listed = |at: usize, (each, chunks, row): (u64, u64, u64)| {
        let rows = rows[at].min(each.saturating_mul(chunks));
        (rows, rows.saturating_mul(row))
    };
    let (_, b_held) = listed(1, out(1));
    let of_a @ (each, chunks, _) = out(0);
    let (a_rows, mut held) = listed(0, of_a);
    if opt.row_lists {
        let cells = sample_rows(
            inputs[0],
            &wanted[..opt.key.len()],
            BUDGET_WINDOWS,
            BUDGET_WINDOW,
            0,
        )?;
        let key = cells.map_or(0, |of| of.cells);
        let want = opt.max_rows.saturating_add(1);
        let choosing = least::most_choosing(want, rows[0], key);
        // A list chooses once it is full.
        let fill = each >= least::held_most(want) as u64;
        let at_once = if fill {
            chunks.min(CHOOSING_AT_ONCE as u64)
        } else {
            0
        };
        held = held
            .saturating_add(picks_most(a_rows, chunks, opt))
            .saturating_add(choosing.saturating_mul(at_once))
            .max(choosing);
    }
    // B's sweep, before A has an index.
    let retained = room::RETAINED_ROW.saturating_mul(rows[0].saturating_add(rows[1]));
    Ok(held.max(b_held).max(retained))
}

/// What the text sweep holds a thread past the key indexes and the thread's
/// stack, at most a quarter of the indexes: the chunks' lists of offsets,
/// hashes and checks, which grow by doubling, and what the one arena they
/// share keeps of them once copied into the index. Measured up to 0.12 MB
/// a thread past the indexes with gen-data's 200,000-row CSV pair at 16 and
/// 32 threads, 0.07 MB with its 1M-row pair at 32, under 0.02 MB with its
/// 50,000-row pair.
const SWEEP_THREAD: u64 = 128 << 10;

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

/// Compares two files. With `want_packed`, the report's rows come back still
/// packed ([`EngineResult::packed`]), for the report to be written from;
/// without it, as the sections' cells.
pub fn compare(
    a_path: &Path,
    b_path: &Path,
    opt: &Options,
    want_packed: bool,
) -> Result<EngineResult> {
    compare_staged(a_path, b_path, opt, want_packed, &mut Stage::Reading)
}

/// [`compare`], with `stage` moved on once both files are read, so a failure
/// in the join, the report or the export is not said as one in the read.
pub(crate) fn compare_staged(
    a_path: &Path,
    b_path: &Path,
    opt: &Options,
    want_packed: bool,
    stage: &mut Stage,
) -> Result<EngineResult> {
    compare_joined(a_path, b_path, opt, want_packed, stage, true)
}

/// [`compare_staged`], by the join inside A's sweep (the fused join) only if
/// it `may_fuse`.
fn compare_joined(
    a_path: &Path,
    b_path: &Path,
    opt: &Options,
    want_packed: bool,
    stage: &mut Stage,
    may_fuse: bool,
) -> Result<EngineResult> {
    let total = opt.thread_budget();
    let a_input = Input::open(a_path, opt)?;
    let b_input = Input::open(b_path, opt)?;
    let resolved = resolve(a_input.header(), b_input.header(), opt)?;
    let width = opt.key.len() + resolved.compared.len();
    refuse_costly_json(&a_input, width, a_path)?;
    refuse_costly_json(&b_input, width, b_path)?;

    let key_size = opt.key.len();
    let a_cols = a_input.header().len();
    let b_cols = b_input.header().len();
    let wanted = wanted_of(opt, &resolved)?;

    // The fused join gives each file the whole budget in turn; the ordinary
    // join reads the two at once, half each.
    let past_memory = fused_active(a_input.text_bytes(), b_input.text_bytes(), opt, total);
    let fused = may_fuse && (past_memory || on_disk(&a_input, &b_input, opt, total));
    // Two text files are weighed against a stated budget here, which may
    // keep them on the ordinary join ([`plan_text`]).
    let names = names_held([&a_input, &b_input], &resolved.compared);
    let (text, fused) = plan_text([&a_input, &b_input], &wanted, opt, fused, names)?;
    let past_memory = past_memory && fused;
    let per_file = if fused { total } else { (total / 2).max(1) };
    let mut plan = plan_parquet([&a_input, &b_input], &wanted, opt, per_file, total, names)?;
    if text.dups.is_some() {
        (plan.texts, plan.dups) = (text.texts, text.dups);
    }
    let dup_room = plan.dups.map(|most| {
        Arc::new(DupRoom {
            most,
            held: AtomicU64::new(0),
        })
    });
    if fused {
        // Only forced: the size gate never picks it for Parquet. A's rows are
        // joined by the text sweep, which a Parquet file does not have, so the
        // sweep would join none of them and the check below fail on its own
        // answer, after the whole compare.
        if let Input::Parquet { .. } = a_input {
            return Err(Error::new(format!(
                "COMPARA_FUSED_JOIN joins the first file's rows as its text is swept, and {} \
                 is Parquet: unset COMPARA_FUSED_JOIN to compare it with the ordinary join, or \
                 give a text file first",
                a_path.display()
            )));
        }
        let joined = compare_fused(
            a_input,
            b_input,
            [a_path, b_path],
            opt,
            resolved,
            key_size,
            a_cols,
            b_cols,
            total,
            past_memory,
            want_packed,
            &plan,
            dup_room,
            names,
        );
        // This join holds more than the ordinary one, and was picked for what
        // the page cache or the machine's memory holds. So where a stated
        // budget does not hold it, the ordinary join answers or refuses, as it
        // does with the same files in the page cache. The join a test forced
        // says its own refusal.
        return match joined {
            Err(e) if e.is_over_budget() && !fused_forced() => {
                drop((e, plan));
                crate::memory::release_free();
                if std::env::var_os("COMPARA_PHASES").is_some() {
                    crate::tell!("over the budget inside the sweep: joined after it instead");
                }
                compare_joined(a_path, b_path, opt, want_packed, stage, false)
            }
            joined => joined,
        };
    }

    // The two files share nothing until the join, so they are read at the same
    // time, and each is split further: two files across four cores is two chunks
    // each, so the whole machine is busy rather than half of it.
    let first = AtomicU64::new(UNCOUNTED);
    // Unknown size (Parquet): the widest offset, as before.
    let width = Offsets::width(
        a_input
            .text_bytes()
            .max(b_input.text_bytes())
            .unwrap_or(u64::MAX),
    );
    let fits = fits_counted(crate::memory::heap_limit(), &first, width);
    let json_text = a_input.is_json() != b_input.is_json();
    let prepare = |input: Input,
                   tag: &'static str,
                   side_at: usize,
                   path: &Path|
     -> Result<(Side, RowIndex)> {
        let mut side =
            input.project(&wanted, key_size, plan.lanes, plan.rooms[side_at].as_ref())?;
        side.slab.set_json_text(json_text);
        side.dups = dup_room.clone();
        side.path = path.to_path_buf();
        side.planned = plan.texts[side_at].as_ref().map(|text| text.rows);
        let heap = fits
            .as_ref()
            .map(|f| f as &(dyn Fn(usize) -> Result<()> + Sync));
        // Beside a Parquet file under a stated budget, a text file's rows are
        // counted against what was planned for its index before it is made.
        let text = plan.texts[side_at].as_ref();
        let width = Offsets::width(side.slab.data().len() as u64);
        let path = path.display().to_string();
        let planned = |rows: usize| -> Result<()> {
            if let Some(heap) = heap {
                heap(rows)?;
            }
            text.map_or(Ok(()), |room| room.check(&path, rows, width))
        };
        let fits = if text.is_some() {
            Some(&planned as &(dyn Fn(usize) -> Result<()> + Sync))
        } else {
            heap
        };
        let (index, _) = RowIndex::build(&side, key_size, opt, per_file, tag, None, None, fits)?;
        Ok((side, index))
    };
    let b_held = parallel::Once::new(b_input);
    let read_b = || -> Result<(Side, RowIndex)> {
        let input = b_held
            .take()
            .ok_or_else(|| Error::new("the B side was read twice"))?;
        prepare(input, "B ", 1, b_path)
    };
    let (from_a, from_b) = std::thread::scope(|scope| {
        let worker = parallel::spawn(scope, &read_b);
        let mine = prepare(a_input, "A ", 0, a_path);
        let theirs = worker
            .join()
            .unwrap_or_else(|_| Err(Error::new("a file reader panicked")));
        (mine, theirs)
    });
    let (a, mut ai) = from_a?;
    let (b, mut bi) = from_b?;
    *stage = Stage::Comparing;
    let mut phases = Phases::new("");

    // Both sections are empty when the caller asked for no rows: the duplicate
    // tallies the summary prints come off the index, not from here, and this
    // walks every duplicated key to decode one row for each of them.
    let keys = [&mut ai, &mut bi].map(|index| std::mem::take(&mut index.dups));
    let packed: u64 = keys.iter().map(|keys| keys.count.held()).sum();
    let indexed = Beside::indexed([(&a, &ai), (&b, &bi)], opt, names.saturating_add(packed));
    let dups = duplicate_sections([(&a, &ai), (&b, &bi)], keys, opt, names, 0)?;
    phases.mark("duplicate sections");
    // `occurrences` is read only by the duplicate sections above: the join
    // counts distinct keys from `first_row.len()`, so both arrays go now
    // rather than riding through the join and the report.
    if dups.made.is_some() {
        drop(std::mem::take(&mut ai.occurrences));
        drop(std::mem::take(&mut bi.occurrences));
    }
    let b_later = std::mem::take(&mut bi.later);
    let repeats = Repeats::of(&mut ai, b_later);
    let joined = join(
        &a,
        &ai,
        &b,
        &bi,
        opt,
        &resolved.compared,
        opt.export_dir.is_some(),
        total,
        Beside {
            held: names.saturating_add(dups.held),
            making: dups.making,
            indexed,
            ..Beside::default()
        },
        repeats,
    )?;
    let [dup_a, dup_b] = dups.sections([(&a, &ai), (&b, &bi)], opt)?;

    phases.mark("join");
    let mut meta = resolved.meta(&opt.key, a_cols, b_cols)?;
    (meta.a_uneven, meta.b_uneven) = (ai.uneven, bi.uneven);
    // The rows the report shows are copied out: the files and their indexes
    // go here, before the report or the cells are made from the copies.
    drop((a, ai, b, bi));
    let out = packed_result(meta, joined, dup_a, dup_b, opt, want_packed);
    phases.mark("assemble");
    out
}

/// The turbo engine has no optional dependency.
pub fn available() -> bool {
    true
}

/// Whether this file is in a format only this engine reads.
///
/// The other engines are CSV readers, so a Parquet or JSON input has exactly one
/// backend that can answer for it — and `--engine auto` should choose that one
/// rather than hand the file to DuckDB's CSV reader and report the parse error
/// it makes of a binary footer.
pub fn only_this_engine_reads(path: &Path) -> bool {
    let Ok(mut file) = crate::source::open_input(path) else {
        return false;
    };
    use std::io::{Read, Seek, SeekFrom};
    let mut head = [0u8; 64];
    let read = file.read(&mut head).unwrap_or(0);
    if read >= 4 && &head[..4] == b"PAR1" {
        // The magic is at both ends, so a CSV that happens to start with it is
        // not mistaken for Parquet.
        let mut tail = [0u8; 4];
        if file.seek(SeekFrom::End(-4)).is_ok() && file.read_exact(&mut tail).is_ok() {
            return &tail == b"PAR1";
        }
    }
    sniff_dialect(&head[..read]) == Dialect::Json
}

// ---------------------------------------------------------------------------
// Looking at one file
// ---------------------------------------------------------------------------

/// What a single file says about itself: its columns, and its rows where they
/// are free to know.
pub struct Shape {
    pub format: &'static str,
    pub columns: Vec<String>,
    /// Parquet carries a row count in its footer. A text file does not, and
    /// counting would mean reading all of it — which is not what a reader asking
    /// "what is in here?" is paying for.
    pub rows: Option<i64>,
}

/// The columns of one file, and its row count where the format states one.
///
/// This is the format detection the comparison itself uses -- the bytes decide,
/// not the extension -- so a file this reports on is a file `compare` will read
/// the same way.
pub fn shape(path: &Path, opt: &Options) -> Result<Shape> {
    let input = Input::open(path, opt)?;
    Ok(match input {
        Input::Parquet { reader, header } => Shape {
            format: "parquet",
            rows: Some(reader.rows() as i64),
            columns: header,
        },
        Input::Text { slab, header, .. } => Shape {
            format: if slab.dialect() != Dialect::Json {
                "csv"
            } else if json_framed(slab.data()) {
                "json"
            } else {
                "ndjson"
            },
            rows: None,
            columns: header,
        },
    })
}

/// The first `want` rows of a file, as text, with its column names.
///
/// A preview must not pay for the file. Parquet goes through `Reader::project`
/// with a row limit, which stops decoding on a page boundary at or past it, so
/// ten rows of a four-gigabyte file read one page per column rather than all of
/// them. Text stops after `want` rows of the parser's own walk.
///
/// The values come back through the engine's parsers, not a second copy of
/// them: a quoted CSV field is unquoted here exactly as the comparison would
/// unquote it, and a `\u` escape in ndjson is decoded the same way. A preview
/// that disagreed with the comparison would be worse than none.
pub fn head(path: &Path, want: usize, opt: &Options) -> Result<(Vec<String>, Vec<Vec<String>>)> {
    match Input::open_rows(path, opt, want.max(1))? {
        Input::Parquet { reader, header } => {
            let (width, rows) = (header.len(), reader.rows().min(want));
            if rows == 0 || width == 0 {
                return Ok((header, Vec::new()));
            }
            let mut names = alloc::sized(width, alloc::COLUMN_LOOKUP)?;
            names.extend(header.iter().map(|n| Some(n.as_str())));
            let (fields, arena) = reader.project(&names, opt.thread_budget(), want, None)?;
            drop((names, reader));
            let slab = Slab::owned(arena, Dialect::Raw);
            let mut room = preview_room(width, rows);
            let mut out = alloc::sized(rows, PREVIEW)?;
            for row in fields.chunks_exact(width).take(rows) {
                out.push(render_row(&slab, row, &mut room)?);
            }
            Ok((header, out))
        }
        Input::Text { header, .. } if want == 0 || header.is_empty() => Ok((header, Vec::new())),
        Input::Text {
            slab,
            delimiter,
            from,
            header,
            names_unique,
            ..
        } => {
            let width = header.len();
            let parser = if slab.dialect() == Dialect::Json {
                // The parser looks its columns up by name, and holds a copy
                // of each.
                let mut names = alloc::sized(width, alloc::COLUMN_NAMES)?;
                for name in &header {
                    names.push(Some(alloc::name(name)?));
                }
                RowParser::json(names, 0, json_framed(slab.data()))?.names_unique(names_unique)
            } else {
                let mut places = alloc::sized(width, alloc::COLUMN_LOOKUP)?;
                places.extend((0..width).map(Some));
                RowParser::csv(delimiter, places, width)?
            };
            let data = slab.data();
            let end = data.len();
            // A last line that is only a carriage return is no row.
            let last = end - usize::from(data.ends_with(b"\n\r"));
            let mut at = from;
            let text = parser.csv_delimiter().map(|delimiter| CsvText {
                data,
                delimiter,
                path,
            });
            let parts = crate::source::part_starts(path);
            let mut fields = alloc::filled(ABSENT, width, ROW_SCRATCH)?;
            let mut room = preview_room(width, want);
            // Not sized for `want`: it is any number, and the file ends.
            let mut out = Vec::new();
            while at < last && out.len() < want {
                // A line with nothing on it is not a row, here as in a comparison.
                match data[at] {
                    b'\n' => {
                        at += 1;
                        continue;
                    }
                    b'\r' if at + 1 < end && data[at + 1] == b'\n' => {
                        at += 2;
                        continue;
                    }
                    _ => {}
                }
                let start = at;
                at = parser.parse(data, at, end, &mut fields);
                if let Some(text) = &text {
                    text.hold(start..at, &parts)?;
                }
                alloc::push(&mut out, render_row(&slab, &fields, &mut room)?, PREVIEW)?;
                fields.iter_mut().for_each(|f| *f = ABSENT);
            }
            Ok((header, out))
        }
    }
}

/// What a preview with no room for its rows says it was for.
const PREVIEW: &str = "the rows to show";

/// Room for the cells of a preview's `rows` rows, small ones that add up in a
/// wide table or a long preview; `None` for the few of any other.
fn preview_room(width: usize, rows: usize) -> Option<alloc::Small> {
    // A short cell's block, with the C library's words beside it.
    let cells = width.saturating_mul(rows).saturating_mul(32);
    (cells > alloc::Small::BLOCK / 4).then(|| alloc::Small::new(PREVIEW))
}

/// One row of field words as text. An absent or over-long field prints empty:
/// a preview says what is there, and a short row is itself worth seeing.
fn render_row(
    slab: &Slab,
    fields: &[Field],
    room: &mut Option<alloc::Small>,
) -> Result<Vec<String>> {
    let mut row = alloc::sized(fields.len(), PREVIEW)?;
    for &f in fields {
        let shown = field::is_real(f) && field::len_of(f) > 0;
        if let (true, Some(room)) = (shown, &mut *room) {
            room.take(field::len_of(f))?;
        }
        row.push(if shown {
            text_of_checked(slab, f, PREVIEW)?
        } else {
            String::new()
        });
    }
    Ok(row)
}

#[cfg(test)]
mod offset_tests {
    use super::*;

    #[test]
    fn width_follows_the_file_size() {
        assert_eq!(Offsets::width(0), 4);
        assert_eq!(Offsets::width(u64::from(u32::MAX)), 4);
        // A file just over 4 GiB needs five bytes, not eight.
        assert_eq!(Offsets::width(u64::from(u32::MAX) + 1), 5);
        assert_eq!(Offsets::width(1 << 40), 5);
        assert_eq!(Offsets::width((1 << 40) + 1), 8);
    }

    #[test]
    fn offsets_round_trip_at_every_width() {
        // A value past 4 GiB is what a five-byte offset is for; one past 1 TiB
        // needs eight. Each width must hold the values it is chosen for.
        let cases: [(u8, u64); 3] = [(4, u64::from(u32::MAX)), (5, (1 << 40) - 1), (8, 1 << 50)];
        for (width, top) in cases {
            let mut offsets = Offsets::sized(width, 3, "test").unwrap();
            for at in [0, 1, top] {
                offsets.push(at).unwrap();
            }
            assert_eq!(offsets.len(), 3);
            assert_eq!(offsets.get(0), 0);
            assert_eq!(offsets.get(1), 1);
            assert_eq!(offsets.get(2), top, "width {width}");
            let spans = [0, 1, 2].map(|row| offsets.span(row, usize::MAX));
            let top = top as usize;
            assert_eq!(spans, [(0, 1), (1, top), (top, usize::MAX)]);
        }
    }

    #[test]
    fn a_file_just_over_four_gib_keeps_its_high_offsets() {
        // The boundary the width is chosen at: 4 GiB + 1 is five bytes, and an
        // offset above 4 GiB must survive the narrowing.
        let width = Offsets::width((1u64 << 32) + 1);
        assert_eq!(width, 5);
        let high = (1u64 << 32) + 0x1_0000_0000 - 1;
        let mut offsets = Offsets::sized(width, 1, "test").unwrap();
        offsets.push(high).unwrap();
        assert_eq!(offsets.get(0), high);
    }
}

#[cfg(test)]
mod fit_tests {
    use super::*;

    /// `rows` lines of `len` bytes each, the last byte the line's end.
    fn text(rows: usize, len: usize, end: u8) -> Vec<u8> {
        let mut line = vec![b'x'; len];
        line[len - 1] = end;
        line.repeat(rows)
    }

    #[test]
    fn the_second_sweep_to_finish_refuses_on_both_exact_counts() {
        let need = index_bytes(2_000_000, 4) + index_bytes(200_000, 4);
        for (first, second) in [(2_000_000, 200_000), (200_000, 2_000_000)] {
            let fits_at = |heap: u64| {
                let counted = AtomicU64::new(UNCOUNTED);
                let fits = fits_counted(Some(heap), &counted, 4).unwrap();
                assert!(fits(first).is_ok(), "the first side never refuses");
                fits(second)
            };
            assert!(fits_at(need).is_ok());
            let err = fits_at(need - 1).unwrap_err().to_string();
            assert!(
                err.contains(&format!(
                    "indexing {} rows here and {} in the other file",
                    grouped(second as u64),
                    grouped(first as u64)
                )),
                "{err}"
            );
        }
        let counted = AtomicU64::new(UNCOUNTED);
        assert!(
            fits_counted(None, &counted, 4).is_none(),
            "no limit, no check"
        );
    }

    /// `rows` CSV rows `id,"note",x`, the note `lines` lines of `seg` bytes.
    fn quoted(rows: usize, lines: usize, seg: usize) -> Vec<u8> {
        let note = vec![vec![b'y'; seg]; lines].join(&b'\n');
        let mut out = Vec::new();
        for i in 0..rows {
            out.extend_from_slice(format!("{i},\"").as_bytes());
            out.extend_from_slice(&note);
            out.extend_from_slice(b"\",x\n");
        }
        out
    }

    #[test]
    fn rows_are_counted_from_windows_of_a_large_file() {
        assert_eq!(rows_about(&text(1000, 37, b'\n'), b','), 1000);
        assert_eq!(rows_about(&text(1000, 37, b'\r'), b','), 1000);
        assert_eq!(rows_about(b"", b','), 0);
        assert_eq!(rows_about(b"a,b\r\nc,d\r\n", b','), 2);
        assert_eq!(rows_about(b"a,b\nc,d", b','), 1, "no line end, no row end");
        // Larger than the windows: an estimate, exact here as the lines are
        // all one length.
        let big = text(200_000, 41, b'\n');
        assert!(big.len() > LINE_WINDOW * LINE_WINDOWS);
        let est = rows_about(&big, b',');
        assert!(est.abs_diff(200_000) < 200, "{est}");
    }

    /// A window without a quote counts its line ends a word at a time: the
    /// count is the byte-by-byte one, and the estimate from the windows the
    /// budget reads is as near as [`rows_about`]'s.
    #[test]
    fn a_window_without_a_quote_counts_what_the_byte_loop_counts() {
        for (rows, width) in [(10, 3), (1000, 37), (50_000, 41)] {
            for end in *b"\n\r" {
                let text = text(rows, width, end);
                for (count, size) in [(LINE_WINDOWS, LINE_WINDOW), (BUDGET_WINDOWS, BUDGET_WINDOW)]
                {
                    let step = text.len().saturating_sub(size) / (count - 1);
                    for i in 0..count {
                        let (lo, hi) = (i * step, (i * step + size).min(text.len()));
                        assert_eq!(
                            count_byte(&text, lo, hi, end),
                            row_ends(&text, lo, hi, b',', end),
                            "{rows} rows, window {i}"
                        );
                    }
                    let est = rows_in_windows(&text, b',', count, size);
                    assert!(
                        est.abs_diff(rows as u64) <= rows as u64 / 100,
                        "{rows}: {est}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_quoted_field_that_spans_lines_is_one_row() {
        assert_eq!(rows_about(&quoted(1000, 3, 5), b','), 1000);
        // Windows that start inside a quoted field settle at its closing quote.
        for (lines, seg) in [(10, 18), (4, 45), (2, 7)] {
            let big = quoted(100_000, lines, seg);
            assert!(big.len() > LINE_WINDOW * LINE_WINDOWS);
            let est = rows_about(&big, b',');
            assert!(est.abs_diff(100_000) < 1_000, "{lines} lines: {est}");
        }
        // Every field quoted, doubled quotes, a quote inside an unquoted
        // field, and a tab delimiter: one row a line.
        for (line, delimiter) in [
            (&b"\"k\",\"v\"\n"[..], b','),
            (b"k,\"say \"\"hi\"\"\",z\n", b','),
            (b"k,5\" nail,z\n", b','),
            (b"k\t\"v\"\tz\n", b'\t'),
        ] {
            let big = line.repeat(400_000);
            let rows = 400_000u64;
            let est = rows_about(&big, delimiter);
            assert!(est.abs_diff(rows) < rows / 100, "{line:?}: {est}");
        }
    }

    #[test]
    fn a_file_whose_rows_span_lines_is_not_taken_for_more_rows() {
        // B: 200,000 rows of 20 bytes; A: about the same 4 MB in 20,000 rows of
        // 200, each a note of ten lines: 200,000 lines, 20,000 rows.
        let b = text(200_000, 20, b'\n');
        let a = quoted(20_000, 10, 18);
        assert!(a.len().abs_diff(b.len()) < b.len() / 10);
        let truth = index_bytes(200_000, 4) + index_bytes(20_000, 4);
        let fits = fits_estimated(Some(truth + (1 << 20)), b.len() as u64, &a, b',').unwrap();
        assert!(fits(200_000).is_ok());
    }

    #[test]
    fn an_estimate_refuses_only_where_sortmerge_answers_instead() {
        let floor = crate::engine::SORTMERGE_FLOOR;
        let csv = [Dialect::Csv, Dialect::Csv];
        assert!(estimate_may_refuse(Some(Engine::Auto), csv, Some(floor)));
        // JSON or Parquet on either side: turbo is the only reader.
        for other in [Dialect::Json, Dialect::Raw] {
            assert!(!estimate_may_refuse(
                Some(Engine::Auto),
                [other, Dialect::Csv],
                Some(floor)
            ));
            assert!(!estimate_may_refuse(
                Some(Engine::Auto),
                [Dialect::Csv, other],
                Some(floor)
            ));
        }
        // A named turbo answers itself; below the floor nothing takes over.
        assert!(!estimate_may_refuse(Some(Engine::Turbo), csv, Some(floor)));
        assert!(!estimate_may_refuse(None, csv, Some(floor)));
        assert!(!estimate_may_refuse(
            Some(Engine::Auto),
            csv,
            Some(floor - 1)
        ));
        assert!(!estimate_may_refuse(Some(Engine::Auto), csv, None));
    }

    #[test]
    fn a_file_of_longer_rows_is_not_taken_for_as_many_rows() {
        // B: 200,000 rows of 20 bytes; A: the same 4 MB in 20,000 rows of 200.
        let b = text(200_000, 20, b'\n');
        let a = text(20_000, 200, b'\n');
        let truth = index_bytes(200_000, 4) + index_bytes(20_000, 4);
        let by_size = index_bytes(200_000, 4) * 2;
        assert!(truth + (1 << 20) < by_size);
        // Between the truth and the size proportion: the indexes fit.
        let fits = fits_estimated(Some(truth + (1 << 20)), b.len() as u64, &a, b',').unwrap();
        assert!(fits(200_000).is_ok());
        // Below the truth: refused, A's rows estimated from its row ends.
        let fits = fits_estimated(Some(truth - (1 << 20)), b.len() as u64, &a, b',').unwrap();
        let err = fits(200_000).unwrap_err().to_string();
        let theirs: u64 = err
            .split("and about ")
            .nth(1)
            .and_then(|t| t.split(' ').next())
            .map(|n| n.replace(',', "").parse().unwrap())
            .unwrap();
        assert!(theirs.abs_diff(20_000) < 200, "{err}");
        // The other way round, B of the longer rows: the size proportion is
        // already the smaller and decides, as before.
        let fits = fits_estimated(Some(truth + (1 << 20)), a.len() as u64, &b, b',').unwrap();
        assert!(fits(20_000).is_ok());
        assert!(
            fits_estimated(None, b.len() as u64, &a, b',').is_none(),
            "no limit, no check"
        );
    }

    #[test]
    fn the_estimate_counts_each_files_own_offset_width() {
        // A file over 1 TiB has eight-byte offsets, a small one four. The
        // need must use each file's width: the reverse understates it and
        // would let a pair through whose indexes cannot both be built.
        let other = text(200_000, 20, b'\n');
        let own_len = (1u64 << 40) + 1;
        let rows: usize = 200_000;
        let by_size = (rows as u128 * other.len() as u128 / own_len as u128) as u64;
        let need = index_bytes(rows as u64, 8) + index_bytes(by_size, 4);
        let swapped = index_bytes(rows as u64, 4) + index_bytes(by_size, 8);
        assert!(swapped < need, "{swapped} < {need}");
        let fits = fits_estimated(Some(need), own_len, &other, b',').unwrap();
        assert!(fits(rows).is_ok());
        let fits = fits_estimated(Some(need - 1), own_len, &other, b',').unwrap();
        assert!(
            fits(rows).is_err(),
            "the wider file's need is not understated"
        );
    }
}

#[cfg(test)]
mod surrogate_tests {
    use super::*;

    /// A JSON slab of strings, spelled as JSON spells them between their
    /// quotes, and each string's field as the reader makes it.
    fn strings(values: &[&str]) -> (Slab, Vec<Field>) {
        let (mut text, mut fields) = (Vec::new(), Vec::new());
        for v in values {
            text.extend_from_slice(b"{\"v\":\"");
            let at = text.len() as u64;
            text.extend_from_slice(v.as_bytes());
            fields.push(field::pack(at, v.len() as u64, v.contains('\\')));
            text.extend_from_slice(b"\"}\n");
        }
        (Slab::owned(text, Dialect::Json), fields)
    }

    /// The reference: the value's code points, a lone surrogate one of them,
    /// read from its decoded bytes; trimmed of white space and lowercased a
    /// character at a time as the options ask, a surrogate left alone.
    fn code_points(slab: &Slab, f: Field, opt: &Options) -> Option<Vec<u32>> {
        let bytes: Vec<u8> = slab.logical(f).collect();
        let mut cps = Vec::new();
        let mut at = 0;
        while at < bytes.len() {
            let b = bytes[at];
            let n = match b {
                0..=0x7F => 1,
                0xC0..=0xDF => 2,
                0xE0..=0xEF => 3,
                _ => 4,
            };
            let mut cp = if n == 1 {
                u32::from(b)
            } else {
                u32::from(b) & (0x7F >> n)
            };
            for &c in &bytes[at + 1..at + n] {
                cp = (cp << 6) | u32::from(c & 0x3F);
            }
            cps.push(cp);
            at += n;
        }
        let space = |cp: &u32| char::from_u32(*cp).is_some_and(char::is_whitespace);
        if opt.trim {
            while cps.first().is_some_and(space) {
                cps.remove(0);
            }
            while cps.last().is_some_and(space) {
                cps.pop();
            }
        }
        if opt.ignore_case {
            cps = cps
                .into_iter()
                .flat_map(|cp| match char::from_u32(cp) {
                    Some(c) => c.to_lowercase().map(u32::from).collect::<Vec<_>>(),
                    None => vec![cp],
                })
                .collect();
        }
        (!cps.is_empty()).then_some(cps)
    }

    /// Two strings are equal under every option exactly where their code
    /// points are, a lone surrogate included, and equal strings hash alike,
    /// on the plain route and on the normalising one. Under `--trim` and
    /// `--ignore-case` every lone surrogate was U+FFFD three times, so
    /// `\ud800` and `\ud801` were one value and one key.
    #[test]
    fn lone_surrogates_are_equal_and_hash_alike_only_where_their_code_points_are() {
        let values = [
            r"\ud800",
            r"\ud801",
            r"\uD800",
            r"\udc00",
            r"\\ud800",
            r"\\uD800",
            r"\\Ud800",
            r"\\\ud800",
            r"\\\\ud800",
            r"\\\\\ud800",
            r"a\\b",
            r"\ud800 ",
            r" \ud800",
            r"x\ud800",
            r"X\ud800",
            r"\ud83d\ude00",
            "\u{1f600}",
            r"\ud800\udc00",
            r"\ud800\\udc00",
            r"\ud800\u0041",
            r"\ud800A",
            r"\u00e9",
            "\u{e9}",
            "\u{c9}",
            r"\ufffd\ufffd\ufffd",
        ];
        let (slab, fields) = strings(&values);
        let k = keyhash::from_seed(1);
        for (trim, ignore_case) in [(false, false), (true, false), (false, true), (true, true)] {
            let mut opt = Options::with_key(["v"]);
            (opt.trim, opt.ignore_case) = (trim, ignore_case);
            let normalise = needs_normalising(&opt);
            let hash = |f| hash_field(&slab, f, &opt, normalise, false, k.start, k.mul);
            for (i, &x) in fields.iter().enumerate() {
                for (j, &y) in fields.iter().enumerate() {
                    let (a, b) = (values[i], values[j]);
                    let want = code_points(&slab, x, &opt) == code_points(&slab, y, &opt);
                    let what = format!("{a:?} and {b:?}, trim {trim}, ignore case {ignore_case}");
                    assert_eq!(same(&slab, x, &slab, y, &opt), want, "{what}");
                    let changed = cell_changed(Typed::Text, &slab, x, &slab, y, &opt);
                    assert_eq!(!changed, want, "{what}");
                    if want {
                        assert_eq!(hash(x), hash(y), "{what}: equal, hashed apart");
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod cell_changed_tests {
    use super::*;

    /// The join's per-cell decision, spelled as `join_row` spells it: its
    /// plain loop (`ctx.plain`) and its other loop, branch for branch. Kept
    /// here rather than shared with `join_row`: a shared function moved
    /// `join_row`'s code and cost a plain NDJSON compare 0.06% more
    /// instructions (cachegrind, one thread).
    fn join_decision(kind: Typed, a: &Slab, x: Field, b: &Slab, y: Field, opt: &Options) -> bool {
        if !needs_normalising(opt) {
            let (xa, yb) = (plain_absent(x), plain_absent(y));
            plain_differs(a, x, xa, b, y, yb)
                && !(kind != Typed::Text && !xa && !yb && same_value(kind, a, x, b, y))
        } else {
            !same_as_written(a, x, b, y) && differs_normalised(kind, a, x, b, y, opt)
        }
    }

    /// A JSON slab of members, each written as JSON writes it, and each one's
    /// field as the reader makes it: a string's between its quotes, escaped
    /// where it holds a backslash; a nested value's escaped; a number as it is.
    fn json(members: &[&str]) -> (Slab, Vec<Field>) {
        let (mut text, mut fields) = (Vec::new(), Vec::new());
        for m in members {
            text.extend_from_slice(b"{\"v\":");
            let at = text.len() as u64;
            text.extend_from_slice(m.as_bytes());
            fields.push(if let Some(s) = m.strip_prefix('"') {
                let inner = &s[..s.len() - 1];
                field::pack(at + 1, inner.len() as u64, inner.contains('\\'))
            } else {
                field::pack(at, m.len() as u64, m.starts_with(['[', '{']))
            });
            text.extend_from_slice(b"}\n");
        }
        (Slab::owned(text, Dialect::Json), fields)
    }

    /// A CSV slab of cells, `true` where the cell is quoted with a doubled
    /// quote in it, and each one's field (between the quotes, for a quoted one).
    fn csv(cells: &[(&[u8], bool)]) -> (Slab, Vec<Field>) {
        let (mut text, mut fields) = (Vec::new(), Vec::new());
        for &(c, quoted) in cells {
            if quoted {
                text.push(b'"');
            }
            fields.push(field::pack(text.len() as u64, c.len() as u64, quoted));
            text.extend_from_slice(c);
            text.extend_from_slice(if quoted {
                b"\",".as_slice()
            } else {
                b",".as_slice()
            });
        }
        (Slab::owned(text, Dialect::Csv), fields)
    }

    /// The cells a changed row lists are the ones the join counted: for every
    /// kind a compared column takes and every option that changes the
    /// decision, on look-alike lone surrogates, numbers and instants equal as
    /// values but not as text, absent and empty cells, an escaped spelling of
    /// plain text, and CSV text cells against nested JSON values.
    #[test]
    fn a_changed_cell_is_one_the_join_counted() {
        let (js, jf) = json(&[
            r#""\ud800""#,
            r#""\ud801""#,
            r#""\\ud800""#,
            r#""\uD800""#,
            r#""x\ud800""#,
            r#""X\ud800""#,
            r#""A""#,
            r#""\u0041""#,
            r#""a""#,
            r#"" a ""#,
            r#""""#,
            r#""1""#,
            r#""1.0""#,
            r#""1e2""#,
            r#""100""#,
            r#""2024-01-01T00:00:00Z""#,
            r#""2024-01-01 00:00:00""#,
            r#""2024-01-01T00:00:00+00:00""#,
            r#""true""#,
            r#""[1,2]""#,
            r#""[\"\\ud800\"]""#,
            "1",
            "1.0",
            "100",
            "true",
            "[1, 2]",
            "[1,2]",
            r#"["\ud800"]"#,
            r#"{"a": 1}"#,
        ]);
        let (cs, cf) = csv(&[
            (b"[1,2]", false),
            (br#"{""a"": 1}"#, true),
            (br#"[""\ud800""]"#, true),
            (b"1", false),
            (b"1.0", false),
            (b"1e2", false),
            (b"A", false),
            (b" a ", false),
            (b"", false),
            (br"\ud800", false),
            (b"\xed\xa0\x80", false),
            (b"2024-01-01", false),
            (b"2024-01-01T00:00:00Z", false),
            (b"true", false),
        ]);
        let mut cells: Vec<(&Slab, Field)> = Vec::new();
        cells.extend(jf.iter().map(|&f| (&js, f)));
        cells.extend(cf.iter().map(|&f| (&cs, f)));
        cells.push((&js, ABSENT));
        cells.push((&cs, ABSENT));
        let shown = |s: &Slab, f: Field| {
            if field::is_real(f) {
                String::from_utf8_lossy(&s.logical(f).collect::<Vec<u8>>()).into_owned()
            } else {
                "(absent)".to_string()
            }
        };
        let options = [
            (false, false, 0.0),
            (true, false, 0.0),
            (false, true, 0.0),
            (true, true, 0.0),
            (false, false, 0.5),
            (true, true, 0.5),
        ];
        for kind in [Typed::Text, Typed::Number, Typed::Instant] {
            for (trim, ignore_case, tolerance) in options {
                let mut opt = Options::with_key(["id"]);
                (opt.trim, opt.ignore_case, opt.tolerance) = (trim, ignore_case, tolerance);
                let (mut differ, mut equal) = (0, 0);
                for &(a, x) in &cells {
                    for &(b, y) in &cells {
                        let want = join_decision(kind, a, x, b, y, &opt);
                        let got = cell_changed(kind, a, x, b, y, &opt);
                        assert_eq!(
                            got,
                            want,
                            "{kind:?}, trim {trim}, ignore case {ignore_case}, tolerance \
                             {tolerance}: {:?} against {:?}",
                            shown(a, x),
                            shown(b, y),
                        );
                        if want {
                            differ += 1;
                        } else {
                            equal += 1;
                        }
                    }
                }
                assert!(
                    differ > 0 && equal > cells.len(),
                    "{kind:?} {differ} {equal}"
                );
            }
        }
    }

    /// A cell decoded into a row's reused buffer is the value `value_checked`
    /// makes of its field, absent where that is `None`: for raw, escaped and
    /// nested JSON, quoted CSV, text that is not UTF-8, spaces, empty and
    /// absent cells, under every option that changes a value. All the cells
    /// go into one buffer, so a cell is also checked not to disturb the ones
    /// before it.
    #[test]
    fn a_cell_in_a_row_buffer_is_its_value() {
        let (js, jf) = json(&[
            r#""\ud800""#,
            r#""\\ud800""#,
            r#""x\ud800""#,
            r#""\u0041""#,
            r#"" A b ""#,
            r#""   ""#,
            r#""""#,
            r#""ÄÖ ß""#,
            "1",
            "[1, 2]",
            r#"{"a": " B "}"#,
        ]);
        let (cs, cf) = csv(&[
            (br#" ""Q"" "#, true),
            (b" a ", false),
            (b"   ", false),
            (b"", false),
            (b"\xed\xa0\x80", false),
            (b"x\xff y", false),
            (b"\xc3\x84Bc", false),
            (b"plain", false),
        ]);
        let mut cells: Vec<(&Slab, Field)> = Vec::new();
        cells.extend(jf.iter().map(|&f| (&js, f)));
        cells.extend(cf.iter().map(|&f| (&cs, f)));
        cells.push((&js, ABSENT));
        cells.push((&cs, ABSENT));
        for (trim, ignore_case, tolerance) in [
            (false, false, 0.0),
            (true, false, 0.0),
            (false, true, 0.0),
            (true, true, 0.0),
            (false, false, 0.5),
        ] {
            let mut opt = Options::with_key(["id"]);
            (opt.trim, opt.ignore_case, opt.tolerance) = (trim, ignore_case, tolerance);
            let mut text = RowText::default();
            let mut want = Vec::new();
            for &(s, f) in &cells {
                text.push(s, f, &opt, "a test cell").unwrap();
                want.push(value_checked(s, f, &opt, "a test cell").unwrap());
            }
            let got: Vec<Option<&str>> = text.cells(0, cells.len()).collect();
            let want: Vec<Option<&str>> = want.iter().map(Option::as_deref).collect();
            assert_eq!(got, want, "trim {trim}, ignore case {ignore_case}");
            assert!(got.iter().any(Option::is_none) && got.iter().any(Option::is_some));
        }
    }
}

#[cfg(test)]
mod append_tests {
    use super::*;

    /// The sweep's chunks land after what the list already holds, in order,
    /// each copied by a thread of its own into room reserved beforehand. Every
    /// slot below the new length has to be written before `set_len` takes it
    /// in; Miri reports a read of one that was not.
    #[test]
    fn chunks_appended_in_parallel_follow_in_order() {
        let mut out: Vec<u64> = vec![1, 2, 3];
        let parts: Vec<Vec<u64>> =
            vec![(10..15).collect(), Vec::new(), (20..23).collect(), vec![30]];
        let want: Vec<u64> = out.iter().chain(parts.iter().flatten()).copied().collect();
        out.reserve_exact(want.len() - out.len());
        append_in_parallel(&mut out, parts).unwrap();
        assert_eq!(out, want);

        // No room for them: refused, and the list is as it was.
        let mut full = vec![7u32];
        let room = full.capacity() - full.len();
        assert!(append_in_parallel(&mut full, vec![vec![0; room], vec![1]]).is_err());
        assert_eq!(full, [7]);
    }
}

#[cfg(test)]
mod presize_tests {
    use super::*;

    /// Parts as `many::placed` joins them: the first keeps its header, every
    /// later one has it blanked to as many newlines, then its rows, each 180
    /// bytes and a newline. The bytes, and how many lines in them hold
    /// something.
    fn joined(rows_per_part: &[usize]) -> (Vec<u8>, usize) {
        let header = format!("{}\n", "h".repeat(240));
        let row = format!("{}\n", "r".repeat(180));
        let mut data = header.clone().into_bytes();
        for (i, &k) in rows_per_part.iter().enumerate() {
            if i > 0 {
                data.extend(std::iter::repeat_n(b'\n', header.len()));
            }
            for _ in 0..k {
                data.extend_from_slice(row.as_bytes());
            }
        }
        (data, 1 + rows_per_part.iter().sum::<usize>())
    }

    fn estimate(data: &[u8]) -> usize {
        chunk_rows_estimate(data, 0, data.len())
    }

    /// A directory's blanked headers are empty lines, not rows: where small
    /// parts crowded the sample, counting them sized a chunk at a hundred
    /// times its rows. Here the first 250 of 500 parts are one row each and
    /// the rest eighty; 2,000 parts of ten rows; 399 parts that are only a
    /// header before one of 20,000 rows. The rows are all one size, so the
    /// estimate is at least the rows, and what it has over them is the margin
    /// and the empty lines past the sample.
    #[test]
    fn a_directory_s_blanked_headers_are_not_counted_as_rows() {
        let front: Vec<usize> = (0..500).map(|i| if i < 250 { 1 } else { 80 }).collect();
        let small = vec![10; 2000];
        let headers_first: Vec<usize> =
            (0..400).map(|i| if i < 399 { 0 } else { 20_000 }).collect();
        for (name, parts) in [
            ("front", front),
            ("small", small),
            ("headers first", headers_first),
        ] {
            let (data, rows) = joined(&parts);
            let got = estimate(&data);
            assert!(
                got >= rows && got <= rows + rows / 4,
                "{name}: estimate {got} for {rows} rows in {} bytes",
                data.len()
            );
        }
    }

    /// With no empty line the estimate is the newlines of the first 32 KiB
    /// scaled to the range, as it was; a range of empty lines alone holds no
    /// row; a range shorter than the sample is counted whole.
    #[test]
    fn a_range_without_empty_lines_is_estimated_from_its_first_32_kib() {
        let (data, rows) = joined(&[20_000]);
        let newlines = data[..32 << 10].iter().filter(|&&b| b == b'\n').count();
        let scaled = newlines * data.len() / (32 << 10) + 1;
        assert_eq!(estimate(&data), scaled + scaled / 16 + 1);
        assert!(estimate(&data) >= rows);
        assert_eq!(estimate(&vec![b'\n'; 1 << 20]), 2);
        let (short, rows) = joined(&[3, 0, 2]);
        let whole = rows + 1;
        assert_eq!(estimate(&short), whole + whole / 16 + 1);
    }
}

#[cfg(test)]
mod kept_tests {
    use super::*;

    fn room(left: usize, budget: Option<u64>) -> KeptRoom {
        KeptRoom {
            left: AtomicUsize::new(left),
            budget,
        }
    }

    /// A copy lands at the arena's end with its row, a row without a newline
    /// gets one, the first copy starts the arena at [`KEPT_FIRST`], and a copy
    /// as long as the room the arena has left, its newline one byte past it,
    /// lands whole.
    #[test]
    fn a_copy_finds_room_whatever_the_arena_has_left() {
        let all = room(usize::MAX, None);
        let (mut on, mut arena, mut rows) = (true, Vec::new(), Vec::new());
        Kept::copy(&mut on, &mut arena, &mut rows, 3, b"a,1\n", &all);
        assert!(on);
        assert_eq!(arena.capacity(), KEPT_FIRST);
        Kept::copy(&mut on, &mut arena, &mut rows, 5, b"b,2", &all);
        assert_eq!(
            (&arena[..], &rows[..]),
            (&b"a,1\nb,2\n"[..], &[(3, 0), (5, 4)][..])
        );
        // Exactly as many bytes as the arena has left: one more is needed
        // for the newline.
        let left = arena.capacity() - arena.len();
        let long = vec![b'x'; left];
        Kept::copy(&mut on, &mut arena, &mut rows, 9, &long, &all);
        assert!(on);
        assert_eq!(rows.last(), Some(&(9, 8)));
        assert_eq!(arena.len(), 8 + left + 1);
        assert!(arena.ends_with(b"xx\n"));
        // The rows' own list grows too, one row at a time.
        let had = rows.capacity();
        while rows.len() <= had {
            let row = rows.len() as i32;
            Kept::copy(&mut on, &mut arena, &mut rows, row, b"r\n", &all);
        }
        assert!(on && rows.len() == had + 1);
    }

    /// The copies take only what the share leaves, all parts together: a part
    /// whose growth the share cannot cover stops copying with what it has,
    /// and what it holds stays counted until it is dropped.
    #[test]
    fn the_copies_keep_to_their_share() {
        let first = KEPT_FIRST + 4 * size_of::<(i32, usize)>();
        let share = room(first + 100, None);
        let (mut on, mut arena, mut rows) = (true, Vec::new(), Vec::new());
        Kept::copy(&mut on, &mut arena, &mut rows, 1, b"a,1\n", &share);
        assert!(on);
        assert_eq!(share.left.load(Ordering::Relaxed), 100);
        // A second part finds too little left for its own first arena.
        let (mut on2, mut arena2, mut rows2) = (true, Vec::new(), Vec::new());
        Kept::copy(&mut on2, &mut arena2, &mut rows2, 2, b"b,2\n", &share);
        assert!(!on2 && arena2.capacity() == 0 && rows2.is_empty());
        // The first fills its arena, then cannot double it.
        let fill = vec![b'x'; arena.capacity() - arena.len() - 1];
        Kept::copy(&mut on, &mut arena, &mut rows, 3, &fill, &share);
        assert!(on);
        Kept::copy(&mut on, &mut arena, &mut rows, 4, b"c,3\n", &share);
        assert!(!on);
        assert_eq!(rows, [(1, 0), (3, 4)]);
        assert_eq!(arena.capacity(), KEPT_FIRST);
        assert_eq!(share.left.load(Ordering::Relaxed), 100);
    }

    /// Under a stated budget the process is already past, nothing is copied.
    #[test]
    fn nothing_is_copied_past_a_stated_budget() {
        if crate::memory::data_in_use().is_none() {
            return;
        }
        let past = room(usize::MAX, Some(1));
        let (mut on, mut arena, mut rows) = (true, Vec::new(), Vec::new());
        Kept::copy(&mut on, &mut arena, &mut rows, 1, b"a,1\n", &past);
        assert!(!on && arena.capacity() == 0 && rows.is_empty());
        assert_eq!(past.left.load(Ordering::Relaxed), usize::MAX);
    }
}

#[cfg(test)]
mod sort_tests {
    use super::*;
    use crate::columns::compare_keys;

    /// Distinct keys come out in the order the stable sort gives, whichever
    /// way they are sorted: in order already, in runs, reversed, shuffled.
    #[test]
    fn distinct_rows_sort_as_the_stable_sort_sorts_them() {
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for n in [0, 1, 2, 19, 21, 100, 5000] {
            // In a file's order: runs, k1 to k9, then k10 to k99, ...
            let runs: Vec<Vec<Val>> = (0..n).map(|i| vec![Some(format!("k{i}"))]).collect();
            let mut sorted = runs.clone();
            sorted.sort_by(|x, y| compare_keys(x, y, 1));
            let mut shuffled = sorted.clone();
            for i in (1..shuffled.len()).rev() {
                shuffled.swap(i, (next() % (i as u64 + 1)) as usize);
            }
            let mut reversed = sorted.clone();
            reversed.reverse();
            for rows in [runs, sorted, shuffled, reversed] {
                let mut want = rows.clone();
                want.sort_by(|x, y| compare_keys(x, y, 1));
                let mut got = rows.clone();
                sort_distinct(&mut got, |x, y| compare_keys(x, y, 1));
                assert_eq!(got, want, "{n} rows");
                let mut unstable = rows;
                unstable.sort_unstable_by(|x, y| compare_keys(x, y, 1));
                assert_eq!(unstable, want, "{n} rows, unstable");
            }
        }
    }
}

#[cfg(test)]
mod check_tests {
    use super::*;

    /// Pairs of rows, each with an earlier one, whose stored hashes `same`
    /// calls equal: what the insertion would prove over distinct keys, since
    /// a linear probe from a key's home slot passes every earlier key with
    /// the same home slot.
    fn earlier_equal<K: std::hash::Hash + Eq>(keys: impl Iterator<Item = K>) -> usize {
        let mut seen: HashMap<K, usize> = HashMap::new();
        let mut pairs = 0;
        for k in keys {
            let n = seen.entry(k).or_insert(0);
            pairs += *n;
            *n += 1;
        }
        pairs
    }

    /// Among 400,000 distinct keys about 19 pairs share a 32-bit fold, and
    /// each was a read of both rows back from the file. The check byte lets
    /// through only those whose byte matches too: the insertion proves
    /// exactly the pairs that share fold and byte, and no key is taken for
    /// another.
    #[test]
    fn the_check_byte_spares_the_proofs_of_distinct_keys() {
        let rows = 400_000;
        let mut text = String::from("id,v\n");
        for i in 0..rows {
            text.push_str(&format!("{i},x\n"));
        }
        let dir = std::env::temp_dir().join(format!("compara-check-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.csv");
        std::fs::write(&path, text).unwrap();

        let opt = Options::with_key(["id"]);
        let input = Input::open(&path, &opt).unwrap();
        let id = "id".to_string();
        let side = input.project(&[&id], 1, 1, None).unwrap();
        let (idx, _) = RowIndex::build(&side, 1, &opt, 1, "", None, None, None).unwrap();
        drop(side);
        std::fs::remove_dir_all(&dir).unwrap();

        assert_eq!(idx.rows, rows as i64);
        assert_eq!(idx.dup_keys, 0);
        assert_eq!(idx.first_row.len(), rows);
        let folds = earlier_equal(idx.row_hash.iter().copied());
        let both = earlier_equal(
            idx.row_hash
                .iter()
                .zip(&idx.row_check)
                .map(|(&h, &c)| (h, c)),
        );
        assert_eq!(idx.proofs, both);
        // About nineteen expected: none at all for one hash seed in a hundred
        // million, and all of them matching on the byte too far less often.
        assert!(
            folds > both,
            "{folds} fold collisions, {both} with the byte too"
        );
    }

    /// The planning estimate the budget weighs to count the threads is the
    /// command line's estimate of the same files, on as many threads: so a
    /// budget gives each thread an arena where the command line chose them
    /// so, for two Parquet files, two text files and one of each.
    #[test]
    fn the_plan_is_the_command_line_s_estimate_of_the_same_files() {
        use crate::gendata::{Compression, Format, generate_as};
        let dir = std::env::temp_dir().join(format!("compara-plan-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (pa, pb) = (dir.join("a.parquet"), dir.join("b.parquet"));
        let (ca, cb) = (dir.join("a.csv"), dir.join("b.csv"));
        generate_as(20_000, &pa, &pb, 7, Format::Parquet, Compression::None).unwrap();
        generate_as(20_000, &ca, &cb, 7, Format::Csv, Compression::None).unwrap();
        for (a, b) in [(&pa, &pb), (&ca, &cb), (&pa, &cb), (&ca, &pb)] {
            for (threads, report, export) in [(1, false, false), (4, true, false), (16, true, true)]
            {
                let mut opt = Options::with_key(["account_id", "txn_id"]);
                opt.threads = Some(threads);
                opt.row_lists = report;
                opt.export_dir = export.then(|| dir.join("out").to_string_lossy().into_owned());
                let (x, y) = (Input::open(a, &opt).unwrap(), Input::open(b, &opt).unwrap());
                let outputs = crate::memory::Outputs {
                    report_rows: report.then_some(opt.max_rows as u64),
                    export,
                };
                for engine in [crate::Engine::Auto, crate::Engine::Turbo] {
                    let cli = crate::memory::estimated_need(
                        [&a.to_string_lossy(), &b.to_string_lossy()],
                        engine,
                        threads,
                        outputs,
                    );
                    opt.engine = engine.label().to_string();
                    let case = format!("{} {} at {threads}, {engine}", a.display(), b.display());
                    assert_eq!(Ok(planned([&x, &y], &opt)), cli, "{case}");
                }
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The join's probe: a candidate whose fold matches but whose check byte
    /// does not is passed over without its row being read. The probe is
    /// handed the candidate's own key bytes, so a lookup that read the row
    /// would prove it the same key; only the byte keeps it out.
    #[test]
    fn the_probe_passes_over_a_fold_match_whose_byte_differs() {
        let mut text = String::from("id,v\n");
        for i in 0..1000 {
            text.push_str(&format!("{i},x\n"));
        }
        let dir = std::env::temp_dir().join(format!("compara-probe-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.csv");
        std::fs::write(&path, text).unwrap();

        let opt = Options::with_key(["id"]);
        let input = Input::open(&path, &opt).unwrap();
        let id = "id".to_string();
        let side = input.project(&[&id], 1, 1, None).unwrap();
        let (idx, _) = RowIndex::build(&side, 1, &opt, 1, "", None, None, None).unwrap();
        let mut probe = vec![ABSENT; side.width];
        let mut fields = vec![ABSENT; side.width];
        for row in [0usize, 7, 500, 999] {
            let (hash, check) = (idx.row_hash[row], idx.row_check[row]);
            let key = row.to_string();
            let span = || {
                Some(Proof::Csv {
                    bytes: key.as_bytes(),
                    delimiter: b',',
                })
            };
            let found = idx.lookup(
                &side,
                &side.slab,
                None,
                hash,
                check,
                1,
                &opt,
                span(),
                &mut probe,
            );
            assert_eq!(found, Some((row as i32, true)), "row {row}, its own byte");
            for other in [check ^ 1, check ^ 0x80, !check] {
                let found = idx.lookup(
                    &side,
                    &side.slab,
                    None,
                    hash,
                    other,
                    1,
                    &opt,
                    span(),
                    &mut probe,
                );
                assert_eq!(found, None, "row {row}, byte {other:#04x} for {check:#04x}");
                // Unproven, and with the fields to compare: still passed over.
                assert_eq!(
                    idx.lookup(
                        &side, &side.slab, None, hash, other, 1, &opt, None, &mut probe
                    ),
                    None
                );
                side.fields_at(idx.row_at.get(row), &mut fields);
                assert_eq!(
                    idx.lookup(
                        &side,
                        &side.slab,
                        Some(&fields),
                        hash,
                        other,
                        1,
                        &opt,
                        None,
                        &mut probe
                    ),
                    None
                );
            }
        }
        drop(side);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_check_byte_is_the_full_hash_s_top_byte() {
        let h = 0xA5_00_00_00_12_34_56_78u64;
        assert_eq!(check_of(h), 0xA5);
        assert_eq!(fold(h), 0xA500_0000 ^ 0x1234_5678);
        // The same fold with another high half: the byte tells them apart.
        let g = h ^ 0xFF00_0000_FF00_0000;
        assert_eq!(fold(g), fold(h));
        assert_ne!(check_of(g), check_of(h));
    }
}

#[cfg(test)]
mod dup_tests {
    use super::*;

    /// Keys of one to five cells, short, long and absent: what is counted is
    /// never under what is held, nor over it by more than the text's first
    /// room.
    #[test]
    fn repeated_keys_are_counted_at_the_room_they_take() {
        for cells in 1..=5 {
            for length in [0, 3, 200, 9_000] {
                let mut keys = DupKeys::new(cells);
                let text = "k".repeat(length);
                for i in 0..3_000u32 {
                    let cell = |c| (c + i as usize % 3 != 1).then_some(text.as_str());
                    keys.push(i, (0..cells).map(cell), None).unwrap();
                    let held = (keys.values.held() + keys.at.capacity() * 4) as u64;
                    let counted = keys.count.held();
                    let case = format!("{cells} cells of {length}, {i}");
                    assert!(counted >= held, "{case}: {held} held, {counted} counted");
                    assert!(counted <= held + (32 << 10), "{case}: {held}, {counted}");
                }
            }
        }
    }

    /// Keys past the room they have are counted as if they were held, and the
    /// section made without them is the one made of them.
    #[test]
    fn keys_not_held_are_counted_and_read_again() {
        let mut text = String::from("id,v\n");
        for i in 0..5_000u32 {
            text.push_str(&format!("{:05},x\n", i * 7 % 2_000));
        }
        let (dir, mut side) = stream_tests::side_of(&text, "dups");
        let mut opt = Options::with_key(["id"]);
        opt.row_lists = true;
        opt.max_rows = 100;
        let index = |side: &Side| {
            let (mut built, _) = RowIndex::build(side, 1, &opt, 1, "", None, None, None).unwrap();
            let keys = std::mem::take(&mut built.dups);
            (built, keys)
        };
        let (idx, all) = index(&side);
        assert_eq!((all.at.len(), all.over), (2_000, false));
        side.dups = Some(Arc::new(DupRoom {
            most: 40 << 10,
            held: AtomicU64::new(0),
        }));
        let (_, none) = index(&side);
        assert_eq!((none.at.len(), none.over), (0, true));
        assert_eq!(none.count.held(), all.count.held());
        let of = |keys| duplicate_section(&side, &idx, keys, &opt).unwrap();
        let (want, got) = (of(all), of(none));
        assert_eq!((want.rows.len(), want.truncated), (100, true));
        assert_eq!(want.rows, got.rows);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[cfg(test)]
mod stream_tests {
    use super::*;

    /// `text` written to a file of its own, opened and projected on `id`.
    pub(super) fn side_of(text: &str, name: &str) -> (std::path::PathBuf, Side) {
        let dir =
            std::env::temp_dir().join(format!("compara-stream-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.csv");
        std::fs::write(&path, text).unwrap();
        let opt = Options::with_key(["id"]);
        let input = Input::open(&path, &opt).unwrap();
        let (id, v) = ("id".to_string(), "v".to_string());
        (dir, input.project(&[&id, &v], 1, 3, None).unwrap())
    }

    /// A field whose chunk [`panic_at`] panics on.
    const PANICS: &str = "a sweep that panics";

    /// Stands for a fault in the sweep of the chunk that has [`PANICS`].
    pub(super) fn panic_at(chunk: &[u8]) {
        let found = chunk
            .windows(PANICS.len())
            .any(|at| at == PANICS.as_bytes());
        assert!(!found, "{PANICS}, for a test");
    }

    /// What the join and the duplicate sections read of an index.
    fn same_index(streamed: &RowIndex, built: &RowIndex) {
        assert_eq!(streamed.rows, built.rows);
        assert_eq!(streamed.row_at, built.row_at);
        assert_eq!(streamed.row_hash, built.row_hash);
        assert_eq!(streamed.row_check, built.row_check);
        assert_eq!(streamed.first_row, built.first_row);
        assert_eq!(streamed.occurrences, built.occurrences);
        assert_eq!(streamed.dup_keys, built.dup_keys);
        assert_eq!(streamed.dup_rows, built.dup_rows);
        assert_eq!(streamed.dups.at, built.dups.at);
        for i in 0..built.dups.at.len() {
            assert_eq!(streamed.dups.values.row(i), built.dups.values.row(i));
        }
        // Every key is found where `build` put it.
        for (pos, &row) in built.first_row.iter().enumerate() {
            let hash = streamed.row_hash[row as usize];
            let mut slot = streamed.slot(hash);
            loop {
                let word = streamed.table[slot];
                assert_ne!(word, EMPTY_SLOT, "key {pos} not in the streamed table");
                if streamed.tag_is(word, hash) && streamed.pos_of(word) == pos {
                    break;
                }
                slot = streamed.next(slot);
            }
        }
    }

    /// Chunks of a few hundred bytes over 40,000 rows, a tenth of whose keys
    /// repeat, on three workers: the index the insertion builds behind the
    /// sweep is the one `build` builds after it, row for row and key for key.
    #[test]
    fn the_trailing_insertion_builds_the_index_build_does() {
        let mut text = String::from("id,v\n");
        for i in 0..40_000u32 {
            let id = if i % 10 == 3 { i / 7 } else { i };
            text.push_str(&format!("{id},v{i}\n"));
        }
        let (dir, side) = side_of(&text, "same");
        let mut opt = Options::with_key(["id"]);
        opt.row_lists = true;
        let (built, _) = RowIndex::build(&side, 1, &opt, 3, "", None, None, None).unwrap();
        assert!(built.dup_keys > 0, "the file has repeated keys");
        for chunk in [300, 4096, 65_536] {
            let (streamed, parts) =
                RowIndex::build_streamed(&side, 1, &opt, 3, "", None, None, None, chunk)
                    .unwrap()
                    .expect("no quotes, so every guessed start is a row's");
            assert!(parts.is_empty(), "no join ran");
            same_index(&streamed, &built);
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A worker that panics on an early chunk ends the build with an error,
    /// with a budget and without: under one the chunks after it hold every
    /// turn, and the insertion waited for the missing one for ever.
    #[test]
    fn a_panic_in_the_sweep_is_an_error_not_a_hang() {
        let mut text = String::from("id,v\n");
        for i in 0..20_000u32 {
            let v = if i == 200 { PANICS } else { "y" };
            text.push_str(&format!("{i},{v}\n"));
        }
        for memory in [Some(1 << 30), None] {
            let (dir, side) = side_of(&text, &format!("panics-{}", memory.is_some()));
            let mut opt = Options::with_key(["id"]);
            opt.memory = memory;
            let (send, ended) = std::sync::mpsc::channel();
            // Left behind if it hangs: joined, it would hang the test too.
            std::thread::spawn(move || {
                let built = RowIndex::build_streamed(&side, 1, &opt, 3, "", None, None, None, 1000);
                let _ = send.send(built.map(|_| ()).map_err(|e| e.to_string()));
            });
            let ended = ended
                .recv_timeout(std::time::Duration::from_secs(60))
                .expect("the build ends");
            assert_eq!(ended, Err("a comparison worker panicked".to_string()));
            std::fs::remove_dir_all(&dir).unwrap();
        }
    }

    /// The first chunk's rows are long and the rest short, so the estimate
    /// from it is a tenth of the count: the positions are widened and the
    /// table grown as the rows come, and the index is still `build`'s.
    #[test]
    fn an_estimate_short_of_the_count_widens_the_slots() {
        let mut text = String::from("id,v\n");
        let long = "x".repeat(400);
        for i in 0..50_000u32 {
            let v = if i < 20 { long.as_str() } else { "y" };
            text.push_str(&format!("{i},{v}\n"));
        }
        let (dir, side) = side_of(&text, "short");
        let opt = Options::with_key(["id"]);
        let (built, _) = RowIndex::build(&side, 1, &opt, 2, "", None, None, None).unwrap();
        let (streamed, _) = RowIndex::build_streamed(&side, 1, &opt, 2, "", None, None, None, 8192)
            .unwrap()
            .expect("no quotes");
        // 20 rows in the first 8 KB: an estimate of about 2,500 rows.
        assert!(pos_bits_for(2_600).unwrap() < built.pos_bits);
        assert_eq!(streamed.pos_bits, built.pos_bits);
        same_index(&streamed, &built);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A quoted field across lines puts a guessed start inside a row: the
    /// streamed build says so rather than index half rows, and `build`,
    /// which counts the quotes, indexes the file.
    #[test]
    fn a_guess_inside_a_quoted_field_is_left_to_build() {
        let mut text = String::from("id,v\n");
        for i in 0..20_000u32 {
            text.push_str(&format!("{i},\"line one\nline two {i}\"\n"));
        }
        let (dir, side) = side_of(&text, "quoted");
        let opt = Options::with_key(["id"]);
        let streamed =
            RowIndex::build_streamed(&side, 1, &opt, 3, "", None, None, None, 1000).unwrap();
        assert!(streamed.is_none(), "a chunk began inside a quoted field");
        let (built, _) = RowIndex::build_trailing(&side, 1, &opt, 3, "", None, None, None).unwrap();
        assert_eq!(built.rows, 20_000);
        assert_eq!(built.dup_keys, 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[cfg(test)]
mod lead_key_tests {
    use super::*;

    /// A key read straight from a row's leading fields is the key the field
    /// walk and the cell checks make of it, row for row: plain fields, and
    /// every kind the straight read hands back to the walk (quoted, empty,
    /// a quote or carriage return inside, bytes past ASCII, a row too short,
    /// the last row with no newline).
    #[test]
    fn a_leading_key_reads_as_the_field_walk_reads_it() {
        let rows = [
            "ACC-00000001,TXN-0000001,x",
            "a,b,c",
            "with space,and!bang\tand tab,v",
            "\"quoted\",k,v",
            "q\"mid,k,v",
            ",empty first,v",
            "empty second,,v",
            "caf\u{e9},k,v",
            "k,\u{2603},v",
            "short",
            "cr,k\r",
            "abcdefgh,ijklmnopqrstuvwxyz0123456789,v",
            "1234567,12345678,v",
            "x,y",
            "last,no newline",
        ];
        let mut text = String::from("id,k2,v\n");
        for r in rows {
            text.push_str(r);
            text.push('\n');
        }
        text.pop();
        let dir = std::env::temp_dir().join(format!("compara-lead-key-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("a.csv");
        std::fs::write(&path, &text).unwrap();
        let opt = Options::with_key(["id", "k2"]);
        let input = Input::open(&path, &opt).unwrap();
        let (id, k2, v) = ("id".to_string(), "k2".to_string(), "v".to_string());
        let mut side = input.project(&[&id, &k2, &v], 2, 1, None).unwrap();
        let Rows::Text { lead, from, .. } = &side.rows else {
            panic!("a CSV file is text");
        };
        assert_eq!(*lead, Some(b','));
        let from = *from;
        let data = side.slab.data().to_vec();
        let mut starts = vec![from];
        starts.extend(
            (from..data.len())
                .filter(|&i| data[i] == b'\n')
                .map(|i| i + 1),
        );
        starts.retain(|&s| s < data.len());
        assert_eq!(starts.len(), rows.len());
        let mut straight = Vec::new();
        for &at in &starts {
            let mut out = Vec::new();
            encode_key(&side, at, 2, &opt, &mut out).unwrap();
            straight.push(out);
        }
        let taken = starts
            .iter()
            .filter(|&&at| field::plain_leading_fields(&data, at, b',', &mut [0; 2]))
            .count();
        assert_eq!(taken, 6, "rows read straight");
        if let Rows::Text { lead, .. } = &mut side.rows {
            *lead = None;
        }
        for (&at, want) in starts.iter().zip(&straight) {
            let mut out = Vec::new();
            encode_key(&side, at, 2, &opt, &mut out).unwrap();
            assert_eq!(&out, want, "row at {at}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[cfg(test)]
mod reckoned_tests {
    use super::*;

    /// `text` as an input, from a file named `name`.
    fn input(name: &str, text: &str) -> Input {
        let dir = std::env::temp_dir().join(format!("compara-reckoned-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join(name);
        std::fs::write(&path, text).unwrap();
        let input = Input::open(&path, &Options::with_key(["id"])).unwrap();
        std::fs::remove_file(&path).unwrap();
        input
    }

    /// What a sample takes the rows of a file of `text` for, its cells of
    /// `names`, reading `reach` bytes past its windows.
    fn reckoned(name: &str, text: &str, names: &[&str], reach: usize) -> Reckoned {
        let input = input(name, text);
        let names: Vec<String> = names.iter().map(|n| n.to_string()).collect();
        let wanted: Vec<&String> = names.iter().collect();
        let of = sample_rows(&input, &wanted, BUDGET_WINDOWS, BUDGET_WINDOW, reach);
        of.unwrap().expect("a row read")
    }

    /// Rows far longer than the windows a budget is weighed by are read
    /// whole, as many as `reach` has room for, quoted ones and JSON's too, and
    /// a column that is not compared does not count.
    #[test]
    fn rows_longer_than_a_window_are_reckoned_at_their_length() {
        let cell = "a, \"\"".repeat(40_000);
        let rows = |row: &dyn Fn(usize) -> String| (10..310).map(row).collect::<String>();
        let csv = String::from("id,v,w\n") + &rows(&|i| format!("9{i},\"{cell}\",xyz\n"));
        let json = rows(&|i| {
            let cell = cell.replace("\"\"", "\\\"");
            format!("{{\"id\":\"9{i:02}\",\"v\":\"{cell}\",\"w\":\"xyz\"}}\n")
        });
        for (name, text, cell) in [("a.csv", csv, 200_000), ("a.ndjson", json, 200_000)] {
            let row = (text.len() as u64).div_ceil(300);
            for (names, cells) in [(&["id", "v"][..], cell + 3), (&["id", "w"], 6)] {
                let of = reckoned(name, &text, names, REACH);
                assert_eq!(of.few, 3, "{name} {names:?}");
                let read = [of.cells, of.longest_cells, of.longest];
                for (read, want) in read.into_iter().zip([cells, cells, row]) {
                    assert!(read.abs_diff(want) <= 6, "{name} {names:?}: {read}, {want}");
                }
            }
        }
    }

    /// One row in a hundred is a hundred times longer than the rest: it is the
    /// longest of the few that differ only where they are enough to have it.
    #[test]
    fn the_longest_of_few_rows_is_the_one_they_are_likely_to_have() {
        let text = |rows: usize| {
            let row =
                |i: usize| format!("{i},{}\n", "x".repeat(if i % 100 == 50 { 200 } else { 2 }));
            String::from("id,v\n") + &(1_000..1_000 + rows).map(row).collect::<String>()
        };
        let few = reckoned("few.csv", &text(400), &["id", "v"], 0);
        assert_eq!((few.few, few.longest_cells, few.longest), (4, 6, 8));
        assert_eq!(few.cells, 8);
        let many = reckoned("many.csv", &text(8_000), &["id", "v"], 0);
        assert_eq!((many.few, many.longest_cells, many.longest), (80, 6, 8));
    }

    /// A file of many short rows against one of a few long ones, each 2 MB: the
    /// changed rows a report lists are a hundredth of the two files' text, not
    /// the many of one at the length of the other.
    #[test]
    fn a_pair_of_unlike_files_is_reckoned_at_a_hundredth_of_its_text() {
        let text = |rows: usize, long: usize| {
            let row = |i: usize| format!("{i},{}\n", "x".repeat(long));
            String::from("id,v\n") + &(100_000..100_000 + rows).map(row).collect::<String>()
        };
        let (short, long) = (text(20_000, 92), text(20, 100_000));
        let (a, b) = (input("short.csv", &short), input("long.csv", &long));
        let opt = Options {
            row_lists: true,
            ..Options::with_key(["id"])
        };
        let names = ["id", "v"].map(String::from);
        let unread = unread_rows([&a, &b], &[&names[0], &names[1]], &opt).unwrap();
        let list = unread.expect("a report's rows").few[0].1[0];
        assert_eq!((list.rows, list.longest), (200, 100_006 + 98 + 48));
        let hundredth = 20_000 + 100_006;
        assert!(
            (hundredth..hundredth + 200 * 60).contains(&(list.rows * list.row)),
            "{list:?}"
        );
    }

    /// The text a Parquet file's rows are reckoned at is what they decode to,
    /// a dictionary's entries as often as they are used.
    #[test]
    fn a_parquet_file_s_text_counts_a_dictionary_s_entries_as_used() {
        use crate::gendata::{Compression, Format, generate_as};
        let dir = std::env::temp_dir().join(format!("compara-pq-text-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (a, b) = (dir.join("a.parquet"), dir.join("b.parquet"));
        generate_as(5_000, &a, &b, 7, Format::Parquet, Compression::None).unwrap();
        let input = Input::open(&a, &Options::with_key(["account_id"])).unwrap();
        let Input::Parquet { reader, header } = &input else {
            panic!("a Parquet file");
        };
        let places: Vec<_> = (0..header.len()).map(Some).collect();
        let (reckoned, once) = (
            reader.text(&places, 0),
            reader.need(&places, 0).unwrap().held,
        );
        let names: Vec<_> = header.iter().map(|name| Some(name.as_str())).collect();
        let (fields, _) = reader.project(&names, 1, usize::MAX, None).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
        let words = (fields.len() * size_of::<Field>()) as u64;
        let real = fields.iter().filter(|&&f| field::is_real(f));
        let text = real.map(|&f| field::len_of(f) as u64).sum::<u64>();
        assert!(
            once - words < text * 9 / 10,
            "no dictionary: {once}, {text}"
        );
        assert!(
            (text * 9 / 10..text * 3 / 2).contains(&reckoned),
            "{reckoned} reckoned, {text} decoded"
        );
    }

    /// A refusal's budget gives a text file's index what it asked for, a
    /// megabyte less does not, and a larger one never gives it less.
    #[test]
    fn a_budget_named_for_an_index_gives_it_that() {
        for threads in [0, 1, 16] {
            for (from, first, then) in [(5, 0, 0), (300, 2, 0), (300, 2, 400), (40, 9, 24)] {
                let spare = Spare {
                    from: (from << 20) + 12_345,
                    first: first << 20,
                    then: then << 20,
                    threads,
                    // Every budget here gives each thread an arena, or none does.
                    plan: if from == 40 { u64::MAX } else { 0 },
                };
                for more in [1, 1_700, 1 << 20, (2 << 20) + 1, 50 << 20] {
                    let named = spare.budget(more);
                    assert!(spare.share(named) >= more, "{spare:?} {more} {named}");
                    assert!(spare.share(named - (1 << 20)) < more, "{spare:?} {more}");
                }
                let shares = (0..900).map(|mb| spare.share(mb << 20));
                assert!(shares.is_sorted(), "{spare:?}");
            }
        }
    }

    /// A Parquet file's decode and the index of the text file beside it are
    /// refused together what a budget leaves the two, whichever is counted
    /// first.
    #[test]
    fn a_decode_and_an_index_share_what_is_left() {
        // Rows that need `more` than an index planned for none.
        let rows = 10_000;
        let more = index_bytes(rows as u64, 4) - index_bytes(0, 4);
        let budget = 100 << 20;
        let made = |shared: Arc<Shared>| {
            let room = Room {
                most: (50 << 20) + more,
                later: 0,
                text: Vec::new(),
                budget,
                least: 1,
                smaller: None,
                flag: true,
                shared: Some(shared.clone()),
            };
            let text = TextRoom {
                rows: 0,
                planned: index_bytes(0, 4),
                spare: Spare {
                    from: 0,
                    first: more,
                    then: 0,
                    threads: 0,
                    plan: 0,
                },
                budget,
                flag: true,
                decode: Some((room.most, shared)),
            };
            (room, text)
        };
        for (decoded, fits) in [(50 << 20, true), ((50 << 20) + 1, false)] {
            for text_first in [false, true] {
                let (room, text) = made(Arc::new(Shared::default()));
                let index = || text.check("b.csv", rows, 4).is_ok();
                let before = !text_first || index();
                let decode = room.check("a.parquet", decoded, 0).is_ok();
                let both = before && decode && (text_first || index());
                assert_eq!(both, fits, "{decoded}, text first {text_first}");
                // An index past its share is refused alone.
                let (room, mut text) = made(Arc::new(Shared::default()));
                (text.spare.first, text.spare.then) = (more - 1, budget);
                assert!(text.check("b.csv", rows, 4).is_err());
                assert!(room.check("a.parquet", room.most, 0).is_ok());
            }
        }
    }
}
