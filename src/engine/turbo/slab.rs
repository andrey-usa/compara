//! The bytes a field points into, and the one route every comparison reads them
//! through.
//!
//! A field is an offset and a length, so something has to say what those address
//! and how the bytes are escaped. For CSV and JSON that is the mapped file; for
//! Parquet it is an arena of decoded values, which is the same thing to everyone
//! downstream. The escape rule rides along because it follows the format: CSV
//! doubles a quote, JSON puts a backslash in front of one, and a decoded Parquet
//! value is already literal.
//!
//! Hashing, equality and decoding all read a field through [`Slab::logical`], so
//! they cannot come to different conclusions about the same value — the property
//! whose absence produced two silently wrong answers in the Java port.

use std::fmt::Write as _;
use std::fs::File;
use std::path::Path;

use memmap2::Mmap;

use super::field::{Field, is_escaped, is_real, len_of, offset_of};
use crate::error::{Error, Result};

/// Which escape rule the bytes behind a field follow.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Dialect {
    /// A doubled quote is one quote.
    Csv,
    /// A backslash escape, `\uXXXX` included.
    Json,
    /// The bytes are the value: nothing to undo. Parquet decodes to this.
    Raw,
}

/// Where the bytes came from. A mapping is paged in on demand and evictable; an
/// arena is what a columnar format leaves behind once its pages are decoded.
enum Bytes {
    // The fuzzer's `map` reads every file into an owned buffer.
    #[cfg_attr(fuzzing, allow(dead_code))]
    Mapped {
        _file: File,
        map: Mmap,
    },
    Owned(Vec<u8>),
    /// Bytes that end where an unreadable page begins: a scan that reads past
    /// the slab's end faults in a test instead of reading on unseen.
    #[cfg(test)]
    Guarded(crate::guarded::Guarded),
}

pub(super) struct Slab {
    bytes: Bytes,
    dialect: Dialect,
    /// Where the data starts: past a UTF-8 byte order mark, which is not part
    /// of the first header name (or of the first JSON object).
    start: usize,
    /// Whether `release` lets go of pages; see `release_as_read`.
    releasing: bool,
    /// The run compares this file with one of the other kind, JSON with CSV
    /// or Parquet, so a text cell that holds one JSON object or array is
    /// hashed as that value; see [`text_as_json`].
    json_text: bool,
}

const BOM: &[u8] = b"\xEF\xBB\xBF";

/// The unit [`Slab::release`] rounds to. Where the kernel's pages are larger
/// it rounds the start down to one of its own, which can release a few bytes
/// before `from`: they are faulted back in by whatever reads them next.
/// Linux only, as the release is.
#[cfg(target_os = "linux")]
const PAGE: usize = 4096;

impl Slab {
    /// The fuzzer's [`Slab::map`]: the bytes copied into an allocation of
    /// exactly their length. A mapping ends at a page boundary, so a scan that
    /// reads a few bytes past the file's end reads the zeroes left in its last
    /// page, which AddressSanitizer does not watch; past an allocation it
    /// reports the read.
    #[cfg(fuzzing)]
    pub(super) fn map(path: &Path) -> Result<Self> {
        use std::io::Read as _;
        let cannot = |e: std::io::Error| Error::new(format!("cannot read {}: {e}", path.display()));
        let mut read = Vec::new();
        (&crate::source::open_input(path).map_err(cannot)?)
            .read_to_end(&mut read)
            .map_err(cannot)?;
        let start = if read.starts_with(BOM) { BOM.len() } else { 0 };
        Ok(Slab::owned(read[start..].to_vec(), Dialect::Csv))
    }

    /// Maps a file read-only, with a hint that it will be read front to back.
    #[cfg(not(fuzzing))]
    pub(super) fn map(path: &Path) -> Result<Self> {
        let file = crate::source::open_input(path)
            .map_err(|e| Error::new(format!("cannot read {}: {e}", path.display())))?;
        // Safety: the file is opened read-only and not modified while mapped.
        // A concurrent truncation would be a torn read, which is the documented
        // hazard of every mapping engine here and of DuckDB's reader too.
        let map = unsafe { Mmap::map(&file) }
            .map_err(|e| Error::new(format!("cannot map {}: {e}", path.display())))?;
        // Unix only: memmap2 gates `Advice` and `advise` behind `#[cfg(unix)]`,
        // because it is `madvise` underneath and Windows has no equivalent worth
        // wrapping. The hint is an optimisation the kernel may ignore anyway, so
        // its absence costs nothing but readahead on a platform that does its
        // own. Without the gate this port does not compile on Windows at all.
        #[cfg(unix)]
        let _ = map.advise(memmap2::Advice::Sequential);
        let start = if map.starts_with(BOM) { BOM.len() } else { 0 };
        Ok(Slab {
            bytes: Bytes::Mapped { _file: file, map },
            dialect: Dialect::Csv,
            start,
            releasing: false,
            json_text: false,
        })
    }

    /// Asks for `len` bytes at `from` to be read in, and returns without
    /// waiting for them. A hint only: bytes already in memory, and bytes not
    /// mapped from a file, make it a no-op.
    pub(super) fn will_need(&self, from: usize, len: usize) {
        #[cfg(unix)]
        if let Bytes::Mapped { map, .. } = &self.bytes {
            let from = (from + self.start).min(map.len());
            let len = len.min(map.len() - from);
            if len > 0 {
                let _ = map.advise_range(memmap2::Advice::WillNeed, from, len);
            }
        }
        #[cfg(not(unix))]
        let _ = (from, len);
    }

    /// How many of `samples` pages, spread evenly over the mapped file, are in
    /// the page cache now (mincore), and how many were asked about: whether a
    /// pass over the file will wait on the disk. `None` for bytes not mapped
    /// from a file, and where the kernel cannot be asked (not Linux).
    ///
    /// A sample and not every page: mincore over a whole 1.8 GB file looks up
    /// 450,000 pages, where 64 lookups cost microseconds and still tell a
    /// file in memory from one that is not.
    pub(super) fn resident_pages(&self, samples: usize) -> Option<(usize, usize)> {
        #[cfg(target_os = "linux")]
        if let Bytes::Mapped { map, .. } = &self.bytes {
            // Safety: sysconf reads a constant of the system.
            let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
            let page = usize::try_from(page).ok().filter(|&p| p > 0)?;
            let pages = map.len().div_ceil(page);
            let asked = samples.min(pages);
            let mut have = 0;
            for i in 0..asked {
                let at = pages * i / asked * page;
                let mut vec = 0u8;
                // Safety: `at` is a multiple of the page size inside the
                // mapping, which starts on a page (mmap), and one byte is
                // asked about, so the kernel writes the one byte `vec` holds.
                // mincore only reports; it changes nothing in the mapping.
                let ok = unsafe {
                    libc::mincore(map.as_ptr().add(at) as *mut libc::c_void, 1, &mut vec)
                } == 0;
                if !ok {
                    return None;
                }
                have += usize::from(vec & 1);
            }
            return Some((have, asked));
        }
        let _ = samples;
        None
    }

    /// Has `release` let go of what it is given from here on: for a pair read
    /// past the memory it has, where the text engine joins inside A's sweep.
    ///
    /// A mapped file's pages count as this process's for as long as it maps
    /// them, though the kernel keeps them in its page cache either way. Under
    /// a container's limit that costs twice: reclaiming a page some process
    /// still maps means finding and unmapping it first, so with both files
    /// mapped whole the kernel works hardest on the pages it should give up
    /// most easily -- the ones the sweep has finished with. Released, they are
    /// plain page cache, the cheapest memory to take back. On a 10M-row pair
    /// in a 1 GB or 768 MB cgroup that took a few per cent to a tenth off the
    /// run.
    ///
    /// Where both files fit, the pages are left mapped: there releasing them
    /// only to fault them back in costs the run time. It would cut peak RSS
    /// (411 to about 125 MB on 1M rows) by more than it costs anywhere else,
    /// but measured whole it cost over a tenth of the wall time at 10M rows:
    /// the sweep's pages are read again by the join, and the insertion's and
    /// the join's proofs of a matching 32-bit hash read scattered rows, each
    /// of which maps back a folio of up to a few hundred kilobytes.
    ///
    /// Linux only: elsewhere `MADV_DONTNEED` is a hint about what to evict,
    /// not a release. Not for bytes this process built: there is nothing to
    /// fault them back in from.
    pub(super) fn release_as_read(&mut self) {
        self.releasing = cfg!(target_os = "linux") && matches!(self.bytes, Bytes::Mapped { .. });
    }

    /// Whether `release` lets go of pages.
    pub(super) fn releasing(&self) -> bool {
        self.releasing
    }

    /// Takes the whole pages inside `from..to` of the data out of this
    /// process, if `release_as_read` asked for that, and returns where the
    /// next range to release should start: `to` less the part page it leaves
    /// mapped (`to` itself when it releases nothing).
    ///
    /// Released pages stay in the page cache, and the next read of one maps
    /// it again: a minor fault, or a disk read if memory ran short in between,
    /// as it could have anyway. So a release changes what a later read costs,
    /// never what it reads.
    pub(super) fn release(&self, from: usize, to: usize) -> usize {
        if !self.releasing {
            return to;
        }
        #[cfg(target_os = "linux")]
        if let Bytes::Mapped { map, .. } = &self.bytes {
            let lo = (from + self.start).next_multiple_of(PAGE);
            let hi = (to + self.start).min(map.len()) & !(PAGE - 1);
            if hi > lo {
                // Safety: the mapping is shared and read-only (`Mmap::map`),
                // of a file opened read-only and not modified while mapped (see
                // `map`). Dropping its page table entries leaves the bytes in
                // the file and the page cache, and any later read of the range
                // faults the same bytes back in, so no slice into the mapping
                // ever sees different contents. (On a private mapping with
                // pages written to it would not hold: those pages would be
                // lost. This one has none.)
                let _ = unsafe {
                    map.unchecked_advise_range(memmap2::UncheckedAdvice::DontNeed, lo, hi - lo)
                };
            }
            return hi.max(from + self.start) - self.start;
        }
        let _ = from;
        to
    }

    /// Releases every whole page of the data: for a phase that reads it back
    /// at random, a few rows at a time.
    pub(super) fn release_all(&self) {
        self.release(0, self.data().len());
    }

    /// A slab over bytes this process built: the Parquet reader's arena.
    pub(super) fn owned(data: Vec<u8>, dialect: Dialect) -> Self {
        Slab {
            bytes: Bytes::Owned(data),
            dialect,
            start: 0,
            releasing: false,
            json_text: false,
        }
    }

    /// A slab over `data` laid against an unreadable page at its end
    /// ([`crate::guarded::Guarded::ending`]).
    #[cfg(test)]
    pub(super) fn guarded(data: &[u8], dialect: Dialect) -> Self {
        Slab {
            bytes: Bytes::Guarded(crate::guarded::Guarded::ending(data)),
            dialect,
            start: 0,
            releasing: false,
            json_text: false,
        }
    }

    pub(super) fn set_dialect(&mut self, dialect: Dialect) {
        self.dialect = dialect;
    }

    pub(super) fn dialect(&self) -> Dialect {
        self.dialect
    }

    /// Marks the file as compared with one of the other kind; see
    /// [`text_as_json`].
    pub(super) fn set_json_text(&mut self, on: bool) {
        self.json_text = on;
    }

    /// Whether a text cell of this file that holds one JSON object or array
    /// is hashed as that value.
    pub(super) fn json_text(&self) -> bool {
        self.json_text
    }

    /// Whether the field is a JSON object or array, read past its spacing.
    pub(super) fn is_nested(&self, f: Field) -> bool {
        self.mode(f) == Mode::Nested
    }

    pub(super) fn data(&self) -> &[u8] {
        match &self.bytes {
            Bytes::Mapped { map, .. } => &map[self.start..],
            Bytes::Owned(v) => v,
            #[cfg(test)]
            Bytes::Guarded(g) => g,
        }
    }

    /// The field's raw span, still holding whatever escapes it was written with.
    pub(super) fn raw(&self, f: Field) -> &[u8] {
        if !is_real(f) {
            return &[];
        }
        let (at, len) = (offset_of(f), len_of(f));
        &self.data()[at..at + len]
    }

    /// The field's logical bytes: the value, with its escapes undone.
    pub(super) fn logical(&self, f: Field) -> LogicalBytes<'_> {
        LogicalBytes::new(self.raw(f), self.mode(f))
    }

    /// How the field's bytes are read: as they stand, or through its
    /// dialect's escapes, or as a JSON object or array.
    ///
    /// The JSON reader flags a nested value as escaped, because its bytes are
    /// not its value as they stand: its spacing is not part of it. A string
    /// carries the same flag when it holds a backslash, and both may open with
    /// a bracket. What tells them apart is the byte before: a string's field
    /// starts just past its opening quote, and a nested value's at its own
    /// bracket, which follows the colon or a space, never a quote.
    #[inline]
    fn mode(&self, f: Field) -> Mode {
        if !is_real(f) || !is_escaped(f) {
            return Mode::Raw;
        }
        match self.dialect {
            Dialect::Raw => Mode::Raw,
            Dialect::Csv => Mode::Csv,
            Dialect::Json => {
                let (at, data) = (offset_of(f), self.data());
                if matches!(data.get(at), Some(b'{' | b'[')) && at > 0 && data[at - 1] != b'"' {
                    Mode::Nested
                } else {
                    Mode::Json
                }
            }
        }
    }
}

/// How [`LogicalBytes`] reads a field's bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// The bytes are the value.
    Raw,
    /// A quoted CSV field with a doubled quote, or text after its closing one.
    Csv,
    /// A JSON string with a backslash escape.
    Json,
    /// A JSON object or array, read as its text with the spacing between its
    /// tokens dropped and each string spelled one way; see
    /// [`LogicalBytes::next_nested`].
    Nested,
}

/// A field's bytes with its escapes undone, one byte at a time and without
/// allocating. A `\uXXXX` escape decodes to as many as four bytes, which is what
/// the small pending buffer is for.
pub(super) struct LogicalBytes<'a> {
    raw: &'a [u8],
    mode: Mode,
    at: usize,
    /// CSV: the field's closing quote has been passed, and what follows it up
    /// to the delimiter is content as it stands. Nested JSON: inside a string.
    closed: bool,
    /// Nested JSON: the last byte given outside a string.
    last: u8,
    /// Up to six bytes: `\u001f`, the longest spelling a nested string's
    /// character is given.
    pending: [u8; 6],
    pending_len: u8,
    pending_at: u8,
}

/// The characters of a JSON string with its escapes undone, `raw` being its
/// bytes between the quotes: what [`Slab::logical`] reads a string field as,
/// for a string that is not a field. The row parser reads a member name that
/// holds a backslash through this, so it finds the column [`text_of`] named.
pub(super) fn json_string(raw: &[u8]) -> LogicalBytes<'_> {
    LogicalBytes::new(raw, Mode::Json)
}

impl<'a> LogicalBytes<'a> {
    fn new(raw: &'a [u8], mode: Mode) -> Self {
        LogicalBytes {
            raw,
            mode,
            at: 0,
            closed: false,
            last: b'[',
            pending: [0; 6],
            pending_len: 0,
            pending_at: 0,
        }
    }
}

impl LogicalBytes<'_> {
    /// Returns the first of `bytes` and holds the rest.
    fn give(&mut self, bytes: &[u8]) -> u8 {
        self.pending[..bytes.len()].copy_from_slice(bytes);
        self.pending_len = bytes.len() as u8;
        self.pending_at = 1;
        bytes[0]
    }

    /// Encodes one code point, returning its first byte and holding the rest.
    ///
    /// The encoding is done by hand rather than through `char`, which refuses an
    /// unpaired surrogate: a file carrying one is malformed, but the C, C++ and
    /// Zig ports encode it rather than substituting a replacement character, and
    /// two ports that disagree about the bytes of a value would disagree about
    /// its hash.
    fn hold(&mut self, cp: u32) -> u8 {
        let mut buf = [0u8; 4];
        let n = match cp {
            0..=0x7F => {
                buf[0] = cp as u8;
                1
            }
            0x80..=0x7FF => {
                buf[0] = 0xC0 | (cp >> 6) as u8;
                buf[1] = 0x80 | (cp & 0x3F) as u8;
                2
            }
            0x800..=0xFFFF => {
                buf[0] = 0xE0 | (cp >> 12) as u8;
                buf[1] = 0x80 | ((cp >> 6) & 0x3F) as u8;
                buf[2] = 0x80 | (cp & 0x3F) as u8;
                3
            }
            _ => {
                buf[0] = 0xF0 | (cp >> 18) as u8;
                buf[1] = 0x80 | ((cp >> 12) & 0x3F) as u8;
                buf[2] = 0x80 | ((cp >> 6) & 0x3F) as u8;
                buf[3] = 0x80 | (cp & 0x3F) as u8;
                4
            }
        };
        self.give(&buf[..n])
    }
}

impl Iterator for LogicalBytes<'_> {
    type Item = u8;

    fn next(&mut self) -> Option<u8> {
        if self.pending_at < self.pending_len {
            let b = self.pending[self.pending_at as usize];
            self.pending_at += 1;
            return Some(b);
        }
        let b = *self.raw.get(self.at)?;
        self.at += 1;
        match self.mode {
            Mode::Raw => Some(b),
            Mode::Csv => {
                if b != b'"' || self.closed {
                    return Some(b);
                }
                // A quote inside a quoted body is half of a doubled pair, and
                // the second one is dropped.
                if self.raw.get(self.at) == Some(&b'"') {
                    self.at += 1;
                    return Some(b);
                }
                // Or it is the closing quote of a field with text after it
                // (`"ab"cd`, see `text::quoted_with_tail`): the quote goes,
                // and the text is content, its quotes included.
                self.closed = true;
                let b = *self.raw.get(self.at)?;
                self.at += 1;
                Some(b)
            }
            Mode::Nested => self.next_nested(b),
            Mode::Json => {
                if b != b'\\' {
                    return Some(b);
                }
                let Some(&e) = self.raw.get(self.at) else {
                    return Some(b);
                };
                self.at += 1;
                Some(match e {
                    b'n' => b'\n',
                    b't' => b'\t',
                    b'r' => b'\r',
                    b'b' => 0x08,
                    b'f' => 0x0c,
                    b'"' => b'"',
                    b'\\' => b'\\',
                    b'/' => b'/',
                    b'u' => match self.take_escape() {
                        // A code point becomes UTF-8 rather than staying as the
                        // six bytes it was written as: a JSON writer may spell a
                        // character either way, and both spellings have to
                        // compare equal.
                        Some(cp) => self.hold(cp),
                        // Not four hex digits: it was never an escape, so
                        // both bytes are the value.
                        None => self.give(b"\\u"),
                    },
                    // Not an escape this dialect defines: both bytes are content.
                    other => self.give(&[b'\\', other]),
                })
            }
        }
    }
}

impl LogicalBytes<'_> {
    /// One byte of a nested JSON value's text, `b` being the next as written.
    ///
    /// Two writers of the same records space them differently -- `jq .`
    /// indents, `jq -c` and most NDJSON writers leave no space at all -- and
    /// spell a string's characters differently: `\u00e9` or `é`, `\/` or `/`.
    /// RFC 8259 makes the space between tokens insignificant, and a character
    /// is the same character however it is escaped, so neither is a change.
    /// Read as written, the same records pretty and compact differed in every
    /// nested cell. What is left is the order of an object's keys, a repeated
    /// key and the spelling of a number, which stay as written: compara reads
    /// a top-level number as its text too, and a value read in key order has
    /// one hash that does not need the members sorted.
    ///
    /// Outside a string, space is dropped, except one where it parts two runs
    /// of number or literal bytes: `[1 2]` is not JSON, and it is not `[12]`.
    /// Inside one, an escape is undone and the character given in one
    /// spelling: UTF-8, or for the quote, the backslash and the control
    /// characters (which a string cannot hold as they are) a short escape
    /// where JSON has one and `\u00xx` where not. So a quote never stands in a
    /// string as itself, and the text keeps its tokens.
    fn next_nested(&mut self, mut b: u8) -> Option<u8> {
        if self.closed {
            match b {
                b'"' => {
                    self.closed = false;
                    self.last = b;
                }
                b'\\' => return Some(self.nested_escape()),
                _ => {}
            }
            return Some(b);
        }
        if is_space(b) {
            while self.raw.get(self.at).is_some_and(|&c| is_space(c)) {
                self.at += 1;
            }
            let next = *self.raw.get(self.at)?;
            if in_scalar(self.last) && in_scalar(next) {
                self.last = b' ';
                return Some(b' ');
            }
            self.at += 1;
            b = next;
        }
        self.closed = b == b'"';
        self.last = b;
        Some(b)
    }

    /// A nested string's escape, its backslash just read: the character it
    /// stands for, in the one spelling [`Self::next_nested`] gives it.
    fn nested_escape(&mut self) -> u8 {
        let Some(&e) = self.raw.get(self.at) else {
            return b'\\';
        };
        self.at += 1;
        let cp = match e {
            b'"' | b'\\' | b'b' | b'f' | b'n' | b'r' | b't' => return self.give(&[b'\\', e]),
            b'/' => return b'/',
            b'u' => match self.take_escape() {
                Some(cp) => cp,
                None => return self.give(b"\\u"),
            },
            other => return self.give(&[b'\\', other]),
        };
        let short = match cp {
            0x22 => b'"',
            0x5C => b'\\',
            0x08 => b'b',
            0x0C => b'f',
            0x0A => b'n',
            0x0D => b'r',
            0x09 => b't',
            0..=0x1F => {
                const HEX: &[u8; 16] = b"0123456789abcdef";
                let (hi, lo) = (HEX[(cp >> 4) as usize], HEX[(cp & 0xF) as usize]);
                return self.give(&[b'\\', b'u', b'0', b'0', hi, lo]);
            }
            _ => return self.hold(cp),
        };
        self.give(&[b'\\', short])
    }
}

/// JSON's insignificant space.
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | b'\r')
}

/// Whether `b` belongs to a number or a literal: not space, punctuation or a
/// quote.
fn in_scalar(b: u8) -> bool {
    !is_space(b) && !matches!(b, b'{' | b'}' | b'[' | b']' | b',' | b':' | b'"')
}

impl LogicalBytes<'_> {
    /// The code point of the `\u` escape whose digits start at `self.at`, with a
    /// following low surrogate folded in. Leaves `at` past what it consumed.
    fn take_escape(&mut self) -> Option<u32> {
        let hi = self.take_hex4()?;
        if !(0xD800..=0xDBFF).contains(&hi) {
            return Some(hi);
        }
        // A surrogate pair is one code point written as two escapes.
        if self.raw.get(self.at) == Some(&b'\\') && self.raw.get(self.at + 1) == Some(&b'u') {
            let save = self.at;
            self.at += 2;
            match self.take_hex4() {
                Some(lo) if (0xDC00..=0xDFFF).contains(&lo) => {
                    return Some(0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00));
                }
                _ => self.at = save,
            }
        }
        Some(hi)
    }

    fn take_hex4(&mut self) -> Option<u32> {
        let digits = self.raw.get(self.at..self.at + 4)?;
        let mut cp = 0u32;
        for &d in digits {
            cp = cp * 16 + (d as char).to_digit(16)?;
        }
        self.at += 4;
        Some(cp)
    }
}

/// Whether two fields hold the same logical bytes, without decoding either.
pub(super) fn same_bytes(a: &Slab, x: Field, b: &Slab, y: Field) -> bool {
    // Ask the two field words directly rather than building two iterators to ask
    // them. `logical()` already reports a field with no escape as plain, so the
    // memcmp below was always the path a CSV file took -- but reaching it cost
    // two `LogicalBytes` values, each slicing the slab and carrying a four-byte
    // pending buffer, to answer a question two bit tests answer. For a
    // nine-byte field that setup was most of the comparison.
    if !is_escaped(x) && !is_escaped(y) {
        return a.raw(x) == b.raw(y);
    }
    same_escaped(a, x, b, y)
}

/// [`same_bytes`] where a side carries an escape. Out of line so that the
/// plain path, nearly every cell of a CSV file, does not save and restore the
/// registers this one needs: inlined, they cost every call 16 instructions,
/// 0.85% of a turbo compare of the perf gate's 200k-row CSV pair.
#[inline(never)]
fn same_escaped(a: &Slab, x: Field, b: &Slab, y: Field) -> bool {
    let (mx, my) = (a.mode(x), b.mode(y));
    // The same bytes read the same way are the same value, and two nested
    // values a writer spelled alike, as one writer does, are equal without
    // reading them a byte at a time.
    if mx == my && a.raw(x) == b.raw(y) {
        return true;
    }
    if mx == Mode::Nested && my != Mode::Nested && b.dialect != Dialect::Json {
        return nested_and_text(a, x, b, y);
    }
    if my == Mode::Nested && mx != Mode::Nested && a.dialect != Dialect::Json {
        return nested_and_text(b, y, a, x);
    }
    a.logical(x).eq(b.logical(y))
}

/// Whether a nested JSON value, `n` of slab `ns`, is the text cell `t` of a
/// CSV or Parquet file: the text read as JSON where it is one JSON object or
/// array ([`text_as_json`]), as written where it is not.
///
/// A CSV cell or a Parquet string has no type but text, so the JSON that
/// `json.dumps` or a database wrote into one is spaced as its writer spaced
/// it; read as written, `{"a": [1, 2]}` in a CSV cell differed from the same
/// value in an NDJSON file, which is read past its spacing. A JSON string is
/// left alone: its file says it is a string, not an object.
fn nested_and_text(ns: &Slab, n: Field, ts: &Slab, t: Field) -> bool {
    // Text already spelled as the nested value reads is that value, JSON or
    // not (the reading of JSON so spelled is itself), and told without a
    // copy; spaced text is told from it within a few bytes.
    if ns.logical(n).eq(ts.logical(t)) {
        return true;
    }
    let Some(text) = text_of_json(ts, t) else {
        return false;
    };
    match json_text(&text) {
        Some(json) => ns.logical(n).eq(LogicalBytes::new(json, Mode::Nested)),
        None => false,
    }
}

/// A text field's value read as JSON, its spacing dropped and its strings
/// spelled one way as a nested value's are ([`LogicalBytes::next_nested`]),
/// where the value is one JSON object or array and nothing else, space aside.
/// `None` for anything else, a nested field included (its own bytes already
/// read that way).
///
/// Asked only of a run that compares JSON with CSV or Parquet: for a cell
/// against a nested value, and for the hash of every text key cell, so that
/// two cells equal by any route hash alike.
pub(super) fn text_as_json(slab: &Slab, f: Field) -> Option<Vec<u8>> {
    let text = text_of_json(slab, f)?;
    let json = json_text(&text)?;
    let mut out = Vec::with_capacity(json.len());
    out.extend(LogicalBytes::new(json, Mode::Nested));
    Some(out)
}

/// A text field's value, if it may be JSON: its first byte past space a
/// bracket. Borrowed where it has no escape to undo; else decoded into a
/// buffer sized for it, so the copy is made in one allocation.
fn text_of_json(slab: &Slab, f: Field) -> Option<std::borrow::Cow<'_, [u8]>> {
    let mode = slab.mode(f);
    if mode == Mode::Nested || !is_real(f) {
        return None;
    }
    let raw = slab.raw(f);
    if mode == Mode::Raw {
        let first = raw.iter().find(|&&b| !is_space(b));
        return matches!(first, Some(b'{' | b'[')).then_some(raw.into());
    }
    // Most cells are not JSON: told by their first byte before any is copied.
    if !matches!(slab.logical(f).find(|&b| !is_space(b)), Some(b'{' | b'[')) {
        return None;
    }
    let mut text = Vec::with_capacity(raw.len());
    text.extend(slab.logical(f));
    Some(text.into())
}

/// `text` as [`text_as_json`] reads it, for a value already decoded and shown
/// ([`cell_text`]): the normalising route (`--trim`, `--ignore-case`), which
/// compares strings. Read as JSON from the bytes it shows.
pub(super) fn str_as_json(text: &str) -> Option<String> {
    let text = unshown(text);
    let json = json_text(&text)?;
    Some(shown(LogicalBytes::new(json, Mode::Nested).collect()))
}

/// `text` without the space around it, if it is one JSON object or array.
fn json_text(text: &[u8]) -> Option<&[u8]> {
    let from = text.iter().position(|&b| !is_space(b))?;
    let to = text.iter().rposition(|&b| !is_space(b))? + 1;
    let text = &text[from..to];
    (matches!(text[0], b'{' | b'[') && one_json_value(text)).then_some(text)
}

/// Whether `text` is one JSON object or array, by RFC 8259's grammar, with
/// nothing after it; `text` starts with its bracket and ends without space.
///
/// Strict where the nested reading is lenient: a cell is read as JSON only
/// when it is JSON, so text that merely looks like it (`[1 2]`, `{a: 1}`,
/// `["\x"]`) stays as written. Iterative, the open brackets on a stack of
/// their own: a cell's depth is bounded by its length, not by the call stack.
fn one_json_value(text: &[u8]) -> bool {
    #[derive(Clone, Copy, PartialEq)]
    enum Want {
        Value,
        ValueOrClose,
        Name,
        NameOrClose,
        Colon,
        Next,
    }
    let n = text.len();
    let mut open: Vec<u8> = Vec::new();
    let mut want = Want::Value;
    let mut at = 0;
    loop {
        while at < n && is_space(text[at]) {
            at += 1;
        }
        if at == n {
            return open.is_empty() && want == Want::Next;
        }
        let b = text[at];
        match want {
            Want::Value | Want::ValueOrClose => {
                if want == Want::ValueOrClose && b == b']' {
                    open.pop();
                    at += 1;
                    want = Want::Next;
                    continue;
                }
                match b {
                    b'{' => {
                        open.push(b'{');
                        at += 1;
                        want = Want::NameOrClose;
                    }
                    b'[' => {
                        open.push(b'[');
                        at += 1;
                        want = Want::ValueOrClose;
                    }
                    b'"' => match json_string_end(text, at) {
                        Some(end) => {
                            at = end;
                            want = Want::Next;
                        }
                        None => return false,
                    },
                    b'-' | b'0'..=b'9' => match json_number_end(text, at) {
                        Some(end) => {
                            at = end;
                            want = Want::Next;
                        }
                        None => return false,
                    },
                    _ => {
                        let literal: &[u8] = match b {
                            b't' => b"true",
                            b'f' => b"false",
                            b'n' => b"null",
                            _ => return false,
                        };
                        if !text[at..].starts_with(literal) {
                            return false;
                        }
                        at += literal.len();
                        want = Want::Next;
                    }
                }
            }
            Want::Name | Want::NameOrClose => {
                if want == Want::NameOrClose && b == b'}' {
                    open.pop();
                    at += 1;
                    want = Want::Next;
                    continue;
                }
                if b != b'"' {
                    return false;
                }
                match json_string_end(text, at) {
                    Some(end) => {
                        at = end;
                        want = Want::Colon;
                    }
                    None => return false,
                }
            }
            Want::Colon => {
                if b != b':' {
                    return false;
                }
                at += 1;
                want = Want::Value;
            }
            Want::Next => {
                let Some(&top) = open.last() else {
                    // Something after the value.
                    return false;
                };
                at += 1;
                match (b, top) {
                    (b',', b'{') => want = Want::Name,
                    (b',', _) => want = Want::Value,
                    (b'}', b'{') | (b']', b'[') => {
                        open.pop();
                    }
                    _ => return false,
                }
            }
        }
    }
}

/// Past the JSON string whose quote is at `at`: its escapes JSON's own, no
/// control character as itself.
fn json_string_end(text: &[u8], mut at: usize) -> Option<usize> {
    at += 1;
    loop {
        match *text.get(at)? {
            b'"' => return Some(at + 1),
            b'\\' => match *text.get(at + 1)? {
                b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => at += 2,
                b'u' => {
                    let digits = text.get(at + 2..at + 6)?;
                    if !digits.iter().all(u8::is_ascii_hexdigit) {
                        return None;
                    }
                    at += 6;
                }
                _ => return None,
            },
            0..=0x1F => return None,
            _ => at += 1,
        }
    }
}

/// Past the JSON number that starts at `at`: `-`, then `0` or digits not led
/// by one, then a fraction and an exponent, each optional.
fn json_number_end(text: &[u8], mut at: usize) -> Option<usize> {
    let digits = |at: &mut usize| {
        let from = *at;
        while text.get(*at).is_some_and(u8::is_ascii_digit) {
            *at += 1;
        }
        *at > from
    };
    if text.get(at) == Some(&b'-') {
        at += 1;
    }
    match text.get(at) {
        Some(b'0') => at += 1,
        Some(b'1'..=b'9') => {
            digits(&mut at);
        }
        _ => return None,
    }
    if text.get(at) == Some(&b'.') {
        at += 1;
        if !digits(&mut at) {
            return None;
        }
    }
    if matches!(text.get(at), Some(b'e' | b'E')) {
        at += 1;
        if matches!(text.get(at), Some(b'+' | b'-')) {
            at += 1;
        }
        if !digits(&mut at) {
            return None;
        }
    }
    Some(at)
}

/// Decoded bytes as the text the normalising route compares and hashes:
/// UTF-8 as it is, a lone surrogate as the `\uXXXX` escape that names it, and
/// a backslash doubled where it could be read as part of one.
///
/// A JSON escape can name half of a surrogate pair alone, which UTF-8 cannot
/// hold; the decoder keeps it as its three bytes (see [`LogicalBytes::hold`])
/// and compares it so, but as text they were three U+FFFD, the same for every
/// lone surrogate: `"\ud800"` and `"\ud801"`, two different values, were
/// equal under `--trim` or `--ignore-case`, which compare text.
///
/// As its escape, a lone surrogate would be the six characters of a
/// string that holds them as text (`"\\ud800"` in JSON, `\ud800` in a CSV
/// cell), so the text is told from it as JSON tells them apart, by the
/// backslashes before it: a run of them just before a lone surrogate, or
/// before `u` and the four hex digits of one (D800 to DFFF, any case), is
/// doubled. Read back, an odd run there ends in a lone surrogate and an even
/// one is text. Every other backslash is kept as it is. The reading is one to one, so
/// text compared through it is equal only where the bytes are; a nested
/// value is compared through it too, as a string holding the same text is.
/// What the report and the export show is [`as_written`], which doubles no
/// backslash. Any other byte that is not UTF-8 is U+FFFD, as before.
fn shown(bytes: Vec<u8>) -> String {
    match String::from_utf8(bytes) {
        Ok(s) if !backslash_before_surrogate(s.as_bytes()) => s,
        Ok(s) => shown_escaped(s.as_bytes()),
        Err(e) => shown_escaped(e.as_bytes()),
    }
}

/// Whether UTF-8 text has a backslash just before the text of a surrogate,
/// which [`shown`] doubles. UTF-8 holds no lone surrogate, so text without
/// one is shown as it is: a Windows path, a regular expression.
#[inline]
fn backslash_before_surrogate(bytes: &[u8]) -> bool {
    has_backslash(bytes) && surrogate_after_backslash(bytes)
}

/// [`backslash_before_surrogate`] once a backslash is found: out of line, as
/// few values hold one.
#[inline(never)]
fn surrogate_after_backslash(bytes: &[u8]) -> bool {
    (0..bytes.len()).any(|at| bytes[at] == b'\\' && surrogate_text_at(bytes, at + 1))
}

/// Whether `bytes` hold a backslash, a word at a time. Asked of every CSV or
/// Parquet text cell the normalising route reads, most of them a word or two
/// long; `contains` reads them a byte at a time, a compare and a branch a
/// byte, and that way the check cost 3.9% of a `--trim` compare of the perf
/// gate's CSV pair (cachegrind, one thread), about three times this.
#[inline]
fn has_backslash(bytes: &[u8]) -> bool {
    const ONES: u64 = 0x0101_0101_0101_0101;
    // Exact: a byte of `w` is zero only where the byte read was a backslash,
    // and the borrow it starts reaches no byte below it.
    let hit = |w: u64| {
        let w = w ^ (ONES * u64::from(b'\\'));
        w.wrapping_sub(ONES) & !w & (ONES << 7) != 0
    };
    let (words, _) = bytes.as_chunks::<8>();
    if words.iter().any(|w| hit(u64::from_le_bytes(*w))) {
        return true;
    }
    // The tail, zero-padded, and a zero is no backslash.
    let rem = bytes.len() % 8;
    rem != 0 && hit(crate::keyhash::tail_word(bytes, rem))
}

/// [`shown`] for bytes that are not UTF-8 or have a backslash to double.
/// Out of line: nearly every value is neither.
#[inline(never)]
fn shown_escaped(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() + 8);
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] == b'\\' {
            let run = bytes[at..].iter().take_while(|&&b| b == b'\\').count();
            let next = at + run;
            let times =
                if lone_surrogate_at(bytes, next).is_some() || surrogate_text_at(bytes, next) {
                    2 * run
                } else {
                    run
                };
            out.extend(std::iter::repeat_n('\\', times));
            at = next;
            continue;
        }
        if let Some(cp) = lone_surrogate_at(bytes, at) {
            let _ = write!(out, "\\u{cp:04x}");
            at += 3;
            continue;
        }
        // UTF-8 up to the next backslash, as far as it is UTF-8.
        let to = bytes[at..]
            .iter()
            .position(|&b| b == b'\\')
            .map_or(bytes.len(), |n| at + n);
        match std::str::from_utf8(&bytes[at..to]) {
            Ok(s) => {
                out.push_str(s);
                at = to;
            }
            Err(e) if e.valid_up_to() > 0 => {
                out.push_str(&String::from_utf8_lossy(&bytes[at..at + e.valid_up_to()]));
                at += e.valid_up_to();
            }
            Err(e) => {
                out.push('\u{FFFD}');
                at += e.error_len().unwrap_or(to - at);
            }
        }
    }
    out
}

/// Decoded bytes as written, for the report and the export: UTF-8 exactly as
/// it is, a lone surrogate as the `\uXXXX` escape that names it, and any other
/// byte that is not UTF-8 as U+FFFD. A nested value's text is its JSON.
///
/// No backslash is doubled, unlike [`shown`]: a value that is UTF-8 is shown,
/// and exported, byte for byte. In a nested value's text a backslash of its
/// own is always escaped, so there the escape cannot be mistaken for one and
/// the text reads back (`json.loads`, `jq`) as the value; in a string it can.
fn as_written(bytes: Vec<u8>) -> String {
    match String::from_utf8(bytes) {
        Ok(s) => s,
        Err(e) => {
            let bytes = e.into_bytes();
            let mut out = String::with_capacity(bytes.len() + 8);
            let mut at = 0;
            while at < bytes.len() {
                if let Some(cp) = lone_surrogate_at(&bytes, at) {
                    let _ = write!(out, "\\u{cp:04x}");
                    at += 3;
                    continue;
                }
                match std::str::from_utf8(&bytes[at..]) {
                    Ok(s) => {
                        out.push_str(s);
                        at = bytes.len();
                    }
                    Err(e) if e.valid_up_to() > 0 => {
                        out.push_str(&String::from_utf8_lossy(&bytes[at..at + e.valid_up_to()]));
                        at += e.valid_up_to();
                    }
                    Err(e) => {
                        out.push('\u{FFFD}');
                        at += e.error_len().unwrap_or(bytes.len() - at);
                    }
                }
            }
            out
        }
    }
}

/// The code point of the lone surrogate whose three bytes (as
/// [`LogicalBytes::hold`] encodes one) start at `at`.
fn lone_surrogate_at(bytes: &[u8], at: usize) -> Option<u32> {
    match bytes.get(at..at + 3)? {
        &[0xED, b1 @ 0xA0..=0xBF, b2 @ 0x80..=0xBF] => {
            Some(0xD000 | (u32::from(b1 & 0x3F) << 6) | u32::from(b2 & 0x3F))
        }
        _ => None,
    }
}

/// Whether the text at `at` is `u` and the four hex digits of a surrogate,
/// which a backslash before it would make read as one. Either case, `U`
/// included: `--ignore-case` lowercases the text after it is shown.
fn surrogate_text_at(bytes: &[u8], at: usize) -> bool {
    matches!(
        bytes.get(at..at + 5),
        Some(&[b'u' | b'U', b'd' | b'D', b'8' | b'9' | b'a'..=b'f' | b'A'..=b'F', c, d])
            if c.is_ascii_hexdigit() && d.is_ascii_hexdigit()
    )
}

/// The bytes [`shown`] gave as `text`: the inverse of its reading, for text
/// that has to be read again as JSON ([`str_as_json`]).
fn unshown(text: &str) -> std::borrow::Cow<'_, [u8]> {
    let bytes = text.as_bytes();
    if !bytes.contains(&b'\\') {
        return bytes.into();
    }
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] != b'\\' {
            out.push(bytes[at]);
            at += 1;
            continue;
        }
        let run = bytes[at..].iter().take_while(|&&b| b == b'\\').count();
        let next = at + run;
        if !surrogate_text_at(bytes, next) {
            out.extend(std::iter::repeat_n(b'\\', run));
        } else {
            out.extend(std::iter::repeat_n(b'\\', run / 2));
            if run % 2 == 1 {
                let hex = std::str::from_utf8(&bytes[next + 1..next + 5]).unwrap_or_default();
                let cp = u32::from_str_radix(hex, 16).unwrap_or(0xFFFD);
                out.extend_from_slice(&[
                    0xE0 | (cp >> 12) as u8,
                    0x80 | ((cp >> 6) & 0x3F) as u8,
                    0x80 | (cp & 0x3F) as u8,
                ]);
                at = next + 5;
                continue;
            }
        }
        at = next;
    }
    out.into()
}

/// The field decoded, for a column name. A name is looked up as it reads
/// here, so it keeps the replacement character for a byte that is not UTF-8;
/// a value is read by [`cell_text`].
pub(super) fn text_of(slab: &Slab, f: Field) -> String {
    // Asked of the field word, not of a `LogicalBytes` built to answer it: a
    // plain field, every column name the key walk reads among them, is the
    // common case.
    let mode = slab.mode(f);
    if mode == Mode::Raw {
        return String::from_utf8_lossy(slab.raw(f)).into_owned();
    }
    let bytes: Vec<u8> = slab.logical(f).collect();
    if mode == Mode::Nested {
        return as_written(bytes);
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// A cell's value as text, read by [`shown`], as the normalising paths
/// compare and hash it; the fast path never builds a string for a cell at
/// all. What the report shows is [`display_text`] ([`text_of_checked`]).
pub(super) fn cell_text(slab: &Slab, f: Field) -> String {
    if slab.mode(f) == Mode::Raw {
        let raw = slab.raw(f);
        return match std::str::from_utf8(raw) {
            // A JSON string's field is plain only where it holds no backslash.
            Ok(s) if slab.dialect == Dialect::Json || !backslash_before_surrogate(raw) => {
                s.to_owned()
            }
            _ => shown_escaped(raw),
        };
    }
    shown(slab.logical(f).collect())
}

/// A cell's value as shown in the report and the export: as written
/// ([`as_written`]), a nested value as its JSON.
///
/// Not [`cell_text`]'s reading: that one doubles a backslash before the text
/// of a surrogate escape, and an export keeps a value exactly as it was, so a
/// CSV cell holding JSON that `json.dumps` wrote (`"hi \ud83d\ude00"`) is
/// written back as it was read. A lone surrogate and a string holding its six
/// characters then show alike; [`cell_text`] tells them apart, and the cells
/// a changed row lists are decided by it, not by what is shown.
pub(super) fn display_text(slab: &Slab, f: Field) -> String {
    if slab.mode(f) == Mode::Raw {
        let raw = slab.raw(f);
        return match std::str::from_utf8(raw) {
            Ok(s) => s.to_owned(),
            Err(_) => as_written(raw.to_vec()),
        };
    }
    as_written(slab.logical(f).collect())
}

/// [`display_text`] that refuses rather than aborting when there is no room.
///
/// The report path uses this one. The comparison path keeps [`cell_text`]: it
/// decodes a cell only when `--trim` or `--ignore-case` is on, throws the string
/// away immediately, and is the hottest loop in the port -- a `Result` there
/// would be paid ten million times to report a failure that cannot happen,
/// because nothing of that size is being held.
pub(super) fn text_of_checked(slab: &Slab, f: Field, what: &str) -> crate::Result<String> {
    if slab.mode(f) == Mode::Raw {
        let raw = slab.raw(f);
        return match std::str::from_utf8(raw) {
            Ok(s) => crate::alloc::string(s, what),
            // Escaping allocates its own string; it is reached only by input
            // that is not UTF-8, which is not the case a budget is tight for.
            Err(_) => Ok(as_written(raw.to_vec())),
        };
    }
    let mut bytes: Vec<u8> = crate::alloc::sized(f_len_hint(f), what)?;
    bytes.extend(slab.logical(f));
    Ok(as_written(bytes))
}

/// An upper bound on a field's decoded length: decoding only ever removes
/// bytes (a doubled quote becomes one), so the raw length is enough.
fn f_len_hint(f: Field) -> usize {
    super::field::len_of(f)
}

#[cfg(test)]
mod tests {
    use super::super::field::pack;
    use super::*;

    fn bytes(text: &[u8], dialect: Dialect) -> Vec<u8> {
        let slab = Slab::owned(text.to_vec(), dialect);
        slab.logical(pack(0, text.len() as u64, true)).collect()
    }

    fn decode(text: &[u8], dialect: Dialect) -> String {
        String::from_utf8(bytes(text, dialect)).expect("valid utf-8")
    }

    #[test]
    fn csv_drops_the_second_quote_of_a_pair() {
        assert_eq!(decode(b"a\"\"b", Dialect::Csv), "a\"b");
    }

    #[test]
    fn json_undoes_its_escapes() {
        assert_eq!(decode(br#"a\nb\"c\\d"#, Dialect::Json), "a\nb\"c\\d");
    }

    #[test]
    fn a_unicode_escape_and_the_character_itself_are_the_same_value() {
        // A writer may spell a character either way, so both spellings have to
        // decode to the same bytes.
        assert_eq!(decode(br"caf\u00e9", Dialect::Json), "caf\u{e9}");
        assert_eq!(decode(br"\ud83d\ude00", Dialect::Json), "\u{1f600}");
        // Not four hex digits, so it was never an escape.
        assert_eq!(decode(br"\uZZ", Dialect::Json), r"\uZZ");
        // A lone high surrogate has no pair to fold in and must not eat what
        // follows it. It is encoded as written, which is what the other ports
        // do; substituting a replacement character here would make the same
        // file hash differently in two ports.
        assert_eq!(bytes(br"\ud83dx", Dialect::Json), b"\xed\xa0\xbdx");
    }

    /// A JSON slab holding `{"v":<value>}`, and the field the reader makes of
    /// the value: a nested one flagged as escaped, as `text::parse_json` does.
    fn member(value: &str) -> (Slab, Field) {
        let text = format!("{{\"v\":{value}}}");
        let slab = Slab::owned(text.into_bytes(), Dialect::Json);
        (slab, pack(5, value.len() as u64, true))
    }

    fn nested(value: &str) -> String {
        let (slab, f) = member(value);
        String::from_utf8(slab.logical(f).collect()).expect("valid utf-8")
    }

    #[test]
    fn a_nested_value_is_its_text_without_the_space_between_tokens() {
        assert_eq!(
            nested("{\n  \"a\" : [ 1 ,\t2 ],\r\n  \"b\": {}\n}"),
            r#"{"a":[1,2],"b":{}}"#
        );
        // Space inside a string is the string's.
        assert_eq!(nested(r#"[ "a b" , " " ]"#), r#"["a b"," "]"#);
        // A bracket or an escaped quote inside a string is text.
        assert_eq!(nested(r#"[ "a\"] , [b" ]"#), r#"["a\"] , [b"]"#);
        // Two runs of number or literal bytes keep one space between them:
        // `[1 2]` is not JSON, and it is not `[12]` either.
        assert_eq!(nested("[1  2, true\n false]"), "[1 2,true false]");
        assert_eq!(nested("[1, 2]"), "[1,2]");
    }

    #[test]
    fn a_nested_string_is_spelled_one_way() {
        // UTF-8 for a character escaped, `/` as itself, and the one escape
        // JSON has for a quote, a backslash or a control character, whatever
        // the writer used.
        assert_eq!(
            nested(r#"["caf\u00e9", "caf\u00E9", "a\/b", "\u0041", "\ud83d\ude00"]"#),
            "[\"caf\u{e9}\",\"caf\u{e9}\",\"a/b\",\"A\",\"\u{1f600}\"]"
        );
        assert_eq!(
            nested(r#"["\u0022", "\"", "\u005C", "\\", "\u000a", "\n", "\u0009"]"#),
            r#"["\"","\"","\\","\\","\n","\n","\t"]"#
        );
        assert_eq!(
            nested(r#"["\u001F", "\u0001", "\u007f"]"#),
            "[\"\\u001f\",\"\\u0001\",\"\u{7f}\"]"
        );
        // Not an escape JSON defines, or not four hex digits: as written.
        assert_eq!(nested(r#"["\x", "\uZZ"]"#), r#"["\x","\uZZ"]"#);
    }

    #[test]
    fn a_nested_value_and_its_compact_spelling_are_the_same_bytes() {
        let (a, x) = member("{\n  \"k\": [1, \"caf\\u00e9\"]\n}");
        let (b, y) = member("{\"k\":[1,\"caf\u{e9}\"]}");
        assert!(same_bytes(&a, x, &b, y));
        assert_eq!(text_of(&a, x), text_of(&b, y));
        // Key order and a number's spelling are as written.
        let (c, z) = member("{\"k\":[1.0,\"caf\u{e9}\"]}");
        assert!(!same_bytes(&b, y, &c, z));
    }

    #[test]
    fn a_string_that_holds_json_is_a_string() {
        // `{"s":"{\"a\": 1}"}`: the string's field starts past its quote, so it
        // is decoded as a string, its space kept.
        let text = br#"{"s":"{\"a\": 1}"}"#;
        let slab = Slab::owned(text.to_vec(), Dialect::Json);
        let f = pack(6, (text.len() - 8) as u64, true);
        assert_eq!(text_of(&slab, f), r#"{"a": 1}"#);
    }

    #[test]
    fn text_is_read_as_json_only_where_it_is_one_json_value() {
        for json in [
            "{}",
            "[]",
            r#"{"a": [1, -0.5e+3, true, false, null, "x\"\\\/\b\f\n\r\t\u00e9"], "": {}}"#,
            " \t[ [ [ ] ] ]\r\n",
            r#"[0, -0, 1E5, 10.25]"#,
        ] {
            let text = json.trim_matches(|c| " \t\r\n".contains(c));
            assert!(one_json_value(text.as_bytes()), "{json}");
        }
        for not in [
            "[1 2]",
            "[1,]",
            "{a: 1}",
            r#"{"a" 1}"#,
            r#"{"a":1,}"#,
            "[01]",
            "[1.]",
            "[.5]",
            "[1e]",
            "[+1]",
            r#"["\x"]"#,
            r#"["\u00g0"]"#,
            "[\"a\tb\"]",
            "[\"open]",
            "[1]]",
            "[1] [2]",
            "[1] x",
            "{\"a\":1]",
            "[1}",
            "[tru]",
            "[",
        ] {
            assert!(!one_json_value(not.as_bytes()), "{not}");
        }
        // Deep, and no deeper than the cell: no recursion to overflow.
        let deep = format!("{}{}", "[".repeat(200_000), "]".repeat(200_000));
        assert!(one_json_value(deep.as_bytes()));
        assert!(!one_json_value(&deep.as_bytes()[1..]));
    }

    #[test]
    fn a_text_cell_holding_json_reads_as_the_nested_value() {
        let cell = |text: &[u8], dialect: Dialect| {
            let slab = Slab::owned(text.to_vec(), dialect);
            let f = pack(0, text.len() as u64, dialect != Dialect::Raw);
            text_as_json(&slab, f).map(|b| String::from_utf8(b).expect("utf-8"))
        };
        // A CSV cell's doubled quotes undone first, then read as JSON.
        assert_eq!(
            cell(br#"{""a"": [1, 2], ""s"": ""caf\u00e9""}"#, Dialect::Csv).as_deref(),
            Some("{\"a\":[1,2],\"s\":\"caf\u{e9}\"}")
        );
        assert_eq!(
            cell(b" [ 1 , {} ] ", Dialect::Raw).as_deref(),
            Some("[1,{}]")
        );
        assert_eq!(cell(b"[1 2]", Dialect::Raw), None);
        assert_eq!(cell(b"plain", Dialect::Raw), None);
        assert_eq!(cell(br#""""a"""#, Dialect::Csv), None);
        // As a nested value's own text reads.
        let (slab, f) = member("{ \"a\" : [1, 2], \"s\": \"caf\\u00e9\" }");
        let nested: Vec<u8> = slab.logical(f).collect();
        assert_eq!(
            cell(br#"{""a"": [1, 2], ""s"": ""caf\u00e9""}"#, Dialect::Csv).map(String::into_bytes),
            Some(nested)
        );
        assert_eq!(text_as_json(&slab, f), None, "a nested field reads itself");
    }

    #[test]
    fn a_nested_value_and_a_csv_cell_of_its_text_are_the_same_bytes() {
        let (a, x) = member("{\"a\":[1,2]}");
        let text = br#"{""a"": [1, 2]}"#;
        let csv = Slab::owned(text.to_vec(), Dialect::Csv);
        let y = pack(0, text.len() as u64, true);
        assert!(same_bytes(&a, x, &csv, y));
        assert!(same_bytes(&csv, y, &a, x));
        // A JSON string holding the text is a string.
        let text = br#"{"s":"{\"a\": [1, 2]}"}"#;
        let json = Slab::owned(text.to_vec(), Dialect::Json);
        let s = pack(6, (text.len() - 8) as u64, true);
        assert!(!same_bytes(&a, x, &json, s));
        // Not JSON: as written.
        let text = b"{a: [1, 2]}";
        let raw = Slab::owned(text.to_vec(), Dialect::Raw);
        assert!(!same_bytes(&a, x, &raw, pack(0, text.len() as u64, false)));
    }

    #[test]
    fn a_lone_surrogate_is_shown_as_its_escape() {
        assert_eq!(
            nested_shown(r#"["\ud800", "\uDBFF", "\udc00x"]"#),
            r#"["\ud800","\udbff","\udc00x"]"#
        );
        assert_eq!(nested_shown(r#"["😀"]"#), "[\"\u{1f600}\"]");
        assert_eq!(
            shown(b"a\xffb\xed\xa0".to_vec()),
            "a\u{fffd}b\u{fffd}\u{fffd}"
        );
    }

    #[test]
    fn a_shown_value_reads_back_as_its_bytes() {
        // A lone surrogate is its escape; a backslash is doubled only in a
        // run just before one or before the text of one, in either case.
        let cases: [(&[u8], &str); 9] = [
            (b"\xed\xa0\x80", r"\ud800"),
            (br"\ud800", r"\\ud800"),
            (br"\UDBFF", r"\\UDBFF"),
            (b"\\\xed\xa0\x80", r"\\\ud800"),
            (br"\\ud800", r"\\\\ud800"),
            (
                br"C:\temp\\x\u0041\ud7ff\ue000",
                r"C:\temp\\x\u0041\ud7ff\ue000",
            ),
            (b"a\xffb\xed\xa0", "a\u{fffd}b\u{fffd}\u{fffd}"),
            (b"\\\xff", "\\\u{fffd}"),
            ("caf\u{e9} \u{1f600}".as_bytes(), "caf\u{e9} \u{1f600}"),
        ];
        for (bytes, text) in cases {
            assert_eq!(shown(bytes.to_vec()), text, "{bytes:?}");
        }
        // One to one: every run of backslashes, text and lone surrogates
        // shown reads back as itself.
        let parts: [&[u8]; 8] = [
            b"\\",
            b"\xed\xa0\x80",
            b"\xed\xbf\xbf",
            b"ud800",
            b"UDC00",
            b"u0041",
            b"x",
            "\u{e9}".as_bytes(),
        ];
        let mut seen = std::collections::HashMap::new();
        for n in 0..8u32.pow(4) {
            let mut bytes = Vec::new();
            let mut m = n;
            for _ in 0..4 {
                bytes.extend_from_slice(parts[(m % 8) as usize]);
                m /= 8;
            }
            let text = shown(bytes.clone());
            assert_eq!(&*unshown(&text), &bytes[..], "{text}");
            if let Some(other) = seen.insert(text.clone(), bytes.clone()) {
                assert_eq!(other, bytes, "{text} shows two values");
            }
        }
    }

    #[test]
    fn a_nested_value_is_shown_as_its_json_and_compared_as_a_string_of_its_text() {
        // A string holding the text `\ud800`, one holding a backslash and a
        // lone surrogate, and a lone surrogate.
        let (slab, f) = member(r#"["\\ud800", "\\\ud800", "\ud800"]"#);
        let json = r#"["\\ud800","\\\ud800","\ud800"]"#;
        assert_eq!(display_text(&slab, f), json);
        assert_eq!(text_of_checked(&slab, f, "a test").expect("room"), json);
        // Compared, its text is read as a string's is: the same as a JSON
        // string holding that text, and apart from one holding the shown JSON.
        assert_eq!(
            cell_text(&slab, f),
            r#"["\\\\ud800","\\\\\ud800","\ud800"]"#
        );
        let string = |spelled: &str| {
            let text = format!("{{\"s\":\"{spelled}\"}}");
            let slab = Slab::owned(text.clone().into_bytes(), Dialect::Json);
            let f = pack(6, (text.len() - 8) as u64, true);
            (cell_text(&slab, f), slab.logical(f).collect::<Vec<u8>>())
        };
        let nested: Vec<u8> = slab.logical(f).collect();
        let (text, bytes) = string(r#"[\"\\\\ud800\",\"\\\\\ud800\",\"\ud800\"]"#);
        assert_eq!((text, bytes), (cell_text(&slab, f), nested.clone()));
        let (text, bytes) = string(r#"[\"\\ud800\",\"\\\ud800\",\"\ud800\"]"#);
        assert_eq!(text, json);
        assert_ne!(text, cell_text(&slab, f));
        assert_ne!(bytes, nested);
    }

    #[test]
    fn a_value_is_shown_as_written_and_a_lone_surrogate_as_its_escape() {
        // JSON strings, spelled as JSON spells them, and what the report and
        // the export show: no backslash doubled, so the text `\ud800` and a
        // lone surrogate look alike, though the compare's reading
        // (`cell_text`) tells them apart.
        let json = |spelled: &str| {
            let text = format!("{{\"s\":\"{spelled}\"}}");
            let slab = Slab::owned(text.clone().into_bytes(), Dialect::Json);
            let f = pack(6, (text.len() - 8) as u64, spelled.contains('\\'));
            (slab, f)
        };
        for (spelled, want, compared) in [
            (r"\ud800", r"\ud800", r"\ud800"),
            (r"\\ud800", r"\ud800", r"\\ud800"),
            (r"\\\ud800", r"\\ud800", r"\\\ud800"),
            (r"\\ud83d\\ude00", r"\ud83d\ude00", r"\\ud83d\\ude00"),
            (r"hi \ud83d\ude00", "hi \u{1f600}", "hi \u{1f600}"),
            (r"C:\\temp\\x", r"C:\temp\x", r"C:\temp\x"),
        ] {
            let (slab, f) = json(spelled);
            assert_eq!(display_text(&slab, f), want, "{spelled}");
            assert_eq!(text_of_checked(&slab, f, "a test").expect("room"), want);
            assert_eq!(cell_text(&slab, f), compared, "{spelled}");
        }
        // CSV cells as their bytes: UTF-8 exactly, a lone surrogate's WTF-8
        // bytes as its escape, any other byte that is not UTF-8 as U+FFFD.
        for (bytes, want) in [
            (&br"\ud800"[..], r"\ud800"),
            (b"\xed\xa0\x80", r"\ud800"),
            (
                br#"{"msg":"hi \ud83d\ude00"}"#,
                r#"{"msg":"hi \ud83d\ude00"}"#,
            ),
            (b"a\xffb", "a\u{fffd}b"),
        ] {
            let slab = Slab::owned(bytes.to_vec(), Dialect::Csv);
            let f = pack(0, bytes.len() as u64, false);
            assert_eq!(display_text(&slab, f), want, "{bytes:?}");
            assert_eq!(text_of_checked(&slab, f, "a test").expect("room"), want);
        }
    }

    fn nested_shown(value: &str) -> String {
        let (slab, f) = member(value);
        assert_eq!(
            text_of(&slab, f),
            text_of_checked(&slab, f, "a test").expect("room")
        );
        text_of(&slab, f)
    }

    /// What this process has resident of its mappings of `path`, in KB, from
    /// /proc/self/smaps.
    #[cfg(target_os = "linux")]
    fn mapped_kb(path: &Path) -> u64 {
        let name = path.to_str().expect("a UTF-8 temp path");
        let smaps = std::fs::read_to_string("/proc/self/smaps").expect("smaps");
        let mut ours = false;
        let mut kb = 0;
        for line in smaps.lines() {
            let first = line.split_whitespace().next().unwrap_or("");
            if first.contains('-') && first.chars().all(|c| c.is_ascii_hexdigit() || c == '-') {
                ours = line.ends_with(name);
            } else if ours && let Some(rest) = line.strip_prefix("Rss:") {
                kb += rest
                    .trim()
                    .trim_end_matches("kB")
                    .trim()
                    .parse::<u64>()
                    .unwrap_or(0);
            }
        }
        kb
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_released_range_leaves_the_process_and_reads_back_the_same() {
        let path = std::env::temp_dir().join(format!("compara-release-{}", std::process::id()));
        let text: Vec<u8> = (0..4u32 << 20).map(|i| b'a' + (i % 26) as u8).collect();
        std::fs::write(&path, &text).expect("a temp file");
        let mut slab = Slab::map(&path).expect("the mapping");
        assert_eq!(slab.data(), &text[..]);
        assert!(
            mapped_kb(&path) >= 4 << 10,
            "read whole, the file is resident"
        );
        assert_eq!(
            slab.release(100, 3 << 20),
            3 << 20,
            "not asked to, nothing released"
        );
        assert!(mapped_kb(&path) >= 4 << 10);
        slab.release_as_read();

        // Whole pages only: the part page at each end stays.
        assert_eq!(slab.release(100, (3 << 20) + 100), 3 << 20);
        assert_eq!(slab.release(5, 50), 5, "no whole page, nothing released");
        let left = mapped_kb(&path);
        assert!(
            left <= (1 << 10) + 8,
            "{left} KB still mapped after releasing 3 MB"
        );

        // Read again, the same bytes, faulted back in.
        assert_eq!(slab.data(), &text[..]);
        slab.release_all();
        assert!(mapped_kb(&path) <= 8);
        assert_eq!(slab.data(), &text[..]);
        drop(slab);
        let _ = std::fs::remove_file(&path);
    }

    /// Whether this file system actually drops a mapped file's pages when it is
    /// advised to (`POSIX_FADV_DONTNEED`), measured the same way the residency
    /// test measures its own file: a separate file of the same length, mapped
    /// through `Slab::map` (whose byte-order-mark read and `Sequential` readahead
    /// fault a few pages back in, exactly as in the test), evicted, and asked
    /// `mincore` again. tmpfs has no disk to evict to and overlayfs keeps a
    /// mapped file's pages resident where a backing file system would drop them,
    /// so a probe that stays resident means the cold half cannot be told from the
    /// warm one here. A probe that reads back as not resident means eviction took,
    /// so the caller's cold-half assertion is meaningful.
    #[cfg(target_os = "linux")]
    fn evicts_pages(existing: &std::path::Path, len: usize) -> bool {
        use std::os::fd::AsRawFd;
        let path = existing.with_extension(format!("evict-{}", std::process::id()));
        let probe: Vec<u8> = (0..len as u32).map(|i| b'a' + (i % 26) as u8).collect();
        if std::fs::write(&path, &probe).is_err() {
            let _ = std::fs::remove_file(&path);
            return false;
        }
        let evicts = (|| {
            let file = std::fs::File::open(&path).ok()?;
            file.sync_all().ok()?;
            // Safety: a valid descriptor; the call only drops clean cached pages.
            unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
            let slab = Slab::map(&path).ok()?;
            let (have, _) = slab.resident_pages(64)?;
            Some(have <= 2)
        })();
        let _ = std::fs::remove_file(&path);
        evicts.unwrap_or(false)
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn resident_pages_tells_a_file_on_disk_from_one_in_memory() {
        use std::os::fd::AsRawFd;
        let path = std::env::temp_dir().join(format!("compara-resident-{}", std::process::id()));
        // 64 MB: a sample every megabyte, far past what reading the first
        // page (the byte order mark) brings in ahead.
        let text: Vec<u8> = (0..64u32 << 20).map(|i| b'a' + (i % 26) as u8).collect();
        std::fs::write(&path, &text).expect("a temp file");
        let file = std::fs::File::open(&path).expect("the file");
        file.sync_all().expect("written out");
        // Safety: a valid descriptor; the call only drops clean cached pages.
        unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        // A file system in memory (tmpfs) keeps its pages whatever it is
        // advised: there no file is ever on disk, so only the warm half holds.
        let mut fs = std::mem::MaybeUninit::<libc::statfs>::uninit();
        // Safety: `path` is a valid C string for the call; `fs` is written by it.
        let in_memory = unsafe {
            let c = std::ffi::CString::new(path.as_os_str().as_encoded_bytes()).expect("a path");
            libc::statfs(c.as_ptr(), fs.as_mut_ptr()) == 0
                && fs.assume_init().f_type == libc::TMPFS_MAGIC
        };
        let slab = Slab::map(&path).expect("the mapping");
        // A file system may keep a mapped file's pages resident whatever it is
        // advised: tmpfs has no disk to evict to, and overlayfs reports a page
        // resident after `POSIX_FADV_DONTNEED` where a backing file system would
        // drop it. Probe with a separate file: map it, evict it, and ask again.
        // If pages stay resident, this file system does not evict, and the cold
        // half cannot be told from the warm one here -- skip it with a note.
        // The in-memory assertion below still holds on every file system.
        let evicts = evicts_pages(&path, text.len());
        let (have, asked) = slab.resident_pages(64).expect("a mapped file");
        assert_eq!(asked, 64);
        if !in_memory && evicts {
            assert!(
                have <= 2,
                "{have} of {asked} sampled pages in memory after eviction"
            );
        } else if !in_memory {
            eprintln!(
                "note: file system does not evict pages after DONTNEED \
                 ({have} of {asked} sampled pages resident); skipping the \
                 cold-half assertion"
            );
        }
        assert_eq!(slab.data(), &text[..]);
        assert_eq!(
            slab.resident_pages(64),
            Some((64, 64)),
            "read whole, all resident"
        );
        assert_eq!(
            Slab::owned(text[..10].to_vec(), Dialect::Csv).resident_pages(64),
            None,
            "bytes built here are not a file"
        );
        drop(slab);
        let _ = std::fs::remove_file(&path);
    }
}
