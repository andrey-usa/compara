//! Where a sweep of a CSV's rows has more to do than read the next row: at a
//! carriage return that no line feed follows, and at the end of a part or of
//! the file, where a quote may be open ([`crate::strays`]). The sweep asks once
//! a row whether it is there yet, beside where it is to release the file.

use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use super::field::{MAX_FIELD_LEN, Scan, Widest};
use super::{RELEASE_STEP, Side};
use crate::strays::{Walk, lone_return, open_quote};
use crate::{Error, Result};

/// How far ahead of the rows the text is looked through for a carriage
/// return: what the second-level cache holds until the rows are read.
const AHEAD: usize = 64 << 10;

pub(super) struct Stops<'a> {
    pub(super) side: &'a Side<'a>,
    delimiter: u8,
    widest: Widest,
    /// Where the parts still to come start, and which of them is next.
    parts: Arc<Vec<u64>>,
    part: usize,
    /// No carriage return is alone before this, but for those in rows judged.
    looked: usize,
    /// Where the chunk ends: the next one looks from there on.
    end: usize,
    /// The row that ends here or past here is to be given to [`Stops::row`].
    row: usize,
    /// Where the next release of what the chunk has read starts, where the
    /// file is released as it is read (`Slab::release_as_read`), and where it
    /// is to be made: never, where the file is not.
    released: usize,
    release: usize,
}

impl<'a> Stops<'a> {
    /// For the rows from `begin`, a row's start, up to `end`; `delimiter` is
    /// `None` for a text that is no CSV, which stops for its release alone.
    pub(super) fn new(
        side: &'a Side,
        delimiter: Option<u8>,
        widest: Widest,
        begin: usize,
        end: usize,
    ) -> Self {
        let parts = match delimiter {
            Some(_) => crate::source::part_starts(&side.path),
            None => Arc::default(),
        };
        Stops {
            side,
            delimiter: delimiter.unwrap_or_default(),
            widest,
            part: parts.partition_point(|&at| at <= begin as u64),
            parts,
            looked: begin,
            end,
            row: delimiter.map_or(usize::MAX, |_| begin),
            released: begin,
            release: if side.slab.releasing() {
                begin.saturating_add(RELEASE_STEP)
            } else {
                usize::MAX
            },
        }
    }

    /// The row that ends here or past here is to be given to [`Stops::pass`].
    pub(super) fn next(&self) -> usize {
        self.row.min(self.release)
    }

    /// Does what is due at a row just read, everything before its end being
    /// done with, and says where the next stop is.
    #[cold]
    #[inline(never)]
    pub(super) fn pass(&mut self, row: Range<usize>) -> Result<usize> {
        let end = row.end;
        if end >= self.row {
            self.row(row)?;
        }
        if end >= self.release {
            self.released = self.side.slab.release(self.released, end);
            self.release = self.released.saturating_add(RELEASE_STEP);
        }
        Ok(self.next())
    }

    /// The chunk is read, its last row up to `at`.
    pub(super) fn finish(&self, at: usize) {
        self.side.slab.release(self.released, at);
    }

    /// What is said of a row with a field past [`MAX_FIELD_LEN`]: a quote
    /// never closed, if that is why.
    #[cold]
    #[inline(never)]
    pub(super) fn too_long(&mut self, row: Range<usize>) -> Error {
        self.row(row).err().unwrap_or_else(|| {
            Error::new(format!(
                "a field larger than {MAX_FIELD_LEN} bytes is more than this engine packs; \
                 use --engine native"
            ))
        })
    }

    /// Holds a row, read whole, to its quotes and its line's end; the rows
    /// before it have been.
    pub(super) fn row(&mut self, row: Range<usize>) -> Result<()> {
        if self.row == usize::MAX {
            return Ok(());
        }
        let data = self.side.slab.data();
        let text = CsvText {
            data,
            delimiter: self.delimiter,
            path: &self.side.path,
        };
        let mut part = usize::MAX;
        while let Some(&at) = self.parts.get(self.part) {
            let at = usize::try_from(at).unwrap_or(usize::MAX);
            if at > row.end {
                part = at;
                break;
            }
            if at > row.start {
                text.closed(row.start..at)?;
            }
            self.part += 1;
        }
        if row.end >= data.len() {
            text.closed(row.clone())?;
        }
        let mut alone = None;
        while self.looked < row.end {
            let to = self.end.min(self.looked.saturating_add(AHEAD)).max(row.end);
            let at = alone_from(self.widest, data, self.looked, to);
            if at < row.end {
                text.returns(row.clone())?;
                self.looked = row.end;
            } else {
                self.looked = at;
                alone = (at < to).then_some(at + 1);
            }
        }
        let looked = alone.unwrap_or(self.looked.max(row.end + 1));
        self.row = looked.min(part);
        Ok(())
    }
}

/// A CSV's text, to hold its rows to their quotes and line ends.
#[derive(Clone, Copy)]
pub(super) struct CsvText<'a> {
    pub(super) data: &'a [u8],
    pub(super) delimiter: u8,
    pub(super) path: &'a Path,
}

impl CsvText<'_> {
    /// Holds one row, with no telling what is in it, `parts` being where the
    /// file's parts start.
    pub(super) fn hold(&self, row: Range<usize>, parts: &[u64]) -> Result<()> {
        let next = parts.partition_point(|&at| at <= row.start as u64);
        match parts.get(next) {
            Some(&at) if at <= row.end as u64 => self.closed(row.start..at as usize)?,
            _ if row.end >= self.data.len() => self.closed(row.clone())?,
            _ => {}
        }
        self.returns(row)
    }

    /// Refuses a quote open at the end of `bytes`, a row's start and what
    /// follows, or a carriage return alone before that quote.
    fn closed(&self, bytes: Range<usize>) -> Result<()> {
        let walk = self.walk(bytes);
        match (walk.alone(), walk.open()) {
            (Some(at), Some(_)) => Err(self.said(lone_return, at)),
            (None, Some(at)) => Err(self.said(open_quote, at)),
            (_, None) => Ok(()),
        }
    }

    /// Refuses a carriage return alone in a row.
    fn returns(&self, row: Range<usize>) -> Result<()> {
        match self.walk(row).alone() {
            Some(at) => Err(self.said(lone_return, at)),
            None => Ok(()),
        }
    }

    #[cold]
    fn walk(&self, bytes: Range<usize>) -> Walk {
        let mut walk = Walk::new(self.delimiter, bytes.start as u64);
        walk.feed(&self.data[bytes]);
        walk
    }

    fn said(&self, what: fn(&Path, usize) -> Error, at: u64) -> Error {
        what(self.path, crate::source::line_of(self.data, at as usize))
    }
}

/// The first carriage return of `data[from..to]` that another byte than a line
/// feed follows, or `to`. The last byte of `data` is followed by none.
fn alone_from(widest: Widest, data: &[u8], from: usize, to: usize) -> usize {
    match widest {
        #[cfg(target_arch = "x86_64")]
        Widest::Wide512(w) => w.apart(|_| alone_in(data, from, to)),
        Widest::Wide(w) => w.apart(|_| alone_in(data, from, to)),
        Widest::Swar => alone_in(data, from, to),
    }
}

/// Bytes looked at together: of an array this long the compiler makes a vector
/// xor and a minimum a register and one test, 0.08 instructions a byte with
/// AVX2, where a compare and a test a register took 0.3.
const GROUP: usize = 1024;

#[inline(always)]
fn alone_in(data: &[u8], from: usize, to: usize) -> usize {
    let (groups, _) = data[from..to].as_chunks::<GROUP>();
    let mut at = from;
    for group in groups {
        let least = group.iter().fold(u8::MAX, |least, &b| least.min(b ^ b'\r'));
        if least == 0
            && let Some(first) = alone_among(group, data.get(at + GROUP))
        {
            return at + first;
        }
        at += GROUP;
    }
    alone_among(&data[at..to], data.get(to)).map_or(to, |first| at + first)
}

/// The first carriage return of `group` that another byte than a line feed
/// follows, `after` being what follows the last. Most often each ends a line,
/// so that is asked of them all before each is looked at.
#[inline(always)]
fn alone_among(group: &[u8], after: Option<&u8>) -> Option<usize> {
    let alone = |b: u8, next: u8| (b == b'\r') & (next != b'\n');
    let (&last, _) = group.split_last()?;
    let pairs = || group.iter().zip(&group[1..]);
    if pairs().fold(false, |any, (&b, &next)| any | alone(b, next)) {
        return pairs().position(|(&b, &next)| alone(b, next));
    }
    after
        .is_some_and(|&after| alone(last, after))
        .then_some(group.len() - 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every scan finds the carriage return a byte at a time finds, from any
    /// offset to any other, whatever stands beside the ends.
    #[test]
    fn a_carriage_return_alone_is_found_by_every_scan() {
        let mut seed = 0x9E37_79B9_7F4A_7C15u64;
        let mut below = |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        let mut found = 0;
        for case in 0..if cfg!(miri) { 60 } else { 6000 } {
            let len = below([300, 3 * GROUP][case % 8 / 7]);
            // Some texts nearly all line ends, some with few.
            let plain = [2, 8, 60, 4000][case % 4];
            let mut data = Vec::with_capacity(len);
            while data.len() < len {
                match below(plain) {
                    0 => data.push(b'\r'),
                    1 => data.extend_from_slice(b"\r\n"),
                    _ => data.push(b"a,\"\n"[below(4)]),
                }
            }
            let from = below(data.len() + 1);
            let to = from + below(data.len() - from + 1);
            let want = (from..to)
                .find(|&i| data[i] == b'\r' && data.get(i + 1).is_some_and(|&b| b != b'\n'))
                .unwrap_or(to);
            found += usize::from(want < to);
            for widest in [Widest::Swar, Widest::detect()] {
                assert_eq!(
                    alone_from(widest, &data, from, to),
                    want,
                    "{from}..{to} {data:?}"
                );
            }
        }
        assert!(found > 0);
        // One alone, about where the first group ends and the next starts.
        for at in GROUP - 2..GROUP + 2 {
            for after in *b"a\n\r" {
                let mut data = vec![b'a'; 3 * GROUP];
                (data[5 + at], data[6 + at]) = (b'\r', after);
                let want = if after == b'\n' { data.len() } else { 5 + at };
                for widest in [Widest::Swar, Widest::detect()] {
                    assert_eq!(alone_from(widest, &data, 5, data.len()), want, "{at}");
                }
            }
        }
    }
}
