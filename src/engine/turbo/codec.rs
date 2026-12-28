//! Page decompression: the four codecs a Parquet file in the wild actually uses.
//!
//! Snappy and LZ4 are written out here rather than pulled in, because both are
//! byte-copy loops of about eighty lines and each would otherwise be a
//! dependency for one function. Gzip and zstd are not: their decoders are real
//! programs, and the crates for them are already in this build.
//!
//! Every one of these writes into a buffer sized from the page header, so a
//! corrupt length is a refusal rather than an allocation the size of the number
//! that happened to be in the file. The columnar reader (`crate::parquet`)
//! decodes its gzip, zstd and LZ4 pages through here too.

use std::borrow::Cow;
use std::io::Read;

use crate::error::{Error, Result};

/// Parquet's compression codec ids, from its Thrift schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Codec {
    None,
    Snappy,
    Gzip,
    Zstd,
    Lz4Raw,
}

impl Codec {
    pub(crate) fn from_id(id: i32) -> Result<Codec> {
        Ok(match id {
            0 => Codec::None,
            1 => Codec::Snappy,
            2 => Codec::Gzip,
            6 => Codec::Zstd,
            7 => Codec::Lz4Raw,
            other => return Err(unsupported(other.into())),
        })
    }
}

/// What a codec id neither Parquet reader decodes is called in a refusal.
pub(crate) fn unread_name(id: i64) -> Cow<'static, str> {
    match id {
        3 => "LZO".into(),
        4 => "Brotli".into(),
        5 => "the deprecated LZ4 framing".into(),
        other => format!("codec {other}").into(),
    }
}

/// Both readers decode pages through here, and nothing else in this binary
/// reads Parquet, so a codec refused here is one compara does not read: what
/// to do is to write the file with one it does. The file is named by the
/// caller, before this.
fn unsupported(id: i64) -> Error {
    Error::new(format!(
        "compressed with {}, which compara does not read",
        unread_name(id)
    ))
    .with_hint(": recompress it with Snappy, gzip, zstd, LZ4_RAW or none")
}

fn truncated() -> Error {
    Error::new("a compressed Parquet page ends mid-stream")
}

/// One page decompressed, into a buffer sized from its header.
///
/// An uncompressed page is the file's own bytes, borrowed: copying it would be
/// a page-sized allocation per page with nothing gained, and one that, unlike
/// the decoders' buffer below, could not refuse.
pub(crate) fn decompress(codec: Codec, input: &[u8], expected: usize) -> Result<Cow<'_, [u8]>> {
    if codec == Codec::None {
        return match input.len() == expected {
            true => Ok(Cow::Borrowed(input)),
            false => Err(wrong_size(input.len(), expected)),
        };
    }
    let mut out = crate::alloc::sized(expected, "a decompressed Parquet page")?;
    out.resize(expected, 0);
    decompress_into(codec, input, &mut out)?;
    Ok(Cow::Owned(out))
}

/// Decompresses one page into `out`, which is as long as the page's header
/// says it expands to, and which it has to fill: no byte is written past it,
/// and no copy of the page is held beside it.
pub(crate) fn decompress_into(codec: Codec, input: &[u8], out: &mut [u8]) -> Result<()> {
    let expected = out.len();
    let written = match codec {
        Codec::None => {
            if input.len() == expected {
                out.copy_from_slice(input);
            }
            input.len()
        }
        Codec::Snappy => snappy(input, out)?,
        Codec::Lz4Raw => lz4(input, out)?,
        Codec::Gzip => {
            let said = |e| Error::new(format!("a gzip Parquet page will not decode: {e}"));
            let mut stream = flate2::read::MultiGzDecoder::new(input);
            let mut written = 0;
            loop {
                // Once the page is full, a byte more than its header says, or
                // the end, where the stream's checksum is held to what it gave.
                let mut past = [0];
                let rest = match written < expected {
                    true => &mut out[written..],
                    false => &mut past[..],
                };
                match stream.read(rest).map_err(said)? {
                    0 => break written,
                    more => written += more,
                }
                if written > expected {
                    break written;
                }
            }
        }
        // Into a buffer of exactly the size the header gives, which zstd will
        // not write past: a few kilobytes of zstd can expand to gigabytes, and
        // decode_all would have produced all of them before the length check.
        //
        // The context is zstd's own allocation, from the C allocator, and
        // `Decompressor::new` panics where it is refused: under a heap limit
        // that read "error: internal: zstd returned null pointer". Asked for
        // here, it is refused like the buffer.
        Codec::Zstd => {
            let mut context = zstd::zstd_safe::DCtx::try_create().ok_or_else(|| {
                Error::out_of_memory(
                    "out of memory: a zstd decompression context needs about 100 KB",
                )
            })?;
            context.decompress(out, input).map_err(|code| {
                Error::new(format!(
                    "a zstd Parquet page will not decode: {}",
                    zstd::zstd_safe::get_error_name(code)
                ))
            })?
        }
    };
    if written != expected {
        return Err(wrong_size(written, expected));
    }
    Ok(())
}

fn wrong_size(got: usize, expected: usize) -> Error {
    Error::new(format!(
        "a Parquet page decompressed to {got} bytes where its header says {expected}"
    ))
}

/// A page as [`snappy`] and [`lz4`] write it, from its start.
struct Page<'a> {
    out: &'a mut [u8],
    len: usize,
}

impl Page<'_> {
    /// The next `more` bytes of the page. Refused past the size its header
    /// gives, so a forged one cannot expand without bound.
    fn next(&mut self, more: usize) -> Result<&mut [u8]> {
        let expected = self.out.len();
        if more > expected - self.len {
            return Err(Error::new(format!(
                "a Parquet page decompresses past the {expected} bytes its header says"
            )));
        }
        let from = self.len;
        self.len += more;
        Ok(&mut self.out[from..self.len])
    }

    /// Copies `len` bytes from `distance` back, which may overlap themselves:
    /// a run of the same byte is written as a one-byte match repeated.
    fn repeat(&mut self, distance: usize, len: usize) -> Result<()> {
        let to = self.len;
        self.next(len)?;
        if distance == 0 || distance > to {
            return Err(Error::new(
                "a compressed Parquet page refers to bytes before the start of the page",
            ));
        }
        let from = to - distance;
        // What is there to copy, which doubles until it is all of it.
        let mut done = 0;
        while done < len {
            let some = (distance + done).min(len - done);
            self.out.copy_within(from..from + some, to + done);
            done += some;
        }
        Ok(())
    }
}

/// Snappy's raw block format: a length, then literals and back-references.
/// Answers how many bytes it wrote.
fn snappy(input: &[u8], out: &mut [u8]) -> Result<usize> {
    let expected = out.len();
    let mut at = 0usize;
    // The block opens with the uncompressed length as a varint.
    let mut declared = 0usize;
    let mut shift = 0u32;
    loop {
        let b = *input.get(at).ok_or_else(truncated)?;
        at += 1;
        declared |= ((b & 0x7f) as usize) << shift;
        if b & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 35 {
            return Err(Error::new(
                "a snappy Parquet page declares an absurd length",
            ));
        }
    }
    if declared != expected {
        return Err(Error::new(format!(
            "a snappy Parquet page declares {declared} bytes where its header says {expected}"
        )));
    }
    let mut page = Page { out, len: 0 };
    while at < input.len() {
        let tag = input[at];
        at += 1;
        if tag & 0x03 == 0 {
            // A literal: a short length in the tag, or one to four bytes of it.
            let mut len = (tag >> 2) as usize;
            if len >= 60 {
                let extra = len - 59;
                let bytes = input.get(at..at + extra).ok_or_else(truncated)?;
                at += extra;
                len = 0;
                for (i, &b) in bytes.iter().enumerate() {
                    len |= (b as usize) << (8 * i);
                }
            }
            len += 1;
            let bytes = input.get(at..at + len).ok_or_else(truncated)?;
            at += len;
            page.next(len)?.copy_from_slice(bytes);
            continue;
        }
        let (len, distance) = match tag & 0x03 {
            1 => {
                let low = *input.get(at).ok_or_else(truncated)? as usize;
                at += 1;
                (
                    4 + ((tag >> 2) & 0x07) as usize,
                    (((tag >> 5) as usize) << 8) | low,
                )
            }
            2 => {
                let b = input.get(at..at + 2).ok_or_else(truncated)?;
                at += 2;
                (
                    ((tag >> 2) + 1) as usize,
                    u16::from_le_bytes([b[0], b[1]]) as usize,
                )
            }
            _ => {
                let b = input.get(at..at + 4).ok_or_else(truncated)?;
                at += 4;
                (
                    ((tag >> 2) + 1) as usize,
                    u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize,
                )
            }
        };
        page.repeat(distance, len)?;
    }
    Ok(page.len)
}

/// LZ4's block format: a token, literals, then a two-byte back-reference.
/// Answers how many bytes it wrote.
fn lz4(input: &[u8], out: &mut [u8]) -> Result<usize> {
    let mut page = Page { out, len: 0 };
    let mut at = 0usize;

    let extend = |at: &mut usize, mut len: usize| -> Result<usize> {
        if len == 15 {
            loop {
                let b = *input.get(*at).ok_or_else(truncated)?;
                *at += 1;
                len += b as usize;
                if b != 255 {
                    break;
                }
            }
        }
        Ok(len)
    };

    while at < input.len() {
        let token = input[at];
        at += 1;
        let literals = extend(&mut at, (token >> 4) as usize)?;
        let bytes = input.get(at..at + literals).ok_or_else(truncated)?;
        at += literals;
        page.next(literals)?.copy_from_slice(bytes);
        // The last sequence of a block is literals only, with no match after it.
        if at >= input.len() {
            break;
        }
        let b = input.get(at..at + 2).ok_or_else(truncated)?;
        at += 2;
        let distance = u16::from_le_bytes([b[0], b[1]]) as usize;
        let len = extend(&mut at, (token & 0x0f) as usize)? + 4;
        page.repeat(distance, len)?;
    }
    Ok(page.len)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snappy_reads_literals_and_back_references() {
        // "abcabcabcab": a three-byte literal then a copy that overlaps itself
        // -- eight bytes taken from three back, which is only possible because
        // the copy reads what it has just written.
        let block = [0x0b, 0x08, b'a', b'b', b'c', 0x11, 0x03];
        let page = decompress(Codec::Snappy, &block, 11).expect("a valid block");
        assert_eq!(&page[..], b"abcabcabcab");
    }

    #[test]
    fn a_page_that_decompresses_to_the_wrong_size_is_refused() {
        let block = [0x0b, 0x08, b'a', b'b', b'c', 0x11, 0x03];
        assert!(decompress(Codec::Snappy, &block, 12).is_err());
    }

    #[test]
    fn a_back_reference_before_the_page_is_refused_rather_than_read() {
        // A copy with a distance larger than anything written so far.
        let block = [0x04, 0x01, 0x0a];
        assert!(decompress(Codec::Snappy, &block, 4).is_err());
    }

    #[test]
    fn lz4_reads_literals_and_matches() {
        // token: 3 literals, match of 4+0; "abc" then copy 4 from distance 3.
        let block = [0x30, b'a', b'b', b'c', 0x03, 0x00];
        let page = decompress(Codec::Lz4Raw, &block, 7).expect("a valid block");
        assert_eq!(&page[..], b"abcabca");
    }

    /// Matches from every distance to one past the literals, of lengths that
    /// end before, at and after a doubling of what is there to copy.
    #[test]
    fn a_match_repeats_what_it_has_written() {
        let text = b"abcdefg";
        for distance in 1..=text.len() {
            for len in 4..=40 {
                let mut block = vec![(7 << 4) | (len - 4).min(15) as u8];
                block.extend_from_slice(text);
                block.extend_from_slice(&(distance as u16).to_le_bytes());
                if len >= 19 {
                    block.push((len - 19) as u8);
                }
                let mut want = text.to_vec();
                (0..len).for_each(|_| want.push(want[want.len() - distance]));
                let page = decompress(Codec::Lz4Raw, &block, want.len()).expect("a valid block");
                assert_eq!(page.into_owned(), want, "{len} bytes from {distance} back");
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "zstd decodes in C, which Miri cannot call")]
    fn gzip_and_zstd_go_through_the_libraries_already_here() {
        let text = b"the same bytes, twice over, the same bytes, twice over";
        let squeezed = zstd::stream::encode_all(&text[..], 1).expect("zstd to compress");
        let gzip = |text: &[u8]| {
            use std::io::Write;
            let mut to = flate2::write::GzEncoder::new(Vec::new(), Default::default());
            to.write_all(text).expect("gzip to compress");
            to.finish().expect("gzip to compress")
        };
        // Of two members, as a writer that flushes leaves.
        let zipped = [gzip(&text[..20]), gzip(&text[20..])].concat();
        for (codec, stored) in [(Codec::Zstd, &squeezed), (Codec::Gzip, &zipped)] {
            let page = decompress(codec, stored, text.len()).expect("a page to decode");
            assert_eq!(&page[..], &text[..], "{codec:?}");
            for wrong in [0, 1, text.len() - 1, text.len() + 1] {
                assert!(
                    decompress(codec, stored, wrong).is_err(),
                    "{codec:?} {wrong}"
                );
            }
        }
        // The checksum after a page that is there in full.
        let mut broken = gzip(text);
        let at = broken.len() - 8;
        broken[at] ^= 1;
        assert!(decompress(Codec::Gzip, &broken, text.len()).is_err());
    }
}
