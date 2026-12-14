//! The self-contained HTML report: one file, no network, no fonts, no frameworks.
//!
//! Only differing cells are embedded, and the payload is gzip then base64, which
//! the browser decodes natively with `DecompressionStream`. `--no-compress`
//! writes plain JSON for anything older than about 2023.
//!
//! The template is byte for byte the one the Python, TypeScript, Java and Go
//! implementations use, embedded here so the binary is the only thing to ship.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use flate2::write::GzEncoder;
use flate2::{Compress, Compression, Crc, FlushCompress, Status};
use std::io::{self, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, MutexGuard};

use crate::contract::{ColumnStat, CompareResult, Counts, Meta, Section};
use crate::error::{Error, Result};

const TEMPLATE: &str = include_str!("report.html");

/// A `Write` that appends to a `Vec<u8>` through the checked allocator.
///
/// `serde_json` and the gzip encoder both write into a buffer that grows, and
/// both grow it with `Vec`, which aborts when there is no room. Neither offers
/// a fallible allocation path -- but both write through `io::Write`, and the
/// buffer on the far side of that is ours.
///
/// The refusal is carried out in `failed` rather than folded into the
/// `io::Error`, because the `io::Error` loses what the port wants to say: which
/// structure did not fit and how big it was. The serialiser's own error is
/// discarded once `failed` is set -- it will be a write error describing the
/// symptom, and the cause is here.
pub struct Checked<'a> {
    out: &'a mut Vec<u8>,
    what: &'static str,
    failed: Option<Error>,
}

impl<'a> Checked<'a> {
    pub(crate) fn new(out: &'a mut Vec<u8>, what: &'static str) -> Self {
        Checked {
            out,
            what,
            failed: None,
        }
    }

    /// The refusal a write met, if one did: the cause of the write error.
    pub(crate) fn refused(&mut self) -> Option<Error> {
        self.failed.take()
    }

    /// The buffer, with room for `bytes` more, for a writer that knows the
    /// most it will write: it asks once and writes straight into the buffer,
    /// not a call through this writer's check for each piece of a row.
    pub(crate) fn with_room(&mut self, bytes: usize) -> std::io::Result<&mut Vec<u8>> {
        if let Err(e) = crate::alloc::room(self.out, bytes, self.what) {
            self.failed = Some(e);
            return Err(std::io::Error::other("out of memory"));
        }
        Ok(self.out)
    }
}

impl Write for Checked<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if let Err(e) = crate::alloc::room(self.out, buf.len(), self.what) {
            self.failed = Some(e);
            return Err(std::io::Error::other("out of memory"));
        }
        self.out.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The result as JSON, in a buffer that can refuse instead of aborting.
fn payload_json(result: &CompareResult) -> Result<Vec<u8>> {
    let mut buf: Vec<u8> = Vec::new();
    let mut writer = Checked::new(&mut buf, "the report payload");
    let wrote = serde_json::to_writer(&mut writer, result);
    let refused = writer.failed.take();
    if let Some(e) = refused {
        return Err(e);
    }
    wrote?;
    Ok(buf)
}

/// A report row that writes itself, still held packed.
pub trait PackedRow {
    /// How many rows the list holds.
    fn len(&self) -> usize;
    /// Whether the list holds none.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// The columns the section's rows are headed by.
    fn cols(&self) -> &[String];
    /// Whether the list held more rows than the report shows.
    fn truncated(&self) -> bool;
    /// One row, as the JSON the cells would give.
    fn write_row(&self, i: usize, out: &mut Checked<'_>) -> std::io::Result<()>;
}

/// One section of the report: decoded into cells, or still packed.
pub enum Rows<'a> {
    Cells(&'a Section),
    Packed(&'a (dyn PackedRow + 'a)),
}

/// The report's five lists, as rows that may still be packed.
pub struct ReportSections<'a> {
    pub changed: Rows<'a>,
    pub added: Rows<'a>,
    pub removed: Rows<'a>,
    pub dup_a: Rows<'a>,
    pub dup_b: Rows<'a>,
}

/// The payload's head: the run's own facts, before the embedded row lists.
/// Written field by field, in [`CompareResult`]'s order, as the opening of the
/// payload's one object.
pub struct PayloadHead<'a> {
    pub meta: &'a Meta,
    pub counts: &'a Counts,
    pub columns: &'a [ColumnStat],
}

/// The payload as JSON, the sections last.
///
/// The sections go last so that a list still held packed is written and freed
/// before the next is written: the payload's buffer then takes the room the
/// decoded cells would have needed, beside it.
fn payload_json_packed(head: &PayloadHead<'_>, sections: &ReportSections<'_>) -> Result<Vec<u8>> {
    let mut buf: Vec<u8> = Vec::new();
    let mut refused: Option<Error> = None;
    {
        let mut writer = Checked::new(&mut buf, "the report payload");
        let mut step = |f: &mut dyn FnMut(&mut Checked<'_>) -> std::io::Result<()>| {
            if refused.is_none()
                && let Err(e) = f(&mut writer)
            {
                refused = writer
                    .failed
                    .take()
                    .or(Some(Error::new("the report payload")));
                let _ = e;
            }
        };
        // The head's fields open the object the sections then join; the
        // object is closed once, after the last section.
        step(&mut |w| {
            w.write_all(b"{\"meta\":")?;
            serde_json::to_writer(&mut *w, head.meta).map_err(io::Error::other)?;
            w.write_all(b",\"counts\":")?;
            serde_json::to_writer(&mut *w, head.counts).map_err(io::Error::other)?;
            w.write_all(b",\"columns\":")?;
            serde_json::to_writer(&mut *w, head.columns).map_err(io::Error::other)
        });
        for (name, rows) in [
            ("changed", &sections.changed),
            ("added", &sections.added),
            ("removed", &sections.removed),
            ("dup_a", &sections.dup_a),
            ("dup_b", &sections.dup_b),
        ] {
            step(&mut |w| write_section(w, name, rows));
        }
        step(&mut |w| w.write_all(b"}"));
    }
    match refused {
        Some(e) => Err(e),
        None => Ok(buf),
    }
}

/// One section: `"name":{"cols":[...],"rows":[...],"truncated":bool}`.
fn write_section(out: &mut Checked<'_>, name: &str, rows: &Rows<'_>) -> std::io::Result<()> {
    let (cols, truncated): (&[String], bool) = match rows {
        Rows::Cells(s) => (&s.cols, s.truncated),
        Rows::Packed(p) => (p.cols(), p.truncated()),
    };
    out.write_all(b",\"")?;
    out.write_all(name.as_bytes())?;
    out.write_all(b"\":{\"cols\":")?;
    serde_json::to_writer(&mut *out, cols).map_err(std::io::Error::other)?;
    out.write_all(b",\"rows\":[")?;
    match rows {
        Rows::Cells(s) => {
            for (i, row) in s.rows.iter().enumerate() {
                if i > 0 {
                    out.write_all(b",")?;
                }
                serde_json::to_writer(&mut *out, row).map_err(std::io::Error::other)?;
            }
        }
        Rows::Packed(p) => {
            for i in 0..p.len() {
                if i > 0 {
                    out.write_all(b",")?;
                }
                p.write_row(i, out)?;
            }
        }
    }
    out.write_all(b"],\"truncated\":")?;
    out.write_all(if truncated { b"true}" } else { b"false}" })
}

/// Renders the report.
///
/// Pass `compress = false` to embed plain JSON instead of the gzip payload.
pub fn render(result: &CompareResult, compress: bool) -> Result<String> {
    let raw = payload_json(result)?;
    let title = escape_html(&format!("{} → {}", result.meta.a.name, result.meta.b.name));
    render_payload(raw, &title, compress)
}

/// The report for sections some of which are still packed.
///
/// The public [`render`] and [`Section`] are unchanged: this is the route an
/// engine that kept its rows packed takes, and it writes the same JSON.
pub fn render_packed(
    head: &PayloadHead<'_>,
    sections: ReportSections<'_>,
    compress: bool,
) -> Result<String> {
    let raw = payload_json_packed(head, &sections)?;
    let title = escape_html(&format!("{} → {}", head.meta.a.name, head.meta.b.name));
    render_payload(raw, &title, compress)
}

/// The template around a finished payload.
fn render_payload(raw: Vec<u8>, title: &str, compress: bool) -> Result<String> {
    let (payload, mode) = if compress {
        // Level 6, not 9: on the largest report this cap allows, level 9 buys
        // 1.3% of file size for 121% more compression time. The size invariant
        // this project cares about is that only differing cells are embedded,
        // which is what keeps the payload near a megabyte at all.
        (base64(&gzip(&raw)?)?, "gzip")
    } else {
        // The payload sits inside a <script> element, so a literal "</" would end
        // it early.
        let text =
            std::str::from_utf8(&raw).map_err(|_| Error::new("the report payload is not UTF-8"))?;
        (escaped_script_text(text)?, "json")
    };
    drop(raw);

    // Each slot is looked for in the template, in the order the template has
    // them, never in text already put in: replacing them one after another
    // found a slot inside a file name, so `x__PAYLOAD__.csv` took the payload
    // into the page title and left the report blank. One buffer sized up
    // front, because the payload is the whole of the file's size and a buffer
    // grown by doubling aborts on the growth that does not fit.
    let slots = [
        ("__TITLE__", title),
        ("__MODE__", mode),
        ("__PAYLOAD__", payload.as_str()),
    ];
    let need = slots.iter().fold(TEMPLATE.len(), |n, (slot, with)| {
        n - slot.len() + with.len()
    });
    let mut out: Vec<u8> = crate::alloc::sized(need, "the report")?;
    let mut rest = TEMPLATE;
    for (slot, with) in slots {
        let at = rest
            .find(slot)
            .ok_or_else(|| Error::new(format!("the report template has no {slot} slot")))?;
        out.extend_from_slice(&rest.as_bytes()[..at]);
        out.extend_from_slice(with.as_bytes());
        rest = &rest[at + slot.len()..];
    }
    out.extend_from_slice(rest.as_bytes());
    // `&str`s concatenated, so UTF-8 by construction.
    String::from_utf8(out).map_err(|_| Error::new("the report is not UTF-8"))
}

/// `BASE64.encode` that refuses instead of aborting.
fn base64(data: &[u8]) -> Result<String> {
    let n = base64::encoded_len(data.len(), true)
        .ok_or_else(|| Error::new("the report is too large to encode"))?;
    let mut buf = crate::alloc::filled(0u8, n, "the report payload, base64")?;
    let wrote = BASE64
        .encode_slice(data, &mut buf)
        .map_err(|e| Error::new(format!("cannot encode the report: {e}")))?;
    buf.truncate(wrote);
    // base64 is ASCII by construction.
    String::from_utf8(buf).map_err(|_| Error::new("the base64 payload is not UTF-8"))
}

/// JSON made safe to sit inside a `<script>` element: every `<` written as
/// `\u003c`, which JSON reads back as the same character. Escaping only `</`
/// was not enough: a value holding `<!--<script>` puts the HTML parser in the
/// script element's "double escaped" state, where the element's own `</script>`
/// no longer ends it and the report's code is swallowed as data. In JSON a `<`
/// can only stand inside a string, so the rewrite is always valid. Refuses
/// rather than aborts when the copy does not fit.
fn escaped_script_text(s: &str) -> Result<String> {
    // Five extra bytes per `<`; one reserve for all of it rather than a
    // doubling walk.
    let lt = s.bytes().filter(|&b| b == b'<').count();
    let mut out: Vec<u8> = crate::alloc::sized(s.len() + 5 * lt, "the report payload")?;
    for part in s.as_bytes().split_inclusive(|&b| b == b'<') {
        match part.split_last() {
            Some((b'<', head)) => {
                out.extend_from_slice(head);
                out.extend_from_slice(b"\\u003c");
            }
            _ => out.extend_from_slice(part),
        }
    }
    String::from_utf8(out).map_err(|_| Error::new("the report payload is not UTF-8"))
}

/// Deflate blocks, a quarter of a megabyte of payload each.
///
/// Sized by the payload rather than by the thread count on purpose: the same
/// input then produces the same bytes on any machine, which a block per core
/// would not. A quarter rather than a whole megabyte so that the blocks share
/// out evenly: the six-megabyte payload of a fifty-thousand-row report was six
/// blocks over four cores, two rounds of which the second was half idle --
/// 65ms of gzip where a quarter megabyte takes 45ms, for 1% more bytes.
const BLOCK: usize = 1 << 18;

/// Gzips `raw` on every core.
///
/// This used to be described here as the one part of a run that cannot be spread
/// across cores. It can. A gzip stream is a header, a run of deflate blocks and a
/// trailer, and deflate blocks are independent of each other as long as each
/// starts with an empty window -- so the payload is cut into pieces, each piece
/// is deflated on its own thread ending in a full flush, which byte-aligns the
/// output and resets the window, and the pieces are concatenated under one
/// header. `pigz` has done it this way for years.
///
/// One member, not several concatenated ones. Multi-member gzip is legal and
/// `gunzip` reads it, but this payload is decoded by the browser's
/// `DecompressionStream`, and a single deflate stream is the shape every
/// decoder has always handled.
///
/// The cost is one reset window per megabyte, which is under a tenth of a
/// percent of the file; below one block there is nothing to split and the
/// original single-encoder path is used unchanged.
fn gzip(raw: &[u8]) -> Result<Vec<u8>> {
    if raw.len() <= BLOCK {
        // The encoder's output buffer is ours, so it grows through `alloc` like
        // everything else the port holds. What the encoder keeps for itself
        // (its header, the compressor's state and a buffer) flate2 allocates
        // infallibly, so the room for it is asked for first ([`room_for`]).
        let mut out: Vec<u8> = crate::alloc::sized(raw.len() / 2 + 64, "the compressed report")?;
        let mut refused: Option<Error> = None;
        {
            let writer = Checked::new(&mut out, "the compressed report");
            if !room_for(&GZ_ENCODER_STATE) {
                return Err(room_refused(&GZ_ENCODER_STATE, "the report's compressor"));
            }
            let mut encoder = GzEncoder::new(writer, Compression::new(6));
            let wrote = encoder.write_all(raw).and_then(|()| encoder.try_finish());
            refused = encoder.get_mut().failed.take().or(refused);
            if refused.is_none() {
                wrote?;
            }
        }
        return match refused {
            Some(e) => Err(e),
            None => Ok(out),
        };
    }

    // One entry per block, asked for exactly: `collect` would grow the vector
    // by doubling and abort on the growth that does not fit.
    let mut blocks: Vec<&[u8]> =
        crate::alloc::sized(raw.chunks(BLOCK).len(), "the report's gzip blocks")?;
    for chunk in raw.chunks(BLOCK) {
        blocks.push(chunk);
    }
    let last = blocks.len() - 1;
    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .clamp(1, blocks.len());

    // Every allocation the workers make, and every thread started for them, is
    // made holding `turn`, one at a time: a compressor's room is asked for and
    // then taken ([`room_for`]), and another worker's allocation in between
    // could take that room and turn the check into an abort. Compressing
    // allocates nothing, so the blocks are still compressed at once. `turn`
    // holds how many workers have made a compressor and may take a block.
    let turn = Mutex::new(0usize);
    let next = AtomicUsize::new(0);
    let take = || -> Result<Vec<(usize, Vec<u8>, Crc)>> {
        let mut mine = Vec::new();
        let mut counted = false;
        loop {
            // A compressor for each block, made before the block is taken and
            // given back once it is compressed: one held for a worker's whole
            // run gave its room back only at the end, in holes between what
            // the workers kept, where the compressed report found no room it
            // found when each block's was given back at once.
            let mut c = {
                let mut live = my_turn(&turn);
                // No compressor for a block that is not there: the last ones
                // are seen here, before one is made, not after.
                if next.load(Ordering::Relaxed) > last {
                    *live -= usize::from(counted);
                    return Ok(mine);
                }
                if room_for(&COMPRESSOR_STATE) {
                    *live += usize::from(!counted);
                    counted = true;
                    Compress::new(Compression::new(6), false)
                } else {
                    // No room for one more: a worker that has made one takes
                    // the blocks left. Only with room for none is the report
                    // refused, where making one would have aborted.
                    *live -= usize::from(counted);
                    if *live > 0 || next.load(Ordering::Relaxed) > last {
                        return Ok(mine);
                    }
                    return Err(room_refused(&COMPRESSOR_STATE, "the report's compressor"));
                }
            };
            let i = next.fetch_add(1, Ordering::Relaxed);
            if i > last {
                drop(c);
                *my_turn(&turn) -= 1;
                return Ok(mine);
            }
            let block = deflate(&mut c, blocks[i], i == last, &turn)?;
            drop(c);
            let crc = crc_of(blocks[i]);
            let _turn = my_turn(&turn);
            crate::alloc::push(&mut mine, (i, block, crc), "the report's gzip blocks")?;
        }
    };

    let mut pieces = std::thread::scope(|scope| -> Result<Vec<(usize, Vec<u8>, Crc)>> {
        let mut handles = crate::alloc::sized(threads - 1, "the report's gzip blocks")?;
        for _ in 1..threads {
            let spawned = {
                let _turn = my_turn(&turn);
                crate::parallel::spawn_scoped(scope, take)
            };
            match spawned {
                Ok(handle) => handles.push(handle),
                // No room for another thread: those started do the rest.
                Err(_) => break,
            }
        }
        let mut all = take()?;
        for handle in handles {
            let more = handle
                .join()
                .map_err(|_| Error::new("a gzip worker panicked"))??;
            let _turn = my_turn(&turn);
            crate::alloc::room(&mut all, more.len(), "the report's gzip blocks")?;
            all.extend(more);
        }
        Ok(all)
    })?;
    // The block index is unique, so an unstable sort gives the same order and
    // allocates no scratch buffer (the stable sort's would abort at the limit).
    pieces.sort_unstable_by_key(|(i, _, _)| *i);

    // Sized exactly, header, blocks and trailer, so nothing below grows it.
    // Half the payload, as this was once sized, is several times what a
    // report's payload compresses to, and under a heap limit the room the
    // compressors gave back is often a hole the exact size fits and that
    // half does not.
    let len = pieces.iter().map(|(_, data, _)| data.len()).sum::<usize>() + 18;
    let mut out = crate::alloc::sized(len, "the compressed report")?;
    // ID1, ID2, deflate, no flags, no mtime, no extra flags, unknown OS.
    out.extend_from_slice(&[0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 0, 0xff]);
    let mut crc = Crc::new();
    for (_, data, part) in &pieces {
        out.extend_from_slice(data);
        crc.combine(part);
    }
    out.extend_from_slice(&crc.sum().to_le_bytes());
    out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
    Ok(out)
}

/// The gzip workers' turn to allocate ([`gzip`]).
fn my_turn(turn: &Mutex<usize>) -> MutexGuard<'_, usize> {
    turn.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn crc_of(data: &[u8]) -> Crc {
    let mut crc = Crc::new();
    crc.update(data);
    crc
}

/// What flate2 allocates for one `Compress::new(level, false)`, in bytes and
/// in the order it asks: miniz_oxide's state, six blocks, 319,326 bytes.
/// Rust's allocator aborts when any of them fails, and two are larger than the
/// small-allocation reserve covers. Measured with a counting allocator;
/// tests/compressor_state.rs measures them again on every run, so a flate2
/// that asks for other sizes fails there first.
#[doc(hidden)]
pub const COMPRESSOR_STATE: [usize; 6] = [65_712, 85_196, 4_320, 33_026, 65_536, 65_536];

/// What `GzEncoder::new` allocates: its header, a compressor
/// ([`COMPRESSOR_STATE`]) and its 32 KiB input buffer.
#[doc(hidden)]
pub const GZ_ENCODER_STATE: [usize; 8] =
    [10, 65_712, 85_196, 4_320, 33_026, 65_536, 65_536, 32_768];

/// Whether the allocator has room now for the blocks a constructor flate2
/// gives no way to refuse is about to allocate (`sizes`, as measured): each is
/// asked for with `try_reserve_exact`, all held at once and in the same order,
/// then given back for the constructor, called next, to take. The answer is
/// the allocator's own, free blocks included, rather than a guess against the
/// heap limit: `false` exactly where the constructor would have aborted, and
/// only there. The caller sees to it that nothing else on its side allocates
/// in between.
fn room_for(sizes: &[usize]) -> bool {
    let mut held: [Vec<u8>; 8] = Default::default();
    debug_assert!(sizes.len() <= held.len());
    for (hold, &n) in held.iter_mut().zip(sizes) {
        if hold.try_reserve_exact(n).is_err() {
            return false;
        }
    }
    // Given back newest first, the way the blocks were stacked.
    for hold in held.iter_mut().rev() {
        drop(std::mem::take(hold));
    }
    true
}

/// The refusal for state [`room_for`] found no room for.
fn room_refused(sizes: &[usize], what: &'static str) -> Error {
    crate::alloc::refuse(what, sizes.iter().sum())
}

/// One block as raw deflate. `last` sets the final-block bit; anything else ends
/// in a full flush, which is what makes the next block independent of this one.
/// Its output buffer grows holding `turn` ([`gzip`]).
fn deflate(c: &mut Compress, data: &[u8], last: bool, turn: &Mutex<usize>) -> Result<Vec<u8>> {
    let mut out = {
        let _turn = my_turn(turn);
        crate::alloc::sized(data.len() / 2 + 1024, "one compressed block")?
    };
    let mut at = 0;
    while at < data.len() {
        if out.len() == out.capacity() {
            let _turn = my_turn(turn);
            crate::alloc::room(&mut out, 1 << 16, "one compressed block")?;
        }
        let before = c.total_in();
        c.compress_vec(&data[at..], &mut out, FlushCompress::None)
            .map_err(|e| Error::new(format!("cannot compress the report: {e}")))?;
        let moved = (c.total_in() - before) as usize;
        if moved == 0 && out.len() < out.capacity() {
            return Err(Error::new("the compressor stopped taking input"));
        }
        at += moved;
    }
    let flush = if last {
        FlushCompress::Finish
    } else {
        FlushCompress::Full
    };
    // Called until it leaves room in the output buffer, which is how zlib says a
    // flush is finished. Not "until it stops producing bytes": a full flush emits
    // its marker every time it is asked, so that test never comes true.
    loop {
        if out.len() == out.capacity() {
            let _turn = my_turn(turn);
            crate::alloc::room(&mut out, 1 << 16, "one compressed block")?;
        }
        let room = out.capacity() - out.len();
        let before = c.total_out();
        let status = c
            .compress_vec(&[], &mut out, flush)
            .map_err(|e| Error::new(format!("cannot compress the report: {e}")))?;
        if status == Status::StreamEnd || (c.total_out() - before) < room as u64 {
            return Ok(out);
        }
    }
}

fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#x27;")
}

#[cfg(test)]
mod gzip_tests {
    use super::*;
    use std::io::Read;

    /// Compressible, but not so compressible that the blocks come out empty.
    fn payload(n: usize) -> Vec<u8> {
        let mut v = Vec::with_capacity(n + 16);
        let mut x: u32 = 12345;
        while v.len() < n {
            x = x.wrapping_mul(1103515245).wrapping_add(12345);
            v.extend_from_slice(format!("{}-{},", x % 1000, v.len() % 7).as_bytes());
        }
        v.truncate(n);
        v
    }

    fn roundtrip(n: usize) {
        let raw = payload(n);
        let gz = gzip(&raw).expect("gzip");
        let mut got = Vec::new();
        flate2::read::GzDecoder::new(&gz[..])
            .read_to_end(&mut got)
            .expect("gunzip");
        assert_eq!(got.len(), raw.len(), "length at {n}");
        assert_eq!(got, raw, "bytes at {n}");
    }

    #[test]
    fn one_block_takes_the_single_encoder_path() {
        roundtrip(1 << 10);
        roundtrip(BLOCK);
    }

    #[test]
    fn several_blocks_make_one_stream_a_plain_decoder_reads() {
        roundtrip(BLOCK + 1);
        roundtrip(BLOCK * 3 + 17);
    }

    /// The blocks compressed one after another, a new compressor for each,
    /// with nothing else running: the reference the threaded path is held to,
    /// byte for byte.
    fn one_compressor_a_block(raw: &[u8]) -> Vec<u8> {
        let blocks: Vec<&[u8]> = raw.chunks(BLOCK).collect();
        let mut out = vec![0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 0, 0xff];
        let mut crc = Crc::new();
        for (i, block) in blocks.iter().enumerate() {
            let mut c = Compress::new(Compression::new(6), false);
            let turn = Mutex::new(0);
            out.extend(deflate(&mut c, block, i == blocks.len() - 1, &turn).expect("deflate"));
            crc.combine(&crc_of(block));
        }
        out.extend_from_slice(&crc.sum().to_le_bytes());
        out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
        out
    }

    /// The workers, taking their turns to allocate, write the bytes one
    /// compressor a block one after another does, so a report is the same
    /// file on any number of cores.
    #[test]
    fn threaded_gzip_writes_the_bytes_of_one_block_after_another() {
        for n in [BLOCK + 1, BLOCK * 3 + 17, BLOCK * 9] {
            let raw = payload(n);
            assert_eq!(
                gzip(&raw).expect("gzip"),
                one_compressor_a_block(&raw),
                "at {n}"
            );
        }
    }

    /// Runs this test binary again for the test `name` alone, with `CHILD`
    /// set to `value`; the child's exit status (`None`: it hung) and stderr.
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    fn child(name: &str, value: &str) -> (Option<std::process::ExitStatus>, String) {
        let exe = std::env::current_exe().expect("the test binary");
        let mut child = std::process::Command::new(exe)
            .args([
                "--exact",
                &format!("report::gzip_tests::{name}"),
                "--test-threads=1",
                "--nocapture",
            ])
            .env(no_room::CHILD, value)
            // With a backtrace asked for, the abort's report allocates at the
            // limit and deadlocks in the allocation error hook; the deadline is
            // for that.
            .env("RUST_BACKTRACE", "0")
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("the test binary runs");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        let status = loop {
            if let Some(status) = child.try_wait().expect("wait") {
                break Some(status);
            }
            if std::time::Instant::now() > deadline {
                let _ = child.kill();
                let _ = child.wait();
                break None;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        };
        let mut stderr = String::new();
        if let Some(mut pipe) = child.stderr.take() {
            let _ = pipe.read_to_string(&mut stderr);
        }
        (status, stderr)
    }

    /// A gzip with no room for the compressor's state refuses rather than
    /// aborting. flate2 allocates that state infallibly, a few hundred
    /// kilobytes of it, far more than the small-allocation reserve covers;
    /// the room is asked for first. The abort is the whole process, so the
    /// case runs in a child: this test binary again, running only this test,
    /// with the limit set inside.
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    #[test]
    fn gzip_with_no_room_for_the_compressor_refuses() {
        if let Some(room) = no_room::asked() {
            let got = no_room::gzip_with(room);
            let e = got.expect_err("a gzip with no room for the compressor must refuse");
            let m = e.to_string();
            assert!(m.starts_with("out of memory: "), "{m}");
            return;
        }
        // A few kilobytes of headroom: enough for the block list, far too
        // little for the compressor's state.
        let (status, stderr) = child("gzip_with_no_room_for_the_compressor_refuses", "16384");
        assert!(
            status.is_some_and(|s| s.success()),
            "the child ended with {status:?} (None: it hung):\n{stderr}"
        );
    }

    /// At every heap limit from no headroom to room for every worker, a gzip
    /// either answers, with the bytes it gives without a limit, or refuses:
    /// never an abort.
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    #[test]
    fn gzip_under_any_limit_answers_or_refuses_and_never_aborts() {
        if let Some(room) = no_room::asked() {
            let raw = payload(BLOCK * 4 + 1);
            match no_room::gzip_with(room) {
                Ok(gz) => {
                    assert_eq!(gz, one_compressor_a_block(&raw), "the bytes at {room}");
                    eprintln!("answered");
                }
                Err(e) => {
                    let m = e.to_string();
                    assert!(m.starts_with("out of memory: "), "{m}");
                    eprintln!("refused: {m}");
                }
            }
            return;
        }
        let mut answered = Vec::new();
        let mut refused = Vec::new();
        // From nothing to about four compressors and their blocks' output.
        for room in (0..=2048).step_by(64) {
            let (status, stderr) = child(
                "gzip_under_any_limit_answers_or_refuses_and_never_aborts",
                &(room << 10).to_string(),
            );
            assert!(
                status.is_some_and(|s| s.success()),
                "at {room} KB of headroom the child ended with {status:?} (None: it \
                 hung):\n{stderr}"
            );
            if stderr.contains("answered") {
                answered.push(room);
            } else {
                refused.push(room);
            }
        }
        assert!(
            !answered.is_empty() && !refused.is_empty(),
            "answered at {answered:?} KB, refused at {refused:?} KB"
        );
    }

    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    mod no_room {
        use std::ffi::c_int;

        /// Set in a child: the headroom, in bytes, to run the gzip with.
        pub const CHILD: &str = "COMPARA_TEST_GZIP_HEADROOM";

        /// The headroom this process is a child for, if it is one.
        pub fn asked() -> Option<u64> {
            std::env::var(CHILD).ok()?.parse().ok()
        }

        #[repr(C)]
        struct RLimit {
            cur: u64,
            max: u64,
        }

        unsafe extern "C" {
            fn getrlimit(resource: c_int, rlim: *mut RLimit) -> c_int;
            fn setrlimit(resource: c_int, rlim: *const RLimit) -> c_int;
        }

        const RLIMIT_DATA: c_int = 2;

        fn data_limit() -> RLimit {
            let mut now = RLimit { cur: 0, max: 0 };
            // SAFETY: `now` is a valid, writable rlimit for the call to fill.
            assert_eq!(unsafe { getrlimit(RLIMIT_DATA, &mut now) }, 0);
            now
        }

        /// `VmData`, in bytes.
        fn data_in_use() -> u64 {
            let status = std::fs::read_to_string("/proc/self/status").expect("/proc");
            let line = status
                .lines()
                .find(|l| l.starts_with("VmData:"))
                .expect("VmData");
            let kb: String = line.chars().filter(char::is_ascii_digit).collect();
            kb.parse::<u64>().expect("a number") * 1024
        }

        /// The gzip of a payload over three blocks, under a heap limit
        /// `room` bytes above what is in use once the payload is built.
        pub fn gzip_with(room: u64) -> crate::Result<Vec<u8>> {
            // Built before the limit, so the payload's own allocation is not
            // what the limit refuses.
            let raw = super::payload(super::BLOCK * 4 + 1);
            // Give back any reserve, so a large allocation cannot be served
            // from it.
            while crate::alloc::release_reserve() {}
            let was = data_limit();
            let cap = data_in_use() + room;
            let new = RLimit {
                cur: cap,
                max: was.max,
            };
            // SAFETY: a valid rlimit whose soft limit is at most the hard one.
            assert_eq!(unsafe { setrlimit(RLIMIT_DATA, &new) }, 0);
            // One arena for every thread, as the binary has under a limit.
            crate::memory::one_heap_under_limit();
            let got = super::gzip(&raw);
            // SAFETY: `was` is the rlimit getrlimit filled in above.
            let _ = unsafe { setrlimit(RLIMIT_DATA, &was) };
            got
        }
    }
}
