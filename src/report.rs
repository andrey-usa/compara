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
use std::sync::{Condvar, Mutex, MutexGuard, RwLock};

use serde::Serialize;

use crate::contract::{ColumnStat, CompareResult, Counts, Meta, Section};
use crate::error::{Error, Result};
use crate::options::Options;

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
    /// Where the buffer's bytes go once it holds a batch of them, for a
    /// payload written as it is made rather than held whole.
    spill: Option<&'a mut (dyn Spill + 'a)>,
}

impl<'a> Checked<'a> {
    pub(crate) fn new(out: &'a mut Vec<u8>, what: &'static str) -> Self {
        Checked {
            out,
            what,
            failed: None,
            spill: None,
        }
    }

    /// A buffer that hands its bytes to `spill` a batch at a time, before
    /// more are written: the buffer never holds much more than a batch.
    fn spilling(out: &'a mut Vec<u8>, what: &'static str, spill: &'a mut (dyn Spill + 'a)) -> Self {
        Checked {
            out,
            what,
            failed: None,
            spill: Some(spill),
        }
    }

    /// The refusal a write met, if one did: the cause of the write error.
    pub(crate) fn refused(&mut self) -> Option<Error> {
        self.failed.take()
    }

    /// The buffer, for a row whose JSON is `most` bytes at most, asked for
    /// once where that is a piece or less ([`PIECE`]) and a piece at a time
    /// where it is more ([`Pieces`]).
    pub(crate) fn pieces(&mut self, most: usize) -> std::io::Result<Pieces<'_, 'a>> {
        let left = most.min(PIECE);
        self.with_room(left)?;
        Ok(Pieces { out: self, left })
    }

    /// The buffer, with room for `bytes` more, for a writer that knows the
    /// most it will write: it asks once and writes straight into the buffer,
    /// not a call through this writer's check for each piece of a row.
    fn with_room(&mut self, bytes: usize) -> std::io::Result<&mut Vec<u8>> {
        if bytes > 0 {
            self.spill_if_full()?;
        }
        if let Err(e) = self.room(bytes) {
            self.failed = Some(e);
            return Err(std::io::Error::other("out of memory"));
        }
        Ok(self.out)
    }

    /// Room for `bytes` more. A spilling buffer grows to its batch and a
    /// little over, exactly, not by doubling past it: the batch is spilled
    /// before the buffer would have to hold more.
    fn room(&mut self, bytes: usize) -> Result<()> {
        let (len, cap) = (self.out.len(), self.out.capacity());
        match &self.spill {
            Some(s) if cap - len < bytes => {
                let to = len
                    .saturating_add(bytes)
                    .max(cap.saturating_mul(2).min(s.batch() + PIECE));
                let _turn = s.turn().map(my_turn);
                crate::alloc::grow(self.out, to - len, self.what)
            }
            _ => crate::alloc::room(self.out, bytes, self.what),
        }
    }

    /// Spills a full batch, more bytes being on their way: only then is it
    /// known that the bytes held are not the payload's last.
    fn spill_if_full(&mut self) -> std::io::Result<()> {
        if let Some(s) = self.spill.as_deref_mut()
            && self.out.len() >= s.batch()
            && let Err(e) = s.spill(self.out)
        {
            self.failed = Some(e);
            return Err(std::io::Error::other("the report was not written"));
        }
        Ok(())
    }
}

impl Write for Checked<'_> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.spill_if_full()?;
        // A spilling buffer takes no more than it is to hold, and the rest of
        // a long name or cell once that is spilled.
        let n = match &self.spill {
            Some(s) => (s.batch() + PIECE).saturating_sub(self.out.len()).max(1),
            None => buf.len(),
        };
        let now = &buf[..buf.len().min(n)];
        if let Err(e) = self.room(now.len()) {
            self.failed = Some(e);
            return Err(std::io::Error::other("out of memory"));
        }
        self.out.extend_from_slice(now);
        Ok(now.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The most a row's writer asks room for at once, and so the room past a
/// spilling buffer's batch for the piece that crosses it.
const PIECE: usize = 1 << 16;

/// The text of a cell written at once, its JSON at most a piece: a byte
/// escaped is at most six, and there are the quotes.
const CELL_PIECE: usize = PIECE / 8;

/// The buffer a row writes its JSON into, with room for a piece of it at a
/// time. Room for a whole row at the most its JSON can be was six times the
/// row's text: 48 MB for a changed row with a cell of 4 MB, where the rows'
/// lists hold 8.
pub(crate) struct Pieces<'o, 'a> {
    out: &'o mut Checked<'a>,
    /// The room had and not yet given out.
    left: usize,
}

impl Pieces<'_, '_> {
    /// The buffer, with room for `bytes` more, a piece at most. The room is
    /// counted down rather than read off the buffer, so a row asked for whole
    /// asks nothing more.
    #[inline]
    pub(crate) fn room(&mut self, bytes: usize) -> io::Result<&mut Vec<u8>> {
        debug_assert!(bytes <= PIECE, "more than a piece at once");
        if bytes > self.left {
            self.out.with_room(PIECE)?;
            self.left = PIECE;
        }
        self.left -= bytes;
        Ok(self.out.out)
    }

    /// An absent cell as `null`, a present one as the JSON string it is, in
    /// at most six bytes a byte of text and eight more.
    pub(crate) fn text(&mut self, text: Option<&str>) -> io::Result<()> {
        let Some(mut rest) = text else {
            self.room(4)?.extend_from_slice(b"null");
            return Ok(());
        };
        let mut first = true;
        loop {
            let (now, later) = rest.split_at(char_boundary_within(rest, CELL_PIECE));
            let buf = self.room(now.len() * 6 + 2)?;
            let at = buf.len();
            serde_json::to_writer(&mut *buf, now).map_err(io::Error::other)?;
            // One string to its reader: the quotes between its pieces go.
            if !first {
                buf.remove(at);
            }
            if later.is_empty() {
                return Ok(());
            }
            buf.pop();
            (rest, first) = (later, false);
        }
    }
}

/// The most bytes of `s`, `most` or fewer, that end between characters.
fn char_boundary_within(s: &str, most: usize) -> usize {
    if s.len() <= most {
        return s.len();
    }
    (0..=most)
        .rev()
        .find(|&at| s.is_char_boundary(at))
        .unwrap_or(0)
}

/// Takes a payload's bytes a batch at a time as they are written, so that no
/// whole payload is held: compresses or escapes them and writes them on.
trait Spill {
    /// How many bytes the buffer holds before they are spilled.
    fn batch(&self) -> usize;
    /// Takes what `buf` holds, more bytes being on their way, and leaves in
    /// it what has to wait for them (a part block, a part character).
    fn spill(&mut self, buf: &mut Vec<u8>) -> Result<()>;
    /// Takes what `buf` holds, the payload's last bytes, and ends the payload.
    fn finish(&mut self, buf: &mut Vec<u8>) -> Result<()>;
    /// The turn the payload's buffer grows in, where other threads allocate
    /// beside it ([`Lanes::turn`]).
    fn turn(&self) -> Option<&Mutex<usize>> {
        None
    }
}

/// The result as JSON, written through a buffer that can refuse instead of
/// aborting.
fn payload_json(result: &CompareResult, writer: &mut Checked<'_>) -> Result<()> {
    let wrote = serde_json::to_writer(&mut *writer, result);
    if let Some(e) = writer.failed.take() {
        return Err(e);
    }
    wrote?;
    Ok(())
}

/// A report row that writes itself, still held packed.
pub trait PackedRow {
    /// How many rows the list holds.
    fn len(&self) -> usize;
    /// Whether the list holds none.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// Whether the list held more rows than the report shows.
    fn truncated(&self) -> bool;
    /// One row, as the JSON the cells would give.
    fn write_row(&self, i: usize, out: &mut Checked<'_>) -> std::io::Result<()>;
}

/// The columns a packed section's rows are headed by: the key's, then those
/// of `columns`. Written from the names where they are: a name can be
/// megabytes long.
#[derive(Clone, Copy)]
pub struct RowHeader<'a> {
    pub key: &'a [String],
    pub columns: &'a [ColumnStat],
}

impl Serialize for RowHeader<'_> {
    fn serialize<S: serde::Serializer>(&self, to: S) -> std::result::Result<S::Ok, S::Error> {
        to.collect_seq(self.key.iter().chain(self.columns.iter().map(|c| &c.name)))
    }
}

/// One section of the report: decoded into cells, or still packed.
pub enum Rows<'a> {
    Cells(&'a Section),
    Packed(&'a (dyn PackedRow + 'a), RowHeader<'a>),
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

impl<'a> PayloadHead<'a> {
    /// Of `result`.
    pub fn of(result: &'a CompareResult) -> Self {
        PayloadHead {
            meta: &result.meta,
            counts: &result.counts,
            columns: &result.columns,
        }
    }
}

/// The payload as JSON, the sections last.
///
/// The sections go last so that a list still held packed is written and freed
/// before the next is written: the payload's buffer then takes the room the
/// decoded cells would have needed, beside it.
fn payload_json_packed(
    head: &PayloadHead<'_>,
    sections: &ReportSections<'_>,
    writer: &mut Checked<'_>,
) -> Result<()> {
    let mut refused: Option<Error> = None;
    {
        let mut step = |f: &mut dyn FnMut(&mut Checked<'_>) -> std::io::Result<()>| {
            if refused.is_none()
                && let Err(e) = f(writer)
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
        None => Ok(()),
    }
}

/// One section: `"name":{"cols":[...],"rows":[...],"truncated":bool}`.
fn write_section(out: &mut Checked<'_>, name: &str, rows: &Rows<'_>) -> std::io::Result<()> {
    let truncated = match rows {
        Rows::Cells(s) => s.truncated,
        Rows::Packed(p, _) => p.truncated(),
    };
    out.write_all(b",\"")?;
    out.write_all(name.as_bytes())?;
    out.write_all(b"\":{\"cols\":")?;
    match rows {
        Rows::Cells(s) => serde_json::to_writer(&mut *out, &s.cols),
        Rows::Packed(_, header) => serde_json::to_writer(&mut *out, header),
    }
    .map_err(std::io::Error::other)?;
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
        Rows::Packed(p, _) => {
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
    in_memory(|out| write(result, compress, out))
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
    in_memory(|out| write_packed(head, &sections, compress, out))
}

/// What stopped a report being written to a writer: the report's own
/// refusal (what did not fit, and its size), or the writer's error.
#[derive(Debug)]
pub enum WriteError {
    /// The report did not fit, or could not be made.
    Refused(Error),
    /// The writer's own error.
    Write(io::Error),
}

/// Writes [`render`]'s report to `out` as it is made: the payload goes
/// through gzip and base64 (or the script escape) a block at a time, each
/// block compressed on the gzip lanes while the next is written, so no whole
/// payload, compressed payload or page is held. Returns the bytes
/// written, which are [`render`]'s.
///
/// A refusal or a write error can come once some of the report is written:
/// `out` should be a file that is put at its name only once this returns
/// `Ok` ([`crate::output::Output`]).
pub fn write(
    result: &CompareResult,
    compress: bool,
    out: &mut dyn Write,
) -> std::result::Result<u64, WriteError> {
    let title = escape_html(&format!("{} → {}", result.meta.a.name, result.meta.b.name));
    let lanes = lanes_for(&result.meta.options);
    write_html(&title, compress, lanes, out, &mut |w| {
        payload_json(result, w)
    })
}

/// [`render_packed`]'s report, written to `out` as [`write`] writes.
pub fn write_packed(
    head: &PayloadHead<'_>,
    sections: &ReportSections<'_>,
    compress: bool,
    out: &mut dyn Write,
) -> std::result::Result<u64, WriteError> {
    let title = escape_html(&format!("{} → {}", head.meta.a.name, head.meta.b.name));
    let lanes = lanes_for(&head.meta.options);
    write_html(&title, compress, lanes, out, &mut |w| {
        payload_json_packed(head, sections, w)
    })
}

/// The report [`write`] or [`write_packed`] writes, made whole in a string
/// through the checked allocator: for a writer that cannot take back part of
/// a report (standard output, a name written in place).
pub fn in_memory(
    write: impl FnOnce(&mut dyn Write) -> std::result::Result<u64, WriteError>,
) -> Result<String> {
    let mut page: Vec<u8> = Vec::new();
    let mut out = Checked::new(&mut page, "the report");
    match write(&mut out) {
        Ok(_) => {}
        Err(WriteError::Refused(e)) => return Err(e),
        Err(WriteError::Write(e)) => {
            return Err(out
                .refused()
                .unwrap_or_else(|| Error::new(format!("cannot write the report: {e}"))));
        }
    }
    // `&str`s and ASCII written, and a payload checked to be UTF-8.
    String::from_utf8(page).map_err(|_| Error::new("the report is not UTF-8"))
}

/// [`in_memory`]'s report made in a file of `dir` instead, for a run under a
/// stated budget, which counts what [`write`] holds and no page. Returns the
/// file, at its start, and the report's size in bytes. The summary bound for
/// object storage is made in one too.
pub fn in_file(
    dir: &crate::source::TempDir,
    write: impl FnOnce(&mut dyn Write) -> std::result::Result<u64, WriteError>,
) -> Result<(std::fs::File, u64)> {
    use std::io::Seek as _;
    let mut page = dir.dir().create("output")?;
    let bytes = write(&mut page).map_err(|e| match e {
        WriteError::Refused(e) => e,
        WriteError::Write(e) if crate::source::no_room(&e) => {
            let had = crate::source::room_had(dir.path(), &page);
            let what = "the report or summary made there first,";
            crate::source::no_room_in_temp(&e, e.kind(), what, had)
        }
        WriteError::Write(e) => Error::from(e),
    })?;
    page.rewind()?;
    Ok((page, bytes))
}

/// The template around a payload `json` writes, written to `out` as the
/// payload is made, compressed on `lanes` gzip lanes.
///
/// Each slot is looked for in the template, in the order the template has
/// them, never in text already put in: replacing them one after another found
/// a slot inside a file name, so `x__PAYLOAD__.csv` took the payload into the
/// page title and left the report blank.
fn write_html(
    title: &str,
    compress: bool,
    lanes: usize,
    out: &mut dyn Write,
    json: &mut dyn FnMut(&mut Checked<'_>) -> Result<()>,
) -> std::result::Result<u64, WriteError> {
    let mode = if compress { "gzip" } else { "json" };
    let mut rest = TEMPLATE;
    let mut before = [""; 3];
    for (i, slot) in ["__TITLE__", "__MODE__", "__PAYLOAD__"]
        .into_iter()
        .enumerate()
    {
        let at = rest.find(slot).ok_or_else(|| {
            WriteError::Refused(Error::new(format!(
                "the report template has no {slot} slot"
            )))
        })?;
        before[i] = &rest[..at];
        rest = &rest[at + slot.len()..];
    }
    // Made before the writer, whose writes take their turn.
    let lanes = if compress {
        Some(Lanes::new(lanes).map_err(WriteError::Refused)?)
    } else {
        None
    };
    let mut sink = Sink::new(out).map_err(WriteError::Refused)?;
    sink.turn = lanes.as_ref().filter(|l| l.limited).map(|l| &l.turn);
    let wrote = (|| -> Result<()> {
        for piece in [before[0], title, before[1], mode, before[2]] {
            sink.put(piece.as_bytes())?;
        }
        let mut buf: Vec<u8> = Vec::new();
        if let Some(lanes) = &lanes {
            // Level 6, not 9: on the largest report this cap allows, level 9
            // buys 1.3% of file size for 121% more compression time. The size
            // invariant this project cares about is that only differing cells
            // are embedded, which is what keeps the payload near a megabyte
            // at all.
            std::thread::scope(|scope| {
                let mut gz = GzipStream::new(&mut sink, lanes, scope);
                payload_through(&mut buf, &mut gz, json)
            })?;
        } else {
            // The payload sits inside a <script> element, so a literal "</"
            // would end it early.
            let mut text = ScriptText { sink: &mut sink };
            payload_through(&mut buf, &mut text, json)?;
        }
        drop(buf);
        sink.put(rest.as_bytes())?;
        sink.flush()
    })();
    match (wrote, sink.failed.take()) {
        (Ok(()), _) => Ok(sink.written),
        // The writer's error is the cause; what the payload's writer then
        // said is its symptom.
        (Err(_), Some(e)) => Err(WriteError::Write(e)),
        (Err(e), None) => Err(WriteError::Refused(e)),
    }
}

/// The payload `json` writes, handed to `spill` a batch at a time, the last
/// of it at the end.
fn payload_through(
    buf: &mut Vec<u8>,
    spill: &mut dyn Spill,
    json: &mut dyn FnMut(&mut Checked<'_>) -> Result<()>,
) -> Result<()> {
    {
        let mut writer = Checked::spilling(buf, "the report payload", spill);
        json(&mut writer)?;
    }
    spill.finish(buf)
}

/// The report's writer, through a buffer of its own: the payload comes to
/// it in pieces of a few bytes (base64 of a block's tail, an escape).
struct Sink<'w> {
    out: &'w mut dyn Write,
    /// The turn writing to `out` takes, where `out` may allocate while the
    /// gzip lanes do ([`Lanes::turn`]).
    turn: Option<&'w Mutex<usize>>,
    buf: Vec<u8>,
    at: usize,
    written: u64,
    /// The writer's error, kept as the cause of the failure the report's
    /// own writers then see.
    failed: Option<io::Error>,
}

/// The size of the report's write buffer.
const SINK: usize = 1 << 16;

impl<'w> Sink<'w> {
    fn new(out: &'w mut dyn Write) -> Result<Self> {
        Ok(Sink {
            out,
            turn: None,
            buf: crate::alloc::filled(0u8, SINK, "the report's write buffer")?,
            at: 0,
            written: 0,
            failed: None,
        })
    }

    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        if bytes.len() > self.buf.len() - self.at {
            self.drain()?;
            if bytes.len() > self.buf.len() {
                let wrote = {
                    let _turn = self.turn.map(my_turn);
                    self.out.write_all(bytes)
                };
                wrote.map_err(|e| self.fail(e))?;
                self.written += bytes.len() as u64;
                return Ok(());
            }
        }
        self.buf[self.at..self.at + bytes.len()].copy_from_slice(bytes);
        self.at += bytes.len();
        self.written += bytes.len() as u64;
        Ok(())
    }

    /// At least `n` bytes of the buffer to write into, then [`Sink::wrote`].
    fn spare(&mut self, n: usize) -> Result<&mut [u8]> {
        if self.buf.len() - self.at < n {
            self.drain()?;
        }
        Ok(&mut self.buf[self.at..])
    }

    fn wrote(&mut self, n: usize) {
        self.at += n;
        self.written += n as u64;
    }

    fn drain(&mut self) -> Result<()> {
        if self.at > 0 {
            let wrote = {
                let _turn = self.turn.map(my_turn);
                self.out.write_all(&self.buf[..self.at])
            };
            self.at = 0;
            wrote.map_err(|e| self.fail(e))?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.drain()?;
        let flushed = {
            let _turn = self.turn.map(my_turn);
            self.out.flush()
        };
        flushed.map_err(|e| self.fail(e))
    }

    fn fail(&mut self, e: io::Error) -> Error {
        let said = Error::new(format!("cannot write the report: {e}"));
        self.failed = Some(e);
        said
    }
}

/// The payload as JSON made safe to sit inside a `<script>` element: every
/// `<` written as `<`, which JSON reads back as the same character.
/// Escaping only `</` was not enough: a value holding `<!--<script>` puts the
/// HTML parser in the script element's "double escaped" state, where the
/// element's own `</script>` no longer ends it and the report's code is
/// swallowed as data. In JSON a `<` can only stand inside a string, so the
/// rewrite is always valid. The payload is checked to be UTF-8 as it goes: a
/// character cut by a batch's end waits for the rest of it.
struct ScriptText<'s, 'w> {
    sink: &'s mut Sink<'w>,
}

impl ScriptText<'_, '_> {
    /// Writes the longest whole-character part of `buf` and leaves the rest.
    fn put(&mut self, buf: &mut Vec<u8>) -> Result<()> {
        let whole = match std::str::from_utf8(buf) {
            Ok(_) => buf.len(),
            // A character cut short at the end: the rest is on its way.
            Err(e) if e.error_len().is_none() => e.valid_up_to(),
            Err(_) => return Err(Error::new("the report payload is not UTF-8")),
        };
        for part in buf[..whole].split_inclusive(|&b| b == b'<') {
            match part.split_last() {
                Some((b'<', head)) => {
                    self.sink.put(head)?;
                    self.sink.put(b"\\u003c")?;
                }
                _ => self.sink.put(part)?,
            }
        }
        buf.drain(..whole);
        Ok(())
    }
}

impl Spill for ScriptText<'_, '_> {
    fn batch(&self) -> usize {
        BLOCK
    }

    fn spill(&mut self, buf: &mut Vec<u8>) -> Result<()> {
        self.put(buf)
    }

    fn finish(&mut self, buf: &mut Vec<u8>) -> Result<()> {
        self.put(buf)?;
        if buf.is_empty() {
            Ok(())
        } else {
            Err(Error::new("the report payload is not UTF-8"))
        }
    }
}

/// Standard base64, padded, of bytes that come a piece at a time: the same
/// text as one encode of them all. Pieces are cut at whole groups of three,
/// the tail held for the next.
struct Base64 {
    held: [u8; 3],
    n: usize,
}

impl Base64 {
    fn put(&mut self, sink: &mut Sink<'_>, mut data: &[u8]) -> Result<()> {
        if self.n > 0 {
            let take = (3 - self.n).min(data.len());
            self.held[self.n..self.n + take].copy_from_slice(&data[..take]);
            self.n += take;
            data = &data[take..];
            if self.n < 3 {
                return Ok(());
            }
            let held = self.held;
            self.encode(sink, &held)?;
            self.n = 0;
        }
        let whole = data.len() / 3 * 3;
        let (body, tail) = data.split_at(whole);
        let mut body = body;
        while !body.is_empty() {
            let room = sink.spare(4)?;
            let take = (room.len() / 4 * 3).min(body.len());
            let (now, later) = body.split_at(take);
            let wrote = BASE64
                .encode_slice(now, room)
                .map_err(|e| Error::new(format!("cannot encode the report: {e}")))?;
            sink.wrote(wrote);
            body = later;
        }
        self.held[..tail.len()].copy_from_slice(tail);
        self.n = tail.len();
        Ok(())
    }

    fn encode(&self, sink: &mut Sink<'_>, data: &[u8]) -> Result<()> {
        let room = sink.spare(4)?;
        let wrote = BASE64
            .encode_slice(data, room)
            .map_err(|e| Error::new(format!("cannot encode the report: {e}")))?;
        sink.wrote(wrote);
        Ok(())
    }

    /// The last group, padded.
    fn finish(&mut self, sink: &mut Sink<'_>) -> Result<()> {
        if self.n > 0 {
            let held = self.held;
            self.encode(sink, &held[..self.n])?;
            self.n = 0;
        }
        Ok(())
    }
}

/// The gzip of a payload that comes a block at a time, base64 encoded onto
/// the report's writer: the bytes [`gzip`] gives for the whole payload.
///
/// A payload of one block or less is compressed by one encoder, as [`gzip`]
/// compresses it; it is held until it is known to be no more. A longer one is
/// cut into [`BLOCK`]s, each deflated on its own under one header and
/// trailer. Each block is handed to the [`Lanes`] as soon as the payload's
/// writer has written past it, and compressed there while the writer goes on
/// with the next: writing and compressing overlap, and the compressed blocks
/// are written out in order as they are done.
struct GzipStream<'s, 'w, 'p, 'e> {
    sink: &'s mut Sink<'w>,
    base64: Base64,
    /// The header is written and blocks have gone to the lanes.
    started: bool,
    crc: Crc,
    /// The payload's length so far, modulo 2^32 as gzip keeps it.
    len: u32,
    lanes: &'e Lanes,
    scope: &'p std::thread::Scope<'p, 'e>,
    /// The workers to start: one a lane.
    want: usize,
    workers: Vec<crate::parallel::Handle<'p, ()>>,
}

impl<'s, 'w, 'p, 'e> GzipStream<'s, 'w, 'p, 'e> {
    fn new(
        sink: &'s mut Sink<'w>,
        lanes: &'e Lanes,
        scope: &'p std::thread::Scope<'p, 'e>,
    ) -> Self {
        GzipStream {
            sink,
            base64: Base64 { held: [0; 3], n: 0 },
            started: false,
            crc: Crc::new(),
            len: 0,
            lanes,
            scope,
            want: lanes.budget / ROUNDS,
            workers: Vec::new(),
        }
    }

    fn put(&mut self, bytes: &[u8]) -> Result<()> {
        self.base64.put(self.sink, bytes)
    }

    /// The workers, started at the first block. One that cannot be started
    /// leaves its share to those that were, or, with none, to the writer.
    fn start(&mut self) {
        let lanes = self.lanes;
        if crate::alloc::grow(&mut self.workers, self.want, "the report's gzip lanes").is_err() {
            return;
        }
        for _ in 0..self.want {
            let spawned = {
                let _turn = my_turn(&lanes.turn);
                crate::parallel::spawn_scoped(self.scope, move || lane(lanes))
            };
            match spawned {
                Ok(handle) => self.workers.push(handle),
                Err(_) => break,
            }
        }
    }

    /// Hands `buf`'s first `whole` bytes to the lanes, whole blocks or, with
    /// `last`, the payload's last bytes; leaves the rest in `buf`, which then
    /// holds a buffer of its own. Waits, writing out the oldest blocks, while
    /// as many blocks as the lanes may hold are in flight.
    fn hand_over(&mut self, buf: &mut Vec<u8>, whole: usize, last: bool) -> Result<()> {
        if !self.started {
            self.put(&GZIP_HEADER)?;
            self.started = true;
            self.start();
        }
        let lanes = self.lanes;
        let count = whole.div_ceil(BLOCK);
        let units = lanes.data.len();
        let at = loop {
            {
                let ring = lanes.ring();
                // A unit longer than the lanes hold goes alone.
                if ring.len < units && (ring.len == 0 || ring.blocks + count <= lanes.budget) {
                    break (ring.head + ring.len) % units;
                }
            }
            self.write_oldest()?;
        };
        {
            // The writer's allocations while the workers run take their turn
            // with the workers' ([`Lanes::turn`]).
            let _turn = my_turn(&lanes.turn);
            {
                let mut ring = lanes.ring();
                let pieces = &mut ring.units[at].pieces;
                if pieces.len() < count {
                    crate::alloc::grow(pieces, count - pieces.len(), "the report's gzip blocks")?;
                    pieces.resize_with(count, || None);
                }
            }
            // The unit's bytes go to its place in the ring, and the payload
            // goes on in the buffer that place held, the bytes past the unit
            // copied there: never more than a block and a piece.
            let mut data = write_lock(&lanes.data[at]);
            let rest = buf.len() - whole;
            std::mem::swap(&mut *data, buf);
            if !last && buf.capacity() < FILL {
                let grown = crate::alloc::grow(buf, FILL, "the report payload");
                if let Err(e) = grown {
                    std::mem::swap(&mut *data, buf);
                    return Err(e);
                }
            }
            debug_assert!(last || rest > 0);
            buf.extend_from_slice(&data[whole..]);
            data.truncate(whole);
        }
        self.len = self.len.wrapping_add(whole as u32);
        {
            let mut ring = lanes.ring();
            let unit = &mut ring.units[at];
            unit.count = count;
            unit.next = 0;
            unit.done = 0;
            unit.last = last;
            ring.len += 1;
            ring.blocks += count;
        }
        if count >= self.workers.len() {
            lanes.work.notify_all();
        } else {
            for _ in 0..count {
                lanes.work.notify_one();
            }
        }
        // Blocks already compressed are written out now, their room given
        // back.
        while lanes.ring().oldest_done() {
            self.write_oldest()?;
        }
        Ok(())
    }

    /// Writes out the oldest unit in flight once its blocks are compressed,
    /// and gives its place back. With no worker left to compress them, the
    /// writer compresses them itself.
    fn write_oldest(&mut self) -> Result<()> {
        let lanes = self.lanes;
        let units = lanes.data.len();
        let (at, count) = {
            let mut ring = lanes.ring();
            loop {
                if let Some(e) = ring.failed.take() {
                    ring.closing = true;
                    return Err(e);
                }
                if ring.len == 0 {
                    return Ok(());
                }
                let unit = &ring.units[ring.head];
                if unit.done == unit.count {
                    break (ring.head, unit.count);
                }
                if ring.stopped >= self.workers.len() {
                    drop(ring);
                    if !compress_one(lanes)? {
                        return Err(Error::new("a compressed block went missing"));
                    }
                    ring = lanes.ring();
                    continue;
                }
                ring = lanes
                    .done
                    .wait(ring)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        };
        for i in 0..count {
            let piece = lanes.ring().units[at].pieces[i].take();
            let (block, crc) =
                piece.ok_or_else(|| Error::new("a compressed block went missing"))?;
            self.put(&block)?;
            self.crc.combine(&crc);
        }
        {
            let mut ring = lanes.ring();
            ring.head = (at + 1) % units;
            ring.len -= 1;
            ring.blocks -= count;
        }
        write_lock(&lanes.data[at]).clear();
        Ok(())
    }

    /// Stops the workers and waits for them to end.
    fn close(&mut self) {
        self.lanes.ring().closing = true;
        self.lanes.work.notify_all();
        for handle in self.workers.drain(..) {
            // A worker that panicked said so in the ring ([`Worker`]).
            let _ = handle.join();
        }
    }
}

impl Drop for GzipStream<'_, '_, '_, '_> {
    fn drop(&mut self) {
        self.close();
    }
}

impl Spill for GzipStream<'_, '_, '_, '_> {
    fn batch(&self) -> usize {
        BLOCK + 1
    }

    fn turn(&self) -> Option<&Mutex<usize>> {
        self.lanes.limited.then_some(&self.lanes.turn)
    }

    fn spill(&mut self, buf: &mut Vec<u8>) -> Result<()> {
        // Whole blocks, but never the last byte: the payload's last block is
        // the one that ends the stream, and it is not known to be the last
        // until the payload ends.
        let whole = buf.len().saturating_sub(1) / BLOCK * BLOCK;
        if whole == 0 {
            return Ok(());
        }
        self.hand_over(buf, whole, false)
    }

    fn finish(&mut self, buf: &mut Vec<u8>) -> Result<()> {
        if !self.started && buf.len() <= BLOCK {
            // The encoder's own state is allocated infallibly by flate2, so
            // the room for it is asked for first ([`room_for`]); what it
            // writes goes to the report's writer, through no buffer of ours
            // that grows.
            if !room_for(&GZ_ENCODER_STATE) {
                return Err(room_refused(&GZ_ENCODER_STATE, "the report's compressor"));
            }
            let mut to = Encoded {
                base64: &mut self.base64,
                sink: &mut *self.sink,
                failed: None,
            };
            let wrote = {
                let mut encoder = GzEncoder::new(&mut to, Compression::new(6));
                encoder.write_all(buf).and_then(|()| encoder.try_finish())
            };
            if let Some(e) = to.failed.take() {
                return Err(e);
            }
            wrote?;
        } else {
            // Held back a byte at least, so the last unit has a block to end
            // the stream with.
            debug_assert!(!buf.is_empty());
            let n = buf.len();
            self.hand_over(buf, n, true)?;
            while self.lanes.ring().len > 0 {
                self.write_oldest()?;
            }
            let (crc, len) = (self.crc.sum(), self.len);
            self.put(&crc.to_le_bytes())?;
            self.put(&len.to_le_bytes())?;
        }
        self.close();
        buf.clear();
        self.base64.finish(self.sink)
    }
}

/// The single encoder's output, base64 encoded onto the report's writer.
struct Encoded<'a, 's> {
    base64: &'a mut Base64,
    sink: &'a mut Sink<'s>,
    failed: Option<Error>,
}

impl Write for Encoded<'_, '_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.base64.put(self.sink, buf) {
            Ok(()) => Ok(buf.len()),
            Err(e) => {
                self.failed = Some(e);
                Err(io::Error::other("the report was not written"))
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// ID1, ID2, deflate, no flags, no mtime, no extra flags, unknown OS.
const GZIP_HEADER: [u8; 10] = [0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 0, 0xff];

/// What a buffer the payload is written into holds before its blocks are
/// handed over: a block, the byte held back, and the piece that crosses.
const FILL: usize = BLOCK + 1 + PIECE;

/// The lanes a streamed payload's blocks are compressed on ([`GzipStream`]).
///
/// A ring of units in flight, each the payload's next whole blocks in a
/// buffer of its own: the writer hands a unit over as soon as it has written
/// past it and goes on in another buffer, the workers take its blocks in
/// order, and the writer writes a unit out once its blocks are compressed.
/// As many blocks may be in flight as [`Lanes::budget`] says, so the writer
/// never runs further ahead of the workers than that, and the workers find
/// the next unit's blocks waiting when they end one: no lane waits at a
/// batch's end for the slowest, and none while the next is written.
struct Lanes {
    /// The allocation turn. A compressor's room is asked for and then taken
    /// ([`room_for`]), and an allocation by another thread in between could
    /// take that room and turn the check into an abort: every allocation a
    /// worker makes, and the writer's own while the workers run under a heap
    /// limit, is made holding it. It holds how many workers have made a
    /// compressor and may take a block.
    turn: Mutex<usize>,
    ring: Mutex<Ring>,
    /// Workers wait here for blocks.
    work: Condvar,
    /// The writer waits here for a unit's blocks.
    done: Condvar,
    /// Each place's payload bytes, read by the workers compressing them;
    /// written by the writer only while no block of the place is in flight.
    data: Vec<RwLock<Vec<u8>>>,
    /// The most blocks in flight at once.
    budget: usize,
    /// Under a heap limit.
    limited: bool,
}

/// Where the units in flight stand.
struct Ring {
    units: Vec<Unit>,
    /// The oldest unit in flight, and how many are.
    head: usize,
    len: usize,
    /// Blocks in flight, compressed or not, until written out.
    blocks: usize,
    /// Workers that have ended.
    stopped: usize,
    /// The workers are to end.
    closing: bool,
    /// What stopped a block being compressed.
    failed: Option<Error>,
}

/// One unit in flight: its blocks, how many are taken and compressed, and
/// their output in order.
#[derive(Default)]
struct Unit {
    count: usize,
    next: usize,
    done: usize,
    /// The unit ends the payload: its last block ends the stream.
    last: bool,
    pieces: Vec<Option<(Vec<u8>, Crc)>>,
}

impl Ring {
    /// The oldest block not yet taken: its unit's place, its index there,
    /// and whether it ends the stream.
    fn take(&mut self) -> Option<(usize, usize, bool)> {
        let places = self.units.len();
        for k in 0..self.len {
            let at = (self.head + k) % places;
            let unit = &mut self.units[at];
            if unit.next < unit.count {
                let i = unit.next;
                unit.next += 1;
                return Some((at, i, unit.last && i + 1 == unit.count));
            }
        }
        None
    }

    fn untaken(&self) -> bool {
        let places = self.units.len();
        (0..self.len).any(|k| {
            let unit = &self.units[(self.head + k) % places];
            unit.next < unit.count
        })
    }

    fn oldest_done(&self) -> bool {
        self.len > 0 && {
            let unit = &self.units[self.head];
            unit.done == unit.count
        }
    }

    /// A block's output, or what stopped it.
    fn record(&mut self, at: usize, i: usize, got: Result<(Vec<u8>, Crc)>, lanes: &Lanes) {
        match got {
            Ok(piece) => {
                let unit = &mut self.units[at];
                unit.pieces[i] = Some(piece);
                unit.done += 1;
                if unit.done == unit.count {
                    lanes.done.notify_all();
                }
            }
            Err(e) => {
                if self.failed.is_none() {
                    self.failed = Some(e);
                }
                lanes.done.notify_all();
                lanes.work.notify_all();
            }
        }
    }
}

impl Lanes {
    fn new(lanes: usize) -> Result<Self> {
        let budget = lanes.saturating_mul(ROUNDS).max(1);
        let mut data = crate::alloc::sized(budget, "the report's gzip lanes")?;
        data.extend((0..budget).map(|_| RwLock::new(Vec::new())));
        let mut units = crate::alloc::sized(budget, "the report's gzip lanes")?;
        units.extend((0..budget).map(|_| Unit::default()));
        Ok(Lanes {
            turn: Mutex::new(0),
            ring: Mutex::new(Ring {
                units,
                head: 0,
                len: 0,
                blocks: 0,
                stopped: 0,
                closing: false,
                failed: None,
            }),
            work: Condvar::new(),
            done: Condvar::new(),
            data,
            budget,
            limited: crate::memory::heap_limit().is_some(),
        })
    }

    fn ring(&self) -> MutexGuard<'_, Ring> {
        self.ring
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn write_lock(data: &RwLock<Vec<u8>>) -> std::sync::RwLockWriteGuard<'_, Vec<u8>> {
    data.write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Blocks a lane the lanes hold at once: the workers find the next blocks
/// waiting when they end one, and the writer runs no further ahead.
///
/// Two, with or without room for more. The writer hands a block over faster
/// than a lane compresses one, so the lanes never run dry with two a lane
/// waiting, and more only holds more: at four and at eight a lane the report's
/// own most grew from 4.0 to 7.7 and 14.0 MB, and wall time was the same
/// (100,000 rows against 10,000 under each engine, four cores).
const ROUNDS: usize = 2;

/// The report's gzip lanes: every core, whatever `--threads` says, unless a
/// budget was stated ([`lanes_within`]).
fn gzip_lanes() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

/// What a stated budget has for each gzip lane. A lane holds its two blocks
/// and what they are compressed to, a compressor, and a stack: 1.8 MB with an
/// engine's stack, 3.3 with the runtime's. A quarter to two fifths of the
/// budget at most, then, once the inputs and their indexes are gone. At 16 MB
/// a lane, `turbo` took 84% longer under 16 MB and 25% under 32, on 4 cores.
const LANE_BUDGET: u64 = 8 << 20;

/// What a lane holds, with an engine's stack.
const LANE_HELD: u64 = 1800 << 10;

/// The most gzip lanes a stated budget gives a report without `--threads`:
/// a fixed number, for what a run holds not to follow the machine's cores.
const LANES_MOST: usize = 8;

/// The gzip lanes of a report of a run with the options `opt`.
pub fn lanes_for(opt: &Options) -> usize {
    match crate::memory::stated(opt.memory) {
        Some(budget) => lanes_within(budget, opt.threads),
        None => gzip_lanes(),
    }
}

/// What the lanes of a report hold under a stated `budget`, beside its rows
/// and once the inputs are gone, and the stacks they leave of the `ended`
/// threads that the comparison had at once: the C library keeps the stack of a
/// thread that ended for the next one.
pub(crate) fn lanes_held(budget: u64, threads: Option<usize>, ended: usize) -> u64 {
    let lanes = lanes_within(budget, threads);
    let left = ended.saturating_sub(lanes) as u64;
    LANE_HELD
        .saturating_mul(lanes as u64)
        .saturating_add(left.saturating_mul(crate::parallel::ENGINE_STACK))
}

/// The gzip lanes of a report under a stated `budget`, from it and
/// `--threads` alone: as many as it has room for, one at least. A lane a core
/// was as much more held as the machine has cores: on 64, a report of 12 MB
/// of rows held 84 MB under a budget of 47.
fn lanes_within(budget: u64, threads: Option<usize>) -> usize {
    let lanes = usize::try_from(budget / LANE_BUDGET).unwrap_or(usize::MAX);
    lanes.min(threads.unwrap_or(LANES_MOST)).max(1)
}

/// A worker's place among the lanes, given up when it ends, by a panic too.
struct Worker<'a> {
    lanes: &'a Lanes,
    /// Counted in [`Lanes::turn`]: it has made a compressor.
    counted: bool,
}

impl Drop for Worker<'_> {
    fn drop(&mut self) {
        if self.counted {
            *my_turn(&self.lanes.turn) -= 1;
        }
        let mut ring = self.lanes.ring();
        ring.stopped += 1;
        if std::thread::panicking() && ring.failed.is_none() {
            ring.failed = Some(Error::new("a gzip worker panicked"));
        }
        self.lanes.done.notify_all();
    }
}

/// A gzip worker: compresses the blocks handed to the lanes, oldest first,
/// until they are closed.
fn lane(lanes: &Lanes) {
    let mut me = Worker {
        lanes,
        counted: false,
    };
    loop {
        {
            let mut ring = lanes.ring();
            loop {
                if ring.closing || ring.failed.is_some() {
                    return;
                }
                if ring.untaken() {
                    break;
                }
                ring = lanes
                    .work
                    .wait(ring)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
        // A compressor for each block, made before the block is taken and
        // given back once it is compressed: one held for a worker's whole
        // run gave its room back only at the end, in holes between what the
        // workers kept, where the compressed report found no room it found
        // when each block's was given back at once.
        let mut c = {
            let mut live = my_turn(&lanes.turn);
            if room_for(&COMPRESSOR_STATE) {
                *live += usize::from(!me.counted);
                me.counted = true;
                Compress::new(Compression::new(6), false)
            } else {
                // No room for one more: a worker that has made one takes the
                // blocks left. Only with room for none is the report refused,
                // where making one would have aborted.
                *live -= usize::from(me.counted);
                me.counted = false;
                if *live == 0 {
                    let mut ring = lanes.ring();
                    if ring.failed.is_none() && ring.untaken() {
                        ring.failed =
                            Some(room_refused(&COMPRESSOR_STATE, "the report's compressor"));
                    }
                }
                return;
            }
        };
        let Some((at, i, last)) = lanes.ring().take() else {
            continue;
        };
        let got = compress_block(lanes, &mut c, at, i, last);
        drop(c);
        lanes.ring().record(at, i, got, lanes);
    }
}

/// One block, compressed by the writer, there being no worker left to;
/// whether there was one to take.
fn compress_one(lanes: &Lanes) -> Result<bool> {
    let mut c = {
        let _turn = my_turn(&lanes.turn);
        if !room_for(&COMPRESSOR_STATE) {
            return Err(room_refused(&COMPRESSOR_STATE, "the report's compressor"));
        }
        Compress::new(Compression::new(6), false)
    };
    let Some((at, i, last)) = lanes.ring().take() else {
        return Ok(false);
    };
    let got = compress_block(lanes, &mut c, at, i, last);
    drop(c);
    lanes.ring().record(at, i, got, lanes);
    Ok(true)
}

/// Block `i` of the unit at `at`, deflated, and its CRC.
fn compress_block(
    lanes: &Lanes,
    c: &mut Compress,
    at: usize,
    i: usize,
    last: bool,
) -> Result<(Vec<u8>, Crc)> {
    let data = lanes.data[at]
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let block = &data[i * BLOCK..data.len().min((i + 1) * BLOCK)];
    let piece = deflate(c, block, last, &lanes.turn)?;
    Ok((piece, crc_of(block)))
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

/// Gzips `raw` on every core: the bytes the report's [`GzipStream`] writes
/// for a payload, here into one buffer.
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
/// The cost is one reset window per quarter megabyte, which is under a tenth
/// of a percent of the file; below one block there is nothing to split and the
/// original single-encoder path is used unchanged.
#[cfg(test)]
fn gzip(raw: &[u8]) -> Result<Vec<u8>> {
    gzip_in_pieces(raw, 4096)
}

/// [`gzip`], the payload written `piece` bytes at a time.
#[cfg(test)]
fn gzip_in_pieces(raw: &[u8], piece: usize) -> Result<Vec<u8>> {
    gzip_on(raw, piece, gzip_lanes())
}

/// [`gzip_in_pieces`], on `workers` workers; with none, the writer
/// compresses every block itself.
#[cfg(test)]
fn gzip_on(raw: &[u8], piece: usize, workers: usize) -> Result<Vec<u8>> {
    decode(&gzip_text_on(raw, piece, workers)?)
}

/// The base64 text a gzip of `raw` is written into, as the report's file
/// holds it ([`gzip_on`]).
#[cfg(test)]
fn gzip_text_on(raw: &[u8], piece: usize, workers: usize) -> Result<Vec<u8>> {
    let mut text: Vec<u8> = Vec::new();
    let lanes = Lanes::new(gzip_lanes())?;
    {
        let mut out = Checked::new(&mut text, "the compressed report");
        let got = {
            let mut sink = Sink::new(&mut out)?;
            sink.turn = lanes.limited.then_some(&lanes.turn);
            let wrote = std::thread::scope(|scope| {
                let mut gz = GzipStream::new(&mut sink, &lanes, scope);
                gz.want = workers;
                let mut buf = Vec::new();
                // In the pieces a payload's writer writes, so the blocks are
                // handed over where they are for a report.
                payload_through(&mut buf, &mut gz, &mut |w| {
                    for piece in raw.chunks(piece) {
                        if let Err(e) = w.write_all(piece) {
                            return Err(w.refused().unwrap_or_else(|| Error::new(e.to_string())));
                        }
                    }
                    Ok(())
                })
            })
            .and_then(|()| sink.flush());
            wrote.map_err(|e| (e, sink.failed.take().is_some()))
        };
        if let Err((e, by_the_writer)) = got {
            // The output buffer's own refusal is the cause.
            return Err(if by_the_writer {
                out.refused().unwrap_or(e)
            } else {
                e
            });
        }
    }
    Ok(text)
}

/// The gzip in a payload's base64 text.
#[cfg(test)]
fn decode(text: &[u8]) -> Result<Vec<u8>> {
    BASE64
        .decode(text)
        .map_err(|e| Error::new(format!("the base64 does not decode: {e}")))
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
/// heap limit. The caller sees to it that nothing else on its side allocates
/// in between.
///
/// Asked twice. Given back, the blocks are not where they were before they
/// were asked for: glibc joins each to the free blocks beside it, so the
/// constructor's own blocks, asked for next, can land elsewhere, and one
/// asked for once fit where its turn no longer does. Seen in a report's gzip
/// lanes at a heap limit: the first block of the check found room only in
/// the main heap, the other five in the thread's; given back, the thread's
/// blocks were one free block, the constructor's first block split it, its
/// fifth took the main heap's room, and its sixth, 64 KB, found none and
/// aborted (79 of 4,960 runs at 2,480-2,510 KB of headroom, idle or loaded).
/// The second asking starts where the constructor will, from what the first
/// gave back, and lands where the constructor's blocks then do; given back,
/// they leave the same free blocks again.
fn room_for(sizes: &[usize]) -> bool {
    (0..2).all(|_| held_at_once(sizes))
}

/// [`room_for`]'s asking: `sizes` held at once, then given back; whether
/// every one was had.
fn held_at_once(sizes: &[usize]) -> bool {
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

    /// Base's gzip of a whole payload: one encoder for a block or less, else
    /// one compressor a block.
    fn whole(raw: &[u8]) -> Vec<u8> {
        if raw.len() > BLOCK {
            return one_compressor_a_block(raw);
        }
        let mut encoder = GzEncoder::new(Vec::new(), Compression::new(6));
        encoder.write_all(raw).expect("gzip");
        encoder.finish().expect("gzip")
    }

    /// A payload written as it is made, its blocks handed to the lanes as it
    /// goes, gzips to the bytes the whole payload does: at a block's edges
    /// and at the edges of what the lanes hold at once, either side of them,
    /// and in pieces that cut the blocks anywhere.
    #[test]
    fn a_payload_streamed_through_the_lanes_gzips_to_the_bytes_of_the_whole() {
        let held = Lanes::new(gzip_lanes()).expect("lanes").budget * BLOCK;
        for n in [
            0,
            1,
            BLOCK - 1,
            BLOCK,
            BLOCK + 1,
            2 * BLOCK + 1,
            held - 1,
            held,
            held + 1,
            held + BLOCK,
            2 * held + 3,
        ] {
            let raw = payload(n);
            for piece in [1 << 20, 4096, 977] {
                assert!(
                    gzip_in_pieces(&raw, piece).expect("gzip") == whole(&raw),
                    "at {n} bytes in pieces of {piece}"
                );
            }
        }
        // A piece at a time of a byte or two, for a payload that crosses
        // what the lanes hold: slow, so one size.
        let raw = payload(held + BLOCK / 3);
        assert!(gzip_in_pieces(&raw, 3).expect("gzip") == whole(&raw));
        // A piece longer than the lanes hold is taken a part at a time.
        let raw = payload(3 * held + 5);
        assert!(gzip_in_pieces(&raw, held + BLOCK + 7).expect("gzip") == whole(&raw));
    }

    /// With one worker, or none started (no room for a thread), the blocks
    /// are compressed all the same, the writer taking them where no worker
    /// is left: the same bytes.
    #[test]
    fn with_one_worker_or_none_the_bytes_are_the_same() {
        let held = Lanes::new(gzip_lanes()).expect("lanes").budget * BLOCK;
        for n in [BLOCK + 1, held + BLOCK + 3] {
            let raw = payload(n);
            for workers in [0, 1] {
                assert!(
                    gzip_on(&raw, 4096, workers).expect("gzip") == whole(&raw),
                    "at {n} bytes on {workers} workers"
                );
            }
        }
    }

    /// A stated budget has as many lanes as it has room for, up to
    /// `--threads`, whatever the machine's cores.
    #[test]
    fn a_stated_budget_and_threads_give_the_lanes() {
        for (megabytes, threads, lanes) in [
            (2, None, 1),
            (47, Some(64), 5),
            (47, Some(4), 4),
            (4096, Some(1), 1),
            (4096, Some(64), 64),
            (4096, None, LANES_MOST),
        ] {
            assert_eq!(lanes_within(megabytes << 20, threads), lanes);
            let opt = Options {
                memory: Some(megabytes << 20),
                threads,
                ..Options::default()
            };
            assert_eq!(lanes_for(&opt), lanes);
        }
    }

    /// base64 of bytes that come a piece at a time is the encoding of them
    /// all, padding at the end only.
    #[test]
    fn base64_in_pieces_is_the_encoding_of_the_whole() {
        let raw = payload(SINK * 3 + 5);
        for pieces in [
            [1usize, 2, 3, 4],
            [5, 7, 11, 13],
            [SINK - 1, 1, SINK + 1, 2],
        ] {
            let mut text = Vec::new();
            {
                let mut out = Checked::new(&mut text, "base64");
                let mut sink = Sink::new(&mut out).expect("sink");
                let mut b64 = Base64 { held: [0; 3], n: 0 };
                let mut at = 0;
                for &size in pieces.iter().cycle() {
                    if at == raw.len() {
                        break;
                    }
                    let end = (at + size).min(raw.len());
                    b64.put(&mut sink, &raw[at..end]).expect("put");
                    at = end;
                }
                b64.finish(&mut sink).expect("finish");
                sink.flush().expect("flush");
            }
            assert!(text == BASE64.encode(&raw).into_bytes(), "{pieces:?}");
        }
    }

    /// A plain payload's batches are cut anywhere, inside a character too:
    /// the text written is the whole payload's, every `<` escaped; a payload
    /// that is not UTF-8 is refused.
    #[test]
    fn a_plain_payload_in_batches_is_the_whole_escaped() {
        let mut text = String::new();
        while text.len() < BLOCK * 3 {
            text.push_str("<a é 漢 🦀 b>");
        }
        let want = text.replace('<', "\\u003c");
        for piece in [1, 5, 4096, 1 << 20] {
            let mut page = Vec::new();
            {
                let mut out = Checked::new(&mut page, "the report");
                let mut sink = Sink::new(&mut out).expect("sink");
                let mut buf = Vec::new();
                let mut script = ScriptText { sink: &mut sink };
                payload_through(&mut buf, &mut script, &mut |w| {
                    for part in text.as_bytes().chunks(piece) {
                        w.write_all(part).map_err(|e| Error::new(e.to_string()))?;
                    }
                    Ok(())
                })
                .expect("written");
                sink.flush().expect("flush");
            }
            assert!(page == want.as_bytes(), "in pieces of {piece}");
        }
        let mut page = Vec::new();
        let mut out = Checked::new(&mut page, "the report");
        let mut sink = Sink::new(&mut out).expect("sink");
        let mut buf = Vec::new();
        let mut script = ScriptText { sink: &mut sink };
        let got = payload_through(&mut buf, &mut script, &mut |w| {
            w.write_all(b"{\"a\":\"\xff\"}")
                .map_err(|e| Error::new(e.to_string()))
        });
        assert!(got.is_err_and(|e| e.to_string().contains("not UTF-8")));
    }

    /// Takes a payload's batches as they are spilled, keeping the last byte
    /// back as the gzip does, and the most room its buffer had.
    struct Kept {
        got: Vec<u8>,
        most: usize,
    }

    impl Spill for Kept {
        fn batch(&self) -> usize {
            BLOCK + 1
        }

        fn spill(&mut self, buf: &mut Vec<u8>) -> Result<()> {
            self.most = self.most.max(buf.capacity());
            let whole = buf.len() - 1;
            self.got.extend(buf.drain(..whole));
            Ok(())
        }

        fn finish(&mut self, buf: &mut Vec<u8>) -> Result<()> {
            self.most = self.most.max(buf.capacity());
            self.got.append(buf);
            Ok(())
        }
    }

    /// A cell written in pieces is the string `serde_json` writes whole, and
    /// the buffer never has room for more than a batch and a piece, however
    /// long the cell, nor for a long name written through the writer.
    #[test]
    fn a_cell_in_pieces_is_the_json_of_the_whole_in_a_buffer_that_stays_small() {
        let odd = "\"\\\n\u{1}é漢🦀< ";
        let mut texts = vec![String::new(), "\u{1}".repeat(BLOCK * 3)];
        for n in 0..5 {
            texts.push("x".repeat(CELL_PIECE - 2 + n));
            texts.push("x".repeat(CELL_PIECE - 2 + n) + "é漢🦀");
            texts.push("x".repeat(n) + &odd.repeat(BLOCK / 8));
        }
        let json = |text: &str| serde_json::to_string(text).expect("json");
        for whole in [false, true] {
            let mut kept = Kept {
                got: Vec::new(),
                most: 0,
            };
            let mut want = String::new();
            payload_through(&mut Vec::new(), &mut kept, &mut |w| {
                for text in &texts {
                    want.push_str(&json(text));
                    if whole {
                        w.write_all(json(text).as_bytes())?;
                    } else {
                        w.pieces(text.len() * 6 + 8)?.text(Some(text))?;
                    }
                }
                w.pieces(4)?.text(None)?;
                want.push_str("null");
                Ok(())
            })
            .expect("written");
            assert!(kept.got == want.as_bytes(), "whole: {whole}");
            assert!(kept.most <= FILL, "whole: {whole}: {} bytes", kept.most);
        }
    }

    /// A writer that fails once it has taken `left` bytes.
    struct FailsAfter {
        left: usize,
        took: usize,
    }

    impl Write for FailsAfter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if buf.len() > self.left {
                return Err(io::Error::new(io::ErrorKind::StorageFull, "disk full"));
            }
            self.left -= buf.len();
            self.took += buf.len();
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// A writer's error part way through a report is the writer's error, not
    /// the symptom the payload's writers then meet; and the bytes written
    /// before it are the report's own.
    #[test]
    fn a_write_error_part_way_is_the_writers() {
        let raw = payload(BLOCK * 20 + 3);
        for compress in [true, false] {
            for left in [0, 100, SINK + 1, 3 * SINK] {
                let mut out = FailsAfter { left, took: 0 };
                let got = write_html("t", compress, gzip_lanes(), &mut out, &mut |w| {
                    for part in raw.chunks(4096) {
                        if let Err(e) = w.write_all(part) {
                            return Err(w.refused().unwrap_or_else(|| Error::new(e.to_string())));
                        }
                    }
                    Ok(())
                });
                match got {
                    Err(WriteError::Write(e)) => {
                        assert_eq!(e.kind(), io::ErrorKind::StorageFull, "{compress} {left}")
                    }
                    other => panic!("{compress} {left}: {other:?}"),
                }
                assert!(out.took <= left);
            }
        }
    }

    /// The arenas a child's C library gives its threads.
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    #[derive(Clone, Copy)]
    enum Arenas {
        /// One for every thread from the child's start, as the binary has
        /// under a limit: it sets that before its first thread starts. The
        /// child is started with glibc's tunable for it, added to any the
        /// test already runs with.
        One,
        /// glibc's own, an arena for each thread, until the child sets one
        /// at its limit: by then its comparison's threads have made theirs,
        /// and the threads started after are handed those. Harsher than the
        /// binary, where nothing has made another arena before it sets one;
        /// it is the state of threads in arenas of their own near a limit.
        MadeBefore,
    }

    /// Runs this test binary again for the test `name` alone, with `CHILD`
    /// set to `value`, in one arena; the child's exit status (`None`: it
    /// hung) and stderr.
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    fn child(name: &str, value: &str) -> (Option<std::process::ExitStatus>, String) {
        child_in(name, value, Arenas::One)
    }

    /// [`child`], with the child's arenas as `arenas` says.
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    fn child_in(
        name: &str,
        value: &str,
        arenas: Arenas,
    ) -> (Option<std::process::ExitStatus>, String) {
        let exe = std::env::current_exe().expect("the test binary");
        let mut command = std::process::Command::new(exe);
        command
            .args([
                "--exact",
                &format!("report::gzip_tests::{name}"),
                "--test-threads=1",
                "--nocapture",
            ])
            .env(no_room::CHILD, value);
        if let Arenas::One = arenas {
            // Read once, as the child's C library starts.
            const ONE: &str = "glibc.malloc.arena_max=1";
            let tunables = match std::env::var_os("GLIBC_TUNABLES") {
                Some(mut set) if !set.is_empty() => {
                    set.push(":");
                    set.push(ONE);
                    set
                }
                _ => ONE.into(),
            };
            command.env("GLIBC_TUNABLES", tunables);
        }
        let mut child = command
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
        // From nothing to the blocks the lanes hold, about four compressors
        // and their blocks' output: the payload is written into the gzip as
        // a report's is, so its blocks in flight are taken under the limit
        // too.
        for room in (0..=6144).step_by(128) {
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

    /// The directory a refusal test and its children share, named by the
    /// parent's process id.
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    fn shared_dir(parent: u32) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("compara-report-refused-{parent}"))
    }

    /// A report refused part way, at a heap limit, leaves the file at its
    /// name as it was and nothing beside it. The report is written as it is
    /// made, into a file beside the name ([`crate::output::Output`]), so a
    /// refusal can come once some of it is written; the file is moved onto
    /// the name only once the report is whole. Each limit runs in a child,
    /// as the gzip's do; some runs must be refused after bytes were written.
    ///
    /// Then the band where a gzip lane's compressor once found no room that
    /// its check ([`room_for`]) had found: every kilobyte from 2,480 to 2,499
    /// KB of headroom, twice, in children whose lanes have arenas of their
    /// own, the state that check went wrong in. A child in the band aborted
    /// about one time in thirty on an idle machine, and far less often on a
    /// busy one, hence the many children: a limit is whole pages, so each of
    /// the band's five is met eight times.
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    #[test]
    fn a_report_refused_part_way_leaves_the_file_there_as_it_was() {
        const NAME: &str = "a_report_refused_part_way_leaves_the_file_there_as_it_was";
        const BEFORE: &[u8] = b"the report before";
        if let Some(room) = no_room::asked() {
            let dir = shared_dir(std::os::unix::process::parent_id());
            match no_room::report_with(room, &dir) {
                Ok(()) => eprintln!("answered"),
                Err((m, writing)) => {
                    assert!(m.starts_with("out of memory: "), "{m}");
                    let when = if writing { "writing" } else { "before" };
                    eprintln!("refused {when}: {m}");
                }
            }
            return;
        }
        let dir = shared_dir(std::process::id());
        std::fs::create_dir_all(&dir).expect("temp dir");
        crate::gendata::generate_as(
            30_000,
            &dir.join("a.csv"),
            &dir.join("b.csv"),
            7,
            crate::gendata::Format::Csv,
            crate::gendata::Compression::None,
        )
        .expect("the generator");
        // The child's stderr at `room` KB of headroom, its report checked.
        let run = |room: usize, arenas: Arenas| {
            std::fs::write(dir.join("r.html"), BEFORE).expect("write");
            let (status, stderr) = child_in(NAME, &(room << 10).to_string(), arenas);
            assert!(
                status.is_some_and(|s| s.success()),
                "at {room} KB of headroom the child ended with {status:?} (None: it \
                 hung):\n{stderr}"
            );
            let page = std::fs::read(dir.join("r.html")).expect("r.html");
            if stderr.contains("answered") {
                assert!(page.starts_with(b"<!doctype html>"), "at {room} KB");
            } else {
                assert!(
                    page == BEFORE,
                    "at {room} KB the file was changed: {stderr}"
                );
            }
            let mut names: Vec<String> = std::fs::read_dir(&dir)
                .expect("dir")
                .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
                .collect();
            names.sort();
            assert_eq!(names, ["a.csv", "b.csv", "r.html"], "at {room} KB");
            stderr
        };
        let mut part_way = 0;
        let mut answered = 0;
        for room in (0..=12 << 10).step_by(256) {
            let stderr = run(room, Arenas::One);
            answered += usize::from(stderr.contains("answered"));
            part_way += usize::from(stderr.contains("refused writing"));
        }
        for room in (2480..2500).chain(2480..2500) {
            run(room, Arenas::MadeBefore);
        }
        let _ = std::fs::remove_dir_all(&dir);
        assert!(answered > 0, "no run answered");
        assert!(
            part_way > 0,
            "no run was refused part way through the report"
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

        /// The report of `dir`'s pair written to its `r.html`, as `-o` writes
        /// it, under a heap limit `room` bytes above what is in use once the
        /// comparison is made; refused, the message and whether the report
        /// was being written (its file opened beside the name) when it was.
        pub fn report_with(room: u64, dir: &std::path::Path) -> Result<(), (String, bool)> {
            use super::super::WriteError;
            /// Where the report's own path stopped, kept as it came: made
            /// into text only once the limit is lifted.
            enum Stopped {
                Staging(crate::Error),
                NotStaged,
                Writing(WriteError),
                Committing(crate::Error),
            }
            let mut opt = crate::Options::with_key(["account_id", "txn_id"]);
            let result = crate::engine::compare(&dir.join("a.csv"), &dir.join("b.csv"), &mut opt)
                .expect("compare");
            // The test's own path, made before the limit.
            let path = dir.join("r.html");
            while crate::alloc::release_reserve() {}
            let was = data_limit();
            let cap = data_in_use() + room;
            let new = RLimit {
                cur: cap,
                max: was.max,
            };
            // SAFETY: a valid rlimit whose soft limit is at most the hard one.
            assert_eq!(unsafe { setrlimit(RLIMIT_DATA, &new) }, 0);
            // The binary's own setting: in a child started in one arena it
            // changes nothing; in one whose comparison's threads made arenas,
            // the report's lanes are handed those.
            crate::memory::one_heap_under_limit();
            // Only the report's own path runs under the limit.
            let got = (|| {
                let mut out = crate::output::Output::create_staged(&path)
                    .map_err(Stopped::Staging)?
                    .ok_or(Stopped::NotStaged)?;
                super::super::write(&result, true, &mut out).map_err(Stopped::Writing)?;
                out.commit().map_err(Stopped::Committing)
            })();
            // SAFETY: `was` is the rlimit getrlimit filled in above.
            let _ = unsafe { setrlimit(RLIMIT_DATA, &was) };
            // The messages are copied with the limit lifted: a refusal comes
            // with the heap at the limit, where the copy's allocation would
            // abort the child rather than the report's own writing.
            got.map_err(|stopped| match stopped {
                Stopped::Staging(e) => (e.to_string(), false),
                Stopped::NotStaged => panic!("a file in a directory of the test's own is staged"),
                Stopped::Writing(WriteError::Refused(e)) => (e.to_string(), true),
                Stopped::Writing(WriteError::Write(e)) => (e.to_string(), true),
                Stopped::Committing(e) => (e.to_string(), true),
            })
        }

        /// The gzip of a payload over three blocks, under a heap limit
        /// `room` bytes above what is in use once the payload is built.
        pub fn gzip_with(room: u64) -> crate::Result<Vec<u8>> {
            // Built before the limit, so the payload's own allocation is not
            // what the limit refuses.
            let raw = super::payload(super::BLOCK * 4 + 1);
            // The lanes asked for, before the limit too: the count reads the
            // cgroup's files, and the reading allocates.
            let workers = super::gzip_lanes();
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
            // The binary's own setting under a limit. The child was started in
            // one arena (`Arenas::One`), so it changes nothing here.
            crate::memory::one_heap_under_limit();
            let text = super::gzip_text_on(&raw, 4096, workers);
            // SAFETY: `was` is the rlimit getrlimit filled in above.
            let _ = unsafe { setrlimit(RLIMIT_DATA, &was) };
            // Decoded with the limit lifted: the decode is the test's own,
            // and under the limit its one large allocation aborted where the
            // report's own writing had answered.
            super::decode(&text?)
        }
    }
}
