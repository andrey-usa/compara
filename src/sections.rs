//! Capping the report sections and writing the uncapped CSV exports.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::contract::{Cell, EngineMeta, EngineResult, Section};
use crate::engine::sortmerge::PackedReport;
use crate::error::{Error, Result};
use crate::options::Options;
use crate::output::{Held, Output};
use crate::rowstore::Joined;
use crate::source::WorkDir;

/// Turns a completed join into the capped report sections, and writes the
/// uncapped CSV exports when `--export-dir` is set.
pub fn assemble(
    meta: EngineMeta,
    joined: Joined,
    dup_a: Section,
    dup_b: Section,
    opt: &Options,
) -> Result<EngineResult> {
    if opt.export_dir.is_some() {
        export(&ExportDir::of(opt)?, &joined, opt, &meta.compared)?;
    }
    sections(meta, joined, dup_a, dup_b, opt)
}

/// The capped report sections alone, for an engine that writes its export
/// itself rather than from a [`Joined`].
pub fn sections(
    meta: EngineMeta,
    joined: Joined,
    dup_a: Section,
    dup_b: Section,
    opt: &Options,
) -> Result<EngineResult> {
    let cols = row_headers(&opt.key, &meta.compared)?;
    Ok(EngineResult {
        meta,
        counts: joined.counts,
        columns: joined.columns,
        changed: Section::capped(opt.key.clone(), joined.changed, opt.max_rows),
        added: Section::capped(crate::alloc::names(&cols)?, joined.added, opt.max_rows),
        removed: Section::capped(cols, joined.removed, opt.max_rows),
        dup_a,
        dup_b,
        packed: None,
    })
}

/// The result of a join whose report rows are packed: the rows travel packed
/// for the report to be written from, or are decoded into the sections'
/// cells for a caller that reads them.
pub fn packed_result(
    meta: EngineMeta,
    mut packed: PackedReport,
    dup_a: Section,
    dup_b: Section,
    opt: &Options,
    want_packed: bool,
) -> Result<EngineResult> {
    let counts = packed.counts;
    let columns = std::mem::take(&mut packed.columns);
    if want_packed {
        // The sections stay empty, so no cell is decoded for a report that
        // never reads them; `--json` reads the counts alone.
        return Ok(EngineResult {
            meta,
            counts,
            columns,
            changed: Section::empty(opt.key.clone()),
            added: Section::empty(Vec::new()),
            removed: Section::empty(Vec::new()),
            dup_a,
            dup_b,
            packed: Some(packed),
        });
    }
    let (changed, added, removed) = packed.into_sections(&meta.key, &meta.compared)?;
    Ok(EngineResult {
        meta,
        counts,
        columns,
        changed,
        added,
        removed,
        dup_a,
        dup_b,
        packed: None,
    })
}

/// The header of an added or removed row in the report: the key, then the
/// compared columns. The names are copied with a check, as every name copy
/// is: a header's field can be megabytes long.
pub fn row_headers(key: &[String], compared: &[String]) -> Result<Vec<String>> {
    crate::alloc::names_with(key, compared, &[""])
}

/// The header of an export file, written from the names where they are: a
/// name can be megabytes long, and copied for the three files each was held
/// three times over while their rows were written.
#[derive(Clone, Copy)]
pub struct ExportHeader<'n> {
    key: &'n [String],
    compared: &'n [String],
    /// What follows a compared column's name in each of its fields.
    sides: &'static [&'static str],
}

impl<'n> ExportHeader<'n> {
    /// Of an added or removed row: the key, then the compared columns.
    pub fn row(key: &'n [String], compared: &'n [String]) -> Self {
        ExportHeader {
            key,
            compared,
            sides: &[""],
        }
    }

    /// Of a changed row: the key, then the two sides of each compared column
    /// side by side, `price (A)` and `price (B)`, which the sparse report
    /// payload cannot show.
    pub fn changed(key: &'n [String], compared: &'n [String]) -> Self {
        ExportHeader {
            key,
            compared,
            sides: &[" (A)", " (B)"],
        }
    }

    /// How many fields it has, as each row of its file does.
    pub fn width(&self) -> usize {
        self.key.len() + self.compared.len() * self.sides.len()
    }

    fn write(&self, w: &mut csv::Writer<Output>) -> Result<()> {
        for name in self.key {
            w.write_field(name)?;
        }
        let mut field: Vec<u8> = Vec::new();
        for name in self.compared {
            for side in self.sides {
                field.clear();
                crate::alloc::room(
                    &mut field,
                    name.len() + side.len(),
                    crate::alloc::COLUMN_NAME,
                )?;
                field.extend_from_slice(name.as_bytes());
                field.extend_from_slice(side.as_bytes());
                w.write_field(&field)?;
            }
        }
        Ok(w.write_record(None::<&[u8]>)?)
    }
}

/// Creates the export directory if it is missing.
///
/// A link at the directory's name is refused, as one at a file's is: the
/// files would land wherever it points.
pub fn create_export_dir(dir: &Path) -> Result<()> {
    crate::output::refuse_link(dir)?;
    fs::create_dir_all(dir)
        .map_err(|e| Error::new(format!("cannot create export-dir {}: {e}", dir.display())))
}

/// Where the export files go: the directory `--export-dir` names, or
/// compara's own staging directory for an export bound for object storage,
/// held open, the files made through it.
pub struct ExportDir {
    path: PathBuf,
    staged: Option<Arc<WorkDir>>,
    held: Option<Arc<Held>>,
}

impl ExportDir {
    /// The export directory of `opt`, created if it is missing.
    pub fn of(opt: &Options) -> Result<ExportDir> {
        let path = PathBuf::from(opt.export_dir.as_deref().unwrap_or("."));
        let staged = opt.export_staged.clone();
        if staged.is_none() {
            create_export_dir(&path)?;
        }
        Ok(ExportDir {
            path,
            staged,
            held: opt.held.clone(),
        })
    }

    /// The export file `name`, for messages.
    pub fn path(&self, name: &str) -> PathBuf {
        self.path.join(name)
    }

    /// Opens the export file `name` and writes its header. Every engine
    /// writes through this, so the files are quoted and terminated the same
    /// way whichever path produced them.
    ///
    /// The file goes through [`Output`]: it reaches its name only when the
    /// writer is committed, and a link at the name is refused. Committed, it
    /// is held with the run's other outputs where the options hold them
    /// ([`Options::held`]).
    pub fn file(&self, name: &str, header: ExportHeader<'_>) -> Result<csv::Writer<Output>> {
        let out = match &self.staged {
            Some(dir) => Output::create_in(dir, name)?,
            None => Output::create(&self.path(name))?,
        }
        .held_by(self.held.as_ref());
        let mut w = csv::Writer::from_writer(out);
        header.write(&mut w)?;
        Ok(w)
    }
}

/// Flushes an export file and puts it at its name.
pub fn finish_export(w: csv::Writer<Output>, path: &Path) -> Result<()> {
    w.into_inner()
        .map_err(|e| crate::output::write_failed(path, e.error()))?
        .commit()
}

/// Appends one record of an export file to `out`, byte for byte as the
/// writer [`ExportDir::file`] makes writes it: fields joined by commas, a field
/// holding a comma, a quote, a carriage return or a line feed quoted with its
/// quotes doubled, a record of one empty field written `""`, a line feed at
/// the end. `None` is written empty.
///
/// A thread formats its rows of the export into a buffer of its own with
/// this, so only the copy of the bytes to the file is left in order; the
/// writer's own loop, a field at a time, was the export's longest step on
/// one thread. Grown with a check, it refuses where a row does not fit.
///
/// `text` holds the text of every field, whatever else: tested at once, it
/// says of most rows that no field is quoted, where a test of each field cost
/// more than its copy. The fields are ten bytes on average in gen-data's rows.
pub(crate) fn csv_record<'a>(
    out: &mut Vec<u8>,
    text: &str,
    fields: impl Iterator<Item = Option<&'a str>>,
    what: &str,
) -> Result<()> {
    let start = out.len();
    let plain = !needs_quotes(text.as_bytes());
    for (i, field) in fields.enumerate() {
        let bytes = field.unwrap_or("").as_bytes();
        // A comma and the field, and the last one's line feed.
        crate::alloc::room(out, bytes.len() + 3, what)?;
        if i > 0 {
            out.push(b',');
        }
        if plain || !needs_quotes(bytes) {
            out.extend_from_slice(bytes);
            continue;
        }
        // The quotes about it and a second for each in it, as well.
        let quotes = bytes.iter().filter(|&&b| b == b'"').count();
        crate::alloc::room(out, bytes.len() + quotes + 3, what)?;
        out.push(b'"');
        let mut rest = bytes;
        while let Some(q) = rest.iter().position(|&b| b == b'"') {
            out.extend_from_slice(&rest[..=q]);
            out.push(b'"');
            rest = &rest[q + 1..];
        }
        out.extend_from_slice(rest);
        out.push(b'"');
    }
    crate::alloc::room(out, 3, what)?;
    if out.len() == start {
        out.extend_from_slice(b"\"\"");
    }
    out.push(b'\n');
    Ok(())
}

/// Whether a field of an export file is quoted: it holds a comma, a quote,
/// a carriage return or a line feed. Eight bytes at a time, each tested for
/// all four at once: a zero byte of the word xor a byte's broadcast is a
/// match, and `(x - ONES) & !x & HIGH` is non-zero exactly when `x` has one.
#[inline]
fn needs_quotes(bytes: &[u8]) -> bool {
    const ONES: u64 = 0x0101_0101_0101_0101;
    const HIGH: u64 = 0x8080_8080_8080_8080;
    let zero = |x: u64| x.wrapping_sub(ONES) & !x & HIGH;
    let [comma, quote, cr, lf] = (*b",\"\r\n").map(|b| ONES * u64::from(b));
    let special = |w: [u8; 8]| {
        let w = u64::from_le_bytes(w);
        zero(w ^ comma) | zero(w ^ quote) | zero(w ^ cr) | zero(w ^ lf) != 0
    };
    let (words, tail) = bytes.as_chunks::<8>();
    words.iter().any(|&w| special(w))
        || tail
            .iter()
            .any(|b| matches!(b, b',' | b'"' | b'\r' | b'\n'))
}

fn export(dir: &ExportDir, joined: &Joined, opt: &Options, compared: &[String]) -> Result<()> {
    let row = ExportHeader::row(&opt.key, compared);
    write_rows(dir, "added.csv", row, joined.added.iter(), |row, i| {
        row.get(i).and_then(Cell::value)
    })?;
    write_rows(dir, "removed.csv", row, joined.removed.iter(), |row, i| {
        row.get(i).and_then(Cell::value)
    })?;

    if joined.changed_written {
        return Ok(());
    }
    // A changed row is its key, then each compared column's A and B values.
    let key_size = opt.key.len();
    let pairs = joined.changed_a.iter().zip(&joined.changed_b);
    let changed = ExportHeader::changed(&opt.key, compared);
    write_rows(dir, "changed.csv", changed, pairs, |(ar, br), i| {
        let at = match i.checked_sub(key_size) {
            None => ar.get(i),
            Some(m) if m / 2 < compared.len() => [ar, br][m % 2].get(key_size + m / 2),
            Some(_) => None,
        };
        at.and_then(Option::as_deref)
    })
}

/// Writes an uncapped export file, a row at a time from the lists the join
/// made: `field(row, i)` is the row's `i`th field, `None` written empty.
///
/// The rows were copied first, every cell into a `String` of its own, with
/// no refusal: for a 100,000-row file against 10,000, 90,000 removed rows of
/// 20 cells, and under a heap limit the copy was where the export aborted
/// ("memory allocation of 480 bytes failed", every run from 154 to 218 MB).
pub(crate) fn write_rows<'a, R: Copy>(
    dir: &ExportDir,
    name: &str,
    header: ExportHeader<'_>,
    rows: impl Iterator<Item = R>,
    field: impl Fn(R, usize) -> Option<&'a str>,
) -> Result<()> {
    let mut w = dir.file(name, header)?;
    // Sixteen bytes a column: 1.6 MB at 100,000 columns.
    let mut record: Vec<&str> = crate::alloc::sized(header.width(), "an exported row")?;
    for row in rows {
        record.clear();
        for i in 0..header.width() {
            record.push(field(row, i).unwrap_or(""));
        }
        w.write_record(&record)?;
    }
    finish_export(w, &dir.path(name))
}

#[cfg(test)]
mod tests {
    use super::csv_record;

    /// What the csv crate's writer, the one every export file is opened
    /// with, makes of one record.
    fn by_writer(fields: &[Option<&str>]) -> Vec<u8> {
        let mut w = csv::Writer::from_writer(Vec::new());
        w.write_record(fields.iter().map(|f| f.unwrap_or("")))
            .expect("a record");
        w.into_inner().expect("flushed")
    }

    fn by_record(fields: &[Option<&str>]) -> Vec<u8> {
        let mut out = b"before".to_vec();
        let text: String = fields.iter().flatten().copied().collect();
        csv_record(&mut out, &text, fields.iter().copied(), "a test row").expect("a record");
        out.split_off(6)
    }

    #[test]
    fn a_record_is_written_as_the_export_writer_writes_it() {
        let fixed: &[&[Option<&str>]] = &[
            &[Some("")],
            &[None],
            &[None, None],
            &[Some(""), None, Some("")],
            &[Some("\"")],
            &[
                Some("a,b"),
                Some("x\"y\"z"),
                Some("line\nbreak"),
                Some("cr\rhere"),
            ],
            &[
                Some("twelve bytes"),
                Some("exactly 8"),
                Some("sixteen bytes ok"),
            ],
            &[Some(
                "long field with no special byte at all, then a comma at the end,",
            )],
            &[Some("\"\"\"\""), Some("élan, naïve"), Some(" spaced ")],
        ];
        for fields in fixed {
            assert_eq!(by_record(fields), by_writer(fields), "{fields:?}");
        }
        // Fields drawn from bytes that are each special to the writer, and
        // from plain ones, at every length past a word or two.
        let alphabet = ["a", ",", "\"", "\r", "\n", " ", "é", "#", "\t", "-"];
        let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        for _ in 0..5000 {
            let width = 1 + next(5);
            let texts: Vec<String> = (0..width)
                .map(|_| {
                    (0..next(24))
                        .map(|_| alphabet[next(alphabet.len())])
                        .collect()
                })
                .collect();
            let fields: Vec<Option<&str>> = texts
                .iter()
                .map(|t| (next(6) > 0).then_some(t.as_str()))
                .collect();
            assert_eq!(by_record(&fields), by_writer(&fields), "{fields:?}");
        }
    }
}
