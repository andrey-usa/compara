//! The `csv`-crate engine: parse both files, join in a hash map.
//!
//! Both files are held in memory, so this is for data that fits comfortably in
//! RAM. It is the dependency-light baseline the other engines are measured
//! against.

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

use crate::columns::{detect_delimiter, resolve};
use crate::contract::EngineResult;
use crate::error::{Error, Result};
use crate::options::Options;
use crate::phases::Phases;
use crate::rowstore::{RowStore, join};
use crate::sections::{ExportDir, sections};

pub fn compare(a_path: &Path, b_path: &Path, opt: &Options) -> Result<EngineResult> {
    let a_header = read_header(a_path, opt)?;
    let b_header = read_header(b_path, opt)?;
    let resolved = resolve(&a_header, &b_header, opt)?;
    let mut phases = Phases::new("");

    // The two files share nothing until the join, so with a second thread to
    // spare they are read at once.
    let read_b = || read_store(b_path, &b_header, &resolved.compared, opt, STORE_B);
    let (a, b) = if opt.thread_budget() > 1 {
        std::thread::scope(|scope| {
            // Refused a thread, B is read here, after A.
            let b = crate::parallel::spawn(scope, &read_b);
            let a = read_store(a_path, &a_header, &resolved.compared, opt, STORE_A);
            let b = b
                .join()
                .unwrap_or_else(|_| Err(Error::new("reading the B file panicked")));
            (a, b)
        })
    } else {
        (
            read_store(a_path, &a_header, &resolved.compared, opt, STORE_A),
            read_b(),
        )
    };
    let (a, b) = (a?, b?);
    phases.mark("read (2 ways)");

    let dup_a = a.duplicate_section()?;
    let dup_b = b.duplicate_section()?;
    let joined = join(&a, &b, opt)?;
    phases.mark("join");
    if opt.export_dir.is_some() {
        joined.export(&ExportDir::of(opt)?, opt, &resolved.compared)?;
    }
    let meta = resolved.meta(&opt.key, a_header.len(), b_header.len());
    let joined = joined.into_joined(opt)?;
    let out = sections(meta, joined, dup_a, dup_b, opt, &resolved.compared);
    phases.mark("assemble");
    Ok(out)
}

/// What each side's store names when it has no room to grow.
const STORE_A: [&str; 2] = ["the A file's rows", "the A file's key index"];
const STORE_B: [&str; 2] = ["the B file's rows", "the B file's key index"];

/// A row the `csv` crate could not read, said for what it is. This engine
/// and `sortmerge` hold cells as text and read UTF-8 only; `turbo` compares
/// bytes, which is what `--encoding latin1` promises. The crate's own
/// words for it ("CSV parse error: record 0 (line 1, field: 1, byte: 0):
/// invalid utf-8") came after a note that the counts would be right.
pub(crate) fn read_error(path: &Path, e: csv::Error, engine: &str) -> Error {
    if !matches!(e.kind(), csv::ErrorKind::Utf8 { .. }) {
        return Error::new(format!("cannot read {}: {e}", path.display()));
    }
    Error::input(format!(
        "{} is not UTF-8, and the {engine} engine reads UTF-8 only; --engine turbo (or auto) \
         compares a Latin-1 or Windows code-page file by its bytes",
        path.display()
    ))
}

/// Opens a CSV reader with the delimiter forced or sniffed from the header.
fn reader(path: &Path, opt: &Options) -> Result<csv::Reader<File>> {
    let mut file = crate::source::open_input(path)
        .map_err(|e| Error::new(format!("cannot read {}: {e}", path.display())))?;

    let delimiter = match opt.delimiter_byte()? {
        Some(d) => d,
        None => {
            // As bytes: a header that is not UTF-8 is for the reader below
            // to refuse by name, not for this line to fail on.
            let line = header_line(&mut file)
                .map_err(|e| Error::new(format!("cannot read {}: {e}", path.display())))?;
            file.seek(SeekFrom::Start(0))?;
            detect_delimiter(&String::from_utf8_lossy(&line))
        }
    };

    Ok(csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .has_headers(true)
        // Ragged rows are padded rather than rejected: a short row means absent
        // values, which is a difference to report, not a file to refuse.
        .flexible(true)
        .from_reader(file))
}

/// The most of a header line the delimiter is sniffed from.
const HEADER_SNIFF: usize = 64 * 1024;

/// The file's first line, up to either line ending and at most
/// [`HEADER_SNIFF`] bytes. Read to a `\n` alone, a file whose lines end in a
/// carriage return was held whole, every time a reader was opened on it: the
/// read that aborted (exit 134, "memory allocation of 8388608 bytes failed")
/// for a 50,000-row pair under any heap limit below its size, in `native` and
/// in `sortmerge`, `auto`'s two engines for such a file. Both sniff with this.
pub(crate) fn header_line(file: &mut File) -> std::io::Result<Vec<u8>> {
    let mut r = BufReader::new(file);
    let mut line = Vec::new();
    while line.len() < HEADER_SNIFF {
        let buf = r.fill_buf()?;
        if buf.is_empty() {
            break;
        }
        let take = buf.len().min(HEADER_SNIFF - line.len());
        if let Some(end) = buf[..take].iter().position(|&c| c == b'\n' || c == b'\r') {
            line.extend_from_slice(&buf[..end]);
            break;
        }
        line.extend_from_slice(&buf[..take]);
        r.consume(take);
    }
    Ok(line)
}

fn read_header(path: &Path, opt: &Options) -> Result<Vec<String>> {
    let mut head = Vec::with_capacity(1024);
    crate::source::open_input(path)
        .and_then(|f| f.take(1024).read_to_end(&mut head))
        .map_err(|e| Error::new(format!("cannot read {}: {e}", path.display())))?;
    crate::engine::turbo::refuse_non_text(&head, path)?;
    let mut rdr = reader(path, opt)?;
    let headers = rdr.headers().map_err(|e| match e.kind() {
        csv::ErrorKind::Utf8 { .. } => read_error(path, e, "native"),
        _ => Error::new(format!("file has no header row: {}", path.display())),
    })?;
    if headers.is_empty() {
        return Err(Error::new(format!(
            "file has no header row: {}",
            path.display()
        )));
    }
    Ok(headers.iter().map(str::to_string).collect())
}

/// How many rows are read before the rest of the file is estimated from them.
const EXPECT_AFTER: usize = 10_000;

/// Reads a file straight into a [`RowStore`], projecting and normalising as it goes.
fn read_store(
    path: &Path,
    header: &[String],
    compared: &[String],
    opt: &Options,
    what: [&'static str; 2],
) -> Result<RowStore> {
    let key_size = opt.key.len();
    let mut index: Vec<Option<usize>> = Vec::with_capacity(key_size + compared.len());
    for name in opt.key.iter().chain(compared) {
        index.push(header.iter().position(|c| c == name));
    }

    let mut store = RowStore::new(opt, compared, what);
    let mut rdr = reader(path, opt)?;
    let size = crate::source::input_metadata(path)
        .map(|m| m.len())
        .unwrap_or(0);
    let mut record = csv::StringRecord::new();
    let mut read = 0usize;
    while rdr
        .read_record(&mut record)
        .map_err(|e| read_error(path, e, "native"))?
    {
        store.add(index.iter().map(|at| at.and_then(|i| record.get(i))), opt)?;
        read += 1;
        // A sample of rows says how long one is, and so about how many the
        // file holds: enough to size the store once rather than let it grow.
        // No row is shorter than a byte a column, which bounds a sample that
        // happens to be short.
        if read == EXPECT_AFTER {
            let at = rdr.position().byte().max(1);
            let rows = (size / at).saturating_mul(read as u64) + read as u64;
            let most = size / index.len().max(1) as u64 + read as u64;
            store.expect(rows.min(most) as usize);
        }
    }
    Ok(store)
}

/// One file's column names, as this engine reads its header.
pub fn header(path: &Path, opt: &Options) -> Result<Vec<String>> {
    read_header(path, opt)
}

/// The column names and the first `want` rows of a file, each cell as its
/// text and an absent one empty: what `head` shows of a file `turbo`
/// declines.
pub fn head(path: &Path, want: usize, opt: &Options) -> Result<(Vec<String>, Vec<Vec<String>>)> {
    let header = read_header(path, opt)?;
    let mut rdr = reader(path, opt)?;
    let mut record = csv::StringRecord::new();
    let mut rows = Vec::new();
    while rows.len() < want
        && rdr
            .read_record(&mut record)
            .map_err(|e| read_error(path, e, "native"))?
    {
        rows.push(
            (0..header.len())
                .map(|i| record.get(i).unwrap_or_default().to_string())
                .collect(),
        );
    }
    Ok((header, rows))
}

/// The native engine is always available; it has no optional dependency.
pub fn available() -> bool {
    true
}
