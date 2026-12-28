//! Where a side's bytes come from.
//!
//! The engines read a plain local file: they map it, and everything they do
//! after that is pointer arithmetic over the mapping. So every other kind of
//! input is turned into one first, and the engines never know:
//!
//! - a local file is read where it is;
//! - `-` is standard input, spooled to a temporary file;
//! - a gzip or zstd file (`.csv.gz`, `.ndjson.zst`, whatever its name) is
//!   decompressed, by its first bytes rather than its name: on Linux into an
//!   in-memory file while it fits a quarter of the memory free, to a
//!   temporary file past that and elsewhere;
//! - with the `cloud` feature, an `s3://`, `gs://`, `az://` or `https://` URL
//!   is downloaded in parallel ranges, and a Parquet object only as far as the
//!   comparison reads it: its footer and the column chunks of the columns it
//!   compares (see [`remote`]).
//!
//! Temporary files live in the system's temporary directory (`TMPDIR`) and go
//! when the [`Source`] does; a temporary file or directory that a killed run
//! left there goes with the next run that makes one. In a container that is the writable scratch
//! space -- an `emptyDir` under a read-only root -- and a page cache the
//! kernel can reclaim, where holding the bytes in memory would count against
//! the container's limit until the end. A decompressed input is the exception
//! while it is small next to what is free (within that limit): writing it
//! out made the disk, not the decoder, the slowest step of a compressed
//! comparison -- 8 to 30 s a side for a 1.7 GB table on a VM whose disk
//! takes 150 MB/s, against 3.5 s, the decoder's own pace, into memory.

use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use crate::buffered::{Buffered, Flushed};
use crate::error::{Error, Result};
use crate::options::Options;
use crate::parallel;

mod delta;
mod ledger;
mod many;
#[cfg(feature = "cloud")]
mod remote;
#[cfg(unix)]
mod sweep;

pub(crate) use many::{delimiter_from, delimiter_of, line_at, line_of, line_of_row};

use ledger::{Claim, Claimed};
#[cfg(feature = "cloud")]
use remote::Stop;

/// Without the `cloud` feature there is no download to stop, only standard
/// input.
#[cfg(not(feature = "cloud"))]
struct Stop(std::sync::atomic::AtomicBool);

#[cfg(not(feature = "cloud"))]
impl Stop {
    fn new() -> Stop {
        Stop(false.into())
    }

    fn now(&self) {
        self.0.store(true, std::sync::atomic::Ordering::Release);
    }

    fn given(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// One side of a comparison, as a local file the engines can map.
pub struct Source {
    spec: String,
    path: PathBuf,
    /// The bytes the input holds where it is stored: the object's size, the
    /// compressed file's, what came in on stdin.
    stored: u64,
    temps: Vec<Temp>,
    steps: Vec<String>,
    /// The in-memory file `path` names, when the input was expanded into one;
    /// it goes when the [`Source`] does.
    held: Option<File>,
    /// For a directory or glob read as one joined file: each part's name and
    /// where it starts in that file, in part order. Empty for a single file.
    /// Read only to name the part a reader's error line falls in.
    parts: Vec<many::PartStart>,
    /// See [`Source::short_rows`].
    short_rows: u64,
}

impl Drop for Source {
    fn drop(&mut self) {
        self.temps.clear();
        if let Ok(mut given) = GIVEN.lock() {
            given.retain(|(path, _)| *path != self.path);
        }
        if !self.parts.is_empty() {
            let mut joined = JOINED.lock().unwrap_or_else(|e| e.into_inner());
            joined.retain(|file| file.path != self.path);
        }
    }
}

/// The local files that stand for something else, with what the user gave:
/// standard input, a compressed file, a URL. An engine is handed the local
/// file, and a note it prints should name the input.
static GIVEN: std::sync::Mutex<Vec<(PathBuf, String)>> = std::sync::Mutex::new(Vec::new());

/// A local file that several were joined into, for its readers.
struct JoinedFile {
    path: PathBuf,
    /// Where the parts start, in order: a reader looks whether a row runs from
    /// one part into the next.
    starts: Arc<Vec<u64>>,
    /// The delimiter the parts were read by, where they are CSV.
    delimiter: Option<u8>,
}

static JOINED: std::sync::Mutex<Vec<JoinedFile>> = std::sync::Mutex::new(Vec::new());

/// Where the parts joined into `path` start, in order; none for a file read as
/// it is.
pub(crate) fn part_starts(path: &Path) -> Arc<Vec<u64>> {
    let joined = JOINED.lock().unwrap_or_else(|e| e.into_inner());
    let found = joined.iter().find(|file| file.path == path);
    found.map(|file| file.starts.clone()).unwrap_or_default()
}

/// The delimiter the CSV parts joined into `path` were read by, which is the
/// one their partition values stand between; `None` for a file read as it is,
/// whose reader detects its own.
pub(crate) fn joined_delimiter(path: &Path) -> Option<u8> {
    let joined = JOINED.lock().unwrap_or_else(|e| e.into_inner());
    joined.iter().find(|file| file.path == path)?.delimiter
}

/// What the user called the input `path` holds: `standard input`, the file
/// or URL given, or the path itself for a file read where it is.
pub fn given_name(path: &Path) -> String {
    GIVEN
        .lock()
        .ok()
        .and_then(|given| {
            given
                .iter()
                .find(|(local, _)| local == path)
                .map(|(_, name)| name.clone())
        })
        .unwrap_or_else(|| path.display().to_string())
}

/// What is read of a text input from its start alone.
#[cfg_attr(not(feature = "cloud"), allow(dead_code))]
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum First {
    /// The names of its columns.
    Names,
    /// Those, and this many rows.
    Rows(usize),
}

/// Which columns a comparison reads, so a remote Parquet object is fetched
/// only as far as that.
#[derive(Clone, Debug, Default)]
pub struct Want {
    /// Each list in order of its names, so that a column is looked up: `-c`
    /// can name every one of a wide table's.
    key: Vec<String>,
    compare: Option<Vec<String>>,
    ignore: Vec<String>,
    /// Only the footer: `columns` asks for nothing else.
    footer_only: bool,
    /// Only the first rows, this many: what `head` shows.
    rows: Option<usize>,
    /// The delimiter the comparison reads CSV with, where one is given: the
    /// files of a directory are joined by it.
    delimiter: Option<u8>,
}

impl Want {
    /// Every column.
    pub fn all() -> Self {
        Want::default()
    }

    /// The schema and nothing else.
    pub fn footer_only() -> Self {
        Want {
            footer_only: true,
            ..Want::default()
        }
    }

    /// Every column of the first `rows` rows.
    pub fn head(rows: usize) -> Self {
        Want {
            rows: Some(rows),
            ..Want::default()
        }
    }

    /// Of a text input, the rows wanted after its header, where not all are.
    #[cfg_attr(not(feature = "cloud"), allow(dead_code))]
    fn first_rows(&self) -> Option<First> {
        match self.rows {
            Some(rows) => Some(First::Rows(rows)),
            None => self.footer_only.then_some(First::Names),
        }
    }

    /// What a comparison with these options reads: the key, and the compared
    /// columns -- all but the ignored ones, or those `--compare` names. A
    /// superset of what the engines resolve, never less: a column present on
    /// one side only is fetched and then not compared.
    pub fn for_options(opt: &Options) -> Result<Self> {
        let sorted = |list: &Vec<String>| {
            let mut list = crate::alloc::names(list)?;
            list.sort_unstable();
            Ok::<_, Error>(list)
        };
        Ok(Want {
            key: sorted(&opt.key)?,
            compare: opt.compare.as_ref().map(sorted).transpose()?,
            ignore: sorted(&opt.ignore)?,
            footer_only: false,
            rows: None,
            delimiter: None,
        }
        .read_with(opt))
    }

    /// The same, of files read with these options: a delimiter they give is
    /// the one the CSV files of a directory are joined by. One no reader takes
    /// is left for [`Options::validate`] to refuse.
    pub fn read_with(mut self, opt: &Options) -> Self {
        self.delimiter = opt.delimiter_byte().ok().flatten();
        self
    }

    /// Whether the column called `name` is read.
    pub fn needs(&self, name: &str) -> bool {
        if self.footer_only {
            return false;
        }
        let among = |list: &[String]| list.binary_search_by(|c| c.as_str().cmp(name)).is_ok();
        if among(&self.key) {
            return true;
        }
        if among(&self.ignore) {
            return false;
        }
        self.compare.as_deref().is_none_or(among)
    }
}

/// Whether `spec` names something to download rather than a local path.
pub fn is_remote(spec: &str) -> bool {
    let Some((scheme, rest)) = spec.split_once("://") else {
        return false;
    };
    !rest.is_empty()
        && matches!(
            scheme.to_ascii_lowercase().as_str(),
            "s3" | "s3a" | "gs" | "az" | "adl" | "azure" | "abfs" | "abfss" | "http" | "https"
        )
}

/// An input as it was named, and what was found out about it before it is
/// opened: the files of a directory, glob or Delta table are listed once, for
/// the memory estimate ([`crate::memory::estimated_need_of`]) and for the run
/// ([`Source::open_named`]), which so go by the same files.
pub struct Named<'a> {
    spec: &'a str,
    files: std::cell::OnceCell<many::LocalParts>,
    /// What the estimate read of it, kept for a second one.
    pub(crate) sized: std::cell::OnceCell<crate::memory::Sized>,
}

impl<'a> Named<'a> {
    pub fn new(spec: &'a str) -> Named<'a> {
        Named {
            spec,
            files: std::cell::OnceCell::new(),
            sized: std::cell::OnceCell::new(),
        }
    }

    pub fn spec(&self) -> &'a str {
        self.spec
    }

    /// The files a local directory, glob or Delta table names, in path order,
    /// each with its path below it; `None` for a spec that is none of these.
    pub(crate) fn files(&self) -> Result<Option<&[(String, PathBuf)]>> {
        if self.files.get().is_none() {
            let Some(found) = many::local_files(self.spec)? else {
                return Ok(None);
            };
            let _ = self.files.set(found);
        }
        Ok(self.files.get().map(|found| &found.0[..]))
    }
}

/// How many partition columns the paths of `files` add ([`Named::files`]).
pub(crate) fn partition_columns(files: &[(String, PathBuf)]) -> Result<usize> {
    let columns = many::table_partitions(files.iter().map(|f| f.0.as_str()))?;
    Ok(columns.map_or(0, |(names, _)| names.len()))
}

/// The compression the first bytes of a file say it has, if any: "gzip",
/// "zstd", or a format that is not read here.
pub fn compression(head: &[u8]) -> Option<&'static str> {
    many::compression(head)
}

/// The most a gzip or zstd input of `stored` bytes, or a part of one, expands
/// to and still is read: past [`EXPANSION_FLOOR`] of output, more than
/// [`max_expansion`] times what has been read is refused. `None` when that is
/// switched off (`COMPARA_MAX_EXPANSION=0`).
pub fn expansion_bound(stored: u64) -> Option<u64> {
    let ratio = max_expansion();
    (ratio > 0).then(|| expansion_floor().max(stored.saturating_mul(ratio + 1)))
}

/// Whether the local input `spec` (a path, a directory or a glob) is, or would
/// read, `file`: the files a run must not write over.
pub fn reads_file(spec: &str, file: &Path) -> bool {
    !is_remote(spec) && spec != "-" && many::would_read(spec, file)
}

/// The line numbers a reader's message names, in the order they appear.
fn named_lines(msg: &str) -> Vec<usize> {
    let bytes = msg.as_bytes();
    let mut lines = Vec::new();
    let mut i = 0;
    while i + 5 <= bytes.len() {
        if &bytes[i..i + 5] == b"line " {
            let num = i + 5;
            let mut j = num;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > num
                && let Ok(n) = msg[num..j].parse::<usize>()
            {
                lines.push(n);
            }
            i = j.max(i + 1);
        } else {
            i += 1;
        }
    }
    lines
}

/// The line (1-based) each of `parts` starts on in the joined file, read only
/// as far as `max_line`.
fn part_start_lines<'a>(
    path: &Path,
    parts: &'a [many::PartStart],
    max_line: usize,
) -> Option<Vec<(&'a many::PartStart, usize)>> {
    let mut parts: Vec<&many::PartStart> = parts.iter().collect();
    parts.sort_by_key(|part| part.at);
    let mut file = std::fs::File::open(path).ok()?;
    let mut starts = Vec::with_capacity(parts.len());
    let (mut idx, mut pos) = (0, 0u64);
    // Counted as the reader that named the line counted it.
    let mut lines = many::Lines::new();
    let mut buf = [0u8; 64 << 10];
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        let end = pos + n as u64;
        let mut from = 0;
        while idx < parts.len() && parts[idx].at < end {
            let base = (parts[idx].at - pos) as usize;
            lines.count(&buf[from..base]);
            from = base;
            starts.push((parts[idx], 1 + lines.ended));
            idx += 1;
        }
        lines.count(&buf[from..n]);
        pos = end;
        if 1 + lines.ended > max_line {
            break;
        }
    }
    Some(starts)
}

/// The part line `n` falls in and its line there, from `starts`.
fn locate<'a>(starts: &[(&'a many::PartStart, usize)], n: usize) -> Option<(&'a str, usize)> {
    let after = starts.partition_point(|&(_, line)| line <= n);
    let (part, line) = starts[..after].last()?;
    Some((&part.name, n - line + 1 + part.lines))
}

/// `msg` with every `line N` a reader names turned into `line M of <part>`,
/// where `M` is `N`'s line within the part it falls in. `None` when the
/// message names no line, so the caller leaves it as it is.
fn map_part_lines(msg: &str, path: &Path, parts: &[many::PartStart]) -> Option<String> {
    let lines = named_lines(msg);
    let max = lines.into_iter().max()?;
    let starts = part_start_lines(path, parts, max)?;
    let bytes = msg.as_bytes();
    let mut out = String::with_capacity(msg.len() + 16);
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i..].starts_with(b"line ") {
            let num = i + 5;
            let mut j = num;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > num
                && let Ok(n) = msg[num..j].parse::<usize>()
                && let Some((name, line)) = locate(&starts, n)
            {
                out.push_str("line ");
                out.push_str(&line.to_string());
                out.push_str(" of ");
                out.push_str(name);
                i = j;
                continue;
            }
        }
        let ch = msg[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    Some(out)
}

/// An input is stopped only for the other side's refusal, which is then
/// the error: this one says a bug.
fn never_stopped() -> Error {
    Error::new("an input was stopped though nothing was refused")
}

impl Source {
    /// Opens `spec` -- a path, `-` or a URL -- as a local file.
    pub fn open(spec: &str, want: &Want) -> Result<Source> {
        Source::open_unless(Named::new(spec), want, &Stop::new())?.ok_or_else(never_stopped)
    }

    /// Opens both sides of a comparison at once: a download is network-bound,
    /// and the two share nothing until the engine runs.
    ///
    /// Once one is refused, a download of the other stops, and so does
    /// standard input: the run is over, and it said why only when gigabytes
    /// nobody would read were in, or never where a pipe has no end. The
    /// error is A's where both are refused for reasons of their own.
    pub fn open_both(a: &str, b: &str, want: &Want) -> Result<(Source, Source)> {
        Source::open_named(Named::new(a), Named::new(b), want)
    }

    /// [`Source::open_both`] of inputs that may have been listed already.
    pub fn open_named(a: Named, b: Named, want: &Want) -> Result<(Source, Source)> {
        let stop = Stop::new();
        let open = |input: Named| {
            let opened = Source::open_unless(input, want, &stop);
            if opened.is_err() {
                stop.now();
            }
            opened
        };
        // Taken by the thread that opens it, which there may not be.
        let b = std::sync::Mutex::new(Some(b));
        let open_b = || {
            let named = b.lock().ok().and_then(|mut b| b.take());
            named.map_or(Ok(None), open)
        };
        let (a, b) = std::thread::scope(|scope| {
            // A thread wants a stack, and under a small memory limit there may
            // be none to give: then B is read after A, on this one, if A is
            // not refused. Opening B may run a transfer, so its thread keeps
            // the runtime's stack.
            let other = parallel::spawn_scoped_for(scope, parallel::Work::Input, open_b).ok();
            let a = open(a);
            let b = match other {
                Some(h) => h
                    .join()
                    .unwrap_or_else(|_| Err(Error::new("reading B panicked"))),
                None if a.is_err() => Ok(None),
                None => open_b(),
            };
            (a, b)
        });
        match (a?, b?) {
            (Some(a), Some(b)) => Ok((a, b)),
            _ => Err(never_stopped()),
        }
    }

    /// [`Source::open`], or `None` if it was a download or standard input,
    /// and `stop` ended it.
    fn open_unless(input: Named, want: &Want, stop: &Stop) -> Result<Option<Source>> {
        let spec = input.spec;
        let listed = match input.files.into_inner() {
            Some(found) => Some(found),
            None if spec == "-" || is_remote(spec) => None,
            None => many::local_files(spec)?,
        };
        let source = if spec == "-" {
            match Source::stdin(stop)? {
                Some(source) => source,
                None => return Ok(None),
            }
        } else if is_remote(spec) {
            match Source::remote(spec, want, stop)? {
                Some(source) => source,
                None => return Ok(None),
            }
        } else if let Some((files, note, bytes)) = listed {
            Source::local_many(spec, files, &note, bytes, want.delimiter)?
        } else {
            let path = PathBuf::from(spec);
            let meta = std::fs::metadata(&path)
                .map_err(|_| Error::new(format!("file not found: {spec}")))?;
            if !meta.is_file() {
                // A pipe can be read once and not seeked, and compara reads
                // its inputs more than once: say how it takes one instead.
                return Err(Error::input(format!(
                    "{spec} is not a regular file (a pipe, a device or a process substitution); \
                     compara reads a pipe as standard input: `… | compara compare - B`, or save it \
                     to a file first"
                )));
            }
            Source {
                spec: spec.to_string(),
                path,
                stored: meta.len(),
                temps: Vec::new(),
                steps: Vec::new(),
                held: None,
                parts: Vec::new(),
                short_rows: 0,
            }
        };
        source.ready().map(Some)
    }

    /// What every input goes through once it is a local file: named as
    /// messages name it, expanded when compressed, and its local file tied to
    /// what the user gave.
    fn ready(mut self) -> Result<Source> {
        // Named from here on as messages name it: a URL without its
        // credentials.
        if let std::borrow::Cow::Owned(shown) = crate::redact::urls(&self.spec) {
            self.spec = shown;
        }
        #[cfg(all(test, unix))]
        tests::written(&self.path);
        self.decompress()?;
        #[cfg(all(test, unix))]
        tests::written(&self.path);
        if self.path != Path::new(&self.spec)
            && let Ok(mut given) = GIVEN.lock()
        {
            let name = if self.spec == "-" {
                "standard input".to_string()
            } else {
                self.spec.clone()
            };
            given.push((self.path.clone(), name));
        }
        Ok(self)
    }

    /// What the caller named: the path, `-`, or the URL with no credential
    /// in it ([`crate::redact::urls`]).
    pub fn spec(&self) -> &str {
        &self.spec
    }

    /// The local file to read.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The input's size where it is stored, before decompression.
    pub fn stored_size(&self) -> u64 {
        self.stored
    }

    /// The CSV rows with fewer fields than their header that were given the
    /// missing ones as the file was made, for the partition values after them
    /// to stand in their own columns: no reader of the file can tell them.
    pub fn short_rows(&self) -> u64 {
        self.short_rows
    }

    /// What is asked of the file later of the parts it was joined from.
    fn joined(&mut self, combined: &mut many::Combined) -> Result<()> {
        self.parts = combined.part_starts();
        self.short_rows = combined.short_rows();
        let mut starts = crate::alloc::sized(self.parts.len(), crate::alloc::FILES)?;
        starts.extend(self.parts.iter().map(|part| part.at));
        starts.sort_unstable();
        let mut joined = JOINED.lock().unwrap_or_else(|e| e.into_inner());
        joined.push(JoinedFile {
            path: self.path.clone(),
            starts: Arc::new(starts),
            delimiter: combined.delimiter(),
        });
        Ok(())
    }

    /// What was done to get the local file, one line a step (`downloaded
    /// 3.4 GB in 2.1s`), for a note on stderr; empty for a local file read
    /// where it is.
    pub fn steps(&self) -> &[String] {
        &self.steps
    }

    /// The last segment of the spec, as a report names a file.
    pub fn name(&self) -> String {
        if self.spec == "-" {
            return "stdin".to_string();
        }
        let trimmed = self.spec.split(['?', '#']).next().unwrap_or(&self.spec);
        trimmed
            .rsplit(['/', '\\'])
            .find(|s| !s.is_empty())
            .unwrap_or(trimmed)
            .to_string()
    }

    /// `e` with this source's local file named as the user gave it, and a line
    /// the reader names in a joined file turned into the part it falls in and
    /// its line there. A run with no error pays nothing: the joined file is
    /// read only when the message names a line. A message about the other side
    /// is left alone, so a line is mapped once.
    pub fn explain(&self, e: Error) -> Error {
        let from = self.path().display().to_string();
        if self.path() == Path::new(self.spec()) || !e.mentions(&from) {
            return e;
        }
        let name = if self.spec() == "-" {
            "standard input".to_string()
        } else {
            self.spec().to_string()
        };
        let e = e.renamed(&from, &name);
        if self.parts.is_empty() {
            return e;
        }
        let (path, parts) = (self.path.clone(), self.parts.clone());
        e.map_message(|msg| map_part_lines(msg, &path, &parts))
    }

    /// The files of a local directory or glob, in path order, as one: `bytes`
    /// together, when they were listed.
    fn local_many(
        spec: &str,
        files: Vec<(String, PathBuf)>,
        note: &str,
        bytes: u64,
        delimiter: Option<u8>,
    ) -> Result<Source> {
        let started = Instant::now();
        let (mut combined, temp) = many::Combined::new(delimiter)?;
        let partitions = many::table_partitions(files.iter().map(|f| f.0.as_str()))?;
        if let Some((names, _)) = &partitions {
            combined.set_partitions(names.clone());
        }
        let mut source = Source {
            spec: spec.to_string(),
            path: combined.path.clone(),
            stored: 0,
            temps: vec![temp],
            steps: Vec::new(),
            held: None,
            parts: Vec::new(),
            short_rows: 0,
        };
        room_for(bytes, spec)?;
        for (i, (_, file)) in files.iter().enumerate() {
            let values = partitions.as_ref().map_or(&[][..], |p| &p.1[i][..]);
            source.stored += combined.append_file(&file.display().to_string(), file, values)?;
        }
        combined.finish()?;
        source.joined(&mut combined)?;
        source.steps.push(format!(
            "{}{note} in {:.1}s",
            combined.note(),
            started.elapsed().as_secs_f64()
        ));
        Ok(source)
    }

    /// Standard input, or `None` if `stop` was given before its end.
    fn stdin(stop: &Stop) -> Result<Option<Source>> {
        let input = std::io::stdin().lock();
        let source = Source::spool(&mut Until { input, stop })?;
        Ok((!stop.given()).then_some(source))
    }

    /// Standard input, or what stands for it in a test, spooled to a
    /// temporary file.
    fn spool<R: Read>(input: &mut R) -> Result<Source> {
        let started = Instant::now();
        let (temp, file) = temp_file("stdin")?;
        let file = Claimed::new(
            crate::memory::WriteBehind::new(file),
            temp.claim(),
            "standard input",
        );
        let mut source = Source {
            spec: "-".to_string(),
            path: temp.path().to_path_buf(),
            stored: 0,
            temps: vec![temp],
            steps: Vec::new(),
            held: None,
            parts: Vec::new(),
            short_rows: 0,
        };
        // Taken with a check, where a `BufWriter`'s megabyte had no failure
        // path but the abort.
        let mut out = Flushed::new(
            file,
            1 << 20,
            "the buffer standard input is spooled through",
        )?;
        let n = out
            .copy_from(input)
            .and_then(|n| out.flush().map(|_| n))
            .map_err(|e| {
                refusal_or(e, |e| {
                    Error::new(format!("cannot read standard input: {e}"))
                })
            })?;
        source.stored = n;
        source.steps.push(format!(
            "read {} from standard input in {:.1}s",
            human(n),
            started.elapsed().as_secs_f64()
        ));
        Ok(source)
    }

    #[cfg(feature = "cloud")]
    fn remote(spec: &str, want: &Want, stop: &Stop) -> Result<Option<Source>> {
        remote::fetch(spec, want, stop)
    }

    #[cfg(not(feature = "cloud"))]
    fn remote(spec: &str, _want: &Want, _stop: &Stop) -> Result<Option<Source>> {
        Err(Error::new(format!(
            "{spec}: this build reads local files only (it was built without the `cloud` \
             feature); download the file first, or use a release build"
        )))
    }

    /// Decompresses a gzip or zstd file to a temporary one, and refuses the
    /// compressed formats it cannot read with what they are, rather than letting
    /// a CSV reader report the binary as a missing key column.
    fn decompress(&mut self) -> Result<()> {
        let mut head = [0u8; 6];
        let n = {
            let mut f = open_input(&self.path)
                .map_err(|e| Error::new(format!("cannot read {}: {e}", self.spec)))?;
            read_up_to(&mut f, &mut head)?
        };
        let head = &head[..n];
        let kind = if head.starts_with(&[0x1f, 0x8b]) {
            "gzip"
        } else if head.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            "zstd"
        } else {
            let other = if head.starts_with(b"BZh") {
                Some("bzip2")
            } else if head.starts_with(&[0xfd, b'7', b'z', b'X', b'Z', 0]) {
                Some("xz")
            } else if head.starts_with(b"PK\x03\x04") {
                Some("zip")
            } else {
                None
            };
            if let Some(other) = other {
                return Err(Error::new(format!(
                    "{} is {other}-compressed, which is not read here; gzip and zstd are \
                     (or decompress it first)",
                    self.spec
                )));
            }
            return Ok(());
        };
        let started = Instant::now();
        // Every buffer here is taken with a check: both inputs are expanded at
        // once, one on a thread of its own, and when the other took the heap
        // a `BufReader`'s megabyte, the zstd decoder's own `BufReader` or the
        // output buffer aborted the run where a refusal says what to raise.
        // The decoders read through this one buffer rather than a second
        // layer of their own.
        let input = Buffered::new(
            open_input(&self.path)
                .map_err(|e| Error::new(format!("cannot read {}: {e}", self.spec)))?,
            EXPANSION_CHUNK,
            &format!("the buffer {} is read through", self.spec),
        )?;
        let budget = crate::memory::in_memory_budget();
        #[cfg(all(test, unix))]
        let memory = (!tests::ON_DISK.get()).then(memfd::create).flatten();
        #[cfg(not(all(test, unix)))]
        let memory = memfd::create();
        let mut out = match memory {
            Some(file) => Sink::Memory(file),
            None => Sink::disk(&mut self.temps, &self.spec)?,
        };
        let bad = |e: std::io::Error| {
            refusal_or(e, |e| {
                Error::new(format!("{} does not {kind}-decompress: {e}", self.spec))
            })
        };
        // On disk, a write that finds no room says so itself ([`Claimed`]). A
        // file in memory is held to the file size limit too.
        let unwritten = |e: std::io::Error| {
            refusal_or(e, |e| {
                Error::new(format!(
                    "cannot write what {} {kind}-decompresses to: {e}{}",
                    self.spec,
                    make_room(e.kind(), Place::Memory)
                ))
            })
        };
        let mut expanded = Expanded::new(kind, input, &self.spec).map_err(bad)?;
        let mut buf = crate::alloc::filled(
            0u8,
            EXPANSION_CHUNK,
            &format!("the buffer {} is decompressed into", self.spec),
        )?;
        let mut written = 0u64;
        loop {
            let k = match expanded.read(&mut buf) {
                Ok(0) => break,
                Ok(k) => k,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(bad(e)),
            };
            if let Sink::Memory(file) = &mut out
                && written + k as u64 > budget
            {
                out = Sink::spill(file, &mut self.temps, &self.spec)?;
            }
            out.write_all(&buf[..k]).map_err(unwritten)?;
            written += k as u64;
        }
        out.flush().map_err(unwritten)?;
        // A downloaded or spooled compressed file is not needed once it is
        // expanded; a local one is the caller's and stays.
        if let Some(i) = self.temps.iter().position(|t| t.path() == self.path) {
            drop(self.temps.remove(i));
        }
        let place = match out {
            Sink::Memory(file) => {
                crate::memory::hold(written);
                self.path = memfd::path(&file);
                self.held = Some(file);
                " in memory"
            }
            Sink::Disk(_, path) => {
                self.path = path;
                ""
            }
        };
        self.steps.push(format!(
            "{kind}-decompressed {} to {}{place} in {:.1}s",
            human(self.stored),
            human(written),
            started.elapsed().as_secs_f64()
        ));
        Ok(())
    }
}

/// Standard input, which ends when `stop` is given as at its own end: a pipe
/// can be gigabytes behind, or wait for ever.
struct Until<'a> {
    input: std::io::StdinLock<'a>,
    stop: &'a Stop,
}

impl Read for Until<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            if self.stop.given() {
                return Ok(0);
            }
            if stdin_ready() {
                return self.input.read(buf);
            }
        }
    }
}

/// Whether a read of standard input returns at once, with bytes or its end,
/// waited for a tenth of a second at most. One that cannot be asked is read:
/// Windows has no such wait for a pipe, and there a silent one is waited for
/// to its next bytes.
fn stdin_ready() -> bool {
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        let mut stdin = libc::pollfd {
            fd: std::io::stdin().as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `poll` is given one `pollfd`, which outlives the call.
        match unsafe { libc::poll(&mut stdin, 1, 100) } {
            0 => false,
            // Woken by a signal, a stopped job's going on.
            -1 => std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted,
            _ => true,
        }
    }
    #[cfg(not(unix))]
    true
}

/// Where a decompressed input goes.
enum Sink {
    Memory(File),
    Disk(Flushed<Claimed<crate::memory::WriteBehind>>, PathBuf),
}

impl Sink {
    /// A temporary file `spec` is expanded to, written through a buffer taken
    /// with a check, where a `BufWriter`'s megabyte had no failure path but
    /// the abort.
    fn disk(temps: &mut Vec<Temp>, spec: &str) -> Result<Sink> {
        let (temp, file) = temp_file("plain")?;
        let path = temp.path().to_path_buf();
        let what = if spec == "-" {
            "standard input, decompressed,"
        } else {
            spec
        };
        let file = Claimed::new(crate::memory::WriteBehind::new(file), temp.claim(), what);
        temps.push(temp);
        let out = Flushed::new(
            file,
            1 << 20,
            &format!("the buffer {spec} is expanded to disk through"),
        )?;
        Ok(Sink::Disk(out, path))
    }

    /// A temporary file holding what the in-memory one does, which it
    /// replaces.
    fn spill(memory: &mut File, temps: &mut Vec<Temp>, spec: &str) -> Result<Sink> {
        use std::io::{Seek, SeekFrom};
        let mut disk = Sink::disk(temps, spec)?;
        memory.seek(SeekFrom::Start(0))?;
        std::io::copy(memory, &mut disk).map_err(|e| refusal_or(e, Error::from))?;
        Ok(disk)
    }
}

impl Write for Sink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        match self {
            Sink::Memory(file) => file.write(buf),
            Sink::Disk(out, _) => out.write(buf),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Sink::Memory(file) => file.flush(),
            Sink::Disk(out, _) => out.flush(),
        }
    }
}

/// Files in memory, which the engines map as they would any other file
/// (through `/proc/self/fd`). Linux only; elsewhere [`create`] says no.
mod memfd {
    use std::fs::File;
    use std::path::PathBuf;

    /// MFD_CLOEXEC.
    #[cfg(target_os = "linux")]
    pub(super) const CLOEXEC: std::ffi::c_uint = 1;

    #[cfg(target_os = "linux")]
    pub fn create() -> Option<File> {
        use std::os::fd::FromRawFd;
        unsafe extern "C" {
            fn memfd_create(
                name: *const std::ffi::c_char,
                flags: std::ffi::c_uint,
            ) -> std::ffi::c_int;
        }
        if !std::path::Path::new("/proc/self/fd").is_dir() {
            return None;
        }
        // SAFETY: a NUL-terminated name; the descriptor returned is new and
        // owned by the File from here on.
        let fd = unsafe { memfd_create(c"compara-plain".as_ptr(), CLOEXEC) };
        (fd >= 0).then(|| unsafe { File::from_raw_fd(fd) })
    }

    #[cfg(not(target_os = "linux"))]
    pub fn create() -> Option<File> {
        None
    }

    #[cfg(target_os = "linux")]
    pub fn path(file: &File) -> PathBuf {
        use std::os::fd::AsRawFd;
        PathBuf::from(format!("/proc/self/fd/{}", file.as_raw_fd()))
    }

    #[cfg(not(target_os = "linux"))]
    pub fn path(_: &File) -> PathBuf {
        unreachable!("no in-memory files here")
    }
}

/// A gzip or zstd input as what it holds, refused where that is more than
/// such an input may expand to ([`expansion_bound`]): a single input and each
/// part of a directory, a glob or a prefix are both read through this, a part
/// by its own size. The refusal is the error of the read that passes the
/// bound, before its bytes are handed on ([`refusal_or`]).
struct Expanded<'a> {
    decoder: Box<dyn Read + 'a>,
    /// What messages call the input.
    name: String,
    /// The compressed bytes the decoder has taken.
    read: std::rc::Rc<std::cell::Cell<u64>>,
    written: u64,
    /// [`max_expansion`], asked for once `written` is past `floor`: a table
    /// of thousands of small parts is as many of these.
    ratio: Option<u64>,
    floor: u64,
}

impl<'a> Expanded<'a> {
    /// The `kind` ("gzip" or "zstd") input `name`, read from `input`.
    fn new(
        kind: &str,
        input: impl std::io::BufRead + 'a,
        name: &str,
    ) -> std::io::Result<Expanded<'a>> {
        let read = std::rc::Rc::new(std::cell::Cell::new(0u64));
        let input = Counted(input, read.clone());
        Ok(Expanded {
            decoder: match kind {
                "gzip" => Box::new(flate2::bufread::MultiGzDecoder::new(input)),
                _ => Box::new(zstd::stream::read::Decoder::with_buffer(input)?),
            },
            name: name.to_string(),
            read,
            written: 0,
            ratio: None,
            floor: expansion_floor(),
        })
    }

    /// The gzip input `name`, `bytes` in memory, read through `gz`.
    fn again(gz: &'a mut GzipAgain, bytes: Vec<u8>, name: &str) -> Expanded<'a> {
        gz.start(bytes);
        Expanded {
            read: gz.read.clone(),
            decoder: Box::new(gz),
            name: name.to_string(),
            written: 0,
            ratio: None,
            floor: expansion_floor(),
        }
    }
}

/// A gzip input held in memory, read as `MultiGzDecoder` reads one, by a
/// decoder that is kept for the next: a new one makes and clears its 43 KB of
/// window and tables, more work than expanding a part of a kilobyte.
struct GzipAgain {
    decoder: flate2::bufread::GzDecoder<Counted<Held>>,
    read: std::rc::Rc<std::cell::Cell<u64>>,
}

/// Bytes in memory, read from their start.
type Held = std::io::Cursor<Vec<u8>>;

impl GzipAgain {
    fn new() -> GzipAgain {
        let read = std::rc::Rc::new(std::cell::Cell::new(0u64));
        GzipAgain {
            decoder: flate2::bufread::GzDecoder::new(Counted(Held::default(), read.clone())),
            read,
        }
    }

    /// Reads `bytes` next, from their start.
    fn start(&mut self, bytes: Vec<u8>) {
        let input = Counted(Held::new(bytes), self.read.clone());
        self.decoder.reset(input);
        self.read.set(0);
    }

    /// The buffer it read from, for the next input's bytes.
    fn take_buffer(&mut self) -> Vec<u8> {
        std::mem::take(self.decoder.get_mut().0.get_mut())
    }
}

impl Read for GzipAgain {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        use std::io::BufRead;
        loop {
            let n = self.decoder.read(buf)?;
            if n > 0 || buf.is_empty() || self.decoder.get_mut().fill_buf()?.is_empty() {
                return Ok(n);
            }
            // One member is over and more bytes follow: another member, or
            // what the decoder refuses as none.
            let rest = std::mem::take(&mut self.decoder.get_mut().0);
            self.decoder.reset(Counted(rest, self.read.clone()));
        }
    }
}

impl Read for Expanded<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.decoder.read(buf)?;
        self.written += n as u64;
        if self.written <= self.floor {
            return Ok(n);
        }
        let ratio = *self.ratio.get_or_insert_with(max_expansion);
        let (written, read) = (self.written, self.read.get());
        if ratio > 0 && written / read.max(1) > ratio {
            return Err(std::io::Error::other(Error::new(format!(
                "{} expands to more than {ratio} times its size ({} from {} so far): a \
                 decompression bomb? COMPARA_MAX_EXPANSION=<times> (0: no limit) lets it",
                self.name,
                human(written),
                human(read)
            ))));
        }
        Ok(n)
    }
}

/// `e` from a read through [`Expanded`]: its refusal as it is, anything else
/// as `say` puts it.
fn refusal_or(e: std::io::Error, say: impl FnOnce(std::io::Error) -> Error) -> Error {
    e.downcast::<Error>().unwrap_or_else(say)
}

/// Tables expand 3 to 30 times their gzip or zstd size; a decompression
/// bomb thousands of times. Past [`EXPANSION_FLOOR`] of output, more than
/// this many times the input read so far is refused (`COMPARA_MAX_EXPANSION`,
/// 0 for no limit), so a small file of one repeated value still opens.
const MAX_EXPANSION: u64 = 1000;
const EXPANSION_FLOOR: u64 = 1 << 30;
/// What a compressed input is read and expanded through at a time. Less in a
/// fuzz build, where a file seldom fills a megabyte and clearing two of them
/// for each, a byte at a time under the sanitizer, was most of a run.
const EXPANSION_CHUNK: usize = if cfg!(fuzzing) { 16 << 10 } else { 1 << 20 };

fn max_expansion() -> u64 {
    std::env::var("COMPARA_MAX_EXPANSION")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(MAX_EXPANSION)
}

/// [`EXPANSION_FLOOR`], for a compressed input. A fuzz build may lower it: an
/// input the fuzzer makes, 64 KB at most, seldom expands to a gigabyte, and
/// the refusal past it would go untried.
fn expansion_floor() -> u64 {
    #[cfg(fuzzing)]
    if let Some(floor) = std::env::var("COMPARA_FUZZ_EXPANSION_FLOOR")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        return floor;
    }
    // A test's, on its own thread: a gigabyte written for each case is not.
    #[cfg(test)]
    if let Some(floor) = tests::FLOOR.get() {
        return floor;
    }
    EXPANSION_FLOOR
}

/// The refusal for a Parquet page that claims more than its bytes can hold
/// by the same rule: past [`EXPANSION_FLOOR`], more than [`MAX_EXPANSION`]
/// times what is stored. A page's value count and uncompressed size each size
/// an allocation before the page is read, so a 9.7 KB file that claimed 1.47
/// billion values had 2.8 GB reserved for them (found by fuzzing). Real
/// writers put thousands to a few million values in a page.
pub(crate) fn page_bomb(values: u64, uncompressed: u64, stored: u64) -> Option<String> {
    // Asked of every page, and the most small ones hold is far under the
    // floor: the environment is looked through only past it.
    if values.max(uncompressed) <= EXPANSION_FLOOR {
        return None;
    }
    let ratio = max_expansion();
    let past = |n: u64| ratio > 0 && n > EXPANSION_FLOOR && n / stored.max(1) > ratio;
    let what = if past(values) {
        format!("{values} values")
    } else if past(uncompressed) {
        human(uncompressed)
    } else {
        return None;
    };
    Some(format!(
        "a Parquet page claims {what} in {} stored: a decompression bomb? \
         COMPARA_MAX_EXPANSION=<times> (0: no limit) lets it",
        human(stored)
    ))
}

/// A reader that counts what it has read into the cell.
struct Counted<R>(R, std::rc::Rc<std::cell::Cell<u64>>);

impl<R: Read> Read for Counted<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.0.read(buf)?;
        self.1.set(self.1.get() + n as u64);
        Ok(n)
    }
}

/// Through a buffer, what the decoder has taken from it is what it has read.
impl<R: std::io::BufRead> std::io::BufRead for Counted<R> {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        self.0.fill_buf()
    }

    fn consume(&mut self, n: usize) {
        self.0.consume(n);
        self.1.set(self.1.get() + n as u64);
    }
}

fn read_up_to(f: &mut File, buf: &mut [u8]) -> Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match f.read(&mut buf[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(n)
}

/// A name no file in the temporary directory has yet, for this process: its
/// id, so a crash leaves something recognisable behind, and a number that
/// cannot be guessed from outside it, so another user of a shared temporary
/// directory cannot take the names first and stop the run.
fn temp_path(tag: &str) -> PathBuf {
    use std::hash::{BuildHasher, Hasher};
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    static SALT: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    // The standard library seeds each `RandomState` from the system's
    // randomness.
    let salt = SALT.get_or_init(|| {
        std::collections::hash_map::RandomState::new()
            .build_hasher()
            .finish()
    });
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "compara-{}-{:08x}-{n}-{tag}",
        std::process::id(),
        salt & 0xffff_ffff
    ))
}

fn no_temp(what: &str, e: &std::io::Error) -> Error {
    Error::new(format!(
        "cannot create a temporary {what} in {} ({e}); set TMPDIR to a writable directory",
        std::env::temp_dir().display()
    ))
}

/// A temporary file of this run's, removed when this goes.
///
/// Until then it is locked, which is what tells a later run, in any pid
/// namespace, that this one is not over; its name ends `-locked` to say so
/// (see [`sweep`]). On Unix it is also held open from its making, on a
/// descriptor of its own (the one locked), whatever becomes of the one it
/// was made with: most are closed once the file is written, and what reads
/// it next -- the input's expansion, the engines -- opens it again by its
/// name, through [`open_input`], which reads it only while the name is still
/// this file's.
///
/// What is written to it is taken first from its [`Claim`] on the temporary
/// directory's room, given back once the file is gone.
pub(crate) struct Temp {
    path: PathBuf,
    #[cfg(unix)]
    _held: File,
    // After the descriptor: the room is free once that is closed.
    claim: Arc<Claim>,
}

impl Temp {
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    fn claim(&self) -> &Arc<Claim> {
        &self.claim
    }

    /// The file `file` made at `path`, held and known by its device and
    /// inode from now on: neither is another file's while it is held open.
    #[cfg(unix)]
    fn held(path: PathBuf, file: File, claim: Claim) -> Result<Temp> {
        use std::os::unix::fs::MetadataExt;
        let made = file.metadata().map_err(|e| no_temp("file", &e))?;
        if let Ok(mut written) = WRITTEN.lock() {
            written.push((path.clone(), (made.dev(), made.ino())));
        }
        Ok(Temp {
            path,
            _held: file,
            claim: Arc::new(claim),
        })
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        #[cfg(unix)]
        if let Ok(mut written) = WRITTEN.lock() {
            written.retain(|(path, _)| *path != self.path);
        }
        // Before the lock goes with the fields: the file is not unlocked
        // while it is there.
        let _ = std::fs::remove_file(&self.path);
    }
}

/// This process's temporary files, by name, with the device and inode of
/// the file each was made as ([`Temp::held`]).
#[cfg(unix)]
static WRITTEN: std::sync::Mutex<Vec<(PathBuf, (u64, u64))>> = std::sync::Mutex::new(Vec::new());

/// Opens `path`, an input to compare, to read: what the engines read.
///
/// A temporary file of this run's -- standard input spooled, a download, a
/// decompressed or combined input -- is opened as the sweep opens a name
/// ([`sweep::reopen`]: not through a link, not waiting on a pipe), and only
/// if what it opens is the file this run made there. Where anyone may rename
/// in the temporary directory (no sticky bit), the name may by now be
/// someone else's file, or a link to one, and reading it would compare their
/// data in place of the input. The check is on the descriptor that is then
/// read or mapped, so nothing can come between them.
pub fn open_input(path: &Path) -> std::io::Result<File> {
    #[cfg(unix)]
    {
        let made = WRITTEN.lock().ok().and_then(|written| {
            written
                .iter()
                .find(|(at, _)| at == path)
                .map(|&(_, made)| made)
        });
        if let Some(made) = made {
            use std::os::unix::fs::MetadataExt;
            let replaced = |e: std::io::Error| {
                std::io::Error::other(format!(
                    "{e}; it is no longer the temporary file this run wrote there (another user \
                     can rename files in {} where it has no sticky bit); set TMPDIR to a \
                     directory of your own",
                    std::env::temp_dir().display()
                ))
            };
            let file = sweep::reopen(path, false).map_err(replaced)?;
            let opened = file.metadata().map_err(replaced)?;
            if (opened.dev(), opened.ino()) != made {
                return Err(replaced(std::io::Error::other(
                    "another file is at its name",
                )));
            }
            return Ok(file);
        }
    }
    File::open(path)
}

/// The metadata of `path`, an input to compare: of the file
/// [`open_input`] would read.
pub fn input_metadata(path: &Path) -> std::io::Result<std::fs::Metadata> {
    #[cfg(unix)]
    if WRITTEN
        .lock()
        .is_ok_and(|written| written.iter().any(|(at, _)| at == path))
    {
        return open_input(path)?.metadata();
    }
    std::fs::metadata(path)
}

/// A new file in the temporary directory, for this user alone (see
/// [`new_temp_file`]), locked while the [`Temp`] lives. The first a process
/// makes removes, first, the files that killed runs left there.
pub(crate) fn temp_file(tag: &str) -> Result<(Temp, File)> {
    sweep_once();
    let claim = Claim::new();
    #[cfg(unix)]
    {
        let (path, file) = new_temp_file(&format!("{tag}-{}", sweep::LOCKED))?;
        if let Some(lock) = file.try_clone().ok().filter(|l| l.try_lock().is_ok()) {
            return Ok((Temp::held(path, lock, claim)?, file));
        }
        // As for a directory (`TempDir::new`): where the lock cannot be
        // taken, the file is one of an unlocked run's, which a later run
        // leaves for a day.
        drop(file);
        let _ = std::fs::remove_file(&path);
        let (path, file) = new_temp_file(tag)?;
        let held = file.try_clone().map_err(|e| no_temp("file", &e))?;
        Ok((Temp::held(path, held, claim)?, file))
    }
    #[cfg(not(unix))]
    {
        let (path, file) = new_temp_file(tag)?;
        let claim = Arc::new(claim);
        Ok((Temp { path, claim }, file))
    }
}

/// A new file in the temporary directory, for this user alone.
///
/// What goes in one is the data being compared: standard input, a download
/// made with the caller's credentials, a decompressed copy. The temporary
/// directory is shared on most machines, so the file is made readable and
/// writable by its owner only (it was made with the default mode, which
/// leaves it readable by every user), and only where nothing is: a file or a
/// link already at the name is not opened.
fn new_temp_file(tag: &str) -> Result<(PathBuf, File)> {
    for _ in 0..16 {
        let path = temp_path(tag);
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        match options.open(&path) {
            Ok(file) => return Ok((path, file)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(no_temp("file", &e)),
        }
    }
    Err(Error::new("cannot find a free temporary file name"))
}

/// A new directory in the temporary directory, for this user alone: made
/// in one step, with no moment at which another user could put something at
/// its name, and closed to everyone else, so what is written inside it is
/// too.
fn temp_dir(tag: &str) -> Result<PathBuf> {
    for _ in 0..16 {
        let path = temp_path(tag);
        let mut builder = std::fs::DirBuilder::new();
        // This one directory, and only where nothing is.
        builder.recursive(false);
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        match builder.create(&path) {
            Ok(()) => return Ok(path),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(no_temp("directory", &e)),
        }
    }
    Err(Error::new("cannot find a free temporary directory name"))
}

/// Where each cloud's credentials would come from here (scheme, source), by
/// what is set and on disk; empty without the `cloud` feature.
pub fn credential_sources() -> Vec<(&'static str, String)> {
    #[cfg(feature = "cloud")]
    {
        remote::credential_sources()
    }
    #[cfg(not(feature = "cloud"))]
    {
        Vec::new()
    }
}

/// Writes the file `from`, read from its start, to `dest`, an object
/// storage or HTTP URL; the bytes written.
#[cfg(feature = "cloud")]
pub fn upload(from: File, dest: &str) -> Result<u64> {
    remote::upload(from, dest)
}

/// Writes the file `from` to `dest`, an object storage or HTTP URL.
#[cfg(not(feature = "cloud"))]
pub fn upload(_from: File, dest: &str) -> Result<u64> {
    Err(Error::new(format!(
        "{dest}: this build writes local files only (it was built without the `cloud` feature)"
    )))
}

/// A directory of this user's alone for what is written on the way to
/// somewhere else -- an export bound for object storage, the runs an
/// external sort spills -- removed with what is in it when dropped.
///
/// A run killed before then leaves it behind; the first directory a later
/// run makes removes those first. The directory is locked for as long as it
/// is used, which is what tells that later run, in any pid namespace, that
/// this one is not over, and its name ends `-locked` to say it is.
///
/// It is held open from its making, and what goes in it is made, read and
/// removed through it ([`WorkDir`]): where anyone may rename in the
/// temporary directory (no sticky bit), its name may be swapped at any time
/// for a link or for someone else's directory, and a write by the name
/// would land there.
pub struct TempDir {
    dir: Arc<WorkDir>,
}

impl TempDir {
    pub fn new(tag: &str) -> Result<TempDir> {
        sweep_once();
        #[cfg(unix)]
        {
            let path = temp_dir(&format!("{tag}-{}", sweep::LOCKED))?;
            // Opened as the sweep opens a name it has looked at: where anyone
            // may rename in the temporary directory, a pipe, a link or another
            // user's directory may be at the name by now, and the open would
            // wait on the one for a writer, or lock and write into what the
            // others are.
            let opened = sweep::reopen(&path, true)
                .ok()
                .filter(sweep::is_own_private_dir);
            if let Some(lock) = opened.filter(|f| f.try_lock().is_ok()) {
                return Ok(TempDir::held(path, lock));
            }
            // A name that says "locked" on a directory nothing locks would
            // let a later run take it for over a minute after it last
            // changed: where the lock cannot be taken (a filesystem without
            // locks) the directory is one of an unlocked run's instead.
            let _ = std::fs::remove_dir(&path);
            let path = temp_dir(tag)?;
            let opened = sweep::reopen(&path, true).and_then(|f| {
                if sweep::is_own_private_dir(&f) {
                    Ok(f)
                } else {
                    Err(std::io::Error::other("another directory took its name"))
                }
            });
            match opened {
                Ok(dir) => Ok(TempDir::held(path, dir)),
                Err(e) => Err(no_temp("directory", &e)),
            }
        }
        #[cfg(not(unix))]
        Ok(TempDir {
            dir: Arc::new(WorkDir {
                path: temp_dir(tag)?,
            }),
        })
    }

    #[cfg(unix)]
    fn held(path: PathBuf, dir: File) -> TempDir {
        #[cfg(test)]
        sweep::made(&path);
        TempDir {
            dir: Arc::new(WorkDir {
                path,
                dir: sweep::Dir(dir),
            }),
        }
    }

    /// The name it was made at, for messages: what is in it is reached
    /// through [`TempDir::dir`].
    pub fn path(&self) -> &Path {
        &self.dir.path
    }

    /// The directory, held open.
    pub fn dir(&self) -> &Arc<WorkDir> {
        &self.dir
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        // Before the lock goes with the fields.
        #[cfg(unix)]
        {
            // Through the directory, then the directory itself by its name in
            // the temporary directory: what a swap can have put there is at
            // most an empty directory to remove, or a link, which this fails
            // on.
            self.dir.dir.clear(1);
            let _ = std::fs::remove_dir(&self.dir.path);
        }
        #[cfg(not(unix))]
        let _ = std::fs::remove_dir_all(&self.dir.path);
    }
}

/// A directory of this run's, held open: every file in it is made, read,
/// moved and removed through it, by a name relative to it, whatever has
/// become of the name it was made at. Elsewhere than on Unix, by the path.
#[derive(Debug)]
pub struct WorkDir {
    path: PathBuf,
    #[cfg(unix)]
    dir: sweep::Dir,
}

/// The same directory: the one at the same name.
impl PartialEq for WorkDir {
    fn eq(&self, other: &WorkDir) -> bool {
        self.path == other.path
    }
}

#[cfg(unix)]
fn c_name(name: &str) -> std::io::Result<std::ffi::CString> {
    std::ffi::CString::new(name).map_err(|_| std::io::ErrorKind::InvalidInput.into())
}

impl WorkDir {
    /// Where it was made, for messages.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Makes the file `name` in it, for this user alone, and opens it to
    /// write and read back; only where nothing is, so a file or a link at
    /// the name is not opened.
    pub fn create(&self, name: &str) -> std::io::Result<File> {
        #[cfg(unix)]
        {
            self.dir.create(&c_name(name)?)
        }
        #[cfg(not(unix))]
        {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(self.path.join(name))
        }
    }

    /// The file `name` in it, to read.
    pub fn open(&self, name: &str) -> std::io::Result<File> {
        #[cfg(unix)]
        {
            self.dir.open(&c_name(name)?)
        }
        #[cfg(not(unix))]
        {
            File::open(self.path.join(name))
        }
    }

    /// Removes the file `name` from it.
    pub fn remove(&self, name: &str) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            if self.dir.remove(&c_name(name)?, false) {
                Ok(())
            } else {
                Err(std::io::Error::last_os_error())
            }
        }
        #[cfg(not(unix))]
        {
            std::fs::remove_file(self.path.join(name))
        }
    }

    /// Moves `from` in it to `to` in it, replacing what is there.
    pub fn rename(&self, from: &str, to: &str) -> std::io::Result<()> {
        #[cfg(unix)]
        {
            self.dir.rename(&c_name(from)?, &c_name(to)?)
        }
        #[cfg(not(unix))]
        {
            std::fs::rename(self.path.join(from), self.path.join(to))
        }
    }

    /// Makes the directory `name` in it, for this user alone, held open.
    pub fn make_dir(&self, name: &str) -> std::io::Result<WorkDir> {
        let path = self.path.join(name);
        #[cfg(unix)]
        {
            let dir = self.dir.make_dir(&c_name(name)?)?;
            Ok(WorkDir { path, dir })
        }
        #[cfg(not(unix))]
        {
            std::fs::create_dir(&path)?;
            Ok(WorkDir { path })
        }
    }

    /// The names of what is in it, in no order.
    pub fn names(&self) -> std::io::Result<Vec<String>> {
        let not_text = || std::io::Error::new(std::io::ErrorKind::InvalidData, "a name not UTF-8");
        #[cfg(unix)]
        {
            self.dir
                .names()
                .ok_or_else(|| std::io::Error::other("cannot list it"))?
                .into_iter()
                .map(|n| n.into_string().map_err(|_| not_text()))
                .collect()
        }
        #[cfg(not(unix))]
        {
            std::fs::read_dir(&self.path)?
                .map(|e| e?.file_name().into_string().map_err(|_| not_text()))
                .collect()
        }
    }
}

/// Removes, once a process, the temporary files and directories runs that
/// were killed left behind.
fn sweep_once() {
    #[cfg(unix)]
    {
        static SWEPT: std::sync::Once = std::sync::Once::new();
        SWEPT.call_once(|| {
            sweep::sweep(&std::env::temp_dir());
        });
    }
}

/// Whether a temporary file can be made: stdin, compressed and remote inputs
/// need one, and so does the engine that spills to disk.
pub fn temp_dir_writable() -> bool {
    // Only a look: nothing is swept or locked.
    match new_temp_file("probe") {
        Ok((path, _)) => {
            let _ = std::fs::remove_file(path);
            true
        }
        Err(_) => false,
    }
}

/// The bytes free to this process on the filesystem holding `dir`, where the
/// platform says.
pub fn free_space(dir: &Path) -> Option<u64> {
    disk_space(dir).map(|(free, _)| free)
}

/// The bytes free to this process on the filesystem holding `dir`, and the
/// filesystem's size, where the platform says: every Unix and Windows, so
/// that a download's cap (`remote::Cap`) and [`room_for`] hold on each.
pub fn disk_space(dir: &Path) -> Option<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let path = std::ffi::CString::new(dir.as_os_str().as_bytes()).ok()?;
        // macOS's statvfs counts blocks in 32 bits; its statfs in 64.
        #[cfg(target_vendor = "apple")]
        {
            let mut fs = std::mem::MaybeUninit::<libc::statfs>::uninit();
            // SAFETY: a NUL-terminated path, and a struct statfs for the
            // call to fill; read only where it says it did.
            if unsafe { libc::statfs(path.as_ptr(), fs.as_mut_ptr()) } != 0 {
                return None;
            }
            // SAFETY: statfs returned 0: it filled the struct.
            let fs = unsafe { fs.assume_init() };
            let block = u64::from(fs.f_bsize);
            Some((
                fs.f_bavail.saturating_mul(block),
                fs.f_blocks.saturating_mul(block),
            ))
        }
        #[cfg(not(target_vendor = "apple"))]
        {
            let mut vfs = std::mem::MaybeUninit::<libc::statvfs>::uninit();
            // SAFETY: a NUL-terminated path, and a struct statvfs for the
            // call to fill; read only where it says it did.
            if unsafe { libc::statvfs(path.as_ptr(), vfs.as_mut_ptr()) } != 0 {
                return None;
            }
            // SAFETY: statvfs returned 0: it filled the struct.
            let vfs = unsafe { vfs.assume_init() };
            // The field types differ by platform (32 or 64 bits); none is
            // wider than 64.
            #[allow(clippy::useless_conversion, clippy::unnecessary_cast)]
            let (avail, blocks, unit) = (
                vfs.f_bavail as u64,
                vfs.f_blocks as u64,
                vfs.f_frsize as u64,
            );
            Some((avail.saturating_mul(unit), blocks.saturating_mul(unit)))
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetDiskFreeSpaceExW(
                directory: *const u16,
                free_to_caller: *mut u64,
                total: *mut u64,
                total_free: *mut u64,
            ) -> i32;
        }
        let wide: Vec<u16> = dir.as_os_str().encode_wide().chain([0]).collect();
        let (mut free, mut total, mut all_free) = (0u64, 0u64, 0u64);
        // SAFETY: a NUL-terminated wide path and three u64s, the layout of
        // the ULARGE_INTEGERs the call writes.
        let ok =
            unsafe { GetDiskFreeSpaceExW(wide.as_ptr(), &mut free, &mut total, &mut all_free) };
        (ok != 0).then_some((free, total))
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = dir;
        None
    }
}

/// Refuses, before anything is written, a temporary file the temporary
/// directory has no room for: an error up front that says how much is needed
/// and where, rather than "No space left on device" partway through a
/// download.
pub(crate) fn room_for(bytes: u64, what: &str) -> Result<()> {
    let dir = std::env::temp_dir();
    match ledger::temp_disk() {
        Some((free, _)) if bytes > free => Err(Error::new(format!(
            "{what} needs {} in {}, which has {} free; set TMPDIR to a larger disk (in \
             Kubernetes, an emptyDir with room for it)",
            human(bytes),
            dir.display(),
            human(free)
        ))),
        _ => Ok(()),
    }
}

/// A write to a temporary file that failed: where the temporary directory has
/// no room for it ([`no_room`]), said so and where, with what to do, rather
/// than the system's bare "No space left on device".
pub(crate) fn temp_write_failed(e: std::io::Error) -> Error {
    if no_room(&e) {
        return Error::new(temp_full(&e));
    }
    Error::from(e)
}

/// Whether a write failed for want of room: a full disk, a quota, or the most
/// one file may hold (`ulimit -f`, 4 GB on FAT32).
pub(crate) fn no_room(e: &std::io::Error) -> bool {
    use std::io::ErrorKind::{FileTooLarge, QuotaExceeded, StorageFull};
    matches!(e.kind(), StorageFull | QuotaExceeded | FileTooLarge)
}

/// Where a write that found no room was going, for [`make_room`].
#[derive(Clone, Copy)]
pub enum Place {
    /// The temporary directory.
    Temp,
    /// A file at a name the user gave.
    Named,
    Stdout,
    /// A file held in memory, which a file size limit holds for too.
    Memory,
}

/// What to do about a write to `place` that failed as `kind`, put after what
/// the message says of it; nothing for a failure that is not for want of room
/// ([`no_room`]). Every such message ends in this: a larger disk does not lift
/// a limit on one file's size, nor does free room.
pub fn make_room(kind: std::io::ErrorKind, place: Place) -> &'static str {
    use std::io::ErrorKind::{FileTooLarge, QuotaExceeded, StorageFull};
    match (kind, place) {
        (FileTooLarge, Place::Temp) => {
            "; raise the file size limit (`ulimit -f`), or set TMPDIR to a disk that takes \
             larger files"
        }
        (FileTooLarge, Place::Named) => {
            "; raise the file size limit (`ulimit -f`), or name a place that takes larger files"
        }
        (FileTooLarge, Place::Stdout) => {
            "; raise the file size limit (`ulimit -f`), or send it somewhere else"
        }
        (FileTooLarge, Place::Memory) => "; raise the file size limit (`ulimit -f`)",
        (StorageFull | QuotaExceeded, Place::Temp) => {
            "; set TMPDIR to a larger disk (in Kubernetes, an emptyDir with room for it)"
        }
        (StorageFull | QuotaExceeded, Place::Named) => {
            "; name a place that can hold it, or free some there"
        }
        (StorageFull | QuotaExceeded, Place::Stdout) => {
            "; free some room where it goes, or send it somewhere else"
        }
        _ => "",
    }
}

/// The room `file`, being written in `dir`, had there: what is free now, and
/// what it holds. `None` for what is no regular file, or where the platform
/// does not say.
pub(crate) fn room_had(dir: &Path, file: &File) -> Option<u64> {
    let held = file.metadata().ok().filter(|m| m.is_file())?.len();
    Some(free_space(dir)?.saturating_add(held))
}

/// The error `e`, of `kind`, of a write of `what` to the temporary directory
/// that found no room ([`no_room`]) after the `had` bytes free there, with
/// what to do. Those are not said of a file size limit, which they do not
/// explain.
pub(crate) fn no_room_in_temp(
    e: impl std::fmt::Display,
    kind: std::io::ErrorKind,
    what: &str,
    had: Option<u64>,
) -> Error {
    let had = had
        .filter(|_| kind != std::io::ErrorKind::FileTooLarge)
        .map_or(String::new(), |n| format!(", which had {} free", human(n)));
    Error::new(format!(
        "no room for {what} in the temporary directory {} (TMPDIR){had} ({e}){}",
        std::env::temp_dir().display(),
        make_room(kind, Place::Temp)
    ))
}

/// What is said of a write `e` to the temporary directory that found no room.
pub(crate) fn temp_full(e: &std::io::Error) -> String {
    let dir = std::env::temp_dir();
    let dir = dir.display();
    let todo = make_room(e.kind(), Place::Temp);
    if e.kind() == std::io::ErrorKind::FileTooLarge {
        return format!(
            "no room in the temporary directory {dir} (TMPDIR) for a file this large ({e}){todo}"
        );
    }
    format!("no space left in the temporary directory {dir} (TMPDIR){todo}")
}

pub fn human(bytes: u64) -> String {
    Human(bytes).to_string()
}

/// So many of a thing, as a message says it: `1 file`, `2 files`.
pub(crate) fn count(n: usize, what: &str) -> String {
    format!("{n} {what}{}", if n == 1 { "" } else { "s" })
}

/// [`human`] as a `Display`, for a message that is written where nothing
/// may be allocated ([`crate::alloc::refuse`]).
pub struct Human(pub u64);

impl std::fmt::Display for Human {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
        let mut v = self.0 as f64;
        let mut u = 0;
        while v >= 1024.0 && u + 1 < UNITS.len() {
            v /= 1024.0;
            u += 1;
        }
        if u == 0 {
            write!(f, "{} B", self.0)
        } else {
            write!(f, "{v:.1} {}", UNITS[u])
        }
    }
}

#[cfg(test)]
mod tests {
    /// A gzip decoder kept from input to input reads each as a new
    /// `MultiGzDecoder` does: one member or several, empty ones, cut short,
    /// damaged, or followed by what is no member, and after any of those.
    #[test]
    fn a_gzip_decoder_kept_reads_as_a_new_one() {
        let mut seed = 0x6f1eu64;
        let mut next = |n: usize| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            (seed % n as u64) as usize
        };
        let read = |from: &mut dyn Read, by: usize| {
            let (mut out, mut buf) = (Vec::new(), vec![0u8; by]);
            loop {
                match from.read(&mut buf) {
                    Ok(0) => return (out, None),
                    Ok(n) => out.extend_from_slice(&buf[..n]),
                    Err(e) => return (out, Some(e.to_string())),
                }
            }
        };
        let mut kept = GzipAgain::new();
        let (mut whole, mut refused) = (0, 0);
        for case in 0..2000 {
            let mut bytes = Vec::new();
            for _ in 0..1 + next(3) {
                let length = next(3000) * next(2);
                let text: Vec<u8> = (0..length).map(|_| next(40) as u8).collect();
                let level = flate2::Compression::new(next(10) as u32);
                let mut gz = flate2::write::GzEncoder::new(bytes, level);
                gz.write_all(&text).unwrap();
                bytes = gz.finish().unwrap();
            }
            match next(6) {
                0 => bytes.truncate(next(bytes.len())),
                1 => {
                    let at = next(bytes.len());
                    bytes[at] ^= 1 << next(8);
                }
                2 => bytes.extend_from_slice(&b"\0\0junk"[next(6)..]),
                _ => {}
            }
            let by = 1 + next(5000);
            let want = read(&mut flate2::bufread::MultiGzDecoder::new(&bytes[..]), by);
            let taken = bytes.len() as u64;
            let mut expanded = Expanded::again(&mut kept, bytes, "part");
            let got = read(&mut expanded, by);
            let counted = expanded.read.get();
            drop(expanded);
            assert!(got == want, "case {case}: {:?}, {:?}", got.1, want.1);
            if want.1.is_none() {
                assert_eq!(counted, taken, "case {case}");
                whole += 1;
            } else {
                refused += 1;
            }
            assert_eq!(kept.take_buffer().len() as u64, taken);
        }
        assert!(
            whole > 500 && refused > 500,
            "{whole} whole, {refused} refused"
        );
    }

    /// The temporary directory's filesystem is read on every platform the
    /// suite runs on (a download's cap rests on it), and says what a
    /// filesystem can: some free, no more than its size.
    #[test]
    fn the_temporary_directory_s_free_space_is_read() {
        let (free, total) = disk_space(&std::env::temp_dir()).expect("no free space read");
        assert!(total > 0 && free <= total, "free {free} of {total}");
        assert!(free_space(&std::env::temp_dir()).is_some());
    }

    /// The flag `memfd::create` passes is the C library's MFD_CLOEXEC.
    #[cfg(target_os = "linux")]
    #[test]
    fn the_memfd_flag_is_the_c_library_s() {
        assert_eq!(memfd::CLOEXEC, libc::MFD_CLOEXEC);
    }

    use super::*;
    use std::cell::Cell;
    #[cfg(unix)]
    use std::cell::RefCell;

    thread_local! {
        /// [`EXPANSION_FLOOR`] for the inputs this thread opens.
        pub(super) static FLOOR: Cell<Option<u64>> = const { Cell::new(None) };
    }

    /// What a test does to the name of one of a run's temporary files once
    /// what it holds is written, before it is read back: the file's tag
    /// (`stdin`, `download`, ...), the swap, and the file of someone else's
    /// it swaps in.
    #[cfg(unix)]
    type Swap = (&'static str, fn(&Path, &Path), PathBuf);

    /// A row of the tests below: the kind of input, the tag of the
    /// temporary file it makes, and how it is opened.
    #[cfg(unix)]
    type Case<'a> = (
        &'static str,
        &'static str,
        Box<dyn Fn() -> Result<Source> + 'a>,
    );

    #[cfg(unix)]
    thread_local! {
        /// A decompressed input goes to a temporary file, as it does where
        /// there are no in-memory files or past the memory free.
        pub(super) static ON_DISK: Cell<bool> = const { Cell::new(false) };
        static SWAP: RefCell<Option<Swap>> = const { RefCell::new(None) };
        static SWAPPED: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
    }

    /// Where a run's temporary file has been written and is about to be read
    /// back by what comes next: the input's expansion, the engines, the
    /// combined file a part goes into.
    #[cfg(unix)]
    pub(super) fn written(path: &Path) {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        let hit = SWAP.with_borrow(|s| {
            s.as_ref().is_some_and(|(tag, _, _)| {
                name.ends_with(&format!("-{tag}")) || name.ends_with(&format!("-{tag}-locked"))
            })
        });
        if hit && let Some((_, swap, theirs)) = SWAP.take() {
            swap(path, &theirs);
            SWAPPED.set(Some(path.to_path_buf()));
        }
    }

    #[cfg(unix)]
    fn aside(path: &Path) -> PathBuf {
        let mut moved = path.as_os_str().to_owned();
        moved.push(".moved");
        PathBuf::from(moved)
    }

    /// Their file moved onto the name, as anyone can where the temporary
    /// directory is open to all without the sticky bit.
    #[cfg(unix)]
    fn onto(path: &Path, theirs: &Path) {
        std::fs::rename(path, aside(path)).unwrap();
        std::fs::rename(theirs, path).unwrap();
    }

    /// A link to their file at the name.
    #[cfg(unix)]
    fn link(path: &Path, theirs: &Path) {
        std::fs::rename(path, aside(path)).unwrap();
        std::os::unix::fs::symlink(theirs, path).unwrap();
    }

    /// A's rows, which B has too; and what another user swaps in.
    #[cfg(unix)]
    const OURS: &[u8] = b"id,v\n1,a\n2,b\n";
    #[cfg(unix)]
    const THEIRS: &[u8] = b"id,v\n1,x\n";

    fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
        e.write_all(bytes).unwrap();
        e.finish().unwrap()
    }

    /// What was compared, when `open` makes A with its `tag` file swapped
    /// by `swap` once written: `ours`, `theirs`, `refused` (the run stopped
    /// at the swap), or what else came of it.
    #[cfg(unix)]
    fn swapped_and_read(
        scratch: &Path,
        tag: &'static str,
        swap: fn(&Path, &Path),
        open: &dyn Fn() -> Result<Source>,
    ) -> String {
        let theirs = scratch.join("theirs.csv");
        std::fs::write(&theirs, THEIRS).unwrap();
        let b = scratch.join("b.csv");
        std::fs::write(&b, OURS).unwrap();
        SWAP.set(Some((tag, swap, theirs)));
        let said = |e: Error| {
            let e = e.to_string();
            if e.contains("no longer the temporary file") {
                "refused".to_string()
            } else {
                format!("error: {e}")
            }
        };
        let got = match open() {
            Err(e) => said(e),
            Ok(a) => {
                let mut opt = Options::with_key(["id"]);
                match crate::engine::compare(a.path(), &b, &mut opt) {
                    Ok(r) if (r.counts.changed, r.counts.added, r.counts.removed) == (0, 0, 0) => {
                        "ours".to_string()
                    }
                    Ok(_) => "theirs".to_string(),
                    Err(e) => said(e),
                }
            }
        };
        SWAP.set(None);
        match SWAPPED.take() {
            Some(at) => {
                let _ = std::fs::remove_file(aside(&at));
                let _ = std::fs::remove_file(&at);
                got
            }
            None => format!("not swapped ({got})"),
        }
    }

    /// A run's temporary file -- standard input spooled, an input expanded,
    /// the files of a directory combined -- is read back after it is
    /// written. Where anyone may rename in the temporary directory, its name
    /// may by then be someone else's file, or a link to one: what is read
    /// must be the file the run wrote, or nothing.
    #[cfg(unix)]
    #[test]
    fn a_temporary_file_is_read_back_only_as_the_run_wrote_it() {
        let scratch =
            std::env::temp_dir().join(format!("compara-read-back-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir(&scratch).unwrap();
        let gz = scratch.join("a.csv.gz");
        std::fs::write(&gz, gzip(OURS)).unwrap();
        let zst = scratch.join("a.csv.zst");
        std::fs::write(&zst, zstd::stream::encode_all(OURS, 3).unwrap()).unwrap();
        let parts = scratch.join("parts");
        std::fs::create_dir(&parts).unwrap();
        std::fs::write(parts.join("1.csv"), b"id,v\n1,a\n").unwrap();
        std::fs::write(parts.join("2.csv"), b"id,v\n2,b\n").unwrap();
        let spec = |p: &Path| p.to_str().unwrap().to_string();
        let (gz, zst, parts) = (spec(&gz), spec(&zst), spec(&parts));
        let cases: [Case; 5] = [
            (
                "stdin",
                "stdin",
                Box::new(|| Source::spool(&mut &OURS[..])?.ready()),
            ),
            (
                "stdin, gzip",
                "stdin",
                Box::new(|| Source::spool(&mut &gzip(OURS)[..])?.ready()),
            ),
            (
                "gzip file",
                "plain",
                Box::new(|| Source::open(&gz, &Want::all())),
            ),
            (
                "zstd file",
                "plain",
                Box::new(|| Source::open(&zst, &Want::all())),
            ),
            (
                "directory",
                "combined",
                Box::new(|| Source::open(&parts, &Want::all())),
            ),
        ];
        // Unswapped, each reads its own.
        ON_DISK.set(true);
        let mut got = Vec::new();
        for (kind, tag, open) in &cases {
            got.push((
                *kind,
                "none",
                swapped_and_read(&scratch, "none", onto, open),
            ));
            for (how, swap) in [("theirs", onto as fn(&Path, &Path)), ("link", link)] {
                got.push((*kind, how, swapped_and_read(&scratch, tag, swap, open)));
            }
        }
        ON_DISK.set(false);
        let _ = std::fs::remove_dir_all(&scratch);
        let want: Vec<_> = got
            .iter()
            .map(|&(kind, how, _)| {
                let read = if how == "none" {
                    "not swapped (ours)"
                } else {
                    "refused"
                };
                (kind, how, read.to_string())
            })
            .collect();
        assert_eq!(got, want);
    }

    /// The same for what a download makes: an object or a URL fetched, and
    /// the objects under a prefix, fetched into one file or, compressed,
    /// each to a file of its own first. From a local stand-in for object
    /// storage (`tests/object_server.py`, skipped where there is no Python),
    /// in a child -- this test binary again -- whose environment points S3
    /// at it.
    #[cfg(all(unix, feature = "cloud"))]
    #[test]
    fn a_download_is_read_back_only_as_the_run_wrote_it() {
        if let Ok(urls) = std::env::var(OBJECTS) {
            let (url, whole) = urls.split_once(' ').unwrap();
            downloads_swapped(url, whole);
            return;
        }
        with_objects(
            "a_download_is_read_back_only_as_the_run_wrote_it",
            |bucket| {
                for dir in ["gz", "plain"] {
                    std::fs::create_dir_all(bucket.join(dir)).unwrap();
                }
                std::fs::write(bucket.join("a.csv"), OURS).unwrap();
                std::fs::write(bucket.join("a.csv.gz"), gzip(OURS)).unwrap();
                for (name, rows) in [("1.csv", &b"id,v\n1,a\n"[..]), ("2.csv", b"id,v\n2,b\n")] {
                    std::fs::write(bucket.join("plain").join(name), rows).unwrap();
                    std::fs::write(bucket.join("gz").join(format!("{name}.gz")), gzip(rows))
                        .unwrap();
                }
            },
        );
    }

    /// Set in the child of [`with_objects`]: the URL of a server that serves
    /// ranges, and of one that does not.
    #[cfg(all(unix, feature = "cloud"))]
    const OBJECTS: &str = "COMPARA_TEST_OBJECTS";

    /// Runs `test`, of this module, again in a child -- this test binary --
    /// whose environment points S3 at the objects `fill` puts in bucket `b`
    /// and holds the servers' URLs ([`OBJECTS`]), and insists it passes.
    #[cfg(all(unix, feature = "cloud"))]
    fn with_objects(test: &str, fill: impl Fn(&Path)) {
        use std::io::BufRead;
        let Some(python) = ["python3", "python"].into_iter().find(|p| {
            std::process::Command::new(p)
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success())
        }) else {
            return;
        };
        let root =
            std::env::temp_dir().join(format!("compara-objects-{}-{test}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(root.join("b")).unwrap();
        fill(&root.join("b"));
        let mut servers = Vec::new();
        let mut urls = Vec::new();
        for extra in [&[][..], &["--no-ranges"]] {
            let mut child = std::process::Command::new(python)
                .arg(concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/tests/object_server.py"
                ))
                .arg("--root")
                .arg(&root)
                .arg("--log")
                .arg(root.join(format!("log-{}.jsonl", servers.len())))
                .args(extra)
                .stdout(std::process::Stdio::piped())
                .spawn()
                .unwrap();
            let mut line = String::new();
            std::io::BufReader::new(child.stdout.take().unwrap())
                .read_line(&mut line)
                .unwrap();
            urls.push(line.trim().strip_prefix("LISTENING ").unwrap().to_string());
            servers.push(child);
        }
        let exe = std::env::current_exe().expect("the test binary");
        let out = std::process::Command::new(exe)
            .args([
                "--exact",
                &format!("source::tests::{test}"),
                "--test-threads=1",
                "--nocapture",
            ])
            .env(OBJECTS, urls.join(" "))
            .env("AWS_ENDPOINT_URL", &urls[0])
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .env("AWS_REGION", "us-east-1")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .output()
            .expect("the test binary runs");
        for mut server in servers {
            let _ = server.kill();
            let _ = server.wait();
        }
        let _ = std::fs::remove_dir_all(&root);
        assert!(
            out.status.success(),
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }

    /// [`a_download_is_read_back_only_as_the_run_wrote_it`], in the child:
    /// `url` serves ranges, `whole` does not.
    #[cfg(all(unix, feature = "cloud"))]
    fn downloads_swapped(url: &str, whole: &str) {
        let scratch =
            std::env::temp_dir().join(format!("compara-read-back-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&scratch);
        std::fs::create_dir(&scratch).unwrap();
        let open = |spec: String| move || Source::open(&spec, &Want::all());
        let cases: [Case; 6] = [
            ("url", "download", Box::new(open(format!("{url}/b/a.csv")))),
            (
                "url, no ranges",
                "download",
                Box::new(open(format!("{whole}/b/a.csv"))),
            ),
            (
                "url, gzip",
                "download",
                Box::new(open(format!("{url}/b/a.csv.gz"))),
            ),
            (
                "s3 object",
                "download",
                Box::new(open("s3://b/a.csv".into())),
            ),
            (
                "s3 prefix",
                "combined",
                Box::new(open("s3://b/plain/".into())),
            ),
            (
                "s3 prefix, gzip",
                "part",
                Box::new(open("s3://b/gz/".into())),
            ),
        ];
        let mut got = Vec::new();
        for (kind, tag, open) in &cases {
            got.push((
                *kind,
                "none",
                swapped_and_read(&scratch, "none", onto, open),
            ));
            for (how, swap) in [("theirs", onto as fn(&Path, &Path)), ("link", link)] {
                got.push((*kind, how, swapped_and_read(&scratch, tag, swap, open)));
            }
        }
        let _ = std::fs::remove_dir_all(&scratch);
        let want: Vec<_> = got
            .iter()
            .map(|&(kind, how, _)| {
                let read = if how == "none" {
                    "not swapped (ours)"
                } else {
                    "refused"
                };
                (kind, how, read.to_string())
            })
            .collect();
        assert_eq!(got, want);
    }

    /// [`a_compressed_part_expands_no_further_than_a_single_input`], of the
    /// objects under a prefix or matching a glob: downloaded whole and
    /// expanded, each is refused by its URL as the same object alone is.
    #[cfg(all(unix, feature = "cloud"))]
    #[test]
    fn a_downloaded_part_expands_no_further_than_a_single_input() {
        if std::env::var_os(OBJECTS).is_none() {
            with_objects(
                "a_downloaded_part_expands_no_further_than_a_single_input",
                |bucket| {
                    let bomb = one_value(1 << 20);
                    let small = one_value((LOW_FLOOR as usize - 5) / 4);
                    for (dir, text) in [("bomb", &bomb), ("small", &small)] {
                        for (ending, packed) in [
                            ("gz", gzip(text)),
                            ("zst", zstd::bulk::compress(text, 3).unwrap()),
                        ] {
                            for place in ["part", "d=1"] {
                                let at = bucket.join(format!("{dir}/{ending}/{place}"));
                                std::fs::create_dir_all(&at).unwrap();
                                std::fs::write(at.join("1.csv"), b"id,v\n7,7\n").unwrap();
                                std::fs::write(at.join(format!("2.csv.{ending}")), &packed)
                                    .unwrap();
                            }
                        }
                    }
                },
            );
            return;
        }
        FLOOR.set(Some(LOW_FLOOR));
        let open = |spec: &str| Source::open(spec, &Want::all());
        let mut wrong = Vec::new();
        for ending in ["gz", "zst"] {
            for place in ["part/", "d=1/", "part/*"] {
                // The partition's prefix is the table: its values are added.
                let under = |dir: &str| match place {
                    "d=1/" => format!("s3://b/{dir}/{ending}/d=*/*.csv*"),
                    _ => format!("s3://b/{dir}/{ending}/{place}"),
                };
                let at = place.split('/').next().unwrap();
                let part = format!("s3://b/bomb/{ending}/{at}/2.csv.{ending}");
                let alone = open(&part).err().expect("refused alone").to_string();
                assert!(
                    alone.starts_with(&format!("{part} expands to more than 1000 times")),
                    "{alone}"
                );
                match open(&under("bomb")) {
                    Ok(s) => wrong.push(format!(
                        "{}: read as {} bytes",
                        under("bomb"),
                        std::fs::metadata(s.path()).unwrap().len()
                    )),
                    Err(e) if less_sizes(&e.to_string()) != less_sizes(&alone) => {
                        wrong.push(format!("{}: {e}", under("bomb")));
                    }
                    Err(_) => {}
                }
                let small = open(&under("small")).unwrap_or_else(|e| panic!("{e}"));
                let read = std::fs::metadata(small.path()).unwrap().len();
                assert!(read >= LOW_FLOOR - 5, "{read}");
                let text = std::fs::read_to_string(small.path()).unwrap();
                assert_eq!(text.starts_with("id,v,d\n7,7,1\n"), at == "d=1", "{place}");
            }
        }
        FLOOR.set(None);
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// A full temporary directory is said as that, and where, not as the
    /// bare "No space left on device".
    #[test]
    fn a_full_temp_dir_is_named() {
        let e = temp_write_failed(std::io::Error::from(std::io::ErrorKind::StorageFull));
        let e = e.to_string();
        assert!(
            e.contains("no space left in the temporary directory")
                && e.contains(&std::env::temp_dir().display().to_string())
                && e.contains("TMPDIR"),
            "{e}"
        );
        let e = temp_write_failed(std::io::Error::other("other")).to_string();
        assert_eq!(e, "other");
        let e = temp_write_failed(std::io::ErrorKind::QuotaExceeded.into()).to_string();
        assert!(
            e.contains("no space left in the temporary directory"),
            "{e}"
        );
        let had = Some(5 << 30);
        let e = no_room_in_temp("full", std::io::ErrorKind::StorageFull, "it", had).to_string();
        assert!(
            e.contains("which had 5.0 GB free (full); set TMPDIR to a larger disk"),
            "{e}"
        );
        // A larger disk does not lift a limit on one file's size.
        let e = no_room_in_temp("cut", std::io::ErrorKind::FileTooLarge, "it", had).to_string();
        assert!(
            e.contains("(TMPDIR) (cut); raise the file size limit"),
            "{e}"
        );
        let e = temp_write_failed(std::io::ErrorKind::FileTooLarge.into()).to_string();
        assert!(e.contains("(TMPDIR)") && e.contains("ulimit -f"), "{e}");
    }

    #[test]
    fn a_temp_file_with_no_room_is_refused_up_front() {
        assert!(room_for(0, "nothing").is_ok());
        if free_space(&std::env::temp_dir()).is_some() {
            let e = room_for(u64::MAX, "s3://b/huge.csv")
                .unwrap_err()
                .to_string();
            assert!(
                e.contains("s3://b/huge.csv needs") && e.contains("TMPDIR"),
                "{e}"
            );
        }
    }

    /// A temporary file holds the data being compared, in a directory most
    /// machines share between their users: no one else may read it, and the
    /// same for a directory and what is written inside it. They were made
    /// with the default mode, readable by every user.
    #[cfg(unix)]
    #[test]
    fn temporary_files_and_directories_are_this_user_s_alone() {
        use std::os::unix::fs::PermissionsExt;
        let others = |path: &Path| std::fs::metadata(path).unwrap().permissions().mode() & 0o077;
        let (temp, file) = temp_file("probe").unwrap();
        let path = temp.path().to_path_buf();
        assert_eq!(others(&path), 0, "{}", path.display());
        drop(file);
        drop(temp);
        assert!(!path.exists(), "the file goes when it is dropped");

        let dir = TempDir::new("probe").unwrap();
        assert_eq!(others(dir.path()), 0, "{}", dir.path().display());
        // Two of one tag are two directories: neither takes the other's.
        let second = TempDir::new("probe").unwrap();
        assert_ne!(dir.path(), second.path());
        let kept = dir.path().to_path_buf();
        drop(dir);
        assert!(!kept.exists(), "the directory goes when it is dropped");
    }

    /// The name is not one another user could have taken first.
    #[test]
    fn a_temporary_name_cannot_be_guessed_from_the_process_id() {
        let name = temp_path("x")
            .file_name()
            .unwrap()
            .to_string_lossy()
            .into_owned();
        let parts: Vec<&str> = name.split('-').collect();
        assert_eq!(parts[0], "compara");
        assert_eq!(parts[1], std::process::id().to_string());
        assert_eq!(parts[2].len(), 8, "{name}");
        assert!(parts[2].bytes().all(|b| b.is_ascii_hexdigit()), "{name}");
    }

    #[test]
    fn urls_are_remote_and_paths_are_not() {
        for spec in [
            "s3://bucket/a.csv",
            "S3://bucket/a.csv",
            "gs://b/x.parquet",
            "az://c/d.ndjson",
            "abfss://c@acct.dfs.core.windows.net/x",
            "https://example.com/a.csv",
            "http://127.0.0.1:9000/b/a.csv",
        ] {
            assert!(is_remote(spec), "{spec}");
        }
        for spec in [
            "a.csv",
            "/tmp/a.csv",
            "-",
            "C:\\data\\a.csv",
            "s3:/x",
            "ftp://h/a.csv",
            "s3://",
        ] {
            assert!(!is_remote(spec), "{spec}");
        }
    }

    #[test]
    fn a_want_reads_the_key_and_what_is_compared() {
        let mut opt = Options::with_key(["id"]);
        opt.ignore = vec!["updated_at".into(), "id".into()];
        let w = Want::for_options(&opt).expect("room");
        assert!(w.needs("id"), "a key column is read even when ignored");
        assert!(!w.needs("updated_at"));
        assert!(w.needs("amount"));
        opt.compare = Some(vec!["amount".into()]);
        let w = Want::for_options(&opt).expect("room");
        assert!(w.needs("amount") && w.needs("id") && !w.needs("note"));
        assert!(!Want::footer_only().needs("id"));
        assert!(Want::all().needs("anything"));
    }

    #[test]
    fn a_name_is_the_last_segment() {
        let s = |spec: &str| Source {
            spec: spec.into(),
            path: PathBuf::new(),
            stored: 0,
            temps: Vec::new(),
            steps: Vec::new(),
            held: None,
            parts: Vec::new(),
            short_rows: 0,
        };
        assert_eq!(s("s3://b/dir/a.csv").name(), "a.csv");
        assert_eq!(
            s("https://h/x/y.parquet?X-Amz-Signature=1").name(),
            "y.parquet"
        );
        assert_eq!(s("data/b.csv").name(), "b.csv");
        assert_eq!(s("-").name(), "stdin");
    }

    #[test]
    fn gzip_and_zstd_inputs_read_as_their_contents() {
        // Into memory where there are in-memory files, and onto disk as where
        // there are none or past the memory free: each way on this thread
        // alone, so no other test sees the switch.
        #[cfg(unix)]
        let ways = [false, true];
        #[cfg(not(unix))]
        let ways = [true];
        for on_disk in ways {
            #[cfg(unix)]
            ON_DISK.set(on_disk);
            expands_and_goes(on_disk);
        }
        #[cfg(unix)]
        ON_DISK.set(false);
    }

    fn expands_and_goes(on_disk: bool) {
        let text = b"id,v\n1,a\n2,b\n".repeat(1000);
        let dir = std::env::temp_dir();
        let gz = dir.join(format!("compara-test-{}-a.csv.gz", std::process::id()));
        let zs = dir.join(format!("compara-test-{}-a.csv.zst", std::process::id()));
        {
            let mut e = flate2::write::GzEncoder::new(
                File::create(&gz).unwrap(),
                flate2::Compression::fast(),
            );
            e.write_all(&text).unwrap();
            e.finish().unwrap();
        }
        std::fs::write(&zs, zstd::stream::encode_all(&text[..], 3).unwrap()).unwrap();
        for p in [&gz, &zs] {
            let s = Source::open(p.to_str().unwrap(), &Want::all()).unwrap();
            assert_ne!(s.path(), p.as_path());
            if on_disk {
                assert!(s.path().starts_with(&dir), "{:?}", s.path());
            } else {
                #[cfg(target_os = "linux")]
                assert!(s.path().starts_with("/proc/self/fd"), "{:?}", s.path());
            }
            assert_eq!(std::fs::read(s.path()).unwrap(), text);
            assert_eq!(s.steps().len(), 1, "{:?}", s.steps());
            let expanded = s.path().to_path_buf();
            let made = file_id(&expanded);
            assert!(made.is_some());
            drop(s);
            // An in-memory copy is named `/proc/self/fd/<n>`, and the number
            // is free once the copy goes: the next file any thread opens takes
            // it, as these do, so the name may be another file's by now. The
            // copy is known by the file it was, not by its name.
            let _after: Vec<File> = (0..8).map(|_| File::open(p).unwrap()).collect();
            assert_ne!(
                file_id(&expanded),
                made,
                "the expanded copy goes with the source"
            );
            if on_disk {
                assert!(!expanded.exists(), "and its name with it");
            }
            assert!(p.exists(), "the caller's file stays");
            std::fs::remove_file(p).unwrap();
        }
    }

    /// The file at `path` as the system knows it, while it is there.
    #[cfg(unix)]
    fn file_id(path: &Path) -> Option<(u64, u64)> {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(path).ok().map(|m| (m.dev(), m.ino()))
    }

    #[cfg(not(unix))]
    fn file_id(path: &Path) -> Option<()> {
        path.exists().then_some(())
    }

    /// The floor the tests of parts are held to in place of a gigabyte.
    const LOW_FLOOR: u64 = 1 << 20;

    /// `rows` rows of one value after a header, which gzip and zstd both
    /// store in under a thousandth of their size.
    fn one_value(rows: usize) -> Vec<u8> {
        [&b"id,v\n"[..], &b"1,1\n".repeat(rows)].concat()
    }

    /// Rows that do not repeat, `bytes` of them or a little more, after a
    /// header: past the floor, and expanded a few times their size.
    fn varied(bytes: u64) -> Vec<u8> {
        let mut text = b"id,v\n".to_vec();
        let mut i = 0u32;
        while (text.len() as u64) < bytes {
            i += 1;
            text.extend_from_slice(format!("{i},{}\n", i.wrapping_mul(2_654_435_761)).as_bytes());
        }
        text
    }

    /// `e` without the sizes it had come to, which go with how much was read
    /// at a time, and with one separator in its path: a glob's or a log's own
    /// `/` stays in a Windows path.
    fn less_sizes(e: &str) -> String {
        let (head, rest) = e.split_once('(').expect("the sizes");
        let (_, tail) = rest.split_once("so far)").expect("the sizes");
        format!("{head}{tail}").replace('\\', "/")
    }

    /// The run reads the files that the memory estimate looked at: a folder is
    /// listed once for both. A file put there since is not read, and one gone
    /// since is refused by its name, where a second listing would have passed
    /// over it without a word.
    #[test]
    fn the_estimate_and_the_run_go_by_one_listing() {
        use crate::memory::{Outputs, estimated_need, estimated_need_of};
        let dir = std::env::temp_dir().join(format!("compara-one-listing-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let part = |n: u32| dir.join(format!("{n}.csv"));
        for n in 1..=3 {
            std::fs::write(part(n), format!("id,v\n{n},{n}\n")).unwrap();
        }
        let spec = dir.to_str().unwrap();
        let outputs = Outputs {
            report_rows: None,
            export: false,
        };
        let auto = crate::Engine::Auto;
        let looked = || {
            let named = [Named::new(spec), Named::new(spec)];
            let need = estimated_need_of(named.each_ref(), auto, 4, outputs).expect("a need");
            assert_eq!(Ok(need), estimated_need([spec, spec], auto, 4, outputs));
            named
        };

        let [a, b] = looked();
        std::fs::write(part(4), "id,v\n4,4\n").unwrap();
        let (a, _b) = Source::open_named(a, b, &Want::all()).expect("the files listed");
        let read = std::fs::read_to_string(a.path()).unwrap();
        // The parts lie a little apart, with empty lines between.
        let rows: Vec<&str> = read.lines().filter(|l| !l.is_empty()).collect();
        assert_eq!(rows, ["id,v", "1,1", "2,2", "3,3"]);

        let [a, b] = looked();
        std::fs::remove_file(part(2)).unwrap();
        let gone = Source::open_named(a, b, &Want::all()).err().expect("gone");
        assert!(gone.to_string().contains("2.csv"), "{gone}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A gzip or zstd part of a directory, a glob or a Delta table is held to
    /// what the same file alone is: past the bound it is refused, by its own
    /// name and in the same words, with its path's partition values added to
    /// its rows or without; up to the bound it is read.
    #[test]
    fn a_compressed_part_expands_no_further_than_a_single_input() {
        let root = std::env::temp_dir().join(format!("compara-part-bound-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        FLOOR.set(Some(LOW_FLOOR));
        let zst = |text: &[u8]| zstd::bulk::compress(text, 3).unwrap();
        type Pack<'a> = (&'a str, &'a dyn Fn(&[u8]) -> Vec<u8>);
        let packs: [Pack; 2] = [("gz", &gzip), ("zst", &zst)];
        let open = |spec: &str| Source::open(spec, &Want::all());
        let mut wrong = Vec::new();
        for (ending, pack) in packs {
            let bomb = pack(&one_value(1 << 20));
            assert!((4 << 20) / bomb.len() as u64 > MAX_EXPANSION, "{ending}");
            let honest = varied(2 * LOW_FLOOR);
            // As many times its size as the bomb, and under the floor.
            let small = one_value((LOW_FLOOR as usize - 5) / 4);
            for (layout, place, glob) in [
                ("directory", "part", ""),
                ("glob", "part", "/*/*"),
                ("partitions", "d=1", ""),
                ("delta", "part", ""),
            ] {
                let table = root.join(format!("{ending}-{layout}"));
                std::fs::create_dir_all(table.join(place)).unwrap();
                let spec = format!("{}{glob}", table.display());
                std::fs::write(table.join(place).join("1.csv"), b"id,v\n7,7\n").unwrap();
                let name = format!("2.csv.{ending}");
                let part = table.join(place).join(&name);
                if layout == "delta" {
                    let log = table.join("_delta_log");
                    std::fs::create_dir_all(&log).unwrap();
                    let adds = ["1.csv", &name]
                        .map(|n| format!("{{\"add\":{{\"path\":\"{place}/{n}\"}}}}\n"));
                    std::fs::write(log.join(format!("{:020}.json", 0)), adds.concat()).unwrap();
                }
                let added = if layout == "partitions" { ",1" } else { "" };
                for (what, text) in [("honest", &honest), ("small", &small)] {
                    std::fs::write(&part, pack(text)).unwrap();
                    match open(&spec) {
                        Ok(s) => {
                            // The part's header is blanked out where it lies.
                            let rows = std::str::from_utf8(&text[5..]).unwrap();
                            let want = rows.replace('\n', &format!("{added}\n"));
                            let got = std::fs::read_to_string(s.path()).unwrap();
                            assert!(got.ends_with(&want), "{ending} {layout} {what}");
                        }
                        Err(e) => wrong.push(format!("{ending} {layout} {what}: {e}")),
                    }
                }
                std::fs::write(&part, &bomb).unwrap();
                let part = part.to_str().unwrap();
                let alone = open(part).err().expect("refused alone").to_string();
                assert!(alone.starts_with(&format!("{part} expands to more than 1000 times")));
                match open(&spec) {
                    Ok(s) => {
                        let read = std::fs::metadata(s.path()).unwrap().len();
                        wrong.push(format!(
                            "{ending} {layout}: {} bytes were read as {read}",
                            bomb.len()
                        ));
                    }
                    Err(e) if less_sizes(&e.to_string()) != less_sizes(&alone) => {
                        wrong.push(format!("{ending} {layout}: {e}"));
                    }
                    Err(_) => {}
                }
            }
        }
        FLOOR.set(None);
        let _ = std::fs::remove_dir_all(&root);
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[test]
    fn other_compressions_are_named_not_misread() {
        let p = std::env::temp_dir().join(format!("compara-test-{}-a.csv.bz2", std::process::id()));
        std::fs::write(&p, b"BZh91AY&SY").unwrap();
        let e = Source::open(p.to_str().unwrap(), &Want::all())
            .err()
            .unwrap();
        assert!(e.to_string().contains("bzip2"), "{e}");
        std::fs::remove_file(&p).unwrap();
    }
}
