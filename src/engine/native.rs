//! The `csv`-crate engine: parse both files, join in a hash map.
//!
//! Both files are held in memory, so this is for data that fits comfortably in
//! RAM. It is the dependency-light baseline the other engines are measured
//! against.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::columns::resolve;
use crate::contract::{EngineResult, Uneven};
use crate::error::{Error, Result};
use crate::options::Options;
use crate::phases::Phases;
use crate::rowstore::{RowStore, join};
use crate::sections::{ExportDir, packed_result};
use crate::strays::{Walk, lone_return, open_quote};

mod budget;

/// Compares two CSV files. With `want_packed`, the report's rows come back
/// still packed ([`EngineResult::packed`]), for the report to be written
/// from; without it, as the sections' cells.
pub fn compare(
    a_path: &Path,
    b_path: &Path,
    opt: &Options,
    want_packed: bool,
) -> Result<EngineResult> {
    let a_header = read_header(a_path, opt)?;
    let b_header = read_header(b_path, opt)?;
    let resolved = resolve(&a_header, &b_header, opt)?;
    let mut phases = Phases::new("");

    let places = |header: &[String]| {
        crate::columns::places(header, opt.key.iter().chain(&resolved.compared))
    };
    let index = [places(&a_header)?, places(&b_header)?];
    let headers = [&a_header, &b_header];
    let room = budget::room([a_path, b_path], headers, &index, opt)?;

    // Each store's copy of the compared names is made here, before either
    // file is read: a header's worth of names is a storm of small
    // allocations, and made on one thread while the other's reader grew a
    // record into room promised to it, it took that room, and the reader
    // aborted (100,000 columns at a 32 MB limit, about 1 run in 10 under
    // load).
    let a_names = crate::alloc::names(&resolved.compared)?;
    let b_names = crate::parallel::Once::new(crate::alloc::names(&resolved.compared)?);
    // The two files share nothing until the join, so with a second thread to
    // spare they are read at once.
    let read = |side: usize, path: &Path, names: Vec<String>, what| {
        let mut store = RowStore::new(opt, names, what)?;
        let sized = room.is_some();
        if let Some(room) = &room {
            room.size(side, &mut store);
        }
        read_store(path, headers[side].len(), &index[side], store, sized, opt)
    };
    let read_b = || {
        let names = b_names
            .take()
            .ok_or_else(|| Error::new("the B file was read twice"))?;
        read(1, b_path, names, STORE_B)
    };
    let (a, b) = if opt.thread_budget() > 1 {
        std::thread::scope(|scope| {
            // Refused a thread, B is read here, after A.
            let b = crate::parallel::spawn(scope, &read_b);
            let a = read(0, a_path, a_names, STORE_A);
            let b = b
                .join()
                .unwrap_or_else(|_| Err(Error::new("reading the B file panicked")));
            (a, b)
        })
    } else {
        (read(0, a_path, a_names, STORE_A), read_b())
    };
    let ((mut a, a_uneven), (mut b, b_uneven)) = (a?, b?);
    phases.mark("read (2 ways)");

    let dup_a = a.duplicate_section()?;
    let dup_b = b.duplicate_section()?;
    let joined = join(&a, &b, opt)?;
    phases.mark("join");
    if opt.export_dir.is_some() {
        joined.export(&ExportDir::of(opt)?, opt, &resolved.compared)?;
    }
    let mut meta = resolved.meta(&opt.key, a_header.len(), b_header.len())?;
    (meta.a_uneven, meta.b_uneven) = (a_uneven, b_uneven);
    let packed = joined.into_packed(opt, &resolved.compared)?;
    // The rows the report shows are copied out: the stores go here, before
    // the report or the cells are made from the copies.
    drop((a, b));
    let out = packed_result(meta, packed, dup_a, dup_b, opt, want_packed)?;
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
    let e = match Capped::refusal(e) {
        Ok(refused) => return refused,
        Err(e) => e,
    };
    if !matches!(e.kind(), csv::ErrorKind::Utf8 { .. }) {
        return Error::new(format!("cannot read {}: {e}", path.display()));
    }
    Error::input(format!(
        "{} is not UTF-8, and the {engine} engine reads UTF-8 only; --engine turbo (or auto) \
         compares a Latin-1 or Windows code-page file by its bytes",
        path.display()
    ))
}

/// The input under a `csv` reader, which refuses a record before the reader
/// grows its buffers for it past what the heap limit leaves.
///
/// The reader holds a record's cells in one buffer and their ends in another,
/// and doubles each, unchecked, whenever it fills: a 6 MB field in a plain file
/// aborted the process (exit 134, "memory allocation of 8388608 bytes failed")
/// inside `read_record` at heap limits of 4-28 MB, in this engine and in
/// `sortmerge`, where `turbo` refused it. The crate has no fallible way to
/// grow either buffer, so the check is made here, as the bytes are handed to
/// it: nothing a record holds can outgrow what has been read of it.
///
/// Records up to [`Capped::FLOOR`] are not looked at (the header up to
/// [`Capped::HEADER_FLOOR`]), nor is anything without a heap limit, so the
/// cost on the usual path is a subtraction and a compare a block read, and a
/// store a record ([`read_record`]); under a heap limit each block's
/// delimiters are counted too, and a record that could have more field ends
/// than [`Capped::few`] is counted exactly and, if it has, looked at
/// from there ([`Capped::few_ends`]). Past the floor the
/// record is scanned as the reader will parse it ([`Scan`]), from its start,
/// which is read again for the purpose. At the byte that would make the
/// reader double a buffer, the room for the doubled buffer is promised
/// ([`crate::memory::promise`]) and the block is cut short after that byte,
/// so the reader grows the buffer before it asks for more; the promise is
/// given back once the record is read ([`read_record`]), when the growth is
/// counted in what the process uses. A promise that cannot be kept is the
/// refusal. Until then a checked allocation elsewhere keeps out of the room
/// ([`crate::memory::beside_promises`]).
///
/// The header is promised for its copies too: read by the first
/// `read_record`, the reader keeps it twice more, as bytes and as text, each
/// copy as large as the buffers it fills. Promised for one copy, two
/// `sortmerge` sides reading a 6 MB column name at once held 21 MB each
/// against 16 MB promised, and the second copy aborted ("memory allocation
/// of 8388608 bytes failed", an ARM runner at 96 MB; on x86 with a pause after
/// each promise, at 84-88 MB). Each of the header's promises replaces the one
/// before ([`crate::memory::promise_instead`]), so each covers the copies of
/// both buffers, not only of the one that doubled: promised for that one, a
/// header whose cell buffer doubled last to 4 MB, and its field ends after
/// that, held 0.8 MB for 8 MB of copies, and one of 100,000 short names 3.9
/// MB for 4.2-4.7 (x86, one thread). Only the promise being replaced, still
/// counted as the new one was weighed, covered the rest, and only for that
/// weighing: a weighing in another thread before the copies saw the smaller
/// room. Weighed in place of the one it replaces, a promise no longer counts
/// that room twice, so the larger promises refuse no earlier.
///
/// The doubled size is promised first, the most a doubling can add: `realloc`
/// copies a buffer that lives in the heap, the old and the new held at once,
/// and grows one in a mapping of its own in place (`mremap`), adding only the
/// old size; which it does depends on the C library's state. Promising the
/// old size whatever the buffer let a 6 MB field abort under `auto`, where
/// `turbo` had run first, at 16-28 MB: its buffers were in the heap. Where
/// the doubled size is refused, a buffer of [`Capped::LOOKED_FROM`] or more
/// that is in a mapping of its own ([`crate::memory::mapped_alone`]) is
/// promised its growth alone: a row of two million fields under `sortmerge`
/// at 96-128 MB, both sides growing 16 MB of field ends at once, was refused
/// for the 64 MB two copies would take, where the run without the check
/// answered in the 32 MB `mremap` took.
pub(crate) struct Capped<R> {
    inner: R,
    /// Bytes handed to the reader. It reads ahead only when what it has is
    /// used up, so this is also where it has got to, and where `inner` is.
    given: u64,
    /// Where the record being read starts ([`read_record`] sets it).
    start: u64,
    /// The record length past which blocks are checked; `u64::MAX` without a
    /// heap limit. The header's, until a record after it is read; then
    /// `then`.
    floor: u64,
    then: u64,
    /// Whether each block's delimiters are counted: under a heap limit.
    counting: bool,
    /// Delimiters in the blocks read so far, in the last block, and in
    /// those before the block the record being read starts in: the record
    /// has at most `delimiters - mark` of them ([`Capped::starts`]).
    delimiters: u64,
    last: u64,
    mark: u64,
    /// The record whose delimiters `mark` counts exactly ([`Capped::few_ends`]).
    exact: u64,
    scan: Scan,
    /// How far `scan` has read, and the start of the record it started at:
    /// it follows the reader only while each block is scanned, and is
    /// started again from the record's start otherwise.
    scanned: u64,
    scan_start: u64,
    /// The room promised for the last doubling, and the record it was for.
    held: Option<(crate::memory::Promise, u64)>,
    /// How many copies of the header the reader makes once it has read it
    /// ([`read_record`]: two; [`headers`]: one).
    header_copies: u64,
    /// This reader's number for the blocks its records grow
    /// ([`crate::memory::reader`]), and whether they are being remembered
    /// ([`crate::memory::watch_growth`]): from the first block checked in a
    /// record until the record is read.
    reader: u64,
    watching: bool,
    /// What the records are held to ([`Capped::of`]), and what tells that a
    /// record is to be looked at: it ends at `until` or past it, or the block
    /// read last holds a carriage return that no line feed follows.
    held_to: Option<Box<HeldTo>>,
    until: u64,
    alone: bool,
    /// Each room asked for, and the record it was for.
    #[cfg(test)]
    asked: Vec<(u64, u64)>,
    /// The start of each record scanned, once each.
    #[cfg(test)]
    looked: Vec<u64>,
}

impl<R: Read + Seek> Capped<R> {
    /// A record this long is read without a look, if its field ends are
    /// few ([`Capped::few_ends`]): its cells stay within the 64 KB the
    /// reserve covers ([`crate::alloc::reserve_covers`]).
    const FLOOR: u64 = 64 * 1024;

    /// The most field ends a record under [`Capped::FLOOR`] may have without
    /// a look: as many as a buffer the reserve covers holds, 64 KB. Its
    /// bytes can end eight times that many fields, and a row of 60,000
    /// empty fields doubled the reader's field ends unlooked at, to 128,
    /// 256 and 512 KB: at the heap limit, with no failure path, that aborted
    /// ("memory allocation of 524288 bytes failed": 10,000 rows under
    /// `native` on one thread, at 15 limits of 4.0-6.5 MB a 64 KB step; and
    /// under `sortmerge` at 24 MB, a 2 MB row read on both sides at once,
    /// about 1 run in 3,000 under load, the other side's promised growth
    /// having taken the room).
    const FEW_ENDS: u64 = (64 << 10) / size_of::<usize>() as u64;

    /// The header is looked at from here: each of its bytes can end a field,
    /// a word in the reader's other buffer, so under [`Capped::FLOOR`] that
    /// buffer can grow to 512 KB unchecked, past what the reserve covers
    /// ([`crate::alloc::reserve_covers`]); 4 KB doubles it to 64 KB at
    /// most. A header of short names, 20,000 columns under `sortmerge` at a
    /// 12 MB limit, both sides reading theirs at once, grew it to 128 KB
    /// within its first 64 KB and aborted ("memory allocation of 131072
    /// bytes failed"). A record after it has its delimiters counted instead
    /// ([`Capped::few_ends`]): the header is read once, so looking at it
    /// costs nothing, where looking at every record past 4 KB slowed a file
    /// of 14 KB rows by a quarter.
    const HEADER_FLOOR: u64 = 4 * 1024;

    /// What one buffer the reader grows may take beyond its size: glibc
    /// rounds a block it maps up to a page (64 KB on some arm64 kernels) and
    /// grows its heap 128 KB past what is asked (`M_TOP_PAD`), and a few
    /// small allocations elsewhere, which are not weighed against promises
    /// ([`crate::memory::BESIDE_PROMISES_FROM`]), can land in between.
    const SLACK: u64 = 256 * 1024;

    /// The size in bytes from which a buffer can have grown only while its
    /// record was checked, so that the blocks it grew into were remembered
    /// ([`crate::memory::grew`]): under [`Capped::FLOOR`] a record's bytes
    /// can end up to that many fields, 512 KB of field ends, unlooked at
    /// while they are few ([`Capped::FEW_ENDS`]).
    /// Below it, a block remembered at the same size may be the other
    /// buffer's, and a buffer is promised as if copied.
    const LOOKED_FROM: u64 = 2 * Self::FLOOR * size_of::<usize>() as u64;

    pub(crate) fn new(inner: R, delimiter: u8) -> Self {
        if crate::memory::heap_limit().is_some() {
            Self::with_floors(inner, delimiter, Self::HEADER_FLOOR, Self::FLOOR)
        } else {
            Self::with_floor(inner, delimiter, u64::MAX)
        }
    }

    fn with_floor(inner: R, delimiter: u8, floor: u64) -> Self {
        Self::with_floors(inner, delimiter, floor, floor)
    }

    fn with_floors(inner: R, delimiter: u8, header: u64, then: u64) -> Self {
        Capped {
            inner,
            given: 0,
            start: 0,
            floor: header,
            then,
            counting: then != u64::MAX,
            delimiters: 0,
            last: 0,
            mark: 0,
            exact: u64::MAX,
            scan: Scan::new(delimiter),
            scanned: u64::MAX,
            scan_start: 0,
            held: None,
            header_copies: 2,
            reader: 0,
            watching: false,
            held_to: None,
            until: u64::MAX,
            alone: false,
            #[cfg(test)]
            asked: Vec::new(),
            #[cfg(test)]
            looked: Vec::new(),
        }
    }

    /// Holds the records to the quotes and line ends of a CSV
    /// ([`crate::strays`]), those of the file `path`. The header is to be read
    /// by [`headers`], before any record.
    pub(crate) fn of(mut self, path: &Path) -> Result<Self> {
        let len = crate::source::input_metadata(path)
            .map_err(|e| Error::new(format!("cannot read {}: {e}", path.display())))?
            .len();
        let parts = crate::source::part_starts(path);
        self.until = parts.first().map_or(len, |&at| at.min(len));
        self.held_to = Some(Box::new(HeldTo {
            path: path.to_path_buf(),
            len,
            parts,
            part: 0,
            ends: Ends::Unread,
            returned: false,
            blank: 0,
            block: Vec::new(),
            at: 0,
        }));
        Ok(self)
    }

    /// The record the reader reads next starts at `at`: in the block read
    /// last, or just after it, so it has at most the delimiters counted
    /// from that block's start.
    #[inline]
    fn starts(&mut self, at: u64) {
        self.start = at;
        self.mark = self.delimiters - self.last;
    }

    /// How much of the block just read (the last `n` bytes) the reader may
    /// have; `many` where the record's field ends may pass
    /// [`Capped::few`] with it, so that it is looked at under the
    /// floor too.
    #[cold]
    #[inline(never)]
    fn check(&mut self, block: &[u8], many: bool) -> std::io::Result<usize> {
        // A record read on its own block by block: its growth is done by
        // now. The header's copies are made once it is read, after its last
        // doubling.
        if self
            .held
            .as_ref()
            .is_some_and(|&(_, at)| at != 0 || self.start != 0)
        {
            self.held = None;
        }
        if self.start != 0 {
            self.floor = self.then;
        }
        let len = self.given - self.start;
        // Under the floor the reader's cells stay within what the reserve
        // covers, and its field ends while they are few.
        if len <= self.floor && !many {
            return Ok(block.len());
        }
        #[cfg(test)]
        if self.looked.last() != Some(&self.start) {
            self.looked.push(self.start);
        }
        let before = self.given - block.len() as u64;
        if self.scanned != before || (self.scan.blind && self.scan_start != self.start) {
            self.rescan(before)?;
        }
        // From here the reader grows only its two buffers: the blocks it
        // grows them into are remembered, so that a later doubling can be
        // told whether its buffer has a mapping of its own.
        if !self.watching {
            if self.reader == 0 {
                self.reader = crate::memory::reader();
            }
            self.watching = true;
            crate::memory::watch_growth(self.reader);
        }
        let mut grown = 0u64;
        // Each buffer's size in bytes before its first doubling here, and
        // the sizes its doublings here take it to, summed.
        let mut cells = (0u64, 0u64);
        let mut ends = (0u64, 0u64);
        let mut at = 0;
        let mut cut = None;
        while let Some((taken, more)) = self.scan.until_doubling(&block[at..]) {
            at += taken;
            for (buffer, to) in [(&mut cells, more.cells), (&mut ends, more.ends)] {
                if to > 0 {
                    if buffer.1 == 0 {
                        buffer.0 = to / 2;
                    }
                    buffer.1 = buffer.1.saturating_add(to);
                }
            }
            grown += 1;
            // Cut the block after the byte, so the reader doubles the buffer
            // before it reads on; where it cannot be, the rest is scanned
            // for another doubling, and all are promised together.
            if at < block.len() && self.inner.seek(SeekFrom::Start(before + at as u64)).is_ok() {
                cut = Some(at);
                break;
            }
        }
        if let Some(at) = cut {
            self.given = before + at as u64;
        }
        self.scanned = self.given;
        let doubled = cells.1.saturating_add(ends.1);
        if doubled > 0 {
            let mut besides = grown.saturating_mul(Self::SLACK);
            // The header is the first record, and the reader copies it once
            // read: each copy both buffers, as large as they are by then. They
            // are as large as they are now unless one doubles again, and then
            // this promise is replaced by one that covers that.
            if self.start == 0 {
                let copy = self.scan.buffers().saturating_add(2 * Self::SLACK);
                besides = besides.saturating_add(copy.saturating_mul(self.header_copies));
            }
            let mut need = doubled.saturating_add(besides);
            #[cfg(test)]
            self.asked.push((self.start, need));
            // Only the header's promise is still held here, and this one
            // covers all it was for that is still to come: its earlier
            // doublings have grown the buffers, and the copies are counted
            // again above.
            let replaced = self.held.take().map(|(room, _)| room);
            let mut kept = crate::memory::promise_instead(replaced, need);
            if kept.is_err() {
                // Refused the doubled sizes, which a copy of each buffer
                // takes: a buffer with a mapping of its own grows in place,
                // by its growth alone, and is promised that. Either is
                // weighed again once room promised elsewhere, for growth
                // that may have landed, is given back.
                let growth = self.growth(cells).saturating_add(self.growth(ends));
                if growth < doubled {
                    need = growth.saturating_add(besides);
                    #[cfg(test)]
                    self.asked.push((self.start, need));
                }
                kept = crate::memory::promise_waiting(need);
            }
            match kept {
                Ok(room) => self.held = Some((paused(room), self.start)),
                Err(_) => {
                    return Err(std::io::Error::other(crate::alloc::refuse(
                        "a CSV record",
                        usize::try_from(need).unwrap_or(usize::MAX),
                    )));
                }
            }
        }
        Ok(cut.unwrap_or(block.len()))
    }

    /// Whether the record being read has fewer than [`Capped::few`] field
    /// ends past one with `block`, just read and counted: one a delimiter, and one
    /// for its end. Counted from the start of the block it starts in, it
    /// may have more only where delimiters are dense; then those before
    /// `block` are counted from its own start, read again for the purpose,
    /// once a record. Those of the records after it in `block` count as its
    /// own, which only counts more. A record whose start cannot be read
    /// again is not taken to have few.
    #[cold]
    #[inline(never)]
    fn few_ends(&mut self, block: &[u8]) -> std::io::Result<bool> {
        if self.exact != self.start {
            self.exact = self.start;
            let before = self.given - block.len() as u64;
            let from = usize::try_from(self.start.saturating_sub(before))
                .map_or(block.len(), |at| at.min(block.len()));
            let here = count(&block[from..], self.scan.delimiter);
            self.mark = match self.count_again(self.start, before)? {
                Some(earlier) => self.delimiters.saturating_sub(here + earlier),
                None => 0,
            };
        }
        Ok(self.delimiters.saturating_sub(self.mark) < self.few())
    }

    /// Fewer delimiters than this since a record's start leave its field
    /// ends within a buffer the reserve covers ([`Capped::FEW_ENDS`]), or
    /// within the one the reader has: the reader doubles it from four
    /// entries, so it holds the power of two at or past the most a record
    /// it read had ([`Scan::seen`]), and the record's last end fits once
    /// its delimiters' ends do. A file of 10,000 short fields a row, each
    /// row looked at, took half again the instructions.
    #[inline]
    fn few(&self) -> u64 {
        Self::FEW_ENDS.max(self.scan.seen.next_power_of_two())
    }

    /// The delimiters among the bytes from `from` to `to`, read again; then
    /// `inner` is put back where the reader left it. `None` where they
    /// cannot be read again: an input that cannot seek, or is shorter than
    /// it was.
    fn count_again(&mut self, from: u64, to: u64) -> std::io::Result<Option<u64>> {
        if from >= to {
            return Ok(Some(0));
        }
        if self.inner.seek(SeekFrom::Start(from)).is_err() {
            return Ok(None);
        }
        let mut buf = [0u8; 8192];
        let (mut at, mut found) = (from, Some(0u64));
        while at < to {
            let want = buf.len().min((to - at) as usize);
            match self.inner.read(&mut buf[..want]) {
                Ok(0) => {
                    found = None;
                    break;
                }
                Ok(n) => {
                    found = found.map(|f| f + count(&buf[..n], self.scan.delimiter));
                    at += n as u64;
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => {
                    found = None;
                    break;
                }
            }
        }
        self.inner.seek(SeekFrom::Start(self.given))?;
        Ok(found)
    }

    /// What a buffer's doublings in one block add to what the process uses,
    /// given its size before them and the sizes they take it to, summed.
    /// Copied, each holds its new size beside the old; grown in place, as
    /// glibc grows a block with a mapping of its own (`mremap`), only the
    /// difference, half the new size. A block grown that way stays in its
    /// mapping, so what holds for the first doubling holds for the rest.
    fn growth(&self, (before, to): (u64, u64)) -> u64 {
        if before >= Self::LOOKED_FROM
            && usize::try_from(before)
                .is_ok_and(|size| crate::memory::mapped_alone(self.reader, size))
        {
            to / 2
        } else {
            to
        }
    }

    /// The record is read: the room promised for it is given back, and the
    /// blocks this thread grows are no longer its buffers.
    #[inline]
    fn done(&mut self) {
        self.held = None;
        if self.watching {
            self.watching = false;
            crate::memory::watch_growth(0);
        }
    }

    /// Starts the scan again at the record's start, reading what the reader
    /// already has of it, up to `before`, a second time; then puts `inner`
    /// back where the reader left it. An input that cannot seek, or a
    /// record too long to read again (it never is: a scan stops following
    /// only at a block the record is under the floor), is scanned blind.
    fn rescan(&mut self, before: u64) -> std::io::Result<()> {
        self.scan_start = self.start;
        self.scan.blind(before - self.start);
        if before - self.start > 4 * Self::FLOOR
            || self.inner.seek(SeekFrom::Start(self.start)).is_err()
        {
            return Ok(());
        }
        self.scan.restart();
        let mut buf = [0u8; 8192];
        let mut at = self.start;
        while at < before {
            let want = buf.len().min((before - at) as usize);
            let n = match self.inner.read(&mut buf[..want]) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    self.inner.seek(SeekFrom::Start(self.given))?;
                    return Err(e);
                }
            };
            // What the reader already holds of the record is in what the
            // process uses: its doublings are counted, not promised.
            let mut done = 0;
            while let Some((taken, _)) = self.scan.until_doubling(&buf[done..n]) {
                done += taken;
            }
            at += n as u64;
        }
        if at < before {
            // The file is shorter than it was.
            self.scan.blind(before - self.start);
        }
        self.inner.seek(SeekFrom::Start(self.given))?;
        Ok(())
    }
}

/// A record's cells and field ends as the `csv` crate's parser writes them,
/// with its defaults (quote `"`, quotes doubled inside quotes, no escape or
/// comment character, a record ending at CR, LF or CRLF), scanned a byte at
/// a time: only records past [`Capped::FLOOR`] are.
struct Scan {
    delimiter: u8,
    /// Scanning from somewhere in a record, with no telling whether inside
    /// quotes: every byte counts as a cell's and every delimiter as a
    /// field's end, and the record never ends.
    blind: bool,
    state: Quoting,
    /// Cell bytes and field ends written for the record being scanned.
    cells: u64,
    ends: u64,
    /// The sizes, in entries, each buffer next doubles past: the reader
    /// keeps its buffers from record to record, so these are not reset.
    cells_full: u64,
    ends_full: u64,
    /// The most field ends a record scanned whole from its start had: the
    /// reader's buffer holds at least that many, the record it reads into
    /// being the same one each time ([`read_record`]).
    seen: u64,
}

/// The sizes in bytes the reader's buffers double to at one byte: its cells',
/// its field ends'; 0 for one that does not double there.
#[derive(Clone, Copy, Default)]
struct Doubled {
    cells: u64,
    ends: u64,
}

#[derive(Clone, Copy, PartialEq)]
enum Quoting {
    /// At a field's first byte.
    Start,
    Unquoted,
    Quoted,
    /// After a quote inside quotes: the closing one, or the first of two.
    QuoteInQuoted,
}

impl Scan {
    /// The reader's first buffers hold four entries.
    const FIRST: u64 = 4;

    fn new(delimiter: u8) -> Self {
        Scan {
            delimiter,
            blind: false,
            state: Quoting::Start,
            cells: 0,
            ends: 0,
            cells_full: Self::FIRST,
            ends_full: Self::FIRST,
            seen: 0,
        }
    }

    /// The bytes the reader's two buffers take at the sizes they next
    /// double past: what a copy of the record read into them takes, the
    /// `csv` crate cloning each buffer whole (csv 1.4's `ByteRecord::clone`).
    fn buffers(&self) -> u64 {
        self.cells_full
            .saturating_add(self.ends_full.saturating_mul(size_of::<usize>() as u64))
    }

    /// A record's start.
    fn restart(&mut self) {
        self.blind = false;
        self.state = Quoting::Start;
        self.cells = 0;
        self.ends = 0;
    }

    /// Somewhere in a record, `unseen` bytes from its start, each counted as
    /// a cell's byte and as a field's end, which is the most they can be.
    fn blind(&mut self, unseen: u64) {
        self.restart();
        self.blind = true;
        self.cells = unseen;
        self.ends = unseen;
    }

    /// Scans `bytes` up to and including the first that makes a buffer
    /// double: how many that is, and the doubled buffers' sizes in bytes.
    /// `None` when no byte does. The sizes the buffers have before the
    /// first look are not known, but nothing past them has been promised
    /// either, so each count's next power of two is where a doubling is due.
    fn until_doubling(&mut self, bytes: &[u8]) -> Option<(usize, Doubled)> {
        self.cells_full = self.cells_full.max(self.cells.next_power_of_two());
        self.ends_full = self.ends_full.max(self.ends.next_power_of_two());
        let d = self.delimiter;
        for (i, &c) in bytes.iter().enumerate() {
            let (cell, end) = if self.blind {
                (true, c == d)
            } else {
                self.byte(c, d)
            };
            let mut more = Doubled::default();
            if cell {
                self.cells += 1;
                if self.cells > self.cells_full {
                    self.cells_full = self.cells_full.saturating_mul(2);
                    more.cells = self.cells_full;
                }
            }
            if end {
                self.ends += 1;
                if self.ends > self.ends_full {
                    self.ends_full = self.ends_full.saturating_mul(2);
                    more.ends = self.ends_full.saturating_mul(size_of::<usize>() as u64);
                }
                if !self.blind && self.state == Quoting::Start && (c == b'\n' || c == b'\r') {
                    self.seen = self.seen.max(self.ends);
                    self.cells = 0;
                    self.ends = 0;
                }
            }
            if more.cells > 0 || more.ends > 0 {
                return Some((i + 1, more));
            }
        }
        None
    }

    /// One byte through the parser's states: whether it is written as a
    /// cell's byte, and whether it writes a field's end (a delimiter, or
    /// the record's end, which leaves the state at [`Quoting::Start`]).
    #[inline]
    fn byte(&mut self, c: u8, d: u8) -> (bool, bool) {
        let line_end = c == b'\n' || c == b'\r';
        match self.state {
            Quoting::Start | Quoting::Unquoted | Quoting::QuoteInQuoted if c == d => {
                self.state = Quoting::Start;
                (false, true)
            }
            Quoting::Start | Quoting::Unquoted | Quoting::QuoteInQuoted if line_end => {
                // A line that ends with no field begun is no record (an
                // empty line, or the LF of a CRLF): nothing is written.
                let record = self.state != Quoting::Start || self.cells > 0 || self.ends > 0;
                self.state = Quoting::Start;
                (false, record)
            }
            Quoting::Start if c == b'"' => {
                self.state = Quoting::Quoted;
                (false, false)
            }
            Quoting::Quoted if c == b'"' => {
                self.state = Quoting::QuoteInQuoted;
                (false, false)
            }
            Quoting::QuoteInQuoted if c == b'"' => {
                self.state = Quoting::Quoted;
                (true, false)
            }
            Quoting::Quoted => (true, false),
            Quoting::Start | Quoting::Unquoted | Quoting::QuoteInQuoted => {
                self.state = Quoting::Unquoted;
                (true, false)
            }
        }
    }
}

/// How many of `bytes` are `delimiter`, in 64 lanes of a byte each, each
/// lane summed after at most 255 matches: the compiler makes each 64 bytes
/// a few vector compares and adds. 0.26 instructions a byte on x86-64
/// against 0.59 summed in runs of 255 and 4.7 counted by `filter` (8 KB
/// blocks of a 9 MB CSV file, cachegrind).
fn count(bytes: &[u8], delimiter: u8) -> u64 {
    const LANES: usize = 64;
    let lanes = |run: &[u8]| {
        let mut lanes = [0u8; LANES];
        let (groups, rest) = run.as_chunks::<LANES>();
        for group in groups {
            for (lane, &c) in lanes.iter_mut().zip(group) {
                *lane = lane.wrapping_add(u8::from(c == delimiter));
            }
        }
        let rest = rest.iter().filter(|&&c| c == delimiter).count();
        lanes.iter().map(|&n| u64::from(n)).sum::<u64>() + rest as u64
    };
    bytes.chunks(LANES * usize::from(u8::MAX)).map(lanes).sum()
}

impl Capped<File> {
    /// Whether `e` is a refusal [`Capped::check`] made.
    pub(crate) fn refused(e: &csv::Error) -> bool {
        matches!(e.kind(), csv::ErrorKind::Io(io)
            if io.get_ref().is_some_and(|inner| inner.is::<Error>()))
    }

    /// The refusal [`Capped::check`] made, if that is what stopped the
    /// reader; the reader's own error otherwise.
    pub(crate) fn refusal(e: csv::Error) -> std::result::Result<Error, csv::Error> {
        if !Self::refused(&e) {
            return Err(e);
        }
        match e.into_kind() {
            csv::ErrorKind::Io(io) => {
                match io.into_inner().map(|inner| inner.downcast::<Error>()) {
                    Some(Ok(refused)) => Ok(*refused),
                    _ => Ok(Error::new("cannot read a CSV record")),
                }
            }
            _ => Ok(Error::new("cannot read a CSV record")),
        }
    }
}

/// What a file's records are held to: every quote closed by the end of its
/// part, and, where the header ends in a line feed, no carriage return outside
/// quotes that none follows ([`crate::strays`]). The reader ends a record at
/// such a one, so it is known by where the records end and start.
struct HeldTo {
    path: PathBuf,
    len: u64,
    /// Where the parts joined into the file start, and which is next.
    parts: std::sync::Arc<Vec<u64>>,
    part: usize,
    ends: Ends,
    /// Whether the bytes read so far end in a carriage return, and in how
    /// many of line ends.
    returned: bool,
    blank: u64,
    /// The block read last, where [`Capped::alone`], and its offset.
    block: Vec<u8>,
    at: u64,
}

/// What the file's lines end in, by its header.
#[derive(Clone, Copy, PartialEq)]
enum Ends {
    /// The header is not read yet.
    Unread,
    /// It ends in a carriage return, the last byte read: the next tells.
    Undecided,
    Feed,
    /// In a carriage return alone, which ends every line then.
    Return,
}

impl HeldTo {
    /// The first carriage return that no line feed follows among the line
    /// ends at `from` of the block, which are before a record's first byte.
    fn alone_before_record(&self, mut from: usize) -> Option<u64> {
        loop {
            match (self.block.get(from), self.block.get(from + 1)) {
                (Some(b'\n'), _) => from += 1,
                (Some(b'\r'), Some(b'\n')) => from += 2,
                (Some(b'\r'), Some(_)) => return Some(self.at + from as u64),
                _ => return None,
            }
        }
    }
}

/// Whether `block` holds a carriage return before another byte than a line feed.
fn any_alone(block: &[u8]) -> bool {
    let pairs = block.iter().zip(block.iter().skip(1));
    pairs.fold(0u8, |any, (&b, &next)| {
        any | (u8::from(b == b'\r') & u8::from(next != b'\n'))
    }) != 0
}

impl<R: Read + Seek> Capped<R> {
    /// Looks through `block`, the bytes given to the reader last, for a
    /// carriage return that ends a record or stands before one, and keeps it
    /// for [`Capped::ended`] if there may be one.
    fn look(&mut self, block: &[u8]) -> std::io::Result<()> {
        let Some(held) = &mut self.held_to else {
            return Ok(());
        };
        let Some(&first) = block.first().filter(|_| held.ends != Ends::Return) else {
            return Ok(());
        };
        if held.ends == Ends::Undecided {
            held.ends = match first {
                b'\n' => Ends::Feed,
                _ => Ends::Return,
            };
            if held.ends == Ends::Return {
                self.alone = false;
                return Ok(());
            }
        }
        let at = self.given - block.len() as u64;
        // Whether nothing but line ends was read of the record being read.
        let fresh = held.ends == Ends::Feed && at - self.start <= held.blank;
        if fresh && held.returned && first != b'\n' {
            return Err(std::io::Error::other(said(lone_return, &held.path, at - 1)));
        }
        self.alone = any_alone(block);
        if self.alone {
            held.at = at;
            held.block.clear();
            crate::alloc::grow(&mut held.block, block.len(), "a block of a CSV file")
                .map_err(std::io::Error::other)?;
            held.block.extend_from_slice(block);
            if let Some(at) = held.alone_before_record(0).filter(|_| fresh) {
                return Err(std::io::Error::other(said(lone_return, &held.path, at)));
            }
        }
        held.returned = block.ends_with(b"\r");
        let blank = block
            .iter()
            .rev()
            .take_while(|b| matches!(b, b'\r' | b'\n'));
        let blank = blank.count();
        held.blank = blank as u64 + if blank == block.len() { held.blank } else { 0 };
        Ok(())
    }

    /// Holds the record just read, which ends at `end`, to its quotes and its
    /// line's end.
    #[cold]
    #[inline(never)]
    fn ended(&mut self, end: u64, header: bool) -> csv::Result<()> {
        let Some(mut held) = self.held_to.take() else {
            return Ok(());
        };
        let looked = self.ended_as(&mut held, end, header);
        self.held_to = Some(held);
        looked.map_err(csv::Error::from)
    }

    fn ended_as(&mut self, held: &mut HeldTo, end: u64, header: bool) -> std::io::Result<()> {
        while end >= self.until {
            if self.until > self.start
                && let Some(at) = self.open_at(self.until)?
            {
                return Err(std::io::Error::other(said(open_quote, &held.path, at)));
            }
            held.part += usize::from(self.until < held.len);
            self.until = match held.parts.get(held.part) {
                Some(&at) if self.until < held.len => at.min(held.len),
                _ if self.until < held.len => held.len,
                _ => u64::MAX,
            };
        }
        let mut alone = None;
        if self.alone && end < self.given {
            let next = (end - held.at) as usize;
            if held.block[..next].ends_with(b"\r") && held.block[next] != b'\n' {
                alone = Some(end - 1);
            }
        }
        if header {
            held.ends = if alone.is_some() {
                self.alone = false;
                Ends::Return
            } else if end == self.given && held.returned {
                Ends::Undecided
            } else {
                Ends::Feed
            };
        }
        if held.ends != Ends::Return && self.alone && end < self.given {
            alone = alone.or_else(|| held.alone_before_record((end - held.at) as usize));
            if let Some(at) = alone {
                return Err(std::io::Error::other(said(lone_return, &held.path, at)));
            }
        }
        Ok(())
    }

    /// Where the quote opened that is open at `to`, by what was read of the
    /// record from its start, read again.
    fn open_at(&mut self, to: u64) -> std::io::Result<Option<u64>> {
        let mut walk = Walk::new(self.scan.delimiter, self.start);
        self.inner.seek(SeekFrom::Start(self.start))?;
        let mut left = to - self.start;
        let mut buf = [0u8; 8192];
        while left > 0 {
            let want = buf.len().min(usize::try_from(left).unwrap_or(usize::MAX));
            match self.inner.read(&mut buf[..want]) {
                Ok(0) => break,
                Ok(n) => {
                    walk.feed(&buf[..n]);
                    left -= n as u64;
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        self.inner.seek(SeekFrom::Start(self.given))?;
        Ok(walk.open())
    }
}

/// `what` of the line that byte `at` of `path` is on: the file was read up to
/// there, so it is read again.
fn said(what: fn(&Path, usize) -> Error, path: &Path, at: u64) -> Error {
    match crate::source::line_at(path, at) {
        Ok(line) => what(path, line),
        Err(e) => Error::new(format!("cannot read {}: {e}", path.display())),
    }
}

impl<R: Read + Seek> Read for Capped<R> {
    // Once a block, so a call costs nothing; inlined, it made the reader's
    // `fill_buf`, which is called once a record, too large to inline in turn:
    // +0.35% of the instructions of a native comparison of 200,000 rows.
    #[inline(never)]
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.take_block(buf)?;
        self.look(&buf[..n])?;
        Ok(n)
    }
}

impl<R: Read + Seek> Capped<R> {
    /// The next block for the reader, cut short where a buffer of the
    /// reader's doubles.
    #[inline]
    fn take_block(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.given += n as u64;
        let mut many = false;
        if self.counting {
            self.last = count(&buf[..n], self.scan.delimiter);
            self.delimiters += self.last;
            many = self.delimiters.saturating_sub(self.mark) >= self.few()
                && !self.few_ends(&buf[..n])?;
        }
        if self.given - self.start > self.floor || self.held.is_some() || many {
            let given = self.check(&buf[..n], many)?;
            // A block cut short is read on from the cut: what is after it
            // is counted then.
            if self.counting && given < n {
                let after = count(&buf[given..n], self.scan.delimiter);
                self.delimiters -= after;
                self.last -= after;
            }
            return Ok(given);
        }
        Ok(n)
    }
}

/// `rdr.read_record(record)`, with the record's start told to [`Capped`],
/// and the room it promised given back once the record is read: its buffers
/// have grown by then, and the header's copies are made.
///
/// The first call reads the header too, which the reader copies twice: as
/// bytes, and as text. Read on its own ([`headers`]) it is copied once.
#[inline]
pub(crate) fn read_record<R: Read + Seek>(
    rdr: &mut csv::Reader<Capped<R>>,
    record: &mut csv::StringRecord,
) -> csv::Result<bool> {
    let at = rdr.position().byte();
    rdr.get_mut().starts(at);
    let read = rdr.read_record(record);
    rdr.get_mut().done();
    let end = rdr.position().byte();
    let capped = rdr.get_mut();
    if (end >= capped.until || capped.alone) && matches!(read, Ok(true)) {
        capped.ended(end, false)?;
    }
    read
}

/// Holds a record read by [`read_record`] to the header's `width`: counted in
/// `uneven` where it has fewer fields or more, or refused ([`Uneven::row`]).
#[inline]
pub(crate) fn hold_to_header(
    record: &csv::StringRecord,
    width: usize,
    path: &Path,
    opt: &Options,
    uneven: &mut Uneven,
) -> Result<()> {
    if record.len() == width {
        return Ok(());
    }
    let extra = record.iter().skip(width).any(|value| !value.is_empty());
    let over = record.len().wrapping_sub(width) as isize;
    uneven.row(over, extra, opt, path, || {
        let at = record.position().map_or(0, |p| p.byte());
        // The file was read up to here, so it is read again; a file that has
        // gone since leaves the reader's own count of its lines.
        crate::source::line_of_row(path, at)
            .unwrap_or_else(|_| record.position().map_or(0, |p| p.line() as usize))
    })
}

/// `rdr.headers()`, read before any record: the reader copies the header
/// once, as text, and the room promised for it is given back once it has.
pub(crate) fn headers<R: Read + Seek>(
    rdr: &mut csv::Reader<Capped<R>>,
) -> csv::Result<&csv::StringRecord> {
    rdr.get_mut().header_copies = 1;
    let read = rdr.headers().map(|_| ());
    rdr.get_mut().done();
    // Read into a record of the reader's own, not the one records are, whose
    // buffers have not grown: taken for as large as the header's, a first
    // field of 6 MB after a name of 6 MB grew them unpromised, and aborted.
    let scan = &mut rdr.get_mut().scan;
    (scan.seen, scan.cells_full, scan.ends_full) = (0, Scan::FIRST, Scan::FIRST);
    read?;
    let end = rdr.position().byte();
    rdr.get_mut().ended(end, true)?;
    rdr.headers()
}

/// The delimiter `path`, open as `file` and at its start, is read by: the one
/// given, that of the folder's first file, or the header's own.
fn delimiter(file: &mut File, path: &Path, opt: &Options) -> Result<u8> {
    let given = opt.delimiter_byte()?;
    match given.or_else(|| crate::source::joined_delimiter(path)) {
        Some(d) => Ok(d),
        None => {
            detected(file).map_err(|e| Error::new(format!("cannot read {}: {e}", path.display())))
        }
    }
}

/// Opens a CSV reader with the delimiter forced or sniffed from the header.
fn reader(path: &Path, opt: &Options) -> Result<csv::Reader<Capped<File>>> {
    let mut file = crate::source::open_input(path)
        .map_err(|e| Error::new(format!("cannot read {}: {e}", path.display())))?;

    let delimiter = delimiter(&mut file, path, opt)?;

    Ok(csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .has_headers(true)
        // Ragged rows are padded rather than rejected: a short row means absent
        // values, which is a difference to report, not a file to refuse.
        .flexible(true)
        .from_reader(Capped::new(file, delimiter).of(path)?))
}

/// The most of a file its delimiter is detected from.
const HEADER_SNIFF: usize = 64 * 1024;

/// The delimiter detected in the file's first [`HEADER_SNIFF`] bytes, for this
/// engine and `sortmerge`; the file is left at its start. Its first line read
/// to a `\n`, a file whose lines end in a carriage return was held whole, every
/// time a reader was opened on it: the read that aborted (exit 134, "memory
/// allocation of 8388608 bytes failed") for a 50,000-row pair under any heap
/// limit below its size, in `auto`'s two engines for such a file.
pub(crate) fn detected(file: &mut File) -> std::io::Result<u8> {
    let mut start = Vec::with_capacity(HEADER_SNIFF);
    file.by_ref()
        .take(HEADER_SNIFF as u64)
        .read_to_end(&mut start)?;
    file.seek(SeekFrom::Start(0))?;
    Ok(crate::source::delimiter_from(&start))
}

fn read_header(path: &Path, opt: &Options) -> Result<Vec<String>> {
    let mut head = Vec::with_capacity(1024);
    crate::source::open_input(path)
        .and_then(|f| f.take(1024).read_to_end(&mut head))
        .map_err(|e| Error::new(format!("cannot read {}: {e}", path.display())))?;
    crate::engine::turbo::refuse_non_text(&head, path)?;
    let mut rdr = reader(path, opt)?;
    let headers = headers(&mut rdr).map_err(|e| match e.kind() {
        csv::ErrorKind::Utf8 { .. } => read_error(path, e, "native"),
        _ if Capped::refused(&e) => read_error(path, e, "native"),
        _ => Error::new(format!("file has no header row: {}", path.display())),
    })?;
    if headers.is_empty() {
        return Err(Error::new(format!(
            "file has no header row: {}",
            path.display()
        )));
    }
    crate::alloc::names(headers.iter())
}

/// How many rows are read before the rest of the file is estimated from them.
const EXPECT_AFTER: usize = 10_000;

/// Reads a file straight into a [`RowStore`], projecting and normalising as it goes.
fn read_store(
    path: &Path,
    columns: usize,
    index: &[Option<usize>],
    mut store: RowStore,
    sized: bool,
    opt: &Options,
) -> Result<(RowStore, Uneven)> {
    let mut rdr = reader(path, opt)?;
    headers(&mut rdr).map_err(|e| read_error(path, e, "native"))?;
    let size = crate::source::input_metadata(path)
        .map(|m| m.len())
        .unwrap_or(0);
    let mut record = csv::StringRecord::new();
    let mut read = 0usize;
    let mut uneven = Uneven::default();
    while read_record(&mut rdr, &mut record).map_err(|e| read_error(path, e, "native"))? {
        hold_to_header(&record, columns, path, opt, &mut uneven)?;
        store.add(index.iter().map(|at| at.and_then(|i| record.get(i))), opt)?;
        read += 1;
        // A sample of rows says how long one is, and so about how many the
        // file holds: enough to size the store once rather than let it grow.
        // No row is shorter than a byte a column, which bounds a sample that
        // happens to be short.
        if read == EXPECT_AFTER && !sized {
            let at = rdr.position().byte().max(1);
            let rows = (size / at).saturating_mul(read as u64) + read as u64;
            let most = size / index.len().max(1) as u64 + read as u64;
            store.expect(rows.min(most) as usize);
        }
    }
    Ok((store, uneven))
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
    headers(&mut rdr).map_err(|e| read_error(path, e, "native"))?;
    let mut record = csv::StringRecord::new();
    let mut rows = Vec::new();
    while rows.len() < want
        && read_record(&mut rdr, &mut record).map_err(|e| read_error(path, e, "native"))?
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

/// A promise [`Capped`] keeps, passed on as it is. With the `promise-delay`
/// feature, which only the suite turns on, the reader then pauses for
/// `COMPARA_TEST_PROMISE_DELAY_MS` milliseconds, if set, so that two readers
/// mostly both promise before either grows: the order in which an ARM runner
/// aborted (both `sortmerge` sides holding a long column name's room while
/// the header's copies were made), which on x86 unpaused was a run in
/// hundreds.
#[cfg(not(feature = "promise-delay"))]
#[inline(always)]
fn paused(room: crate::memory::Promise) -> crate::memory::Promise {
    room
}

#[cfg(feature = "promise-delay")]
fn paused(room: crate::memory::Promise) -> crate::memory::Promise {
    static PAUSE: std::sync::OnceLock<Option<std::time::Duration>> = std::sync::OnceLock::new();
    let pause = PAUSE.get_or_init(|| {
        let ms = std::env::var("COMPARA_TEST_PROMISE_DELAY_MS").ok()?;
        ms.trim().parse().ok().map(std::time::Duration::from_millis)
    });
    if let Some(pause) = *pause {
        std::thread::sleep(pause);
    }
    room
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// A tiny deterministic generator, so a failing case can be replayed.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % n as u64) as usize
        }
    }

    /// Text made of the bytes the parser tells apart, in runs, so that
    /// quoted fields, doubled quotes, empty lines and CRLF all occur, and
    /// some records run long.
    fn text(rng: &mut Rng, len: usize) -> Vec<u8> {
        const BYTES: &[u8] = b"ab,,\"\"\n\r;";
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            let c = BYTES[rng.below(BYTES.len())];
            let run = if rng.below(8) == 0 { rng.below(300) } else { 1 };
            out.extend(std::iter::repeat_n(c, run));
        }
        out
    }

    /// What `Scan` counts for each record, against what the `csv` crate
    /// writes for it: cell bytes and field ends.
    #[test]
    fn the_scan_counts_each_record_as_the_reader_writes_it() {
        let mut rng = Rng(0x5eed_cafe);
        for round in 0..400 {
            let mut input = {
                let len = 1 + rng.below(2000);
                text(&mut rng, len)
            };
            input.push(b'\n');
            let d = if round % 2 == 0 { b',' } else { b';' };
            let mut scan = Scan::new(d);
            let mut counted = Vec::new();
            for &c in &input {
                let (cell, end) = scan.byte(c, d);
                scan.cells += u64::from(cell);
                scan.ends += u64::from(end);
                if end && scan.state == Quoting::Start && (c == b'\n' || c == b'\r') {
                    counted.push((scan.cells as usize, scan.ends as usize));
                    scan.cells = 0;
                    scan.ends = 0;
                }
            }
            // A quote left open runs to the end of the input, where the
            // reader ends the record.
            if scan.state != Quoting::Start || scan.cells > 0 || scan.ends > 0 {
                counted.push((scan.cells as usize, scan.ends as usize + 1));
            }
            let mut rdr = csv::ReaderBuilder::new()
                .delimiter(d)
                .has_headers(false)
                .flexible(true)
                .from_reader(&input[..]);
            let mut record = csv::ByteRecord::new();
            let mut read = Vec::new();
            while rdr.read_byte_record(&mut record).expect("read") {
                read.push((record.as_slice().len(), record.len()));
            }
            assert_eq!(
                counted,
                read,
                "round {round}: {:?}",
                String::from_utf8_lossy(&input)
            );
        }
    }

    /// Records read through `Capped`, with a floor of a few bytes so that it
    /// scans, cuts blocks short at each doubling and starts again at records'
    /// starts throughout, are the records read without it.
    #[test]
    fn a_capped_input_reads_the_records_an_uncapped_one_does() {
        let mut rng = Rng(0xf00d_1234);
        for round in 0..200 {
            let input = {
                let len = 1 + rng.below(40_000);
                text(&mut rng, len)
            };
            let floor = [0, 3, 17, 200, 5000][round % 5];
            let builder = || {
                let mut b = csv::ReaderBuilder::new();
                b.has_headers(round % 3 == 0)
                    .flexible(true)
                    .buffer_capacity(1 + rng_capacity(round));
                b
            };
            let mut plain = builder().from_reader(&input[..]);
            let mut capped =
                builder().from_reader(Capped::with_floor(Cursor::new(&input[..]), b',', floor));
            let (mut want, mut got) = (csv::StringRecord::new(), csv::StringRecord::new());
            loop {
                let w = plain.read_record(&mut want);
                let g = read_record(&mut capped, &mut got);
                match (w, g) {
                    (Ok(w), Ok(g)) => {
                        assert_eq!(w, g, "round {round}");
                        assert_eq!(want, got, "round {round}");
                        if !w {
                            break;
                        }
                    }
                    // Both refuse a record that is not UTF-8.
                    (Err(_), Err(_)) => break,
                    (w, g) => panic!("round {round}: {w:?} against {g:?}"),
                }
            }
        }
    }

    fn rng_capacity(round: usize) -> usize {
        [7, 64, 1000, 8191][round % 4]
    }

    /// Records read through `Capped` at its own floors, counting each
    /// block's delimiters, reading records' starts again to count them where
    /// they are dense, and looking at some, are the records read without it:
    /// long runs of delimiters make records of 8 to 80 KB with few or many
    /// fields. Each record whose field ends outgrow both what the reserve
    /// covers and the buffer the reader has by then is looked at, and the
    /// delimiters counted are the input's, blocks cut short or not.
    #[test]
    fn a_capped_input_counting_field_ends_reads_the_records_an_uncapped_one_does() {
        let mut rng = Rng(0x00e7_d5c0);
        for round in 0..60 {
            let d = if round % 2 == 0 { b',' } else { b';' };
            let mut input = Vec::new();
            while input.len() < 300_000 {
                let c = [d, d, b'a', b'"', b'\n', b'\r'][rng.below(6)];
                let run = match rng.below(10) {
                    0 => rng.below(20_000),
                    1..=3 => rng.below(2_000),
                    _ => rng.below(8),
                };
                input.extend(std::iter::repeat_n(c, run));
            }
            let builder = || {
                let mut b = csv::ReaderBuilder::new();
                b.delimiter(d).has_headers(round % 3 == 0).flexible(true);
                if round % 5 != 0 {
                    b.buffer_capacity(1 + rng_capacity(round));
                }
                b
            };
            let mut plain = builder().from_reader(&input[..]);
            let mut capped = builder().from_reader(Capped::with_floors(
                Cursor::new(&input[..]),
                d,
                4 << 10,
                64 << 10,
            ));
            let (mut want, mut got) = (csv::ByteRecord::new(), csv::ByteRecord::new());
            let mut rows = 0;
            // The field ends the reader's buffer holds: it doubles from four.
            let mut holds = 0;
            loop {
                let w = plain.read_byte_record(&mut want).expect("plain");
                let at = capped.position().byte();
                capped.get_mut().starts(at);
                let g = capped.read_byte_record(&mut got).expect("capped");
                capped.get_mut().done();
                assert_eq!(w, g, "round {round}, row {rows}");
                assert_eq!(want, got, "round {round}, row {rows}");
                if !w {
                    break;
                }
                if rows == 0 && round % 3 == 0 {
                    // The header was read into it first.
                    let header = capped.byte_headers().expect("header").len();
                    holds = header.max(4).next_power_of_two();
                }
                let few = (Capped::<Cursor<&[u8]>>::FEW_ENDS as usize).max(holds);
                assert!(
                    got.len() <= few || capped.get_ref().looked.contains(&at),
                    "round {round}, row {rows}: {} fields, not looked at",
                    got.len()
                );
                holds = holds.max(got.len().max(4).next_power_of_two());
                rows += 1;
            }
            assert_eq!(
                capped.get_ref().delimiters,
                count(&input, d),
                "round {round}: the delimiters counted"
            );
        }
    }

    /// A record under the floor whose field ends would pass the 64 KB the
    /// reserve covers is looked at from where they could: 60,000 empty
    /// fields are asked room for their field ends' doublings to 128, 256 and
    /// 512 KB, which grew unlooked at and aborted at the heap limit. A
    /// record of 14 KB and two fields is counted, not looked at.
    #[test]
    fn a_record_of_many_fields_under_the_floor_is_looked_at() {
        let mut input = b"a,b\n1,2\n".to_vec();
        let wide = input.len() as u64;
        input.extend(std::iter::repeat_n(b',', 60_000));
        input.push(b'\n');
        let long = input.len() as u64;
        input.extend(std::iter::repeat_n(b'x', 14_000));
        input.extend_from_slice(b",y\n3,4\n");
        let mut rdr = csv::ReaderBuilder::new()
            .flexible(true)
            .from_reader(Capped::with_floors(
                Cursor::new(input),
                b',',
                4 << 10,
                64 << 10,
            ));
        let mut record = csv::StringRecord::new();
        let mut fields = Vec::new();
        while read_record(&mut rdr, &mut record).expect("read") {
            fields.push(record.len());
        }
        assert_eq!(fields, [2, 60_001, 2, 2]);
        let asked = |start: u64| -> Vec<u64> {
            rdr.get_ref()
                .asked
                .iter()
                .filter(|&&(at, _)| at == start)
                .map(|&(_, need)| need)
                .collect()
        };
        let slack = Capped::<Cursor<Vec<u8>>>::SLACK;
        for kb in [128, 256, 512] {
            assert!(
                asked(wide).contains(&((kb << 10) + slack)),
                "the field ends' doubling to {kb} KB was not asked for: {:?}",
                asked(wide)
            );
        }
        assert_eq!(asked(long), [0u64; 0]);
    }

    /// Records of as many fields as one the reader has read are not looked
    /// at: its field ends' buffer holds them. One of 10,000 is, and the
    /// thirty after it are not; one of 20,000 is again, and asked room for
    /// the doubling to 256 KB.
    #[test]
    fn records_of_as_many_fields_as_one_read_are_not_looked_at() {
        let row = |fields: usize| -> Vec<u8> {
            let mut row = vec![b'1'; 2 * fields];
            for (i, c) in row.iter_mut().enumerate() {
                if i % 2 == 1 {
                    *c = b',';
                }
            }
            *row.last_mut().expect("a field") = b'\n';
            row
        };
        let mut input = b"a,b\n1,2\n".to_vec();
        let mut starts = Vec::new();
        for _ in 0..31 {
            starts.push(input.len() as u64);
            input.extend(row(10_000));
        }
        let wider = input.len() as u64;
        input.extend(row(20_000));
        input.extend_from_slice(b"3,4\n");
        let mut rdr = csv::ReaderBuilder::new()
            .flexible(true)
            .from_reader(Capped::with_floors(
                Cursor::new(input),
                b',',
                4 << 10,
                64 << 10,
            ));
        let mut record = csv::StringRecord::new();
        let mut fields = Vec::new();
        while read_record(&mut rdr, &mut record).expect("read") {
            fields.push(record.len());
        }
        let mut want = vec![2];
        want.extend([10_000; 31]);
        want.extend([20_000, 2]);
        assert_eq!(fields, want);
        let capped = rdr.get_ref();
        let looked: Vec<u64> = capped
            .looked
            .iter()
            .copied()
            .filter(|&at| at >= starts[0])
            .collect();
        assert_eq!(looked, [starts[0], wider]);
        let slack = Capped::<Cursor<Vec<u8>>>::SLACK;
        assert!(
            capped.asked.contains(&(wider, (256 << 10) + slack)),
            "the field ends' doubling to 256 KB was not asked for: {:?}",
            capped.asked
        );
    }

    /// A record past the floor, over an input that cannot seek, is counted
    /// blind: never below what the reader writes.
    #[test]
    fn a_blind_scan_counts_no_less_than_the_reader_writes() {
        let mut rng = Rng(0xb11d);
        for _ in 0..200 {
            let mut input = {
                let len = 1 + rng.below(3000);
                text(&mut rng, len)
            };
            input.retain(|&c| c != b'\n' && c != b'\r');
            input.push(b'\n');
            let mut scan = Scan::new(b',');
            scan.blind(0);
            while scan.until_doubling(&input).is_some() {}
            let mut rdr = csv::ReaderBuilder::new()
                .has_headers(false)
                .flexible(true)
                .from_reader(&input[..]);
            let mut record = csv::ByteRecord::new();
            let mut most = (0, 0);
            while rdr.read_byte_record(&mut record).expect("read") {
                most.0 = most.0.max(record.as_slice().len() as u64);
                most.1 = most.1.max(record.len() as u64);
            }
            assert!(scan.cells >= most.0 && scan.ends + 1 >= most.1);
        }
    }

    /// The header is asked room for the copies the reader makes of it once it
    /// is read: two when the first `read_record` reads it (as bytes and as
    /// text: csv 1.4's `Reader::read_byte_record` and `set_headers_impl`), one
    /// when [`headers`] does. A 300 KB name's last doubling grows the cell
    /// buffer to 512 KB, and the room for it and its copies, cells and field
    /// ends, is asked at once; it is given back once the record is read.
    #[test]
    fn the_header_is_asked_room_for_the_reader_s_copies() {
        let mut input = b"id,".to_vec();
        input.extend(std::iter::repeat_n(b'n', 300_000));
        input.extend_from_slice(b"\n1,a\n2,b\n");
        let open = || {
            csv::ReaderBuilder::new().from_reader(Capped::with_floor(
                Cursor::new(input.clone()),
                b',',
                1024,
            ))
        };
        let last_header = |asked: &[(u64, u64)]| {
            asked
                .iter()
                .rev()
                .find(|&&(at, _)| at == 0)
                .map(|&(_, need)| need)
                .expect("room asked for the header")
        };
        let slack = Capped::<Cursor<Vec<u8>>>::SLACK;
        let grown = (512 << 10) + slack;
        // Two fields: the ends' first four.
        let copy = (512 << 10) + 4 * size_of::<usize>() as u64 + 2 * slack;

        let mut rdr = open();
        let mut record = csv::StringRecord::new();
        let mut rows = 0;
        while read_record(&mut rdr, &mut record).expect("read") {
            assert!(rdr.get_ref().held.is_none(), "room held past its record");
            rows += 1;
        }
        assert_eq!(rows, 2);
        assert_eq!(last_header(&rdr.get_ref().asked), grown + 2 * copy);

        let mut rdr = open();
        assert_eq!(headers(&mut rdr).expect("header").len(), 2);
        assert!(rdr.get_ref().held.is_none(), "room held past the header");
        assert_eq!(last_header(&rdr.get_ref().asked), grown + copy);
    }

    /// The room the header was last asked for covers the reader's copies of
    /// both its buffers at their final sizes, whichever doubled last: the
    /// copies come after the last ask, and that room is all that stands for
    /// them. A long name and then a few short ones double the cells last but
    /// the field ends after them; asked for the buffer that doubled, the
    /// last room was 0.8 MB against 2 MB of copies.
    #[test]
    fn the_header_s_last_room_covers_both_buffers_copies() {
        let wide: Vec<String> = (0..20_000).map(|i| format!("c{i}")).collect();
        let long = format!("id,{},{}", "n".repeat(600_000), wide[..20].join(","));
        for header in [long, wide.join(",")] {
            let cells = header.bytes().filter(|&c| c != b',').count() as u64;
            let ends = header.bytes().filter(|&c| c == b',').count() as u64 + 1;
            let buffers = cells.next_power_of_two().max(4)
                + ends.next_power_of_two().max(4) * size_of::<usize>() as u64;
            let mut input = header.into_bytes();
            input.extend_from_slice(b"\n1,a\n");
            let open = || {
                csv::ReaderBuilder::new()
                    .flexible(true)
                    .from_reader(Capped::with_floor(Cursor::new(input.clone()), b',', 1024))
            };
            let last = |rdr: &csv::Reader<Capped<Cursor<Vec<u8>>>>| {
                let asked = &rdr.get_ref().asked;
                asked
                    .iter()
                    .rev()
                    .find(|&&(at, _)| at == 0)
                    .expect("asked")
                    .1
            };
            let mut rdr = open();
            let mut record = csv::StringRecord::new();
            while read_record(&mut rdr, &mut record).expect("read") {}
            assert!(
                last(&rdr) >= 2 * buffers,
                "read_record: {} asked for {} of copies",
                last(&rdr),
                2 * buffers
            );
            let mut rdr = open();
            headers(&mut rdr).expect("header");
            assert!(
                last(&rdr) >= buffers,
                "headers: {} asked for {} of copies",
                last(&rdr),
                buffers
            );
        }
    }

    /// A header of short names is looked at from the header's floor: 9,000
    /// of them, 52 KB, grow its field ends to 128 KB, past what the reserve
    /// covers. A record after it, read into the buffers the header grew, is
    /// looked at only from the rest's.
    #[test]
    fn a_wide_header_is_looked_at_before_the_records_floor() {
        let names: Vec<String> = (0..9_000).map(|i| format!("c{i}")).collect();
        let mut input = names.join(",").into_bytes();
        input.push(b'\n');
        for _ in 0..3 {
            input.extend(std::iter::repeat_n(b"1,", 8_999).flatten());
            input.extend_from_slice(b"1\n");
        }
        let floors = (4 << 10, 64 << 10);
        let mut rdr = csv::ReaderBuilder::new().from_reader(Capped::with_floors(
            Cursor::new(input),
            b',',
            floors.0,
            floors.1,
        ));
        let mut record = csv::StringRecord::new();
        let mut rows = 0;
        while read_record(&mut rdr, &mut record).expect("read") {
            rows += 1;
        }
        assert_eq!(rows, 3);
        let asked = &rdr.get_ref().asked;
        assert!(
            asked.iter().all(|&(at, _)| at == 0),
            "a record was asked for"
        );
        let room = asked.iter().map(|&(_, need)| need).sum::<u64>();
        assert!(room > 0, "the header was not looked at");
        assert_eq!(rdr.get_ref().floor, floors.1);
    }
}
