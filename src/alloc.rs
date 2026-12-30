//! Allocations that can fail without taking the process with them.
//!
//! Rust's default allocator has no failure path. `Vec::with_capacity`, `vec![]`
//! and `Vec::reserve` all end in `handle_alloc_error`, which prints to stderr
//! from inside the allocator and calls `abort`. Every other port in this
//! repository answers a budget it cannot meet the same way it answers a missing
//! column — a line on stderr and exit 2:
//!
//! ```text
//! C     error: out of memory reading the parquet file
//! C++   error: std::bad_alloc
//! Zig   error: out of memory
//! ```
//!
//! This port aborted on signal 6 instead, and at fifty million rows of Parquet
//! that was the difference between a refusal and no answer at all: the three
//! that refuse still print a summary line and let the harness carry on to the
//! next port, and the one that aborts loses the run. Three threads racing into
//! `handle_alloc_error` also interleave their messages mid-word, so the one
//! line it did print was unreadable.
//!
//! So the allocations that scale with the input — one entry per row, per
//! distinct key, per uncompressed byte — go through the helpers here, which
//! return [`Error`] at the allocation that would have crossed the line. A
//! bounded allocation (a per-thread block, a header's list of names) does not
//! need them: routing it through here would only add noise. It can still be
//! the one that meets the ceiling, when another thread's checked allocation
//! got there first; the reserve below is for that.
//!
//! A column name is not bounded that way: it is a field of the header, as
//! long as the longest record the readers take, and the engines copy each
//! name several times (the resolved columns, the report's and the export's
//! headers). A 6 MB name aborted every engine at limits up to 128 MB until
//! those copies went through [`names`] and [`name`].
//!
//! The `what` label is not decoration. A refusal that names the structure is
//! the answer to *how much would be enough*, which is the question anyone
//! laddering `--memory-cap` is asking. `hash per row` and `the uncompressed
//! column` fail at very different budgets, and knowing which one hit the
//! ceiling is the difference between a number and a diagnosis.

use std::alloc::{GlobalAlloc, Layout, System};
use std::fmt::{self, Write as _};
use std::sync::Mutex;
use std::sync::atomic::{AtomicPtr, Ordering};

use crate::{Error, Result};

/// Room held back so that a refusal can always be written.
///
/// Formatting the refusal allocates, and so does everything between it and the
/// line on stderr. When the allocation that failed was megabytes that is no
/// problem -- it was never taken -- but the checked ones include a report row's
/// few dozen bytes, and when one of those fails the process is at its ceiling
/// to the byte: the message's own allocation failed after it and aborted from
/// inside the refusal.
///
/// Nor is the refusal the only small allocation at the ceiling. The two sides
/// are built on two threads, and while one grows a checked vector up to the
/// limit, the other can be making a bounded one -- a column's few dozen bytes
/// -- that no helper here checks. Measured on an ARM runner at a 4 MB heap
/// limit: 1 run in 1,200 aborted that way, "memory allocation of 96 bytes
/// failed", from the other side's setup while its own sweep was refused. So
/// the reserve is a few chunks, and [`crate::hugepages`]' allocator gives one
/// back and tries again whenever a small allocation fails while any are left;
/// [`refuse`] gives one back as well, for what follows its message: the
/// context the callers add and the line on stderr.
///
/// A chunk is larger than the C library's mmap threshold (128 KB in glibc and
/// musl), so it is a mapping of its own, and giving it back returns it to the
/// kernel, where any thread can have it. Chunks of 64 KB went back to the main
/// thread's heap, which a thread that had not allocated yet cannot use: its
/// first allocation maps a heap of its own, 132 KB, which the limit refused,
/// and it aborted on a few bytes ("memory allocation of 8 bytes failed",
/// Parquet against CSV in memory at a 30 MB limit, 200,000 rows a side).
const RESERVE_CHUNK: usize = 256 * 1024;
static RESERVE: [AtomicPtr<u8>; 4] = [const { AtomicPtr::new(std::ptr::null_mut()) }; 4];

fn chunk() -> Layout {
    Layout::from_size_align(RESERVE_CHUNK, 16).expect("a valid layout")
}

/// Sets aside the room a refusal is written into. `main` calls it first, and
/// `auto` again when it hands a pair `turbo` refused to another engine: the
/// refusal spent some of it, and the engine taking over may meet the limit
/// too. Only what is missing is asked for, so nothing held is given up.
pub fn hold_reserve() {
    {
        let mut held = MESSAGE_BUFFERS
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let missing = MESSAGES.saturating_sub(held.len());
        if held.try_reserve_exact(missing).is_ok() {
            while held.len() < MESSAGES {
                let mut s = String::new();
                if s.try_reserve_exact(MESSAGE).is_err() {
                    break;
                }
                held.push(s);
            }
        }
    }
    for slot in &RESERVE {
        if !slot.load(Ordering::Acquire).is_null() {
            continue;
        }
        // SAFETY: a non-zero size; the block is freed in `release_reserve`
        // with the same layout.
        let p = unsafe { System.alloc(chunk()) };
        if p.is_null() {
            break;
        }
        if let Some(spare) = fill(slot, p) {
            // SAFETY: `fill` hands back only `p`, allocated above with this
            // layout; another call filled the slot first, so it is held
            // nowhere.
            unsafe { System.dealloc(spare, chunk()) };
        }
    }
}

/// Whether all of the reserve is there, once what is missing was asked for;
/// without a heap limit, nothing has to be.
fn reserve_whole() -> bool {
    let whole = || RESERVE.iter().all(|s| !s.load(Ordering::Acquire).is_null());
    crate::memory::heap_limit().is_none() || whole() || {
        hold_reserve();
        whole()
    }
}

/// Puts `new` in `slot` if the slot is empty. When another call filled the
/// slot first, the slot keeps its block and `new` is handed back for the
/// caller to free. The block `compare_exchange` reports on failure is the one
/// the slot holds: freeing that one would leave the slot pointing at freed
/// memory, freed again by [`release_reserve`].
fn fill(slot: &AtomicPtr<u8>, new: *mut u8) -> Option<*mut u8> {
    slot.compare_exchange(
        std::ptr::null_mut(),
        new,
        Ordering::AcqRel,
        Ordering::Acquire,
    )
    .err()
    .map(|_held| new)
}

/// Gives one chunk of the reserve back to the allocator; whether there was
/// one. Lock-free: the global allocator calls it from inside a failed
/// allocation, on any thread.
pub fn release_reserve() -> bool {
    for slot in &RESERVE {
        let p = slot.swap(std::ptr::null_mut(), Ordering::AcqRel);
        if !p.is_null() {
            // SAFETY: allocated in `hold_reserve` with this layout, and the
            // swap made this the only holder.
            unsafe { System.dealloc(p, chunk()) };
            return true;
        }
    }
    false
}

/// Gives the run what the reserve has over half of itself, where the heap
/// limit leaves less than the whole of it takes. [`Small`] has it whole for a
/// stage of many small allocations; once those are made and what is left to
/// take is checked, a run that fits beside half of it need not be refused for
/// the rest. A reserve already down to half keeps that.
pub(crate) fn halve_reserve() {
    const WHOLE: usize = RESERVE_CHUNK * RESERVE.len();
    if crate::memory::headroom().is_some_and(|room| room < WHOLE as u64) {
        let there = |s: &&AtomicPtr<u8>| !s.load(Ordering::Acquire).is_null();
        for _ in RESERVE.len() / 2..RESERVE.iter().filter(there).count() {
            release_reserve();
        }
    }
}

/// Whether a failed allocation of `size` bytes is one the reserve is for:
/// small enough that a chunk covers it. A large one fails as it would have,
/// and the checked helpers here turn that into a refusal; spending the
/// reserve on it would leave none for the refusal's message.
///
/// The line is a quarter of a chunk: the chunks are as large as they are to
/// be mappings of their own, not to cover larger requests.
pub fn reserve_covers(size: usize) -> bool {
    size <= RESERVE_CHUNK / 4
}

/// The refusal itself: what was being sized, how big it was, and the heap
/// limit it met, if there is one.
///
/// Written without allocating. When the allocation that failed was a few
/// bytes, the process is at its ceiling to the byte, and the reserve may be
/// spent already: [`crate::hugepages`]' allocator gives a chunk back for each
/// small allocation that fails, and a run that keeps going near its limit
/// takes them all. Then formatting the message was the next allocation, and
/// the refusal aborted from inside itself ("memory allocation of 8 bytes
/// failed", exit 134: 24 of 36 runs of the 20,000-row pair with `-i
/// updated_at --json --export-dir` at `ulimit -d` 8-10.75 MB). So the message
/// and its hint are written into buffers set aside by [`hold_reserve`], and
/// once those are taken, into ones asked for with `try_reserve`; with neither,
/// the refusal says what it can without its figures.
pub(crate) fn refuse(what: &str, bytes: usize) -> Error {
    refuse_saying(what, bytes, "", "")
}

/// [`refuse`], with `after` said after the size and `or` after the hint's
/// "raise it": what the room was for, and another way out. Written into the
/// same buffers, so a caller with more to say does not format it again into
/// a string of its own at the limit.
pub(crate) fn refuse_saying(what: &str, bytes: usize, after: &str, or: &str) -> Error {
    release_reserve();
    let Some(mut message) = message_buffer() else {
        return Error::out_of_memory_static(
            "out of memory, with no room left to say what for: this process is at its heap \
             limit (a container limit or `ulimit -d`), or the machine's: raise it, or free some",
        );
    };
    let _ = write!(
        Bounded(&mut message),
        "out of memory: {what} needs {}{after}",
        Size(bytes)
    );
    // Without a buffer for it, the limit goes unsaid rather than the refusal.
    let mut hint = String::new();
    if let Some(h) = crate::memory::heap_limit()
        && let Some(room) = message_buffer()
    {
        hint = room;
        let _ = write!(
            Bounded(&mut hint),
            ", and this process may use {} (a container limit or `ulimit -d`): raise it{or}",
            crate::source::Human(h)
        );
    }
    Error::out_of_memory(message).with_hint(hint)
}

/// The refusal of a call that grew memory of its own and said only that it
/// could not: `read_to_end`, `fs::read` and the like ask with `try_reserve`
/// and, refused, return a bare [`std::io::ErrorKind::OutOfMemory`], which
/// reads "out of memory" and nothing else. What it was for is `what`; the
/// size is the call's to know and it does not say, so the limit and what to
/// do are said instead. Written into the same buffers as [`refuse`].
pub(crate) fn refuse_unsized(what: &str) -> Error {
    release_reserve();
    let Some(mut message) = message_buffer() else {
        return Error::out_of_memory_static(
            "out of memory, with no room left to say what for: this process is at its heap \
             limit (a container limit or `ulimit -d`), or the machine's: raise it, or free some",
        );
    };
    let _ = write!(Bounded(&mut message), "out of memory: {what}");
    let mut hint = String::new();
    if let Some(room) = message_buffer() {
        hint = room;
        let _ = match crate::memory::heap_limit() {
            Some(h) => write!(
                Bounded(&mut hint),
                ", and this process may use {} (a container limit or `ulimit -d`): raise it",
                crate::source::Human(h)
            ),
            None => write!(
                Bounded(&mut hint),
                ": the machine has no more to give; free some"
            ),
        };
    }
    Error::out_of_memory(message).with_hint(hint)
}

/// What [`refuse_unsized`] says of an input or output call's own growth.
pub(crate) const IO_GROWTH: &str = "a read or write needs more than this process has left";

/// Room for one line of a refusal: a structure's name, two sizes and what to
/// do. A longer one is cut short rather than grown.
const MESSAGE: usize = 192;

/// Message buffers set aside for [`refuse`], two a refusal under a limit. A
/// run refuses once or twice (each side's sweep, then `auto`'s second
/// engine), so room for eight is room to spare.
const MESSAGES: usize = 16;
static MESSAGE_BUFFERS: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// An empty string with room for [`MESSAGE`] bytes: one set aside, or a new
/// one if the allocator has room; `None` with neither.
fn message_buffer() -> Option<String> {
    let held = MESSAGE_BUFFERS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .pop();
    held.or_else(|| {
        let mut s = String::new();
        s.try_reserve_exact(MESSAGE).ok().map(|()| s)
    })
}

/// A `fmt::Write` into a string's spare capacity that never reallocates: what
/// does not fit is dropped, at a character boundary.
struct Bounded<'a>(&'a mut String);

impl fmt::Write for Bounded<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let room = self.0.capacity() - self.0.len();
        let mut end = s.len().min(room);
        while !s.is_char_boundary(end) {
            end -= 1;
        }
        self.0.push_str(&s[..end]);
        Ok(())
    }
}

/// A byte count at the unit that says something: `512 bytes`, `1 KB`, `32 MB`.
struct Size(usize);

impl fmt::Display for Size {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const MB: usize = 1024 * 1024;
        let bytes = self.0;
        if bytes >= MB {
            write!(f, "{} MB", bytes / MB)
        } else if bytes >= 1024 {
            write!(f, "{} KB", bytes / 1024)
        } else {
            write!(f, "{bytes} bytes")
        }
    }
}

/// `Vec::with_capacity(n)` that returns instead of aborting.
///
/// Exact, not amortised: these are sized from a row count that is already known,
/// and rounding up to the next power of two would be tens of megabytes of slack
/// at the sizes where the budget is tight.
pub fn sized<T>(n: usize, what: &str) -> Result<Vec<T>> {
    let mut v = Vec::new();
    grow(&mut v, n, what)?;
    Ok(v)
}

/// `vec![value; n]` that returns instead of aborting.
///
/// The fill is written rather than taken from the kernel, which is the same
/// choice [`crate::engine`]'s tables make deliberately: a fresh anonymous
/// mapping is one shared page of zeroes until something touches it, so a table
/// nothing reads before the inserts start would fault every page in under a
/// random probe.
pub fn filled<T: Clone>(value: T, n: usize, what: &str) -> Result<Vec<T>> {
    let mut v = sized(n, what)?;
    v.resize(n, value);
    Ok(v)
}

/// `vec.reserve_exact(extra)` that returns instead of aborting.
pub fn grow<T>(v: &mut Vec<T>, extra: usize, what: &str) -> Result<()> {
    if v.capacity() - v.len() >= extra {
        return Ok(());
    }
    let to = v.len().saturating_add(extra).saturating_mul(size_of::<T>());
    if crate::memory::beside_promises(to, || v.try_reserve_exact(extra).is_ok()) {
        Ok(())
    } else {
        Err(refuse(what, extra.saturating_mul(size_of::<T>())))
    }
}

/// Room for `extra` more entries in a vector that grows as it goes, amortised.
///
/// [`grow`] is exact, which is right when the final size is known and wrong
/// here: called once per block on a vector that is still being filled, an exact
/// reserve reallocates and copies on every call, so a column's worth of hits
/// would be quadratic. This asks for at least `extra` and lets the vector take
/// the usual doubling, so the checks are amortised to nothing.
///
/// Some callers take room once per value (a Parquet column's arena), so the
/// test for room left is inlined and the growth is not: with the growth's
/// weighing against promises in it, the whole is too big to inline, and a
/// call per value is a measurable share of decoding a plain Parquet page
/// (the perf gate's Parquet rows).
#[inline]
pub fn room<T>(v: &mut Vec<T>, extra: usize, what: &str) -> Result<()> {
    if v.capacity() - v.len() >= extra {
        return Ok(());
    }
    more_room(v, extra, what)
}

/// The bytes from which text grows by a quarter ([`text_room`]).
pub(crate) const BY_A_QUARTER: usize = 16 << 10;

/// Room for `extra` more bytes of text that a budget counts. Once there is
/// some it grows by a quarter, not to twice as much, so that what it takes
/// past itself while it is written out can be counted, and is little.
#[inline]
pub(crate) fn text_room(text: &mut Vec<u8>, extra: usize, what: &str) -> Result<()> {
    if text.len() < BY_A_QUARTER || text.capacity() - text.len() >= extra {
        return room(text, extra, what);
    }
    grow(text, extra.max(text.len() / 4), what)
}

/// [`room`]'s growth: the doubling, made beside what is promised.
#[cold]
#[inline(never)]
fn more_room<T>(v: &mut Vec<T>, extra: usize, what: &str) -> Result<()> {
    let to = v
        .len()
        .saturating_add(extra)
        .max(v.capacity().saturating_mul(2))
        .saturating_mul(size_of::<T>());
    if crate::memory::beside_promises(to, || v.try_reserve(extra).is_ok()) {
        Ok(())
    } else {
        Err(refuse(
            what,
            v.len().saturating_add(extra).saturating_mul(size_of::<T>()),
        ))
    }
}

/// Room for one more entry in a vector that never holds more than `most`.
///
/// [`room`] doubles, and a list the report cap bounds at `cap + 1` doubled
/// past its bound: the default cap's 50,001 picks took room for 65,536, and
/// that last doubling was the allocation that met the heap limit. This
/// doubles up to `most` and then grows to `most` exactly, so such a list is
/// never allocated past what it can hold. With `most` at `usize::MAX` it is
/// [`room`] for one entry.
#[cold]
#[inline(never)]
pub fn room_upto<T>(v: &mut Vec<T>, most: usize, what: &str) -> Result<()> {
    let len = v.len();
    // A few entries at least: a list that takes one row usually takes more.
    let want = len
        .saturating_mul(2)
        .max(16)
        .min(most)
        .max(len.saturating_add(1));
    let to = want.saturating_mul(size_of::<T>());
    if crate::memory::beside_promises(to, || v.try_reserve_exact(want - len).is_ok()) {
        Ok(())
    } else {
        Err(refuse(what, to))
    }
}

/// `vec.push(value)` for a vector that never holds more than `most`, grown by
/// [`room_upto`]: returns instead of aborting, and never has room past `most`.
#[inline]
pub fn push_upto<T>(v: &mut Vec<T>, value: T, most: usize, what: &str) -> Result<()> {
    if v.len() == v.capacity() {
        room_upto(v, most, what)?;
    }
    v.push(value);
    Ok(())
}

/// [`room`] for a hash map: space for `extra` more entries, amortised.
pub fn map_room<K, V, S>(
    m: &mut std::collections::HashMap<K, V, S>,
    extra: usize,
    what: &str,
) -> Result<()>
where
    K: Eq + std::hash::Hash,
    S: std::hash::BuildHasher,
{
    if m.capacity() - m.len() >= extra {
        return Ok(());
    }
    let to = m
        .len()
        .saturating_add(extra)
        .saturating_mul(size_of::<(K, V)>());
    if crate::memory::beside_promises(to, || m.try_reserve(extra).is_ok()) {
        Ok(())
    } else {
        Err(refuse(what, to))
    }
}

/// `vec.push(value)` that returns instead of aborting.
///
/// The check is the one `push` already makes; what changes is what happens when
/// it says the vector is full. It sits in the sweep's per-row loop, which is the
/// hottest loop in the port, and costs nothing measurable there: a compare
/// against a value already in a register, taken once per doubling.
#[inline]
pub fn push<T>(v: &mut Vec<T>, value: T, what: &str) -> Result<()> {
    if v.len() == v.capacity() {
        room(v, 1, what)?;
    }
    v.push(value);
    Ok(())
}

/// What a refused list of a side's files says it was for: a directory, a glob
/// or a Delta table is a name and a path or two for each.
pub(crate) const FILES: &str = "the list of the files";

/// Room for `n` values, or `None` with nothing said and the reserve kept, for a
/// caller that can wait or do without: [`refuse`] gives the reserve up.
pub(crate) fn tried<T>(n: usize) -> Option<Vec<T>> {
    let mut room = Vec::new();
    let bytes = n.saturating_mul(size_of::<T>());
    crate::memory::beside_promises(bytes, || room.try_reserve_exact(n).is_ok()).then_some(room)
}

/// Whether `bytes` are to be had: asked for, and given back.
fn there(bytes: usize) -> bool {
    // An allocation nothing looks at may be compiled away.
    std::hint::black_box(&tried::<u8>(bytes)).is_some()
}

/// Refuses `what` where `bytes` are not to be had for it now, before the work
/// it takes to have something to put there.
#[cfg_attr(not(feature = "cloud"), allow(dead_code))]
pub(crate) fn probe(bytes: usize, what: &str) -> Result<()> {
    if there(bytes) {
        Ok(())
    } else {
        Err(refuse(what, bytes))
    }
}

/// What an allocation of `bytes` takes: its length rounded up, and a few words
/// of the C library's beside it.
pub(crate) fn block(bytes: usize) -> usize {
    bytes.next_multiple_of(16).saturating_add(16)
}

/// Room for small allocations that add up, asked for a block at a time.
///
/// A list of files is a few short strings a file. Checked one by one, each
/// would meet the limit as an unchecked one does, by spending the reserve, and
/// the next allocation that is not checked would find it gone and abort. A
/// block is too large for the reserve: where there is none to be had the list
/// is refused with the reserve whole, and where there is, it is given back for
/// the strings to be made in.
pub(crate) struct Small {
    what: &'static str,
    taken: usize,
    left: usize,
}

impl Small {
    pub(crate) const BLOCK: usize = 256 << 10;

    pub(crate) fn new(what: &'static str) -> Small {
        Small {
            what,
            taken: 0,
            left: 0,
        }
    }

    /// A block asked for again, before work that makes and drops small
    /// allocations of its own: what was taken since the last one may be gone.
    pub(crate) fn renew(&mut self) -> Result<()> {
        self.left = 0;
        self.take(0)
    }

    /// Room for `bytes` that code outside this crate is about to take, in
    /// allocations nothing checks.
    #[cfg_attr(not(feature = "cloud"), allow(dead_code))]
    pub(crate) fn ahead(&mut self, bytes: usize) -> Result<()> {
        self.left = 0;
        self.block(bytes.max(Self::BLOCK), bytes)
    }

    /// Room for an allocation of `bytes`, about to be made.
    pub(crate) fn take(&mut self, bytes: usize) -> Result<()> {
        let bytes = block(bytes);
        self.taken = self.taken.saturating_add(bytes);
        if self.left < bytes {
            self.block(bytes.max(Self::BLOCK), 0)?;
        }
        self.left -= bytes;
        Ok(())
    }

    /// Asks for a block of `block` bytes. A refusal says what was taken, and
    /// `more`.
    fn block(&mut self, block: usize, more: usize) -> Result<()> {
        let there = there(block);
        // What an allocation did spend of the reserve is put back first:
        // the other side's buffers can take the room it gives back, and a
        // chunk lost now and then is all of it in a few thousand files.
        if !there || !reserve_whole() {
            return Err(refuse(self.what, self.taken.saturating_add(more)));
        }
        self.left = block;
        Ok(())
    }
}

/// `s.to_string()` that returns instead of aborting.
///
/// A `String` is a `Vec<u8>` that has been checked for UTF-8, and
/// `String::from_utf8` takes the vector's allocation rather than copying it --
/// so a string built this way costs exactly what `to_string` costs and can
/// still refuse. That is what makes the report path checkable without changing
/// [`crate::contract::Val`], which is `Option<String>` and shared with every
/// other engine.
///
/// One of these per cell sounds like a lot of checking. It is the check `Vec`
/// already performs; what changes is that a failure returns here instead of
/// printing from inside the allocator and calling `abort`.
pub fn string(s: &str, what: &str) -> Result<String> {
    let mut v: Vec<u8> = sized(s.len(), what)?;
    v.extend_from_slice(s.as_bytes());
    // `v` was filled from a `&str`, so it is UTF-8 by construction.
    Ok(String::from_utf8(v).unwrap_or_default())
}

/// What a refused copy of a column name says it was for.
pub const COLUMN_NAME: &str = "a column name";

/// A copy of one column name, checked: [`string`] with the label every name
/// copy refuses with.
pub fn name(s: &str) -> Result<String> {
    string(s, COLUMN_NAME)
}

/// What a refused list or lookup of a header's columns says it was for: an
/// entry per column, which a header of hundreds of thousands of columns makes
/// megabytes (600,000 names: 14 MB of list alone, doubled to 25 MB as it
/// grew).
pub const COLUMN_NAMES: &str = "the list of column names";

/// What a refused tally of the columns says it was for: three counts a
/// column, in each part of a join and once in its total.
pub const COLUMN_TALLIES: &str = "the tallies per column";

/// What a refused lookup of a header's columns by name says it was for.
pub const COLUMN_LOOKUP: &str = "a lookup of the columns by name";

/// Copies of column names in a list, each checked. Called once per header
/// and per copy, never per row, so the checks cost what the clones did.
pub fn names<'a, S, I>(list: I) -> Result<Vec<String>>
where
    S: AsRef<str> + ?Sized + 'a,
    I: IntoIterator<Item = &'a S>,
    I::IntoIter: Clone,
{
    names_with(&[], list, &[""])
}

/// [`names`] after copies of `first`, with each name copied once for each of
/// `suffixes` (the export's `price (A)` and `price (B)`).
///
/// The copies are weighed together against promised room, as one allocation
/// of their sum ([`crate::memory::beside_promises`]). Each name alone is a
/// few bytes, below what is weighed, and a header's worth of them is not:
/// `native` copies the compared names as the other side's reader grows a
/// record under a promise, and 100,000 names took the room promised to it
/// ("memory allocation of 131072 bytes failed" at a 32 MB limit). The
/// refusal is the whole copy's too: the name it stopped at is a few bytes,
/// and "a column name needs 7 bytes" says nothing of what would be enough.
pub fn names_with<'a, S, I>(first: &[String], list: I, suffixes: &[&str]) -> Result<Vec<String>>
where
    S: AsRef<str> + ?Sized + 'a,
    I: IntoIterator<Item = &'a S>,
    I::IntoIter: Clone,
{
    let list = list.into_iter();
    let count = first
        .len()
        .saturating_add(list.size_hint().0.saturating_mul(suffixes.len()));
    let need = first
        .iter()
        .fold(count.saturating_mul(size_of::<String>()), |n, s| {
            n.saturating_add(block(s.len()))
        });
    let need = list.clone().fold(need, |n, s| {
        suffixes.iter().fold(n, |n, x| {
            n.saturating_add(block(s.as_ref().len().saturating_add(x.len())))
        })
    });
    let mut out: Vec<String> = Vec::new();
    let copy = |out: &mut Vec<String>, parts: [&str; 2]| -> bool {
        let mut copy = String::new();
        if copy
            .try_reserve_exact(parts[0].len() + parts[1].len())
            .is_err()
            || (out.len() == out.capacity() && out.try_reserve(1).is_err())
        {
            return false;
        }
        copy.push_str(parts[0]);
        copy.push_str(parts[1]);
        out.push(copy);
        true
    };
    let copied = crate::memory::beside_promises(need, || {
        out.try_reserve_exact(count).is_ok()
            && first.iter().all(|s| copy(&mut out, [s, ""]))
            && list
                .into_iter()
                .all(|s| suffixes.iter().all(|x| copy(&mut out, [s.as_ref(), x])))
    });
    if copied {
        return Ok(out);
    }
    // Given back before the refusal is written, which needs room of its own.
    drop(out);
    Err(refuse(COLUMN_NAMES, need))
}

/// The columns' tallies, `changed[i]`, `blanked[i]` and `filled[i]` under a
/// copy of `compared[i]`: the names copied as [`names`] copies them, so a
/// header's worth is weighed and refused as a whole.
pub fn tallies(
    compared: &[String],
    changed: &[i64],
    blanked: &[i64],
    filled: &[i64],
) -> Result<Vec<crate::contract::ColumnStat>> {
    let names = names(compared)?;
    let mut out = sized(names.len(), COLUMN_TALLIES)?;
    for (i, name) in names.into_iter().enumerate() {
        out.push(crate::contract::ColumnStat {
            name,
            changed: changed[i],
            blanked: blanked[i],
            filled: filled[i],
        });
    }
    Ok(out)
}

/// A set of `list`, each entry asked room for with a check: a set of a
/// header's names is a few dozen bytes a column, megabytes for a wide one.
/// Sized once from what `list` says it holds, then grown as it is filled,
/// amortised, so a filtered list costs no more than an exact one.
pub fn set_of<T: Eq + std::hash::Hash>(
    list: impl IntoIterator<Item = T>,
    what: &str,
) -> Result<std::collections::HashSet<T>> {
    let list = list.into_iter();
    let mut set = std::collections::HashSet::new();
    set_room(&mut set, list.size_hint().0, what)?;
    for item in list {
        set_room(&mut set, 1, what)?;
        set.insert(item);
    }
    Ok(set)
}

/// [`map_room`] for a set.
pub fn set_room<T: Eq + std::hash::Hash, S: std::hash::BuildHasher>(
    s: &mut std::collections::HashSet<T, S>,
    extra: usize,
    what: &str,
) -> Result<()> {
    if s.capacity() - s.len() >= extra {
        return Ok(());
    }
    // A table's entries and a control byte for each, as `map_room` weighs
    // them without the byte: near enough to keep out of promised room.
    let to = s
        .len()
        .saturating_add(extra)
        .saturating_mul(size_of::<T>() + 1);
    if crate::memory::beside_promises(to, || s.try_reserve(extra).is_ok()) {
        Ok(())
    } else {
        Err(refuse(what, to))
    }
}

/// A column's tally under a checked copy of its name ([`name`]).
pub fn column_stat(
    name: &str,
    changed: i64,
    blanked: i64,
    filled: i64,
) -> Result<crate::contract::ColumnStat> {
    Ok(crate::contract::ColumnStat {
        name: self::name(name)?,
        changed,
        blanked,
        filled,
    })
}

/// Copies of the columns' tallies, the names copied as [`names`] copies
/// them.
pub fn column_stats(
    list: &[crate::contract::ColumnStat],
) -> Result<Vec<crate::contract::ColumnStat>> {
    let names = names(list.iter().map(|c| &c.name))?;
    let mut out = sized(list.len(), COLUMN_TALLIES)?;
    for (c, name) in list.iter().zip(names) {
        out.push(crate::contract::ColumnStat { name, ..*c });
    }
    Ok(out)
}

/// [`string`] for a value that may be absent.
pub fn val(v: Option<&str>, what: &str) -> Result<crate::contract::Val> {
    match v {
        None => Ok(None),
        Some(s) => Ok(Some(string(s, what)?)),
    }
}

/// The order a stable sort of `rows` by `cmp` puts them in, as their indices.
///
/// `sort_by` is a merge sort with a scratch copy of what it sorts, allocated
/// with no failure path: for a report's 50,001 removed rows of 20 columns
/// that was 1.2 MB, and once the values were checked it was the allocation
/// that met the heap limit ("memory allocation of 1200024 bytes failed").
/// An unstable sort works in place, and with the index as the last key no
/// two entries are equal, so its order is the stable one. The indices are
/// the one allocation, and a checked one.
pub fn stable_order<T>(
    rows: &[T],
    what: &str,
    cmp: impl Fn(&T, &T) -> std::cmp::Ordering,
) -> Result<Vec<u32>> {
    let mut order: Vec<u32> = sized(rows.len(), what)?;
    order.extend(0..rows.len() as u32);
    order.sort_unstable_by(|&i, &j| cmp(&rows[i as usize], &rows[j as usize]).then(i.cmp(&j)));
    Ok(order)
}

/// [`grow`] as a method, for the sites that read better that way.
pub trait TryGrow {
    /// Room for `extra` more entries, or a refusal naming `what`.
    fn try_grow(&mut self, extra: usize, what: &str) -> Result<()>;
}

impl<T> TryGrow for Vec<T> {
    fn try_grow(&mut self, extra: usize, what: &str) -> Result<()> {
        grow(self, extra, what)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sized_gives_at_least_what_was_asked() {
        let v: Vec<u64> = sized(1000, "test").unwrap();
        assert!(v.capacity() >= 1000);
        assert_eq!(v.len(), 0);
    }

    #[test]
    fn filled_writes_the_value() {
        let v = filled(7u32, 4, "test").unwrap();
        assert_eq!(v, vec![7, 7, 7, 7]);
    }

    #[test]
    fn grow_is_additive() {
        let mut v: Vec<u8> = vec![1, 2, 3];
        v.try_grow(100, "test").unwrap();
        assert!(v.capacity() >= 103);
        assert_eq!(v.len(), 3);
    }

    /// An allocation no machine can serve refuses rather than aborting. This is
    /// the whole point of the module: on the old code the process died here.
    #[test]
    #[cfg_attr(
        miri,
        ignore = "Miri stops at an allocation this large instead of failing it"
    )]
    fn an_impossible_size_refuses() {
        let huge = usize::MAX / 16;
        let e = sized::<u64>(huge, "hash per row").unwrap_err();
        let m = e.to_string();
        assert!(m.starts_with("out of memory: hash per row needs "), "{m}");
    }

    #[test]
    fn the_size_is_in_bytes_not_entries() {
        // A count that fits on its own and does not fit once multiplied by the
        // element size, so `try_reserve` must report `CapacityOverflow` rather
        // than ask the allocator. Asking the allocator is what the first version
        // of this test did -- 32 TB of `u64`, which Linux refuses and macOS
        // cheerfully overcommits, so it passed here and failed on the platform
        // matrix.
        let n = (isize::MAX as usize) / 4;
        let e = sized::<u64>(n, "pairs").unwrap_err();
        let m = e.to_string();
        assert!(m.starts_with("out of memory: pairs needs "), "{m}");
        // n entries would be ~2 EB of u64; the count alone is a quarter of that.
        let mb: usize = m
            .rsplit(' ')
            .nth(1)
            .and_then(|d| d.parse().ok())
            .unwrap_or(0);
        assert_eq!(mb, n.saturating_mul(8) / (1024 * 1024), "{m}");
    }

    #[test]
    fn sizes_are_rendered_at_the_unit_that_says_something() {
        assert_eq!(Size(512).to_string(), "512 bytes");
        assert_eq!(Size(1024).to_string(), "1 KB");
        assert_eq!(Size(1024 * 1024).to_string(), "1 MB");
        assert_eq!(Size(33_554_432).to_string(), "32 MB");
    }

    #[test]
    fn an_io_call_s_bare_refusal_says_what_ran_out_and_what_to_do() {
        // What `read_to_end` returns when its buffer cannot grow.
        let bare = std::io::Error::from(std::io::ErrorKind::OutOfMemory);
        assert_eq!(bare.to_string(), "out of memory");
        let e = Error::from(bare);
        assert!(e.is_out_of_memory(), "{e:?}");
        assert_eq!(
            e.to_string(),
            "out of memory: a read or write needs more than this process has left: the machine \
             has no more to give; free some"
        );
        let other = Error::from(std::io::Error::from(std::io::ErrorKind::NotFound));
        assert!(!other.is_out_of_memory());
        assert_eq!(other.to_string(), "entity not found");
    }

    #[test]
    fn a_refusal_names_the_structure_and_its_size() {
        let e = refuse("the key index", 33_554_432);
        assert_eq!(e.to_string(), "out of memory: the key index needs 32 MB");
    }

    #[test]
    fn a_refusal_says_what_the_room_was_for_in_its_own_buffer() {
        let e = refuse_saying("a block", 2048, " to read ahead", ", or read in turn");
        let m = e.to_string();
        assert!(
            m.starts_with("out of memory: a block needs 2 KB to read ahead"),
            "{m}"
        );
        // The hint is said only under a heap limit, with what else to do.
        if crate::memory::heap_limit().is_some() {
            assert!(m.ends_with("raise it, or read in turn"), "{m}");
        }
    }

    #[test]
    fn a_message_is_cut_short_rather_than_grown() {
        let mut s = String::with_capacity(8);
        let cap = s.capacity();
        // "é" is two bytes, so a cut at the capacity would split it.
        let _ = Bounded(&mut s).write_str("abcdefgé and more");
        assert_eq!(s.capacity(), cap);
        assert!(s.len() <= cap, "{s:?}");
        assert!("abcdefgé and more".starts_with(s.as_str()), "{s:?}");
    }

    #[test]
    fn a_slot_another_call_filled_keeps_its_block() {
        let mut held = 0u8;
        let mut offered = 0u8;
        let (held, offered) = (&raw mut held, &raw mut offered);
        let slot = AtomicPtr::new(held);
        assert_eq!(fill(&slot, offered), Some(offered), "the spare to free");
        assert_eq!(slot.load(Ordering::Acquire), held);

        let empty = AtomicPtr::new(std::ptr::null_mut());
        assert_eq!(fill(&empty, offered), None);
        assert_eq!(empty.load(Ordering::Acquire), offered);
    }

    /// Calls racing on the reserve's slots, as `hold_reserve` would be if
    /// threads called it at once. Each block must end up held by one slot or
    /// freed, once: a block freed while a slot still holds it is freed again by
    /// `release_reserve`, and a block nobody holds leaks. Miri reports either,
    /// and its scheduler interleaves the calls between a slot's load and its
    /// `compare_exchange`; natively a double free aborts when the race is met.
    #[test]
    fn calls_racing_on_the_reserve_free_each_block_once() {
        let rounds = if cfg!(miri) { 12 } else { 200 };
        for _ in 0..rounds {
            std::thread::scope(|s| {
                for _ in 0..3 {
                    s.spawn(hold_reserve);
                }
            });
            while release_reserve() {}
        }
        hold_reserve();
    }

    #[test]
    fn a_refusal_reads_the_same_with_the_set_aside_buffers_spent() {
        hold_reserve();
        for _ in 0..MESSAGES + 4 {
            let e = refuse("the key index", 33_554_432);
            assert!(
                e.to_string()
                    .starts_with("out of memory: the key index needs 32 MB"),
                "{e}"
            );
        }
    }

    #[test]
    fn push_appends_and_grows() {
        let mut v: Vec<u32> = Vec::new();
        for i in 0..1000 {
            push(&mut v, i, "test").unwrap();
        }
        assert_eq!(v.len(), 1000);
        assert_eq!(v[999], 999);
    }

    #[test]
    fn room_is_amortised_not_exact() {
        // The point of `room` over `grow`: filling one entry at a time must not
        // reallocate every time, or a column's worth of hits is quadratic.
        let mut v: Vec<u64> = Vec::new();
        let mut reallocs = 0;
        let mut cap = v.capacity();
        for i in 0..10_000u64 {
            room(&mut v, 1, "test").unwrap();
            v.push(i);
            if v.capacity() != cap {
                cap = v.capacity();
                reallocs += 1;
            }
        }
        assert!(reallocs < 32, "{reallocs} reallocations for 10k pushes");
    }

    #[test]
    fn overflowing_the_byte_count_still_refuses() {
        // usize::MAX entries of 8 bytes overflows the multiplication; the
        // saturating form keeps it a refusal rather than a panic in debug.
        let e = sized::<u64>(usize::MAX, "pairs").unwrap_err();
        assert!(
            e.to_string().starts_with("out of memory: pairs needs "),
            "{e}"
        );
    }

    /// The order without the stable sort's scratch is the stable sort's:
    /// rows with many ties (every key repeats eight to sixty times), already
    /// in order, in reverse, and of every length up to past a small sort's.
    #[test]
    fn the_order_without_scratch_is_the_stable_sort_s() {
        let mut seed = 7u64;
        let mut next = || {
            seed = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (seed >> 33) as u32
        };
        let mut cases: Vec<Vec<(u32, u32)>> = Vec::new();
        // Miri interprets every step, and the sort is std's: the long cases
        // add no unsafe of this crate's under it, only the 45 minutes the
        // night's run is allowed.
        let lens: &[u32] = if cfg!(miri) {
            &[0, 1, 2, 3, 17, 20, 21, 64, 65, 300]
        } else {
            &[0, 1, 2, 3, 17, 20, 21, 64, 65, 300, 4096, 50_001]
        };
        for &n in lens {
            for distinct in [1, 8, n.max(1)] {
                cases.push((0..n).map(|i| (next() % distinct, i)).collect());
            }
            cases.push((0..n).map(|i| (i / 3, i)).collect());
            cases.push((0..n).map(|i| (u32::MAX - i / 5, i)).collect());
        }
        for rows in cases {
            // The second field is the row's place: equal keys must keep it.
            let cmp = |x: &(u32, u32), y: &(u32, u32)| x.0.cmp(&y.0);
            let mut want = rows.clone();
            want.sort_by(cmp);
            let order = stable_order(&rows, "rows", cmp).unwrap();
            let by_order: Vec<_> = order.iter().map(|&i| rows[i as usize]).collect();
            assert_eq!(by_order, want, "{} rows", rows.len());
        }
    }
}
