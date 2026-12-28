//! How much memory a comparison can count on: the machine's, or the
//! container's when it runs inside one.
//!
//! The text engine has two ways to join. When both files fit in memory it
//! reads each one twice -- once to index it, once to compare -- and the second
//! read is served from the page cache. When they do not fit, that second read
//! goes back to the disk, and joining A's rows while its sweep still has them
//! is the faster plan. Which side of the line a pair falls on depends on the
//! machine it runs on, so the line is drawn from what that machine reports
//! rather than from a constant.

use crate::options::Engine;

/// What [`probe`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Memory {
    /// Physical memory, or the container's limit when that is lower.
    pub limit: u64,
    /// What the kernel says can be had now without swapping -- free memory
    /// plus the cache it would reclaim -- within the container's limit.
    pub available: u64,
}

/// The input size, in bytes, past which a pair is joined inside A's sweep.
///
/// The in-memory plan needs both files resident through its second read,
/// plus its indexes -- a fifth of the input on narrow rows, which is the
/// floor measured at 10M rows (701 MB for a 3.5 GB pair). Half of what is
/// available leaves room for both and for the rest of the machine. On an idle
/// 16 GB host that is about 7.5 GB, next to the 8 GB the line was hard-coded
/// at, which was measured on hosts of that size; on 64 GB it is 30, and in a
/// container limited to 2 GB it is 1.
///
/// Where page cache ends is the machine's to say, so a stated budget
/// ([`crate::Options::memory`], `COMPARA_MEMORY`) does not move the line: it
/// bounds what the process holds, not what the kernel caches, and the join
/// inside the sweep holds more than the one after it, never less: on the
/// 200,000-row pair at four threads with a report, 27-37 MB against 21-22.
/// Where nothing can be read, 16 GB is assumed.
pub fn streaming_threshold() -> u64 {
    machine_free() / 2
}

/// What a comparison may count on: the budget it was given, `COMPARA_MEMORY`,
/// or what the machine has free without swapping, in that order; 16 GB where
/// nothing can be read.
pub fn available(budget: Option<u64>) -> u64 {
    stated(budget).unwrap_or_else(machine_free)
}

/// What the machine or its container has free without swapping, whatever
/// budget was stated; 16 GB where nothing can be read.
pub fn machine_free() -> u64 {
    probe()
        .map(|m| m.available.min(m.limit))
        .unwrap_or(16 << 30)
}

/// The budget someone set, by `--memory` or `COMPARA_MEMORY`, as distinct from
/// one the probe found. A stated budget is a limit to keep to; a probed one is
/// only a guide to planning.
pub fn stated(budget: Option<u64>) -> Option<u64> {
    budget.or_else(from_env)
}

fn from_env() -> Option<u64> {
    parse_size(&std::env::var("COMPARA_MEMORY").ok()?)
}

/// `"4G"`, `"512M"`, `"2048"` (bytes). Case-insensitive; an optional trailing
/// `B` or `iB` is accepted.
pub fn parse_size(s: &str) -> Option<u64> {
    let s = s.trim();
    let lower = s.to_ascii_lowercase();
    let lower = lower
        .strip_suffix("ib")
        .or_else(|| lower.strip_suffix('b'))
        .unwrap_or(&lower);
    let (digits, shift) = match lower.chars().last()? {
        'k' => (&lower[..lower.len() - 1], 10),
        'm' => (&lower[..lower.len() - 1], 20),
        'g' => (&lower[..lower.len() - 1], 30),
        't' => (&lower[..lower.len() - 1], 40),
        _ => (lower, 0),
    };
    let n: u64 = digits.trim().parse().ok()?;
    n.checked_mul(1u64 << shift).filter(|&n| n > 0)
}

/// Reads the machine's memory, and the container's limit if there is one.
/// `None` where the platform gives no answer.
pub fn probe() -> Option<Memory> {
    let mut m = os::probe()?;
    if let Some(limit) = cgroup_limit() {
        m.limit = m.limit.min(limit);
        m.available = m.available.min(limit);
    }
    Some(m)
}

/// What [`contain`] set, for whoever asks why a run was refused.
static CONTAINED: std::sync::OnceLock<Option<u64>> = std::sync::OnceLock::new();

/// Inside a container -- a cgroup with a memory limit -- keeps this process's
/// heap under that limit, so that running out of memory is an allocation the
/// comparison refuses rather than the kernel's OOM kill.
///
/// The difference is what the caller sees. An OOM kill ends the process with
/// no word at all, exit 137, and a Kubernetes Job records `OOMKilled` and
/// retries it into the same wall. A refused allocation is a line saying what
/// needed how much (exit 2), and under `--engine auto` a CSV pair that does
/// not fit is compared by the engine that spills to disk instead. What turns
/// one into the other is `RLIMIT_DATA`: since Linux 4.7 it covers the heap
/// and private anonymous mappings -- every index and buffer here -- and not
/// the mapped input files, which are page cache the kernel can always take
/// back. So the limit is the cgroup's, less a margin for the stacks, the
/// page tables and the kernel's own accounting: a sixteenth, and at least
/// 64 MB (a quarter, under a limit too small for that).
///
/// Called first thing by the binary. A limit already lower is kept, and
/// `COMPARA_CONTAIN=0` leaves everything alone. Returns the limit set.
pub fn contain() -> Option<u64> {
    *CONTAINED.get_or_init(|| {
        if std::env::var("COMPARA_CONTAIN").is_ok_and(|v| v.trim() == "0") {
            return None;
        }
        let limit = cgroup_limit()?;
        // A sixteenth, and at least 64 MB -- or a quarter, in a container
        // too small for that.
        let margin = (limit / 16).max((64u64 << 20).min(limit / 4));
        let cap = limit.checked_sub(margin)?;
        rlimit::cap_data(cap)
    })
}

/// The heap limit [`contain`] set, if it set one.
pub fn contained() -> Option<u64> {
    CONTAINED.get().copied().flatten()
}

/// What one input may hold in an in-memory file: a quarter of what is free,
/// since both sides expand at once and the engines need the rest; inside a
/// container, no more than a sixth of the heap limit, which [`hold`] then
/// takes it out of.
pub fn in_memory_budget() -> u64 {
    let free = available(None) / 4;
    contained().map_or(free, |cap| free.min(cap / 6))
}

/// Takes `bytes` an in-memory file holds off the heap limit [`contain`] set:
/// the kernel counts that file against the container like the heap, and
/// unlike a temporary file's pages it cannot be reclaimed, so heap and files
/// together stay under the limit and running out is still a refusal.
pub fn hold(bytes: u64) {
    static ONE_AT_A_TIME: std::sync::Mutex<()> = std::sync::Mutex::new(());
    if contained().is_none() {
        return;
    }
    let _turn = ONE_AT_A_TIME.lock();
    if let Some(now) = rlimit::data() {
        rlimit::cap_data(now.saturating_sub(bytes));
    }
}

/// The heap this process may have: its data limit (`ulimit -d`, or the one
/// [`contain`] set from a container's), if it has one.
pub fn heap_limit() -> Option<u64> {
    rlimit::data()
}

/// How many files this process may hold open at once (`ulimit -n`), if the
/// platform says.
pub fn open_files_limit() -> Option<u64> {
    rlimit::open_files()
}

/// What [`heap_limit`] is measured against: this process's private writable
/// mappings -- heap, buffers, thread stacks -- in bytes, as the kernel counts
/// them (`VmData`). `None` where that cannot be read.
///
/// Read while none of this process's large blocks is being reallocated, and
/// none starts until it is read ([`moving`]): a block the C library maps on
/// its own grows with `mremap`, and where the kernel moves it, it counts the
/// new mapping before it unmaps the old one (Linux 6.18, `move_vma`), while
/// `/proc` reads the count with no lock. A reading in that moment holds the
/// block twice, a state the limit never checks (it checks the growth alone),
/// and a check that took it refused room the process had: a promise of 4 MB
/// under a limit 8 MB above a 32 MB block another thread moved over and over
/// was refused in about one check in 27 (`tests/moves.rs`). The C library's
/// own reallocations do not pass through here and are not waited for.
///
/// A reallocation already under way is waited for up to [`MOVE_WAIT`]; past
/// it the count is read as it is, as it was before. One that waits for the
/// readings under way goes before this reading, which holds off for it up to
/// [`TURN_WAIT`].
pub fn data_in_use() -> Option<u64> {
    if !MOVES_COUNTED {
        return rlimit::data_in_use();
    }
    let _read = reading();
    rlimit::data_in_use()
}

/// Starts a reading of [`data_in_use`]: lets the reallocations that wait for
/// one go first, then waits for those under way.
fn reading() -> Read {
    // Before the reading is announced, so that what waits for readings to end
    // is not kept waiting by this one. It decides who goes first and nothing
    // else: a reallocation missed here, or not waited for any longer, is seen
    // below or sees this reading, as any other.
    wait_while(&WAITING, TURN_WAIT);
    // Announced before looking for reallocations under way, and a
    // reallocation counts itself before looking for readings (SeqCst, both
    // sides): of a reading and a reallocation that start at once, at least
    // one sees the other. A reallocation that sees a reading waits for it;
    // one this reading sees under way is waited for here.
    READING.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let read = Read;
    wait_while(&MOVING, MOVE_WAIT);
    read
}

/// How long a reading waits for the reallocations under way to end, and a
/// reallocation for the readings under way ([`data_in_use`], [`moving`]).
/// Either is a system call or a copy, microseconds; this is for a thread the
/// scheduler stopped inside one on a busy machine, which waits its turn
/// behind every thread queued on its core, a few milliseconds each. At 5 ms,
/// with three busy threads a core, a few checks in 100,000 of
/// `tests/moves.rs` still read a block twice.
const MOVE_WAIT: std::time::Duration = std::time::Duration::from_millis(100);

/// How long a reading holds off for the reallocations that wait for readings
/// to end ([`WAITING`]). One that waits looks again as soon as it runs, so
/// this too is for a thread the scheduler has not run. It is shorter than
/// [`MOVE_WAIT`] because less hangs on it: a reading that starts after it
/// costs that thread another wait, not a wrong count.
///
/// Without a turn, a loop of readings hardly left a waiting reallocation a
/// moment between two of them: beside busy threads (`tests/moves.rs`), half
/// to four in five of the waits went to the end of [`MOVE_WAIT`].
const TURN_WAIT: std::time::Duration = std::time::Duration::from_millis(20);

/// Whether reallocations and readings wait for each other: only where the
/// kernel's count can be read ([`rlimit::data_in_use`]).
const MOVES_COUNTED: bool = cfg!(all(
    target_os = "linux",
    target_pointer_width = "64",
    not(miri)
));

/// Readings of [`data_in_use`] under way.
static READING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Reallocations of [`MOVED_FROM`] or more under way ([`moving`]).
static MOVING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Reallocations that found a reading under way and wait for it to end:
/// the next readings let them go first ([`reading`]).
static WAITING: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// A reading under way, counted in [`READING`] until dropped.
struct Read;

impl Drop for Read {
    fn drop(&mut self) {
        // Release, after the kernel's count was read: a reallocation that
        // sees the reading gone starts after it.
        READING.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Waits until `count` is 0, or `most` is up: spins a little, as what is
/// waited for takes microseconds, then gives up its turns.
fn wait_while(count: &std::sync::atomic::AtomicUsize, most: std::time::Duration) {
    use std::sync::atomic::Ordering::SeqCst;
    let mut since = None;
    let mut turns = 0u32;
    while count.load(SeqCst) != 0 {
        let since = *since.get_or_insert_with(std::time::Instant::now);
        if since.elapsed() >= most {
            return;
        }
        if turns < 64 {
            turns += 1;
            std::hint::spin_loop();
        } else {
            std::thread::yield_now();
        }
    }
}

/// The size from which a block reallocated may be a mapping of its own,
/// grown or shrunk with `mremap` ([`data_in_use`]): glibc's lowest mapping
/// threshold ([`GROWN_FROM`]), where a heap limit or a stated budget holds
/// it.
pub const MOVED_FROM: usize = GROWN_FROM;

/// A reallocation under way, counted in [`MOVING`] until dropped
/// ([`moving`]).
#[must_use]
pub struct Moving(bool);

impl Drop for Moving {
    #[inline]
    fn drop(&mut self) {
        if self.0 {
            // Release, after the C library returned: a reading that sees it
            // gone sees what the kernel counts once the move is done.
            MOVING.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

/// Called by the global allocator ([`crate::hugepages`]) around a
/// reallocation of a block of `size` bytes: while the block is
/// [`MOVED_FROM`] or more, waits for any reading of [`data_in_use`] under
/// way, and counts the reallocation as under way until the [`Moving`] given
/// back is dropped, so that no reading is taken while the kernel may count
/// the block twice. A smaller block passes with nothing counted.
///
/// A reading that does not end within [`MOVE_WAIT`] is not waited for
/// longer, and the readings that start meanwhile let this one go first
/// ([`TURN_WAIT`]).
#[inline]
pub fn moving(size: usize) -> Moving {
    if !MOVES_COUNTED || size < MOVED_FROM {
        return Moving(false);
    }
    moving_large()
}

#[cold]
#[inline(never)]
fn moving_large() -> Moving {
    use std::sync::atomic::Ordering::SeqCst;
    MOVING.fetch_add(1, SeqCst);
    // Acquire: what the C library does next comes after this look.
    if READING.load(SeqCst) == 0 {
        return Moving(true);
    }
    // The readings that start from here on let this one go first. Counted as
    // waiting until it is under way again, so that they then wait for it.
    let _turn = Waiting::new();
    let since = std::time::Instant::now();
    loop {
        // Back off, so the reading's wait for this one ends, and wait for it.
        MOVING.fetch_sub(1, SeqCst);
        wait_while(&READING, MOVE_WAIT.saturating_sub(since.elapsed()));
        MOVING.fetch_add(1, SeqCst);
        if READING.load(SeqCst) == 0 || since.elapsed() >= MOVE_WAIT {
            return Moving(true);
        }
    }
}

/// A reallocation waiting for readings to end, counted in [`WAITING`] until
/// dropped.
struct Waiting;

impl Waiting {
    fn new() -> Self {
        WAITING.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Waiting
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        WAITING.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Heap promised under [`heap_limit`] to work under way that may not have
/// taken it yet: a ranged request's buffers grow as its answer comes in, and
/// a CSV record's buffers as the reader doubles them. A new thread leaves it
/// ([`crate::parallel`]), and so do a later promise and a large checked
/// allocation ([`beside_promises`]).
static PROMISED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Held while a promise is weighed and counted, while one is given back, and
/// around an allocation [`beside_promises`] makes.
///
/// Read without it, what is in use and what is promised can miss an
/// allocation between them: what is in use read before another thread's
/// promised growth lands, and what is promised after that promise is given
/// back, counts the growth in neither, and the room a new promise sees is
/// room that thread already has. Under it, a promise is given back only
/// once its weighing is done, and an allocation checked against promises
/// lands before the next promise reads what is in use.
static PROMISING: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn promising() -> std::sync::MutexGuard<'static, ()> {
    PROMISING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What is promised now ([`promise`]).
pub fn promised() -> u64 {
    PROMISED.load(std::sync::atomic::Ordering::Acquire)
}

/// What is left under [`heap_limit`] besides what is in use and promised;
/// `None` without a limit, or where what is in use cannot be read.
pub fn headroom() -> Option<u64> {
    let (limit, used) = (heap_limit()?, data_in_use()?);
    Some(limit.saturating_sub(used).saturating_sub(promised()))
}

/// Room promised by [`promise`], given back when dropped.
pub struct Promise(u64);

impl Drop for Promise {
    fn drop(&mut self) {
        if self.0 > 0 {
            let _weighing = promising();
            PROMISED.fetch_sub(self.0, std::sync::atomic::Ordering::AcqRel);
        }
    }
}

/// Why [`promise`] could not: what is in use and promised, and the limit.
pub struct Short {
    pub used: u64,
    pub promised: u64,
    pub limit: u64,
}

/// Promises `bytes` of heap if what is in use and promised already leaves
/// them under [`heap_limit`]. Without a limit, or where what is in use cannot
/// be read, nothing is counted and the promise is kept regardless.
pub fn promise(bytes: u64) -> std::result::Result<Promise, Short> {
    promise_instead(None, bytes)
}

/// [`promise`], with `old` given back in the same weighing: `bytes` is
/// weighed against what is in use and promised besides `old`, and the room
/// promised changes by the difference at once, so no other weighing sees
/// both promises counted, or neither. For work whose room is promised anew
/// as it goes, each promise covering all that is still to come: a CSV
/// header's buffers and the copies the reader makes of them
/// ([`crate::engine::native`]). Weighed with `old` still counted, the new
/// promise was refused within `old` of the limit for room `old` already
/// held. Refused, `old` is given back all the same.
pub fn promise_instead(old: Option<Promise>, bytes: u64) -> std::result::Result<Promise, Short> {
    use std::sync::atomic::Ordering::AcqRel;
    let given = old.map_or(0, |mut old| std::mem::take(&mut old.0));
    let limit = heap_limit();
    if limit.is_none() && given == 0 {
        return Ok(Promise(0));
    }
    let _weighing = promising();
    let (Some(limit), Some(used)) = (limit, data_in_use()) else {
        PROMISED.fetch_sub(given, AcqRel);
        return Ok(Promise(0));
    };
    let promised = promised().saturating_sub(given);
    if used.saturating_add(promised).saturating_add(bytes) > limit {
        PROMISED.fetch_sub(given, AcqRel);
        return Err(Short {
            used,
            promised,
            limit,
        });
    }
    if bytes >= given {
        PROMISED.fetch_add(bytes - given, AcqRel);
    } else {
        PROMISED.fetch_sub(given - bytes, AcqRel);
    }
    Ok(Promise(bytes))
}

/// The size from which a checked allocation keeps out of promised room
/// ([`beside_promises`]). A smaller one is left to the slack a promise holds
/// for the C library ([`crate::engine::native`]'s `SLACK`): weighing it would
/// put a lock on every cell a report copies.
pub const BESIDE_PROMISES_FROM: usize = 64 << 10;

/// How long [`beside_promises`] waits for promised room to be given back
/// before it says there is none. A promise lasts a block or a header's read,
/// well under a millisecond; this is for a thread holding one that the
/// scheduler has not run on a busy machine.
const PROMISE_WAIT: std::time::Duration = std::time::Duration::from_millis(200);

/// Makes `take`, an allocation of about `bytes` that can fail (a
/// `try_reserve`), only where it fits beside what is in use and promised,
/// and returns what it did; `false`, with nothing taken, where it does not
/// fit once promises have been waited out for [`PROMISE_WAIT`].
///
/// A promise holds room for growth that cannot be checked as it happens: a
/// CSV record's buffers, which the reader doubles without a failure path
/// ([`crate::engine::native`]). An allocation that can fail and took that
/// room anyway turned the reader's doubling into the abort the promise was
/// made to prevent: under `sortmerge` the other side's batch was a few
/// megabytes, made between the reader's promise and its growth. With
/// nothing promised, or no heap limit, `take` runs as it is: nothing is
/// read and nothing waits.
pub fn beside_promises(bytes: usize, take: impl FnOnce() -> bool) -> bool {
    if bytes < BESIDE_PROMISES_FROM {
        return take();
    }
    let Some(limit) = heap_limit() else {
        return take();
    };
    let since = std::time::Instant::now();
    let mut turns = 0u32;
    loop {
        let weighing = promising();
        let promised = promised();
        let fits = promised == 0
            || data_in_use().is_none_or(|used| {
                used.saturating_add(promised).saturating_add(bytes as u64) <= limit
            });
        if fits {
            return take();
        }
        drop(weighing);
        if since.elapsed() >= PROMISE_WAIT {
            return false;
        }
        wait_for_less_promised(promised, since, &mut turns);
    }
}

/// Waits until less than `promised` is promised, or until [`PROMISE_WAIT`]
/// from `since` is up: a few turns given up, then naps, as a thread start is
/// waited for (`crate::parallel`).
fn wait_for_less_promised(promised: u64, since: std::time::Instant, turns: &mut u32) {
    while PROMISED.load(std::sync::atomic::Ordering::Acquire) >= promised
        && since.elapsed() < PROMISE_WAIT
    {
        if *turns < 4 {
            *turns += 1;
            std::thread::yield_now();
        } else {
            std::thread::sleep(std::time::Duration::from_micros(50));
        }
    }
}

/// [`promise`], where what is promised elsewhere leaves too little room:
/// waits for promised room to be given back, up to [`PROMISE_WAIT`], and
/// weighs again. A promise is held from before its growth until after it,
/// so for a while the growth it was for is counted twice, in what is in use
/// and in what is promised: two `sortmerge` sides doubling 16 MB of field
/// ends each, the second weighed while the first zeroed what it had grown,
/// saw 17 MB more taken than the two growths together. Room that is short
/// with nothing else promised is refused at once.
pub fn promise_waiting(bytes: u64) -> std::result::Result<Promise, Short> {
    let since = std::time::Instant::now();
    let mut turns = 0u32;
    loop {
        match promise(bytes) {
            Ok(room) => return Ok(room),
            Err(short)
                if short.promised == 0
                    || short.used.saturating_add(bytes) > short.limit
                    || since.elapsed() >= PROMISE_WAIT =>
            {
                return Err(short);
            }
            Err(short) => wait_for_less_promised(short.promised, since, &mut turns),
        }
    }
}

/// The size from which a block grown on a thread is remembered there while
/// a CSV reader's record is read ([`watch_growth`]): glibc's lowest mapping
/// threshold, below which no block has a mapping of its own.
pub const GROWN_FROM: usize = 128 << 10;

/// How many grown blocks a thread remembers: a record's two buffers, and the
/// two of the header the reader keeps, with room to spare.
const GROWN_SLOTS: usize = 6;

/// A block remembered: where it is, its size, and the reader whose record
/// grew it ([`reader`]); 0 for none.
type Grown = (usize, usize, u64);

thread_local! {
    /// The reader whose record this thread is reading past its floor, if
    /// any (0): the blocks it grows meanwhile are that record's buffers.
    static WATCHING: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Blocks of [`GROWN_FROM`] or more this thread grew while watching.
    static GROWN: std::cell::Cell<[Grown; GROWN_SLOTS]> =
        const { std::cell::Cell::new([(0, 0, 0); GROWN_SLOTS]) };
    /// Set for good once a reader's grown block found no slot: a buffer not
    /// remembered could then share its size with one that is.
    static LOST: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// A number for a new CSV reader, never 0, so the blocks its records grow
/// are told from another reader's ([`watch_growth`]).
pub fn reader() -> u64 {
    static READERS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    READERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// Remembers the blocks this thread grows ([`grew`]) as `reader`'s, or
/// stops with 0: on while a CSV reader reads a record past its floor, whose
/// growth is its two buffers', and off once it is read.
pub fn watch_growth(reader: u64) {
    let _ = WATCHING.try_with(|w| w.set(reader));
}

/// Called by the global allocator when a block of [`GROWN_FROM`] or more
/// (before or after) was reallocated from `old` to `new`, `size` bytes now.
/// A block remembered is followed wherever it goes; a new one is remembered
/// only while watching, in place of another reader's if no slot is free. A
/// block freed is not forgotten: what it leaves behind is another reader's,
/// which [`mapped_alone`] does not look at, or its own reader's, beside the
/// buffer that is still growing and remembered too, and every block of a
/// size must be mapped for that size to count, so a slot left behind can
/// only make the answer no. With no slot for a reader's own block, nothing
/// this thread grows counts as mapped from then on: a reader has four, so
/// that is never expected.
// Called only on a reallocation: a hook on every free, inlined into the
// hot loops that drop vectors, cost turbo's sweep and join 0.4-1.0% of
// their instructions on the perf gate's pair.
#[cold]
#[inline(never)]
pub fn grew(old: usize, new: usize, size: usize) {
    let _ = GROWN.try_with(|grown| {
        let mut slots = grown.get();
        let keep = size >= GROWN_FROM;
        let watching = WATCHING.try_with(std::cell::Cell::get).unwrap_or(0);
        if let Some(slot) = slots.iter_mut().find(|s| s.0 == old && s.2 != 0) {
            *slot = if keep { (new, size, slot.2) } else { (0, 0, 0) };
        } else if keep && watching != 0 {
            let free = slots.iter().position(|s| s.2 == 0);
            match free.or_else(|| slots.iter().position(|s| s.2 != watching)) {
                Some(i) => slots[i] = (new, size, watching),
                None => {
                    let _ = LOST.try_with(|lost| lost.set(true));
                    return;
                }
            }
        } else {
            return;
        }
        grown.set(slots);
    });
}

/// Whether every block of `size` bytes this thread grew while reading
/// `reader`'s records, and at least one, lives in a mapping of its own, as
/// glibc puts a block it maps (`mmap`): then `realloc` grows it with
/// `mremap`, and growing it adds only the growth to what the process uses,
/// where a block in the heap may be copied, the old and the new held at
/// once.
///
/// What says so is the block's place in `/proc/self/maps`: not in the
/// program break's heap, and in an anonymous private mapping that holds its
/// chunk header too. That tells a mapped block from one in the heap only
/// where the heap is the program break's alone: with one arena, chosen
/// before any other thread ran ([`main_arena_only`]). An arena of another
/// thread is an anonymous mapping too, and huge-page advice can split it
/// at a block. glibc moves the main arena into mappings only where the
/// program break cannot grow and a mapping can, which under a data limit
/// (which counts both alike) is never. Elsewhere, or if anything is not as
/// expected, `false`.
pub fn mapped_alone(reader: u64, size: usize) -> bool {
    if reader == 0 || !main_arena_only() || LOST.try_with(std::cell::Cell::get).unwrap_or(true) {
        return false;
    }
    let blocks = GROWN
        .try_with(std::cell::Cell::get)
        .unwrap_or([(0, 0, 0); GROWN_SLOTS])
        .map(|(at, len, of)| if of == reader { (at, len) } else { (0, 0) });
    std::fs::File::open("/proc/self/maps").is_ok_and(|maps| all_mapped(maps, &blocks, size))
}

/// Whether every block of `size` bytes among `blocks`, and at least one,
/// lies with its chunk header in an anonymous mapping of `maps`.
fn all_mapped(maps: impl std::io::Read, blocks: &[(usize, usize)], size: usize) -> bool {
    let wanted = |&(at, len): &(usize, usize)| at != 0 && len == size;
    if !blocks.iter().any(wanted) {
        return false;
    }
    let mut found = [false; GROWN_SLOTS];
    for (start, end, kind) in maps::Mappings::new(maps) {
        if kind != maps::Kind::Anonymous {
            continue;
        }
        for (i, block) in blocks.iter().enumerate().take(GROWN_SLOTS) {
            if wanted(block)
                && start <= block.0.saturating_sub(CHUNK_HEADER)
                && block.0.saturating_add(size) <= end
            {
                found[i] = true;
            }
        }
    }
    blocks
        .iter()
        .enumerate()
        .all(|(i, block)| !wanted(block) || found.get(i) == Some(&true))
}

/// What glibc puts before a block it hands out: its chunk's header, in the
/// same mapping as the block.
const CHUNK_HEADER: usize = 16;

/// Set once one arena was chosen with no other thread running
/// ([`main_arena_only`]).
static MAIN_ARENA_ONLY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Whether every block glibc hands out comes from the program break's heap
/// or a mapping of its own: one arena, set before any other thread could
/// have made another ([`arenas_for`], [`hold_budgets_as_the_command_line`]),
/// with glibc.
pub fn main_arena_only() -> bool {
    cfg!(all(target_os = "linux", target_env = "gnu"))
        && MAIN_ARENA_ONLY.load(std::sync::atomic::Ordering::Acquire)
}

/// Reading `/proc/self/maps` a line at a time, from a buffer on the stack:
/// it is read where the heap may have no room to spare.
mod maps {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Kind {
        /// Private, writable, backed by no file and named nothing but what
        /// glibc names a block it maps.
        Anonymous,
        /// Anything else: the program break's heap, a stack, a file.
        Other,
    }

    /// A line this long is cut: anything longer names a file.
    const LINE: usize = 160;

    pub struct Mappings<R> {
        from: R,
        buf: [u8; 4096],
        at: usize,
        len: usize,
        done: bool,
    }

    impl<R: std::io::Read> Mappings<R> {
        pub fn new(from: R) -> Self {
            Mappings {
                from,
                buf: [0; 4096],
                at: 0,
                len: 0,
                done: false,
            }
        }
    }

    impl<R: std::io::Read> Iterator for Mappings<R> {
        type Item = (usize, usize, Kind);

        fn next(&mut self) -> Option<Self::Item> {
            let mut line = [0u8; LINE];
            let mut n = 0;
            loop {
                if self.at == self.len {
                    if self.done {
                        return (n > 0).then(|| parse(&line[..n])).flatten();
                    }
                    match self.from.read(&mut self.buf) {
                        Ok(0) | Err(_) => {
                            self.done = true;
                            continue;
                        }
                        Ok(got) => (self.at, self.len) = (0, got),
                    }
                }
                let c = self.buf[self.at];
                self.at += 1;
                if c == b'\n' {
                    match parse(&line[..n]) {
                        Some(m) => return Some(m),
                        None => {
                            n = 0;
                            continue;
                        }
                    }
                }
                if n < LINE {
                    line[n] = c;
                    n += 1;
                }
            }
        }
    }

    /// One line: `start-end perms offset device inode [name]`, the range in
    /// hex. `None` if it is not one.
    pub fn parse(line: &[u8]) -> Option<(usize, usize, Kind)> {
        let text = std::str::from_utf8(line).ok()?;
        let mut fields = text.splitn(6, ' ');
        let (start, end) = fields.next()?.split_once('-')?;
        let start = usize::from_str_radix(start, 16).ok()?;
        let end = usize::from_str_radix(end, 16).ok()?;
        let perms = fields.next()?;
        let _offset = fields.next()?;
        let _device = fields.next()?;
        let inode = fields.next()?;
        let name = fields.next().unwrap_or("").trim();
        let anonymous = perms == "rw-p"
            && inode == "0"
            && (name.is_empty() || name == "[anon: glibc: malloc]")
            && line.len() < LINE;
        Some((
            start,
            end,
            if anonymous {
                Kind::Anonymous
            } else {
                Kind::Other
            },
        ))
    }
}

// Miri runs no foreign functions, `getrlimit` among them: under it the
// process has no limits, as on a platform that cannot read them.
#[cfg(all(target_os = "linux", target_pointer_width = "64", not(miri)))]
mod rlimit {
    use std::ffi::c_int;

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
    /// The generic value; MIPS, SPARC and Alpha number it otherwise.
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    const RLIMIT_NOFILE: c_int = 7;

    /// The soft data limit, if there is one.
    pub fn data() -> Option<u64> {
        let mut now = RLimit { cur: 0, max: 0 };
        // SAFETY: `now` is a valid, writable rlimit for the call to fill.
        if unsafe { getrlimit(RLIMIT_DATA, &mut now) } != 0 {
            return None;
        }
        // RLIM_INFINITY is all ones.
        (now.cur != u64::MAX).then_some(now.cur)
    }

    /// The soft limit on open files, if there is one.
    pub fn open_files() -> Option<u64> {
        #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
        {
            let mut now = RLimit { cur: 0, max: 0 };
            // SAFETY: `now` is a valid, writable rlimit for the call to fill.
            if unsafe { getrlimit(RLIMIT_NOFILE, &mut now) } != 0 {
                return None;
            }
            (now.cur != u64::MAX).then_some(now.cur)
        }
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        None
    }

    /// Lowers the soft data limit to `cap`, never raising it; the limit in
    /// force afterwards when it was lowered.
    pub fn cap_data(cap: u64) -> Option<u64> {
        let mut now = RLimit { cur: 0, max: 0 };
        // SAFETY: `now` is a valid, writable rlimit for the call to fill.
        if unsafe { getrlimit(RLIMIT_DATA, &mut now) } != 0 {
            return None;
        }
        let want = cap.min(now.max);
        if now.cur <= want {
            return None;
        }
        let new = RLimit {
            cur: want,
            max: now.max,
        };
        // SAFETY: `new` is a valid rlimit; lowering a soft limit needs no
        // privilege.
        (unsafe { setrlimit(RLIMIT_DATA, &new) } == 0).then_some(want)
    }

    /// `VmData` from `/proc/self/status`, read into a buffer on the stack: it
    /// is asked when the heap may be full, so asking must not need any of it.
    /// The line is in the first kilobyte; four leave room for a longer file.
    pub fn data_in_use() -> Option<u64> {
        use std::io::Read;
        let mut buf = [0u8; 4096];
        let mut file = std::fs::File::open("/proc/self/status").ok()?;
        let mut len = 0;
        while len < buf.len() {
            match file.read(&mut buf[len..]) {
                Ok(0) => break,
                Ok(n) => len += n,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                Err(_) => return None,
            }
        }
        vm_data(&buf[..len])
    }

    /// The `VmData` line of a `/proc/<pid>/status`, in bytes.
    pub fn vm_data(text: &[u8]) -> Option<u64> {
        const KEY: &[u8] = b"\nVmData:";
        let at = text.windows(KEY.len()).position(|w| w == KEY)? + KEY.len();
        let mut digits = text[at..]
            .iter()
            .skip_while(|b| b.is_ascii_whitespace())
            .take_while(|b| b.is_ascii_digit())
            .peekable();
        digits.peek()?;
        let kb = digits.try_fold(0u64, |n, &d| {
            n.checked_mul(10)?.checked_add(u64::from(d - b'0'))
        })?;
        kb.checked_mul(1024)
    }

    /// The declarations the unsafe calls above rest on are the C library's:
    /// the struct `getrlimit` fills is `struct rlimit`, and the resources are
    /// its numbers. A wrong one would write past `now` or ask another limit.
    #[test]
    fn the_declarations_are_the_c_library_s() {
        assert_eq!(size_of::<RLimit>(), size_of::<libc::rlimit>());
        assert_eq!(align_of::<RLimit>(), align_of::<libc::rlimit>());
        assert_eq!(std::mem::offset_of!(libc::rlimit, rlim_max), 8);
        assert_eq!(RLIMIT_DATA, libc::RLIMIT_DATA as c_int);
        #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
        assert_eq!(RLIMIT_NOFILE, libc::RLIMIT_NOFILE as c_int);
    }
}

#[cfg(not(all(target_os = "linux", target_pointer_width = "64", not(miri))))]
mod rlimit {
    pub fn cap_data(_: u64) -> Option<u64> {
        None
    }

    pub fn data() -> Option<u64> {
        None
    }

    pub fn open_files() -> Option<u64> {
        None
    }

    pub fn data_in_use() -> Option<u64> {
        None
    }
}

/// Dirty pages count against a container's memory limit until the disk has
/// them, and a process that writes faster than the disk drains -- a sort
/// spilling its runs, a download, a gzip expanding -- is killed for memory
/// its heap never used: measured, a 160 MB container whose heap stayed under
/// 120 MB was OOM-killed with 50 MB of dirty and in-flight pages beside it.
/// So inside a container (when [`contain`] set a limit) a file being written
/// is handed to the disk as it goes: [`write_behind`] starts the write of the
/// stretch just written and waits for the one before, which keeps two
/// stretches in flight however fast the writer is. Elsewhere it does nothing
/// and the page cache does what it always does.
///
/// Far from the limit the waits cost time and the bound buys nothing, so the
/// first [`dirty_room`] bytes a run writes are left to the page cache and
/// only what comes after them is handed over as above.
pub fn write_behind(file: &std::fs::File, from: u64, len: u64, wait_for: Option<(u64, u64)>) {
    if contained().is_none() || len == 0 || left_dirty(&LEFT_DIRTY, len, dirty_room()) {
        return;
    }
    flush::start(file, from, len);
    if let Some((at, n)) = wait_for {
        flush::wait(file, at, n);
    }
}

/// What [`write_behind`] has left to the page cache in this run, in bytes.
/// It only grows: what was left may still be dirty, and the kernel writes it
/// back on its own clock, not this process's.
static LEFT_DIRTY: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many bytes of the files a run writes [`write_behind`] leaves to the
/// page cache rather than handing to the disk as they are written: half of
/// what the heap limit holds past [`ROOM_FOR_ARENAS`] times the run's
/// estimated need, where the heap limit is that far from the run's need
/// (with an arena a thread, or one chosen for a budget stated under it), and
/// none anywhere else -- near the limit, with no estimate, or before
/// [`arenas_for`] chose.
///
/// The estimate is above every peak measured, and the heap could pass twice
/// it by the other half of that room with every byte left still dirty and
/// stay under the limit, itself a sixteenth under the container's
/// ([`contain`]). Past the room, what is written is handed over as before,
/// so the dirty pages are bounded by the room and what was in flight before.
/// Inside a 13.4 GB container a glob of four CSV parts took 1.31 times its
/// wall time for the waits, ten times the context switches with the same
/// CPU, to keep 72 MB of parts from being dirty beside a heap estimated at
/// 445 MB. Starting the writes without waiting for them cost as much.
pub fn dirty_room() -> u64 {
    dirty_room_for(arenas_chosen())
}

/// One line saying what [`write_behind`] does in this run, for
/// `COMPARA_PHASES`; `None` outside a container, where it does nothing.
pub fn describe_write_behind() -> Option<String> {
    contained()?;
    Some(match dirty_room() {
        0 => "write-behind: files written are handed to the disk as they go (in a container, \
              near its heap limit or with no estimate)"
            .to_string(),
        room => format!(
            "write-behind: the first {} MB written are left to the page cache, the rest handed \
             to the disk as it goes (half of the heap limit past {ROOM_FOR_ARENAS}x the \
             estimated need)",
            room >> 20
        ),
    })
}

/// [`dirty_room`] for a run whose arenas are `arenas`: what its heap limit
/// holds past [`ROOM_FOR_ARENAS`] times its need, halved. A budget stated
/// under the heap limit does not lessen it: it bounds what the run holds,
/// which only leaves the heap more room, and dirty pages are the
/// container's, not the run's.
pub fn dirty_room_for(arenas: Option<Arenas>) -> u64 {
    let (heap, need) = match arenas {
        Some(Arenas::PerThread {
            heap: Some(heap),
            need,
            ..
        })
        | Some(Arenas::One {
            heap: Some(heap),
            need: Ok(need),
            ..
        }) => (heap, need),
        _ => return 0,
    };
    need.checked_mul(ROOM_FOR_ARENAS)
        .map_or(0, |room| heap.saturating_sub(room) / 2)
}

/// Counts `len` more bytes in `left` and says yes where that keeps it within
/// `room`; leaves it as it was and says no where it would not.
fn left_dirty(left: &std::sync::atomic::AtomicU64, len: u64, room: u64) -> bool {
    use std::sync::atomic::Ordering::{AcqRel, Acquire};
    // A loop rather than `fetch_update`, which is deprecated in the pinned
    // compiler while its replacement is newer than the oldest supported one.
    let mut was = left.load(Acquire);
    loop {
        let Some(now) = was.checked_add(len).filter(|&now| now <= room) else {
            return false;
        };
        match left.compare_exchange_weak(was, now, AcqRel, Acquire) {
            Ok(_) => return true,
            Err(actual) => was = actual,
        }
    }
}

/// A file the comparison writes once and reads back later -- a spilled run --
/// on the disk and out of the page cache, inside a container: read back, its
/// pages are clean and come and go with the cache, rather than sitting dirty
/// against the limit until the kernel gets to them.
pub fn write_out(file: &std::fs::File) {
    if contained().is_none() {
        return;
    }
    flush::all_and_forget(file);
}

/// Under a heap limit, has the C library keep one heap for every thread
/// rather than one for each thread that allocates, so that the room one
/// thread frees is room for any other.
///
/// glibc gives a thread its own arena (up to eight a core), and an arena
/// other than the first never gives back the room its heap grew to: what is
/// freed there is discarded but stays mapped writable (it is unmapped only
/// under `vm.overcommit_memory` = 2), and `RLIMIT_DATA` counts it. Nor can a
/// thread attached to another arena use it. Under `--engine auto`, `turbo`'s
/// lanes left up to 16 MB of a 24 MB limit in one such arena when the pair
/// was handed to `sortmerge`, with 140 KB of it in use (the 10M-row pair at
/// 16 threads), and `sortmerge` was refused wherever its threads were not the
/// ones attached there, about one run in twenty, where a named `sortmerge`
/// answered. The first arena grows and shrinks at the program break, and
/// [`release_free`] gives back what it holds free.
///
/// Called before any thread is started. Without a limit, or with another C
/// library, it does nothing.
pub fn one_heap_under_limit() {
    if heap_limit().is_some() {
        one_arena(true);
    }
}

/// Has the C library keep one heap for every thread ([`one_heap_under_limit`]),
/// limit or none: what [`arenas_for`] does where it chose one. With `kept`
/// (under a heap limit or a stated budget), also keeps the size from which a
/// block is a mapping of its own and the free room the heap's top keeps where
/// they are set ([`MAPPED_FROM`], [`TOP_KEPT`]). With another C library,
/// nothing.
fn one_arena(kept: bool) {
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    let _ = kept;
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        const M_ARENA_MAX: std::ffi::c_int = -8;
        const M_TRIM_THRESHOLD: std::ffi::c_int = -1;
        const M_MMAP_THRESHOLD: std::ffi::c_int = -3;
        unsafe extern "C" {
            fn mallopt(param: std::ffi::c_int, value: std::ffi::c_int) -> std::ffi::c_int;
        }
        // SAFETY: mallopt sets one of the allocator's parameters; this one
        // bounds the arenas threads are given from here on.
        unsafe {
            mallopt(M_ARENA_MAX, 1);
        }
        if kept {
            // SAFETY: as above; these set the size from which a block is
            // mapped on its own and the free room the heap's top keeps, and
            // stop the allocator moving either.
            unsafe {
                mallopt(M_MMAP_THRESHOLD, MAPPED_FROM);
                mallopt(M_TRIM_THRESHOLD, TOP_KEPT);
            }
        }
    }
}

/// Under a heap limit, or a stated budget with one arena chosen, the size from
/// which a block is a mapping of its own, kept there: glibc's starting value,
/// set explicitly so it stays.
///
/// Left to itself, glibc raises it to the size of each mapped block freed, up
/// to 32 MB, so whether a later block of a few megabytes gets a mapping of its
/// own or a stretch of the shared heap depends on which thread freed what
/// first. A mapping goes back to the system when it is freed, and grows in
/// place; a stretch of the heap is counted by the limit until the heap's top
/// can come down past it, and grows by a copy beside itself when the next
/// block is in the way. Under `auto`, `sortmerge` after a refused `turbo`
/// (4,000 rows of four 1 KB cells, every row changed, report and export, 4
/// threads) needed a `ulimit -d` of 79.5 MB, and was still refused in 24 of
/// 1,070 runs from 80.5 to 94 MB (7 of 60 at 86 MB); with the size kept, it
/// answers from 67.8 MB, and answered in all of 1,130 runs from 68.75 to 94
/// MB.
///
/// Under a stated budget (`--memory`) with one arena chosen it is kept too,
/// for the same reason: there what a run holds is to stay under the budget
/// on every run. A 200,000-row Parquet file of eight number columns against
/// its CSV file at `--memory 48M` held 48.6 to 50.4 MB in 12 runs, and 44.4
/// MB in each with the size kept; gen-data's 200,000-row Parquet file
/// against its CSV file at `--memory 64M` held 56 to 59 MB in 119 of 120
/// runs and 62 MB in one (66.5 MB in another), and 54 to 55 MB in all of
/// 150 with it kept.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const MAPPED_FROM: std::ffi::c_int = 128 << 10;

/// Under a heap limit, or a stated budget with one arena chosen, the free
/// room the shared heap's top keeps before it is given back, kept there with
/// [`MAPPED_FROM`]. glibc raises it with the
/// mapping size, to twice that; kept at its starting 128 KB, the heap's top
/// was given back and taken again over 500 times in a run of the pair above
/// at 120 MB (33 times before), and the run took 8% longer. At 1 MB it is
/// about 20, as fast as before, and the pair needs no more heap.
#[cfg(all(target_os = "linux", target_env = "gnu"))]
const TOP_KEPT: std::ffi::c_int = 1 << 20;

/// How [`arenas_for`] set the C library's arenas for this run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arenas {
    /// No heap limit and no stated budget: the C library's own choice, an
    /// arena for each thread that allocates.
    Unlimited,
    /// A limit at least [`ROOM_FOR_ARENAS`] times the run's estimated need:
    /// an arena for each thread, as without a limit, and threads started
    /// without the look at the room a start makes near a heap limit
    /// ([`crate::parallel`]). `limit` is the heap limit or the stated budget,
    /// the smaller where there are both; `heap` is the heap limit.
    PerThread {
        limit: u64,
        heap: Option<u64>,
        need: u64,
    },
    /// One arena shared by every thread ([`one_heap_under_limit`]): under a
    /// limit the run may come near, or whose distance from the run's need is
    /// not known (the reason). `limit` and `heap` as for
    /// [`Arenas::PerThread`].
    One {
        limit: u64,
        heap: Option<u64>,
        need: std::result::Result<u64, &'static str>,
    },
}

impl Arenas {
    /// One line saying which was chosen and why, for `COMPARA_PHASES`.
    pub fn describe(&self) -> String {
        // The limit that chose: the heap's, or a budget stated under it.
        let bound = |limit: u64, heap: Option<u64>, unit: u64| {
            if heap == Some(limit) {
                ("heap limit", limit / unit)
            } else {
                ("stated budget", limit.div_ceil(unit))
            }
        };
        // The limit and the need in megabytes, or in the largest unit in which
        // the limit is on the side of the line that it is on.
        let figures = |limit: u64, heap: Option<u64>, need: u64| {
            let shown = |unit: u64| (bound(limit, heap, unit), need.div_ceil(unit));
            let far = |limit: u64, need: u64| need.saturating_mul(ROOM_FOR_ARENAS) <= limit;
            let (unit, name) = [(1 << 20, "MB"), (1 << 10, "KB")]
                .into_iter()
                .find(|&(unit, _)| {
                    let ((_, l), n) = shown(unit);
                    far(l, n) == far(limit, need)
                })
                .unwrap_or((1, "bytes"));
            let ((what, limit), need) = shown(unit);
            (format!("{what} {limit} {name}"), format!("{need} {name}"))
        };
        match *self {
            Arenas::Unlimited => {
                "malloc arenas: one a thread (no heap limit, no stated budget)".to_string()
            }
            Arenas::PerThread { limit, heap, need } => {
                let starts = if heap.is_some() {
                    "; threads start as without a limit"
                } else {
                    ""
                };
                let (limit, need) = figures(limit, heap, need);
                format!(
                    "malloc arenas: one a thread ({limit}, at least {ROOM_FOR_ARENAS}x the {need} \
                     this run is estimated to need){starts}"
                )
            }
            Arenas::One {
                limit,
                heap,
                need: Ok(need),
            } => {
                let (limit, need) = figures(limit, heap, need);
                format!(
                    "malloc arenas: one shared by every thread ({limit}, under {ROOM_FOR_ARENAS}x \
                     the {need} this run is estimated to need)"
                )
            }
            Arenas::One {
                limit,
                heap,
                need: Err(why),
            } => {
                let (what, limit) = bound(limit, heap, 1 << 20);
                format!(
                    "malloc arenas: one shared by every thread ({what} {limit} MB; no estimate: \
                     {why})"
                )
            }
        }
    }

    /// What each thread the run may start takes in its need: [`need::THREAD`]
    /// with an arena each, [`need::THREAD_SHARED`] with one for all.
    pub fn thread_need(self) -> u64 {
        match self {
            Arenas::One { .. } => need::THREAD_SHARED,
            _ => need::THREAD,
        }
    }
}

/// How many times a run's estimated need ([`estimated_need`]) its heap limit
/// must be for its threads to get an arena each.
///
/// One arena serialises every allocation on its lock: at 16 threads on 4
/// cores, a run whose limit it never came near took 1.6 to 1.7 times the wall
/// time it took without a limit (2x at the default threads on a CSV pair),
/// all of it waits for that lock. An arena each removes the cost but needs
/// more room: the lowest limit at which a run still answered rose from 36-48
/// to 50 MB (the 200,000-row CSV pair, 16 threads, a report) and from 152 to
/// 180 MB (a 200,000- against a 100,000-row Parquet pair). Twice an estimate
/// that is itself above every peak measured keeps every run that answers with
/// one arena on one arena.
pub const ROOM_FOR_ARENAS: u64 = 2;

/// Which arenas a run under the heap limit `limit` gets, given its estimated
/// `need` (or why there is none).
pub fn arenas(limit: Option<u64>, need: std::result::Result<u64, &'static str>) -> Arenas {
    arenas_within(limit, None, need)
}

/// Which arenas a run gets under the heap limit `heap` and the budget
/// someone `stated` ([`stated`]), given its estimated `need` (or why there
/// is none): a stated budget is a limit to keep to, and is taken as a heap
/// limit is, the smaller of the two where there are both.
///
/// Without a heap limit an arena each costs no refusal, only room: each
/// arena keeps what its heap grew to, and the runtime's stacks are mapped
/// whole. So the needs count a thread at [`need::THREAD`] there, where one
/// arena and the smaller stacks it brings ([`crate::parallel`]) take
/// [`need::THREAD_SHARED`]. At 16 threads that is 56 MB of a budget: the
/// budget named for gen-data's 200,000-row Parquet pairs was 103-109 MB
/// with an arena a thread, and is 47-53 MB under one, at which the run
/// holds 37-38 MB.
pub fn arenas_within(
    heap: Option<u64>,
    stated: Option<u64>,
    need: std::result::Result<u64, &'static str>,
) -> Arenas {
    let limit = match (heap, stated) {
        (Some(heap), Some(stated)) => heap.min(stated),
        (heap, stated) => match heap.or(stated) {
            Some(limit) => limit,
            None => return Arenas::Unlimited,
        },
    };
    let room = need.ok().and_then(|n| n.checked_mul(ROOM_FOR_ARENAS));
    match need {
        Ok(n) if room.is_some_and(|room| limit >= room) => Arenas::PerThread {
            limit,
            heap,
            need: n,
        },
        need => Arenas::One { limit, heap, need },
    }
}

/// What [`arenas_for`] chose.
static ARENAS: std::sync::OnceLock<Arenas> = std::sync::OnceLock::new();

/// Sets the C library's arenas for a run estimated to need `need`
/// ([`estimated_need`]) under its heap limit and the budget someone `stated`
/// ([`arenas_within`]): an arena for each thread under a limit at least
/// [`ROOM_FOR_ARENAS`] times the need, one shared by every thread under any
/// other ([`one_heap_under_limit`]).
///
/// glibc fixes how many arenas there may be when a thread first needs one, for
/// the life of the process, so this is called before any thread is started;
/// called with another already running, it keeps one arena, as a limit always
/// did. Returns what it chose, which [`arenas_chosen`] also gives.
pub fn arenas_for(need: std::result::Result<u64, &'static str>, stated: Option<u64>) -> Arenas {
    let running = threads_running();
    let alone = running == Some(1);
    let need = match running {
        Some(1) => need,
        Some(_) => Err("other threads were already running"),
        None => Err("the threads running could not be counted"),
    };
    let chosen = arenas_within(heap_limit(), stated, need);
    if matches!(chosen, Arenas::One { .. }) {
        // A stated budget is held as a heap limit is: what a run holds,
        // freed blocks the heap keeps included, must not turn on the order
        // its threads freed them.
        one_arena(heap_limit().is_some() || stated.is_some());
        MAIN_ARENA_ONLY.store(alone, std::sync::atomic::Ordering::Release);
    }
    let _ = ARENAS.set(chosen);
    chosen
}

/// Sets this process's C allocator as the command line sets its own for a run
/// near its budget, for a Rust program that calls
/// [`compare`](crate::engine::compare) with
/// [`Options::memory`](crate::Options::memory): glibc gives each thread a
/// heap, which keeps what it once grew to, and that can take a comparison past
/// its budget.
///
/// It changes the allocator of the whole process, for good, so the library
/// never calls it by itself. Every thread then takes its memory from one heap,
/// a block of 128 KB or more is a mapping of its own, and free memory goes
/// back to the system. It costs time where many threads allocate at once: they
/// wait for one lock.
///
/// Call it first thing in `main`, before any thread is started: glibc fixes
/// how many heaps there may be when a second thread first asks for memory.
/// Returns whether that was so. `false` says that other threads were running,
/// whose heaps stay, or that the C library is not glibc, for which nothing is
/// set.
///
/// What is refused, and the budget a refusal names, are the same without it.
/// The rows a result lists ([`Options::row_lists`](crate::Options::row_lists))
/// are no part of what this holds down: the caller gets them as strings, which
/// the command line never makes and no budget counts.
pub fn hold_budgets_as_the_command_line() -> bool {
    let alone = threads_running() == Some(1);
    one_arena(true);
    if alone {
        MAIN_ARENA_ONLY.store(true, std::sync::atomic::Ordering::Release);
    }
    main_arena_only()
}

/// What [`arenas_for`] chose, if it was called.
pub fn arenas_chosen() -> Option<Arenas> {
    ARENAS.get().copied()
}

/// What each thread a run may start takes in its need, by the arenas
/// [`arenas_for`] chose ([`Arenas::thread_need`]): [`need::THREAD`] before
/// they were chosen, as with an arena each.
pub fn thread_need() -> u64 {
    arenas_chosen().map_or(need::THREAD, Arenas::thread_need)
}

/// What each thread counts in a need weighed against the budget someone
/// `stated`, for a run whose planning estimate is `plan` ([`planned`]): as
/// [`arenas_within`] chooses from that estimate with no heap limit, which is
/// how the command line chooses the arenas before either input is read
/// ([`arenas_for`] of [`estimated_need`]). Counts alone decide it, so a
/// refusal weighed on it is the same on every machine and in a library call,
/// where [`thread_need`] follows the arenas this process chose, which a heap
/// limit also decides and a library call never sets.
///
/// Weighed on what the engine holds instead, the count gave each thread an
/// arena from twice that, where the command line kept one shared up to twice
/// its larger estimate: gen-data's 200,000-row Parquet pair with an export at
/// 16 threads was refused from 195 to 258 MB, naming 263 MB, where it held
/// 162 MB with one arena. The command line also counts the report's gzip lanes
/// where they are more than `--threads` or the cores there are: its estimate
/// is then larger, so a budget counted here as an arena a thread may run on
/// one shared, counted at more than it holds.
pub fn thread_need_planned(stated: u64, plan: u64) -> u64 {
    arenas_within(None, Some(stated), Ok(plan)).thread_need()
}

/// The planning estimate of a run of `engine` on `inputs` as they were read
/// ([`need_of`]), on the threads `opt` gives (`--threads`, not the machine's
/// cores), with the outputs it asks for: what [`thread_need_planned`] weighs.
pub fn planned(inputs: [Input; 2], engine: Engine, opt: &crate::options::Options) -> u64 {
    // `turbo` under `auto` is planned as the command line plans it, which does
    // not know yet which of its readers will answer.
    let asked = opt.engine_name().unwrap_or(engine);
    let engine = if asked == Engine::Auto && engine == Engine::Turbo {
        asked
    } else {
        engine
    };
    let outputs = Outputs {
        report_rows: opt.row_lists.then_some(opt.max_rows as u64),
        export: opt.export_dir.is_some(),
    };
    need_of(inputs, engine, opt.thread_budget(), outputs)
}

/// [`Input::Text`] of a text file's `data`, as [`estimated_need`] has it from
/// the file: its rows as its first and last [`SAMPLE`] bytes predict them,
/// the columns of its first row, its bytes.
pub fn text_input(data: &[u8]) -> Input {
    let head = &data[..data.len().min(SAMPLE)];
    let from = data.len().saturating_sub(SAMPLE).max(SAMPLE);
    let tail = data.get(from..).unwrap_or_default();
    let (rows, fewest) = text_rows(data.len() as u64, head, tail);
    Input::Text {
        rows,
        fewest,
        columns: FirstRow::of(&data[..data.len().min(FIRST_ROW)]).columns(),
        bytes: data.len() as u64,
    }
}

/// How many threads this process has.
fn threads_running() -> Option<usize> {
    #[cfg(target_os = "linux")]
    {
        let tasks = std::fs::read_dir("/proc/self/task").ok()?;
        Some(tasks.filter(|t| t.is_ok()).count())
    }
    #[cfg(not(target_os = "linux"))]
    {
        // Elsewhere there is no glibc to set, and nothing to count.
        Some(1)
    }
}

/// What an input is, as far as its need goes, from its first and last bytes
/// and, for Parquet, its footer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Input {
    /// CSV, TSV, newline-delimited JSON, mapped where they are: their rows as
    /// the lines of their first and last [`SAMPLE`] bytes predict them, the
    /// columns of their first row, and their bytes (a compressed file's as
    /// it expands). The rows are the most that may be, and `fewest` the least:
    /// what a row holds goes by those.
    Text {
        rows: u64,
        fewest: u64,
        columns: u64,
        bytes: u64,
    },
    /// Parquet, decoded into the heap: its rows and columns, and what its
    /// pages expand to, from its footer.
    Parquet { rows: u64, columns: u64, bytes: u64 },
}

impl Input {
    fn rows(self) -> u64 {
        match self {
            Input::Text { rows, .. } | Input::Parquet { rows, .. } => rows,
        }
    }

    fn fewest(self) -> u64 {
        match self {
            Input::Text { fewest: rows, .. } | Input::Parquet { rows, .. } => rows,
        }
    }

    fn columns(self) -> u64 {
        match self {
            Input::Text { columns, .. } | Input::Parquet { columns, .. } => columns,
        }
    }

    fn bytes(self) -> u64 {
        match self {
            Input::Text { bytes, .. } | Input::Parquet { bytes, .. } => bytes,
        }
    }
}

/// What a comparison writes, as far as its need goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Outputs {
    /// With a report (`-o`): the rows it embeds per section (`--max-rows`).
    pub report_rows: Option<u64>,
    /// With an export (`--export-dir`).
    pub export: bool,
}

/// How much of a text input [`input`] reads at its start, and again at its
/// end, to predict its rows and columns.
pub const SAMPLE: usize = 64 << 10;

/// The need constants: the most each measure was seen to take, half as much
/// again, rounded up. `need = FIXED + THREAD x threads`, and per side
///
/// - text: `TEXT_ROW x rows + TEXT_COLUMN x columns`;
/// - Parquet, by `auto`: `PARQUET_ROW x rows + PARQUET_COLUMN x columns +
///   PARQUET_CELL x cells + PARQUET_BYTES_16 x bytes / 16`;
/// - Parquet that `turbo` decodes: `TURBO_CELL x cells + TURBO_BYTES_16 x bytes
///   / 16`;
///
/// and `REPORT_CELL x shown cells + REPORT_BYTES_16 x shown bytes / 16 +
/// EXPORT_CELL x cells + EXPORT_BYTES_16 x bytes / 16`. For text `native` holds,
/// the report's terms are replaced by the larger of them and `NATIVE_ROW x rows +
/// NATIVE_BYTES_16 x bytes / 16 + NATIVE_COPY_ROW x shown rows +
/// NATIVE_COPY_BYTES_16 x shown bytes / 16`, and there are no export terms. A
/// `_BYTES_16` constant is a count of sixteenths of a byte, so a measure under a
/// byte a byte is not rounded up to a whole one.
///
/// Fitted by scripts/need_fit.py, which makes the pairs, measures them and
/// prints these constants and the table their test holds them to: the least
/// envelope of the peak `VmData` of 2,560 runs with no limit (an arena a
/// thread), each pair at 1, 4, 16 and 64 threads with no output, a report, an
/// export and both. What a report and an export hold goes with the bytes of the
/// rows they write more than with their cells.
///
/// A pair unlike all of those may take more than two thirds of its estimate:
/// of 1,088 runs of 141 pairs that were not in the fit, 59 did, and 2 a little
/// more than all of it (text whose every value stands in a dictionary, one key
/// in every row). So more is asked of a limit before a run goes by it
/// ([`ROOM_FOR_ARENAS`]).
pub mod need {
    /// Whatever the inputs: the program's own data and reserves.
    pub const FIXED: u64 = 8 << 20;
    /// Each thread the run may start: its stack as the runtime maps it (an
    /// engine's thread takes less under a heap limit) and its arena's heap.
    /// Measured 2.64 MB, and held at this: the budgets a refusal names count it.
    pub const THREAD: u64 = 4 << 20;
    /// Each thread the run may start, with one arena shared by every thread
    /// ([`super::Arenas::One`]): its stack, which is an engine's smaller one
    /// there, and no heap of its own.
    pub const THREAD_SHARED: u64 = 512 << 10;
    /// Each row of a text input: its entries in the index.
    pub const TEXT_ROW: u64 = 38;
    /// Each column of a text input: its name, in the lists and lookups made of
    /// it, and every thread's place for it.
    pub const TEXT_COLUMN: u64 = 1089;
    /// Each row of a Parquet input: its key, its hash and its place.
    pub const PARQUET_ROW: u64 = 29;
    /// Each column of a Parquet input: its name, and what the footer says of
    /// it.
    pub const PARQUET_COLUMN: u64 = 410;
    /// Each cell of a Parquet input: its decoded value or handle.
    pub const PARQUET_CELL: u64 = 5;
    /// Each byte a Parquet input's pages expand to: the values decoded out
    /// of them, in sixteenths.
    pub const PARQUET_BYTES_16: u64 = 40;
    /// Each cell of a Parquet input that `turbo` decodes: the value's text, and
    /// where it ends. `auto` compares two such files a page at a time and
    /// holds a tenth of it for numbers and dates.
    pub const TURBO_CELL: u64 = 25;
    /// Each byte the pages of one expand to, in sixteenths.
    pub const TURBO_BYTES_16: u64 = 80;
    /// Each cell a report may show, text: with the bytes counted, nothing.
    pub const TEXT_REPORT_CELL: u64 = 0;
    /// Each byte of the rows a report may show, text (their share of the
    /// inputs' bytes): the rows kept packed and the payload written from
    /// them, in sixteenths.
    pub const TEXT_REPORT_BYTES_16: u64 = 52;
    /// The same a cell, Parquet.
    pub const PARQUET_REPORT_CELL: u64 = 13;
    /// The same a byte, Parquet, in sixteenths.
    pub const PARQUET_REPORT_BYTES_16: u64 = 24;
    /// Each cell of a text input, with an export: every row may be one it
    /// writes.
    pub const TEXT_EXPORT_CELL: u64 = 3;
    /// Each byte of a text input, with an export, in sixteenths.
    pub const TEXT_EXPORT_BYTES_16: u64 = 29;
    /// The same a cell, Parquet.
    pub const PARQUET_EXPORT_CELL: u64 = 29;
    /// The same a byte, Parquet, in sixteenths.
    pub const PARQUET_EXPORT_BYTES_16: u64 = 9;
    /// Each row of a text input the `native` engine reads, on top of the
    /// text terms: it holds the rows themselves, where the other engines
    /// index a file they map, and each row has its place and its key's entry.
    /// Fitted on `native`'s own runs over what the text terms leave.
    pub const NATIVE_ROW: u64 = 51;
    /// Each byte of a text input the `native` engine reads, in sixteenths:
    /// the rows' text and each cell's end. `native` writes an export from the
    /// rows it holds, so the export terms are not added to these: measured, an
    /// export took it no more than the same run without one.
    pub const NATIVE_BYTES_16: u64 = 48;
    /// Each row a report may show, with `native`: with the bytes counted,
    /// nothing. The copies are made while the rows they are copied from are
    /// still held, so they add to what `native` holds, where the report's own
    /// terms do not. Fitted on `native`'s runs with a report over what the text
    /// and `native` terms leave, where the report's terms alone fell short.
    pub const NATIVE_COPY_ROW: u64 = 0;
    /// Each byte of the rows a report may show, with `native`, in sixteenths:
    /// the copies' text, in buffers grown as they fill.
    pub const NATIVE_COPY_BYTES_16: u64 = 47;
    /// The rows a report may show, in [`super::Outputs::report_rows`]: each
    /// section's (changed rows show both sides, added and removed rows one).
    pub const REPORT_SECTIONS: u64 = 4;
}

/// `sixteenths` sixteenths of `bytes` bytes, rounded down.
fn sixteenths_of(bytes: u64, sixteenths: u64) -> u64 {
    u64::try_from(u128::from(bytes) * u128::from(sixteenths) / 16).unwrap_or(u64::MAX)
}

/// A conservative estimate of the heap a comparison of `inputs` by `engine`
/// on `threads` threads writing `outputs` needs, from what is known before
/// either input is opened ([`input`]), and the heap its decoders hold.
/// `engine` is the one that will run as far as that is known before the run
/// ([`crate::engine::resolve_engine`]), and [`Engine::Auto`] where `auto` was
/// asked for and `turbo` answers: [`Engine::Native`] holds a text file's rows,
/// and [`Engine::Turbo`] by name a Parquet file's values. `Err` says why there is none: an input read from standard input
/// or a URL, a compressed file whose expansion nothing bounds, or a directory
/// or glob of too many parts or of a compressed one that does not say what it
/// expands to ([`compressed`]).
pub fn estimated_need(
    inputs: [&str; 2],
    engine: Engine,
    threads: usize,
    outputs: Outputs,
) -> std::result::Result<u64, &'static str> {
    let [a, b] = inputs.map(crate::source::Named::new);
    estimated_need_of([&a, &b], engine, threads, outputs)
}

/// [`estimated_need`] of two inputs that keep what is found out about them
/// here, for the run or another estimate.
pub fn estimated_need_of(
    inputs: [&crate::source::Named; 2],
    engine: Engine,
    threads: usize,
    outputs: Outputs,
) -> std::result::Result<u64, &'static str> {
    let ((a, held_a), (b, held_b)) = (sized(inputs[0])?, sized(inputs[1])?);
    // The two sides are opened at once, each decompressed by a decoder of
    // its own.
    Ok(need_of([a, b], engine, threads, outputs)
        .saturating_add(held_a)
        .saturating_add(held_b))
}

/// [`estimated_need`] of two inputs already looked at.
pub fn need_of(inputs: [Input; 2], engine: Engine, threads: usize, outputs: Outputs) -> u64 {
    use need::*;
    // `native` holds a text file's rows; it reads no other format.
    let holds_rows = engine == Engine::Native;
    let parquet = inputs.iter().any(|i| matches!(i, Input::Parquet { .. }));
    let text = inputs.iter().any(|i| matches!(i, Input::Text { .. }));
    // `turbo` decodes every value of a Parquet file; `auto` compares two of
    // them a page at a time, and gives one beside a text file to `turbo`.
    let decodes = parquet && (text || engine != Engine::Auto);
    let rows = inputs[0].rows().saturating_add(inputs[1].rows());
    let fewest = inputs[0].fewest().saturating_add(inputs[1].fewest());
    let columns = inputs[0].columns().max(inputs[1].columns());
    let bytes = inputs[0].bytes().saturating_add(inputs[1].bytes());
    let mut total = FIXED.saturating_add(THREAD.saturating_mul(threads as u64));
    // What `native` holds of the rows, past the text terms.
    let mut held = 0u64;
    for side in inputs {
        total = total.saturating_add(match side {
            Input::Text {
                rows,
                columns,
                bytes,
                ..
            } if holds_rows => {
                held = held
                    .saturating_add(NATIVE_ROW.saturating_mul(rows))
                    .saturating_add(sixteenths_of(bytes, NATIVE_BYTES_16));
                (TEXT_ROW.saturating_mul(rows)).saturating_add(TEXT_COLUMN.saturating_mul(columns))
            }
            Input::Text { rows, columns, .. } => {
                (TEXT_ROW.saturating_mul(rows)).saturating_add(TEXT_COLUMN.saturating_mul(columns))
            }
            Input::Parquet {
                rows,
                columns,
                bytes,
            } => {
                let cells = rows.saturating_mul(columns);
                if decodes {
                    (TURBO_CELL.saturating_mul(cells))
                        .saturating_add(sixteenths_of(bytes, TURBO_BYTES_16))
                } else {
                    (PARQUET_ROW.saturating_mul(rows))
                        .saturating_add(PARQUET_COLUMN.saturating_mul(columns))
                        .saturating_add(PARQUET_CELL.saturating_mul(cells))
                        .saturating_add(sixteenths_of(bytes, PARQUET_BYTES_16))
                }
            }
        });
    }
    // A pair of one of each pays the dearer of the two.
    let dearer = |t: u64, p: u64| (if text { t } else { 0 }).max(if parquet { p } else { 0 });
    let (mut report, mut copies) = (0u64, 0u64);
    if let Some(per_section) = outputs.report_rows {
        let shown = rows.min(per_section.saturating_mul(REPORT_SECTIONS));
        // The inputs' bytes, in the share of their rows the report shows, were
        // their rows as few as may be: by the most, a file whose short rows are
        // the ones sampled showed a share of what it does.
        let fewest = fewest.clamp(1, rows.max(1));
        let shown_bytes =
            u64::try_from(u128::from(bytes) * u128::from(shown.min(fewest)) / u128::from(fewest))
                .unwrap_or(u64::MAX);
        let per_cell = dearer(TEXT_REPORT_CELL, PARQUET_REPORT_CELL);
        let per_16 = dearer(TEXT_REPORT_BYTES_16, PARQUET_REPORT_BYTES_16);
        report = per_cell
            .saturating_mul(shown.saturating_mul(columns))
            .saturating_add(sixteenths_of(shown_bytes, per_16));
        if held > 0 {
            copies = NATIVE_COPY_ROW
                .saturating_mul(shown)
                .saturating_add(sixteenths_of(shown_bytes, NATIVE_COPY_BYTES_16));
        }
    }
    // `native` copies the rows the report shows out of the rows it holds, and
    // drops what it holds before the report is made from the copies: its peak
    // is the dearer of the two times, not their sum.
    total = total.saturating_add(held.saturating_add(copies).max(report));
    // `native` writes an export from the rows it holds.
    if outputs.export && !holds_rows {
        let per_cell = dearer(TEXT_EXPORT_CELL, PARQUET_EXPORT_CELL);
        let per_16 = dearer(TEXT_EXPORT_BYTES_16, PARQUET_EXPORT_BYTES_16);
        total = total
            .saturating_add(per_cell.saturating_mul(rows.saturating_mul(columns)))
            .saturating_add(sixteenths_of(bytes, per_16));
    }
    total
}

/// The bytes a row of the text pair [`most_rows_for_arenas`] counts takes:
/// gen-data's 20-column CSV rows, 184 bytes on average.
pub const ENV_ROW_BYTES: u64 = 184;

/// The most rows of a 20-column text pair of [`ENV_ROW_BYTES`]-byte rows, both
/// sides together, that a run of the default engine on `threads` threads
/// writing a default report may compare under `limit` and still get an
/// arena a thread ([`arenas`]); for `compara env`.
pub fn most_rows_for_arenas(limit: u64, threads: usize) -> u64 {
    let room = limit / ROOM_FOR_ARENAS;
    let need = |rows: u64| {
        let side = Input::Text {
            rows: rows / 2,
            fewest: rows / 2,
            columns: 20,
            bytes: (rows / 2).saturating_mul(ENV_ROW_BYTES),
        };
        let outputs = Outputs {
            report_rows: Some(50_000),
            export: false,
        };
        need_of([side, side], Engine::Auto, threads, outputs)
    };
    let (mut lo, mut hi) = (0u64, 1u64 << 40);
    if need(0) > room {
        return 0;
    }
    while lo < hi {
        let mid = lo + (hi - lo).div_ceil(2);
        if need(mid) <= room {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    lo
}

/// What [`estimated_need`] knows of the input `spec`: a local file read where
/// it is, a gzip or zstd file whose expanded size is bounded before it is
/// read ([`compressed`]), or a directory, glob or Delta table of at most
/// [`MOST_PARTS`] such files, their rows summed, or of more uncompressed text
/// files, from [`MOST_PARTS`] of them scaled by bytes ([`sampled`]).
pub fn input(spec: &str) -> std::result::Result<Input, &'static str> {
    sized(&crate::source::Named::new(spec)).map(|(input, _)| input)
}

/// [`input`], and the room its decompression takes, or why there is none.
pub(crate) type Sized = std::result::Result<(Input, u64), &'static str>;

/// [`input`], and the room its decompression takes: the heap its decoders
/// hold, what the largest zstd window it needs takes ([`ZSTD_DECODER`]), and
/// inside a container the in-memory file a single compressed input expands
/// into, which [`hold`] takes off the heap limit.
fn sized(named: &crate::source::Named) -> Sized {
    *named.sized.get_or_init(|| look(named))
}

/// [`sized`] of an input not looked at before.
fn look(named: &crate::source::Named) -> Sized {
    let spec = named.spec();
    if spec == "-" {
        return Err("an input is standard input");
    }
    if crate::source::is_remote(spec) {
        return Err("an input is a URL");
    }
    match std::fs::metadata(spec) {
        Ok(meta) if meta.is_file() => file_input(std::path::Path::new(spec), meta.len(), true),
        Ok(meta) if !meta.is_dir() => Err("an input is not a file"),
        _ => parts(named),
    }
}

/// The most parts of a directory, glob or Delta table [`input`] reads, each
/// for [`SAMPLE`] bytes at either end, or for its footer: past them, it reads
/// this many and scales them by bytes ([`sampled`]), rather than read more
/// before the run starts.
pub const MOST_PARTS: usize = 128;

/// [`sized`] of a directory, glob or Delta table: its parts as the comparison
/// will list them, their rows summed and the most columns of any, with the
/// partition columns their paths add.
fn parts(named: &crate::source::Named) -> Sized {
    let unlisted = |_| "a directory or glob could not be listed";
    let files = named
        .files()
        .map_err(unlisted)?
        .ok_or("an input is not a file")?;
    let partitions = crate::source::partition_columns(files).map_err(unlisted)? as u64;
    if files.len() > MOST_PARTS {
        return Ok((with_partitions(sampled(files)?, partitions), 0));
    }
    let mut sum: Option<(Input, u64)> = None;
    for (_, path) in files {
        let bytes = std::fs::metadata(path)
            .map_err(|_| "an input cannot be read")?
            .len();
        let (part, decoder) = file_input(path, bytes, false)?;
        sum = Some(match (sum, part) {
            (None, part) => (part, decoder),
            (
                Some((
                    Input::Text {
                        rows,
                        fewest,
                        columns,
                        bytes,
                    },
                    held,
                )),
                Input::Text {
                    rows: r,
                    fewest: f,
                    columns: c,
                    bytes: b,
                },
            ) => (
                Input::Text {
                    rows: rows.saturating_add(r),
                    fewest: fewest.saturating_add(f),
                    columns: columns.max(c),
                    bytes: bytes.saturating_add(b),
                },
                held.max(decoder),
            ),
            (
                Some((
                    Input::Parquet {
                        rows,
                        columns,
                        bytes,
                    },
                    held,
                )),
                Input::Parquet {
                    rows: r,
                    columns: c,
                    bytes: b,
                },
            ) => (
                Input::Parquet {
                    rows: rows.saturating_add(r),
                    columns: columns.max(c),
                    bytes: bytes.saturating_add(b),
                },
                held.max(decoder),
            ),
            _ => return Err("a directory or glob holds text and Parquet parts"),
        });
    }
    let (input, held) = sum.ok_or("a directory or glob has no parts")?;
    Ok((with_partitions(input, partitions), held))
}

/// `input` with the `partitions` columns its parts' paths add.
fn with_partitions(input: Input, partitions: u64) -> Input {
    match input {
        Input::Text {
            rows,
            fewest,
            columns,
            bytes,
        } => Input::Text {
            rows,
            fewest,
            columns: columns.saturating_add(partitions),
            bytes,
        },
        Input::Parquet {
            rows,
            columns,
            bytes,
        } => Input::Parquet {
            rows,
            columns: columns.saturating_add(partitions),
            bytes,
        },
    }
}

/// The bytes at the start of a part [`sampled`] reads to tell its format:
/// as many as [`crate::source::compression`] looks at.
const MAGIC: u64 = 6;

/// [`parts`] of more than [`MOST_PARTS`] parts, `files`: every part's first
/// [`MAGIC`] bytes, to know it is uncompressed text, and [`MOST_PARTS`] of
/// them read as [`file_input`] reads a file (at most [`SAMPLE`] bytes at
/// either end of each): the [`MOST_PARTS`]/2 largest, and as many more spread
/// evenly in path order over the rest ([`sample`]). Each part left out is
/// counted at the most lines a byte of any part read has, and one more row
/// for its end, as a part read is counted ([`text_rows`]).
///
/// The largest parts are read so that most of the bytes are counted, not
/// scaled; the spread ones, so that the lines a byte holds are seen in
/// parts of every size and place. Parquet parts are not scaled, since how many rows a
/// stored byte holds goes with how they are encoded, and neither are
/// compressed ones, whose stored bytes do not say what they expand to: a
/// directory that holds either gets no estimate.
fn sampled(files: &[(String, std::path::PathBuf)]) -> std::result::Result<Input, &'static str> {
    use std::io::Read;
    let mut sizes = Vec::with_capacity(files.len());
    for (_, path) in files {
        let file = std::fs::File::open(path).map_err(|_| "an input cannot be read")?;
        let bytes = file
            .metadata()
            .map_err(|_| "an input cannot be read")?
            .len();
        let mut head = Vec::with_capacity(MAGIC as usize);
        file.take(MAGIC)
            .read_to_end(&mut head)
            .map_err(|_| "an input cannot be read")?;
        if crate::source::compression(&head).is_some() {
            return Err("a directory or glob of more than 128 parts holds compressed parts");
        }
        if head.starts_with(b"PAR1") {
            return Err("a directory or glob of more than 128 parts holds Parquet parts");
        }
        sizes.push(bytes);
    }
    let read = sample(&sizes);
    let (mut rows, mut fewest, mut columns, mut bytes) = (0u64, 0u64, 0u64, 0u64);
    // The most lines a byte of any part read has (its rows but the one its
    // end adds), as lines over bytes, compared as fractions.
    let mut densest = (0u64, 1u64);
    let (mut left_bytes, mut left_parts) = (0u64, 0u64);
    for (((_, path), &size), &read) in files.iter().zip(&sizes).zip(&read) {
        bytes = bytes.saturating_add(size);
        if !read {
            left_bytes = left_bytes.saturating_add(size);
            left_parts += 1;
            continue;
        }
        let Input::Text {
            rows: r,
            fewest: f,
            columns: c,
            ..
        } = file_input(path, size, false)?.0
        else {
            return Err("a directory or glob of more than 128 parts holds Parquet parts");
        };
        rows = rows.saturating_add(r);
        fewest = fewest.saturating_add(f);
        columns = columns.max(c);
        let lines = r.saturating_sub(1);
        if u128::from(lines) * u128::from(densest.1)
            > u128::from(densest.0) * u128::from(size.max(1))
        {
            densest = (lines, size.max(1));
        }
    }
    let scaled = u128::from(left_bytes) * u128::from(densest.0);
    let scaled = u64::try_from(scaled.div_ceil(u128::from(densest.1))).unwrap_or(u64::MAX);
    Ok(Input::Text {
        rows: rows.saturating_add(scaled).saturating_add(left_parts),
        // A part left out has a row or more.
        fewest: fewest.saturating_add(left_parts),
        columns,
        bytes,
    })
}

/// Which of the parts of `sizes` bytes, in path order, [`sampled`] reads:
/// the [`MOST_PARTS`]/2 largest (the first in path order of equal ones), and
/// [`MOST_PARTS`]/2 of the rest, evenly spaced from the first. `sizes` holds
/// more than [`MOST_PARTS`].
fn sample(sizes: &[u64]) -> Vec<bool> {
    let mut read = vec![false; sizes.len()];
    let mut by_size: Vec<usize> = (0..sizes.len()).collect();
    by_size.sort_by_key(|&i| (std::cmp::Reverse(sizes[i]), i));
    for &i in by_size.iter().take(MOST_PARTS / 2) {
        read[i] = true;
    }
    let rest: Vec<usize> = (0..sizes.len()).filter(|&i| !read[i]).collect();
    let spread = MOST_PARTS - MOST_PARTS / 2;
    // More of the rest than are taken from it, so no two steps land on one.
    for k in 0..spread.min(rest.len()) {
        read[rest[k * rest.len() / spread]] = true;
    }
    read
}

/// [`sized`] of one local file of `bytes` bytes. `single`: whether it is an
/// input by itself, and not a part of one ([`compressed`]).
fn file_input(
    path: &std::path::Path,
    bytes: u64,
    single: bool,
) -> std::result::Result<(Input, u64), &'static str> {
    use std::io::Read;
    let unread = |_| "an input cannot be read";
    let mut file = std::fs::File::open(path).map_err(unread)?;
    let mut head = Vec::with_capacity(SAMPLE);
    (&mut file)
        .take(SAMPLE as u64)
        .read_to_end(&mut head)
        .map_err(unread)?;
    match crate::source::compression(&head) {
        Some(kind @ ("gzip" | "zstd")) => return compressed(path, bytes, kind, single),
        Some(_) => return Err("an input is compressed in a format not read"),
        None => {}
    }
    if head.starts_with(b"PAR1") {
        let f = crate::parquet::figures(path).ok_or("a Parquet input's footer was not read")?;
        return Ok((
            Input::Parquet {
                rows: f.rows,
                columns: f.columns,
                bytes: f.expanded,
            },
            0,
        ));
    }
    let tail = file_tail(path, bytes).map_err(unread)?;
    let (rows, fewest) = text_rows(bytes, &head, &tail);
    let (mut first, mut read) = (FirstRow::of(&head), head.len());
    while !first.ended && head.len() == SAMPLE {
        if read >= FIRST_ROW {
            return Err("an input's first row does not end in its first 4 MB");
        }
        head.clear();
        (&mut file)
            .take(SAMPLE as u64)
            .read_to_end(&mut head)
            .map_err(unread)?;
        first.read(&head);
        read += head.len();
    }
    Ok((
        Input::Text {
            rows,
            fewest,
            columns: first.columns(),
            bytes,
        },
        0,
    ))
}

/// The heap a zstd decoder holds besides its window: its context and a
/// block's buffers, 128 KB each.
const ZSTD_DECODER: u64 = 1 << 20;

/// The largest window the zstd decoder takes when a frame does not say: the
/// library's default limit, past which it refuses the frame.
const ZSTD_WINDOW_MOST: u64 = 1 << 27;

/// The compressed bytes the estimate's sample decode may read: a sample's
/// worth of output needs no more compressed input than the sample, plus the
/// walk's [`MOST_ZSTD_STEPS`] steps at 8 bytes each (an empty skippable
/// frame). A file with content shorter than the sample and a long run of
/// skippable frames after it made the decoder stream every compressed byte
/// to prove the content had ended (~0.3 s for 64 MB here); the sample stops
/// at this room instead.
const SAMPLE_ROOM: u64 = SAMPLE as u64 + MOST_ZSTD_STEPS as u64 * 8;

/// The buffer a gzip input's sample is read through: what `flate2`'s own
/// reader takes when it is handed a file, so the file is read as it was.
const GZIP_SAMPLE_IN: usize = 32 << 10;

/// The file the sample decode reads, stopped at its room: `spent` says the
/// decoder asked for bytes past the room and the file had one to give (the
/// cap, not the file's end, stopped the sample).
struct SampleRoom {
    file: std::fs::File,
    left: u64,
    spent: bool,
}

impl std::io::Read for SampleRoom {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.left == 0 {
            // The room is gone: probe the file for one byte, so a file that
            // grew past the size measured for it is not called ended here,
            // and one that really ended at the room is not called cut.
            let mut probe = [0u8; 1];
            if std::io::Read::read(&mut self.file, &mut probe)? > 0 {
                self.spent = true;
            }
            return Ok(0);
        }
        let most = buf
            .len()
            .min(usize::try_from(self.left).unwrap_or(usize::MAX));
        let n = std::io::Read::read(&mut self.file, &mut buf[..most])?;
        self.left -= n as u64;
        Ok(n)
    }
}

/// [`file_input`] of a gzip or zstd file of `bytes` bytes, where what it
/// expands to is bounded before it is read:
///
/// - zstd: the sum of its frames' content sizes, which a frame's header
///   holds when the compressor knew it ([`zstd_frames`]);
/// - otherwise, for a `single` input, the most it may expand to before it is
///   refused ([`crate::source::expansion_bound`]).
///
/// A part is held to that bound as well when it is read, but is not
/// estimated from it: the bound is a gigabyte at least, so a few parts are
/// put past half of most limits, and a table of small ones would be
/// decompressed once more, up to a sample of each, to choose arenas its run
/// takes no less time with.
///
/// gzip's own size field is not a bound: it holds the last member's size
/// alone, modulo 4 GB, so a file of several members, or of 4 GB or more,
/// expands past it. The rows are predicted from the first [`SAMPLE`] bytes
/// it expands to, decompressed here; its last bytes cannot be had without
/// decompressing all of it.
fn compressed(
    path: &std::path::Path,
    bytes: u64,
    kind: &str,
    single: bool,
) -> std::result::Result<(Input, u64), &'static str> {
    use std::io::Read;
    let frames = if kind == "zstd" {
        zstd_frames(path, bytes)
    } else {
        None
    };
    let expanded = match frames {
        Some(f) if f.content.is_some() => f.content,
        _ if single => crate::source::expansion_bound(bytes),
        _ => None,
    }
    .ok_or(if kind == "zstd" {
        "a zstd input's frames do not say what it expands to"
    } else {
        "a gzip input does not say what it expands to"
    })?;
    let decoder = if kind == "zstd" {
        frames
            .map_or(ZSTD_WINDOW_MOST, |f| f.window.min(ZSTD_WINDOW_MOST))
            .saturating_add(ZSTD_DECODER)
    } else {
        0
    };
    let file = std::fs::File::open(path).map_err(|_| "an input cannot be read")?;
    let mut source = SampleRoom {
        file,
        left: SAMPLE_ROOM,
        spent: false,
    };
    // The sample's buffers are taken with a check: the decoder's input
    // buffer (zstd's 128 KB) and the sample's own room. Taken without one,
    // they had no failure path but the abort, and under a heap limit of a
    // megabyte or so the decoder's buffer was the allocation that met it.
    // Without them the estimate is not made, and the run says what it needs.
    let size = if kind == "gzip" {
        GZIP_SAMPLE_IN
    } else {
        zstd::zstd_safe::DCtx::in_size()
    };
    let (mut buffer, mut head) = (Vec::new(), Vec::new());
    if !beside_promises(size.saturating_add(SAMPLE), || {
        buffer.try_reserve_exact(size).is_ok() && head.try_reserve_exact(SAMPLE).is_ok()
    }) {
        return Err("a compressed input's sample has no room to be decompressed");
    }
    buffer.resize(size, 0u8);
    let mut failed = false;
    {
        let input = crate::buffered::Buffered::with_buffer(&mut source, buffer.into_boxed_slice());
        let mut reader: Box<dyn Read + '_> = if kind == "gzip" {
            Box::new(flate2::bufread::MultiGzDecoder::new(input))
        } else {
            Box::new(
                zstd::stream::read::Decoder::with_buffer(input)
                    .map_err(|_| "a compressed input does not decompress")?,
            )
        };
        let mut chunk = [0u8; 8192];
        while head.len() < SAMPLE {
            let want = (SAMPLE - head.len()).min(chunk.len());
            match reader.read(&mut chunk[..want]) {
                Ok(0) => break,
                Ok(n) => head.extend_from_slice(&chunk[..n]),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
    }
    // The room, not the file's end, stopped the sample (a byte was there
    // past the room): the content may go on past it, so the expansion found
    // above stands unless the sample ended the content within the room.
    let cut = source.spent;
    if failed && !cut {
        return Err("a compressed input does not decompress");
    }
    if head.starts_with(b"PAR1") || crate::source::compression(&head).is_some() {
        return Err("a compressed input holds Parquet or another compressed file");
    }
    // All of it in the sample: its size is known.
    let expanded = if head.len() < SAMPLE && !cut {
        head.len() as u64
    } else {
        expanded.max(head.len() as u64)
    };
    // A single input expands into an in-memory file while it fits the
    // budget, and inside a container that file is taken off the heap limit
    // the choice is made under (`crate::source`); a part goes to a file on
    // disk.
    let in_memory = if single && contained().is_some() {
        expanded.min(in_memory_budget())
    } else {
        0
    };
    let first = FirstRow::of(&head);
    if !first.ended && head.len() == SAMPLE {
        return Err("a compressed input's first row is longer than what is read of it here");
    }
    let (rows, fewest) = text_rows(expanded, &head, b"");
    Ok((
        Input::Text {
            rows,
            fewest,
            columns: first.columns(),
            bytes: expanded,
        },
        decoder.saturating_add(in_memory),
    ))
}

/// What a zstd file's frame headers say: what its frames expand to, if each
/// says, and the largest window one asks of the decoder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ZstdFrames {
    content: Option<u64>,
    window: u64,
}

/// The most blocks and skippable frames [`zstd_frames`] steps over to find
/// the frames' ends: a block is at most 128 KB, so this walks a file of a few
/// gigabytes, three bytes read a block. A skippable frame may be as short as
/// 8 bytes, so they count too: a file of them is walked no further than one
/// of blocks.
const MOST_ZSTD_STEPS: u32 = 1 << 15;

/// [`ZstdFrames`] of the zstd file `path` of `bytes` bytes, from its frames'
/// headers, stepping over each frame's blocks by their headers to the next
/// frame (skippable frames are stepped over whole); `None` where a header is
/// not a zstd frame's or the walk would pass [`MOST_ZSTD_STEPS`].
fn zstd_frames(path: &std::path::Path, bytes: u64) -> Option<ZstdFrames> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = std::fs::File::open(path).ok()?;
    let mut read = |at: u64, buf: &mut [u8]| -> Option<()> {
        file.seek(SeekFrom::Start(at)).ok()?;
        file.read_exact(buf).ok()
    };
    let mut steps = 0u32;
    let mut step = || {
        steps += 1;
        (steps <= MOST_ZSTD_STEPS).then_some(())
    };
    let mut at = 0u64;
    let mut frames = ZstdFrames {
        content: Some(0),
        window: 0,
    };
    while at < bytes {
        let mut word = [0u8; 4];
        read(at, &mut word)?;
        let magic = u32::from_le_bytes(word);
        if magic & 0xffff_fff0 == 0x184d_2a50 {
            step()?;
            read(at + 4, &mut word)?;
            at = at.checked_add(8 + u64::from(u32::from_le_bytes(word)))?;
            continue;
        }
        if magic != 0xfd2f_b528 {
            return None;
        }
        // Frame header descriptor, window descriptor, dictionary id, content size.
        let mut h = [0u8; 14];
        // `bytes` is the size the walk started from: a file grown since may
        // still read past it, so the header's room is counted from it alone.
        let n = bytes.saturating_sub(at + 4).min(14) as usize;
        read(at + 4, &mut h[..n])?;
        let fhd = *h.first()?;
        if fhd & 0x08 != 0 {
            return None;
        }
        let single = fhd & 0x20 != 0;
        let dictionary = [0usize, 1, 2, 4][usize::from(fhd & 3)];
        let size_bytes = match fhd >> 6 {
            0 => usize::from(single),
            1 => 2,
            2 => 4,
            _ => 8,
        };
        let at_size = 1 + usize::from(!single) + dictionary;
        if at_size + size_bytes > n {
            return None;
        }
        let size = (size_bytes > 0).then(|| {
            let v = h[at_size..at_size + size_bytes]
                .iter()
                .rev()
                .fold(0u64, |v, &b| v << 8 | u64::from(b));
            if size_bytes == 2 { v + 256 } else { v }
        });
        let window = if single {
            size?
        } else {
            let wd = h[1];
            let base = 1u64 << (10 + u32::from(wd >> 3));
            base + base / 8 * u64::from(wd & 7)
        };
        frames.window = frames.window.max(window);
        frames.content = match (frames.content, size) {
            (Some(c), Some(s)) => c.checked_add(s),
            _ => None,
        };
        at += 4 + (at_size + size_bytes) as u64;
        loop {
            step()?;
            let mut bh = [0u8; 3];
            read(at, &mut bh)?;
            let v = u32::from(bh[0]) | u32::from(bh[1]) << 8 | u32::from(bh[2]) << 16;
            let stored = match (v >> 1) & 3 {
                0 | 2 => u64::from(v >> 3),
                1 => 1,
                _ => return None,
            };
            at = at.checked_add(3 + stored)?;
            if v & 1 != 0 {
                break;
            }
        }
        if fhd & 0x04 != 0 {
            at += 4;
        }
    }
    (at == bytes).then_some(frames)
}

/// The last [`SAMPLE`] bytes of the file `path` of `bytes` bytes, past the
/// first [`SAMPLE`] that [`input`] has read: all the rest of a file of up to
/// twice that, and none of one no longer than a sample.
fn file_tail(path: &std::path::Path, bytes: u64) -> std::io::Result<Vec<u8>> {
    use std::io::{Read, Seek, SeekFrom};
    let from = bytes.saturating_sub(SAMPLE as u64).max(SAMPLE as u64);
    if from >= bytes {
        return Ok(Vec::new());
    }
    let mut file = std::fs::File::open(path)?;
    file.seek(SeekFrom::Start(from))?;
    let mut tail = Vec::with_capacity((bytes - from) as usize);
    file.take(bytes - from).read_to_end(&mut tail)?;
    Ok(tail)
}

/// The most of a text input's start [`file_input`] reads to where its first
/// row ends: the names of 100,000 columns and more. A longer one gets no
/// estimate.
const FIRST_ROW: usize = 4 << 20;

/// Counts the columns of a text input from its start, block after block, until
/// its first row ends: the members of a JSON input's first object, those of
/// objects in it too, else one more than the commonest of the delimiters
/// sniffed for in the first line. That may count a quoted one too many, which
/// only raises the estimate.
#[derive(Default)]
struct FirstRow {
    /// Whether it is JSON: known at the first byte that is not blank.
    json: Option<bool>,
    /// Whether the row's end was seen.
    ended: bool,
    members: u64,
    /// How many of the objects open here the next byte is in.
    depth: u32,
    quoted: bool,
    escaped: bool,
    delimiters: [u64; 4],
}

impl FirstRow {
    fn of(start: &[u8]) -> FirstRow {
        let mut row = FirstRow::default();
        row.read(start.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(start));
        row
    }

    fn read(&mut self, block: &[u8]) {
        for &b in block {
            if self.ended {
                return;
            }
            if self.json.is_none() && !b.is_ascii_whitespace() {
                self.json = Some(matches!(b, b'{' | b'['));
            }
            match self.json {
                Some(true) => self.of_json(b),
                Some(false) if matches!(b, b'\n' | b'\r') => self.ended = true,
                // A tab before the first name stands for an empty one.
                _ => {
                    for (count, delimiter) in self.delimiters.iter_mut().zip(*b",\t;|") {
                        *count += u64::from(b == delimiter);
                    }
                }
            }
        }
    }

    fn of_json(&mut self, b: u8) {
        if self.quoted {
            self.quoted = self.escaped || b != b'"';
            self.escaped = !self.escaped && b == b'\\';
            return;
        }
        match b {
            b'"' => self.quoted = true,
            b':' => self.members += 1,
            b'{' => self.depth += 1,
            b'}' => {
                self.depth = self.depth.saturating_sub(1);
                self.ended = self.depth == 0;
            }
            _ => {}
        }
    }

    fn columns(&self) -> u64 {
        match self.json {
            Some(true) => self.members.max(1),
            _ => self.delimiters.iter().max().unwrap_or(&0) + 1,
        }
    }
}

/// Whether a text input that begins with `head` is a JSON array of objects,
/// whose rows need not have a line each.
fn is_array(head: &[u8]) -> bool {
    let head = head.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(head);
    let rest = head.trim_ascii_start().strip_prefix(b"[");
    rest.is_some_and(|rest| rest.trim_ascii_start().starts_with(b"{"))
}

/// How often one object of a JSON array ends in `s` and the next begins. Those
/// of an array in a row are among them, which only raises the estimate.
fn objects_apart(s: &[u8]) -> u64 {
    let (mut count, mut seen) = (0, b' ');
    for &b in s.iter().filter(|b| !b.is_ascii_whitespace()) {
        count += u64::from(seen == b',' && b == b'{');
        seen = if b == b',' && seen != b'}' { b' ' } else { b };
    }
    count
}

/// The rows of a text input of `bytes` bytes that begins with `head` and
/// ends with `tail` ([`file_tail`]): its lines, or the objects of a JSON array,
/// counted when the two are all of it, else the more of the two predictions
/// from those each holds; and the fewer of the two.
///
/// A prediction from the head alone was low by as much as the head's lines
/// were longer than the rest's: a header, a few wide rows or a long first
/// record ahead of narrow ones. The tail adds one read of the same size and
/// takes in what the head misses, short of a file whose head and tail both
/// hold longer lines than its middle.
fn text_rows(bytes: u64, head: &[u8], tail: &[u8]) -> (u64, u64) {
    // A byte count of at most 255 at a time, which the compiler vectorises:
    // counted into a u64 a byte at a time, it took about 5 instructions a
    // byte, all of a directory's estimate.
    let lines = |s: &[u8], end: u8| {
        s.chunks(255)
            .map(|c| u64::from(c.iter().fold(0u8, |n, &b| n + u8::from(b == end))))
            .sum::<u64>()
    };
    let array = is_array(head);
    // Lines may end in a carriage return alone.
    let returns = !array && !head.contains(&b'\n') && head.contains(&b'\r');
    let ends = |s: &[u8]| match (array, returns) {
        (true, _) => objects_apart(s),
        (_, true) => lines(s, b'\r'),
        _ => lines(s, b'\n'),
    };
    if (head.len() + tail.len()) as u64 >= bytes || head.is_empty() {
        let rows = ends(head) + ends(tail) + 1;
        return (rows, rows);
    }
    let predicted = |s: &[u8]| {
        bytes
            .saturating_mul(ends(s) + 1)
            .div_ceil(s.len().max(1) as u64)
    };
    let first = predicted(head);
    let last = if tail.is_empty() {
        first
    } else {
        predicted(tail)
    };
    (first.max(last), first.min(last))
}

/// Hands memory the allocator holds but nothing uses back to the system, after
/// an engine that ran out of it: the next engine starts from what it needs,
/// not from what the last one left in the allocator's free lists.
pub fn release_free() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        unsafe extern "C" {
            fn malloc_trim(pad: usize) -> std::ffi::c_int;
        }
        // SAFETY: malloc_trim only returns free memory to the system.
        unsafe {
            malloc_trim(0);
        }
    }
}

/// How much of a file written from its start to its end has been handed to
/// the disk ([`write_behind`]): every `stretch` bytes, the stretch is, and
/// the one before it waited for.
pub struct HandedOver {
    stretch: u64,
    written: u64,
    started: u64,
    previous: Option<(u64, u64)>,
}

impl HandedOver {
    /// Of a file written from `offset` on.
    pub fn at(offset: u64, stretch: u64) -> Self {
        HandedOver {
            stretch,
            written: offset,
            started: offset,
            previous: None,
        }
    }

    /// `n` bytes more were written to `file`.
    pub fn wrote(&mut self, file: &std::fs::File, n: u64) {
        self.written += n;
        if self.written - self.started >= self.stretch {
            self.rest(file);
        }
    }

    /// `n` bytes more were written to `file`, by the kernel in one go: from a
    /// stretch on they are waited for with what was handed over before them,
    /// rather than left in flight beside as many more.
    pub fn copied(&mut self, file: &std::fs::File, n: u64) {
        self.written += n;
        let len = self.written - self.started;
        if len >= self.stretch {
            let from = self.previous.take().map_or(self.started, |(at, _)| at);
            let all = Some((from, self.written - from));
            write_behind(file, self.started, len, all);
            self.started = self.written;
        }
    }

    /// Hands over what was written since the last stretch, if anything.
    pub fn rest(&mut self, file: &std::fs::File) {
        let len = self.written - self.started;
        if len > 0 {
            write_behind(file, self.started, len, self.previous);
            self.previous = Some((self.started, len));
            self.started = self.written;
        }
    }
}

/// [`write_behind`] in a `Write`, by [`HandedOver`], 16 MB at a time.
pub struct WriteBehind {
    file: std::fs::File,
    handed: HandedOver,
}

impl WriteBehind {
    const STRETCH: u64 = 16 << 20;

    pub fn new(file: std::fs::File) -> Self {
        WriteBehind {
            file,
            handed: HandedOver::at(0, Self::STRETCH),
        }
    }
}

impl std::io::Write for WriteBehind {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        let n = self.file.write(buf)?;
        self.handed.wrote(&self.file, n as u64);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()?;
        self.handed.rest(&self.file);
        Ok(())
    }
}

#[cfg(target_os = "linux")]
mod flush {
    use std::ffi::{c_int, c_uint};
    use std::os::fd::AsRawFd;

    unsafe extern "C" {
        fn sync_file_range(fd: c_int, offset: i64, nbytes: i64, flags: c_uint) -> c_int;
        fn posix_fadvise(fd: c_int, offset: i64, len: i64, advice: c_int) -> c_int;
    }

    const WAIT_BEFORE: c_uint = 1;
    const WRITE: c_uint = 2;
    const WAIT_AFTER: c_uint = 4;
    const DONTNEED: c_int = 4;

    pub fn start(file: &std::fs::File, at: u64, len: u64) {
        // SAFETY: a valid descriptor; the call only schedules writeback.
        unsafe {
            sync_file_range(file.as_raw_fd(), at as i64, len as i64, WRITE);
        }
    }

    pub fn wait(file: &std::fs::File, at: u64, len: u64) {
        // SAFETY: as above; this one waits for the writeback to finish.
        unsafe {
            sync_file_range(
                file.as_raw_fd(),
                at as i64,
                len as i64,
                WAIT_BEFORE | WRITE | WAIT_AFTER,
            );
        }
    }

    pub fn all_and_forget(file: &std::fs::File) {
        let fd = file.as_raw_fd();
        // SAFETY: as above; a length of 0 is "to the end of the file".
        unsafe {
            sync_file_range(fd, 0, 0, WAIT_BEFORE | WRITE | WAIT_AFTER);
            posix_fadvise(fd, 0, 0, DONTNEED);
        }
    }

    /// The flags passed to the unsafe calls above are the C library's.
    #[test]
    fn the_flags_are_the_c_library_s() {
        assert_eq!(WAIT_BEFORE, libc::SYNC_FILE_RANGE_WAIT_BEFORE);
        assert_eq!(WRITE, libc::SYNC_FILE_RANGE_WRITE);
        assert_eq!(WAIT_AFTER, libc::SYNC_FILE_RANGE_WAIT_AFTER);
        assert_eq!(DONTNEED, libc::POSIX_FADV_DONTNEED);
    }
}

#[cfg(not(target_os = "linux"))]
mod flush {
    pub fn start(_: &std::fs::File, _: u64, _: u64) {}
    pub fn wait(_: &std::fs::File, _: u64, _: u64) {}
    pub fn all_and_forget(_: &std::fs::File) {}
}

/// The memory limit of the container (cgroup) this process runs in, if any.
pub fn container_limit() -> Option<u64> {
    cgroup_limit()
}

/// The tightest memory limit on this process's cgroup or any cgroup above it,
/// v2 or v1. A limit at or past 2^60 is the kernel's way of saying none.
fn cgroup_limit() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let own = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let mut best: Option<u64> = None;
        let mut take = |v: Option<u64>| {
            if let Some(v) = v.filter(|&v| v < (1u64 << 60)) {
                best = Some(best.map_or(v, |b| b.min(v)));
            }
        };
        for line in own.lines() {
            let mut parts = line.splitn(3, ':');
            let (id, controllers, path) = (parts.next(), parts.next(), parts.next());
            let (Some(id), Some(controllers), Some(path)) = (id, controllers, path) else {
                continue;
            };
            let (root, file) = if id == "0" && controllers.is_empty() {
                ("/sys/fs/cgroup", "memory.max")
            } else if controllers.split(',').any(|c| c == "memory") {
                ("/sys/fs/cgroup/memory", "memory.limit_in_bytes")
            } else {
                continue;
            };
            // Inside a container the path can name the host's hierarchy while
            // the container sees its own cgroup at the root, so the root is
            // read as well as every level of the path.
            let mut dir = std::path::PathBuf::from(root);
            take(read_number(&dir.join(file)));
            for part in path.split('/').filter(|p| !p.is_empty()) {
                dir.push(part);
                take(read_number(&dir.join(file)));
            }
        }
        best
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

#[cfg(target_os = "linux")]
fn read_number(path: &std::path::Path) -> Option<u64> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

#[cfg(target_os = "linux")]
mod os {
    use super::Memory;

    pub fn probe() -> Option<Memory> {
        let text = std::fs::read_to_string("/proc/meminfo").ok()?;
        let field = |name: &str| -> Option<u64> {
            let line = text.lines().find(|l| l.starts_with(name))?;
            let kb: u64 = line[name.len()..]
                .trim()
                .trim_end_matches("kB")
                .trim()
                .parse()
                .ok()?;
            Some(kb << 10)
        };
        let limit = field("MemTotal:")?;
        // Kernels before 3.14 have no MemAvailable; free memory is the nearest
        // thing they report, and it undercounts, which only errs towards the
        // plan that is safe on a full machine.
        let available = field("MemAvailable:").or_else(|| field("MemFree:"))?;
        Some(Memory { limit, available })
    }
}

#[cfg(target_os = "macos")]
mod os {
    use super::Memory;
    use std::ffi::{c_char, c_int, c_void};

    unsafe extern "C" {
        fn sysctlbyname(
            name: *const c_char,
            oldp: *mut c_void,
            oldlenp: *mut usize,
            newp: *mut c_void,
            newlen: usize,
        ) -> c_int;
    }

    /// Physical memory. macOS keeps most of it busy as cache and compresses
    /// rather than reports what is free, so what is available is taken to be
    /// the whole of it -- the page cache gives way to a comparison as it would
    /// to any other reader.
    pub fn probe() -> Option<Memory> {
        let mut total: u64 = 0;
        let mut len = std::mem::size_of::<u64>();
        // SAFETY: the name is NUL-terminated, and `total` is a u64 whose size
        // is passed in `len`, which is what hw.memsize writes.
        let rc = unsafe {
            sysctlbyname(
                c"hw.memsize".as_ptr(),
                (&raw mut total).cast(),
                &mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        (rc == 0 && total > 0).then_some(Memory {
            limit: total,
            available: total,
        })
    }
}

#[cfg(windows)]
mod os {
    use super::Memory;

    #[repr(C)]
    struct MemoryStatusEx {
        length: u32,
        memory_load: u32,
        total_phys: u64,
        avail_phys: u64,
        total_page_file: u64,
        avail_page_file: u64,
        total_virtual: u64,
        avail_virtual: u64,
        avail_extended_virtual: u64,
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GlobalMemoryStatusEx(buffer: *mut MemoryStatusEx) -> i32;
    }

    pub fn probe() -> Option<Memory> {
        let mut status = MemoryStatusEx {
            length: std::mem::size_of::<MemoryStatusEx>() as u32,
            memory_load: 0,
            total_phys: 0,
            avail_phys: 0,
            total_page_file: 0,
            avail_page_file: 0,
            total_virtual: 0,
            avail_virtual: 0,
            avail_extended_virtual: 0,
        };
        // SAFETY: `status` is a MEMORYSTATUSEX with its length set, which is
        // all the call asks of its argument.
        let ok = unsafe { GlobalMemoryStatusEx(&mut status) };
        (ok != 0 && status.total_phys > 0).then_some(Memory {
            limit: status.total_phys,
            available: status.avail_phys,
        })
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
mod os {
    pub fn probe() -> Option<super::Memory> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `/proc/self/maps` says of a block decides whether its growth is
    /// promised as a copy or in place, so only a private writable mapping
    /// with no file and no name but glibc's own counts as a block's own: the
    /// program break's heap, a file, a stack or a read-only mapping does not.
    #[test]
    fn a_mapping_is_a_block_s_own_only_if_anonymous() {
        let kind = |line: &str| maps::parse(line.as_bytes()).map(|(_, _, k)| k);
        let anon = Some(maps::Kind::Anonymous);
        let other = Some(maps::Kind::Other);
        assert_eq!(
            maps::parse(b"7f56bcf84000-7f56bd185000 rw-p 00000000 00:00 0 "),
            Some((0x7f56_bcf8_4000, 0x7f56_bd18_5000, maps::Kind::Anonymous))
        );
        assert_eq!(
            kind("7f0000000000-7f0000100000 rw-p 00000000 00:00 0"),
            anon
        );
        assert_eq!(
            kind("7f0000000000-7f0000100000 rw-p 00000000 00:00 0   [anon: glibc: malloc]"),
            anon
        );
        assert_eq!(
            kind("55d0a000-55d0c000 rw-p 00000000 00:00 0      [heap]"),
            other
        );
        assert_eq!(
            kind("7f0000000000-7f0000100000 rw-p 00000000 00:00 0   [anon: glibc: malloc arena]"),
            other
        );
        assert_eq!(
            kind("7ffc0000-7ffd0000 rw-p 00000000 00:00 0      [stack]"),
            other
        );
        assert_eq!(
            kind("7f0000000000-7f0000100000 r--p 00000000 00:00 0"),
            other
        );
        assert_eq!(
            kind("7f0000000000-7f0000100000 rw-p 00001000 08:01 1234   /usr/lib/libc.so.6"),
            other
        );
        assert_eq!(kind("not a mapping"), None);
    }

    /// A block counts as mapped only if it and its chunk header lie inside
    /// one anonymous mapping; every remembered block of the size asked for
    /// must, and a size nothing was remembered at is not mapped. Lines past
    /// what a line holds, and the last line without its newline, are read.
    #[test]
    fn every_block_of_a_size_must_lie_in_its_own_mapping() {
        let long = format!("10000-20000 r-xp 00000000 08:01 7 /{}\n", "x".repeat(400));
        let maps = format!(
            "{long}100000-200000 rw-p 00000000 00:00 0 \n\
             200000-300000 rw-p 00000000 00:00 0      [heap]\n\
             400000-500000 rw-p 00000000 00:00 0 "
        );
        let all = |blocks: &[(usize, usize)], size| all_mapped(maps.as_bytes(), blocks, size);
        assert!(all(&[(0x100010, 0x1000)], 0x1000));
        assert!(all(&[(0x400010, 0xfff0)], 0xfff0));
        // Its header outside the mapping, or its end.
        assert!(!all(&[(0x100008, 0x1000)], 0x1000));
        assert!(!all(&[(0x1ff000, 0x2000)], 0x2000));
        // In the heap, in a file, or nowhere.
        assert!(!all(&[(0x200010, 0x1000)], 0x1000));
        assert!(!all(&[(0x10010, 0x1000)], 0x1000));
        assert!(!all(&[(0x300010, 0x1000)], 0x1000));
        // Two of the size, one in the heap: not all.
        assert!(!all(&[(0x100010, 0x1000), (0x200010, 0x1000)], 0x1000));
        // Two of the size, both mapped; one of another size, in the heap.
        assert!(all(
            &[(0x100010, 0x1000), (0x400010, 0x1000), (0x200010, 8)],
            0x1000
        ));
        // Nothing of that size remembered.
        assert!(!all(&[(0x100010, 0x1000)], 0x2000));
        assert!(!all(&[], 0x1000));
    }

    /// A block is remembered only if it was grown while watching, as the
    /// reader watching's, and followed when grown again with or without
    /// watching; a new reader's block takes another reader's slot, never one
    /// of its own reader's, and with every slot its reader's, none is
    /// trusted again rather than one guessed at.
    #[test]
    fn grown_blocks_are_followed_and_kept_by_reader() {
        std::thread::spawn(|| {
            let slots = || GROWN.with(std::cell::Cell::get);
            let held = |at: usize| slots().iter().find(|s| s.0 == at).map(|s| s.2);
            let lost = || LOST.with(std::cell::Cell::get);
            let big = GROWN_FROM;
            let (one, two) = (reader(), reader());
            assert!(one != 0 && two != 0 && one != two);
            grew(0x1000, 0x2000, big);
            assert_eq!(held(0x2000), None, "remembered without watching");
            watch_growth(one);
            grew(0x1000, 0x2000, big);
            grew(0x3000, 0x4000, big - 1);
            assert_eq!(held(0x2000), Some(one));
            assert_eq!(held(0x4000), None, "remembered below the size");
            watch_growth(0);
            grew(0x2000, 0x5000, 2 * big);
            assert_eq!(held(0x2000), None);
            assert!(slots().contains(&(0x5000, 2 * big, one)), "not followed");
            // Shrunk below the size, it is forgotten.
            grew(0x5000, 0x5000, 4096);
            assert_eq!(held(0x5000), None);
            watch_growth(one);
            for at in 1..=GROWN_SLOTS {
                grew(at, at << 20, big);
            }
            assert!(slots().iter().all(|s| s.2 == one));
            watch_growth(two);
            grew(0x99, 0x9900, big);
            assert_eq!(held(0x9900), Some(two), "another reader's slot not taken");
            assert!(!lost());
            watch_growth(one);
            for at in 0x100..0x100 + GROWN_SLOTS {
                grew(at, at << 12, big);
            }
            assert!(lost(), "a reader's own block guessed at");
            watch_growth(0);
            // Not with one arena chosen here, nor once lost, nor for no
            // reader, is anything counted as mapped.
            assert!(!mapped_alone(one, big));
            assert!(!mapped_alone(0, big));
        })
        .join()
        .expect("thread");
    }

    #[test]
    fn sizes_parse() {
        assert_eq!(parse_size("2048"), Some(2048));
        assert_eq!(parse_size("4k"), Some(4 << 10));
        assert_eq!(parse_size("512M"), Some(512 << 20));
        assert_eq!(parse_size("8G"), Some(8 << 30));
        assert_eq!(parse_size("8GiB"), Some(8 << 30));
        assert_eq!(parse_size("8gb"), Some(8 << 30));
        assert_eq!(parse_size(" 1T "), Some(1 << 40));
        assert_eq!(parse_size("0"), None);
        assert_eq!(parse_size("G"), None);
        assert_eq!(parse_size("lots"), None);
        assert_eq!(parse_size(""), None);
    }

    #[test]
    fn a_stated_budget_does_not_move_the_line() {
        // The line is half of what the machine has free, read again by each
        // call: on a busy machine two readings can differ by some pages, so
        // the two are compared within 64 MB, far less than any budget would
        // have moved the line (a 16 MB one put it at 8 MB).
        let line = streaming_threshold();
        let half = machine_free() / 2;
        assert!(
            line.abs_diff(half) < 64 << 20,
            "the line {line} is not half of what is free ({half})"
        );
        assert_eq!(available(Some(4 << 30)), 4 << 30);
    }

    #[test]
    fn this_machine_answers() {
        // Every platform CI runs on reports its memory.
        let m = probe().expect("no memory reading on this platform");
        assert!(m.limit > 0 && m.available > 0);
        assert!(m.available <= m.limit);
    }

    /// Write-behind leaves files to the page cache only past the arenas line,
    /// and then half of what the limit holds past it: nothing at the line or
    /// under it, with no estimate, without a limit or before arenas were chosen.
    #[test]
    fn write_behind_leaves_half_the_room_past_the_arenas_line() {
        let need = 300 << 20;
        let at = |limit| dirty_room_for(Some(arenas(Some(limit), Ok(need))));
        assert_eq!(at(2 * need), 0);
        assert_eq!(at(2 * need - 1), 0);
        assert_eq!(at(2 * need + 2), 1);
        assert_eq!(at(12 << 30), ((12 << 30) - 2 * need) / 2);
        assert_eq!(dirty_room_for(Some(arenas(Some(12 << 30), Err("why")))), 0);
        assert_eq!(dirty_room_for(Some(Arenas::Unlimited)), 0);
        assert_eq!(dirty_room_for(None), 0);
        // A need whose double overflows leaves no room.
        let huge = Arenas::PerThread {
            limit: u64::MAX,
            heap: Some(u64::MAX),
            need: u64::MAX / 2 + 1,
        };
        assert_eq!(dirty_room_for(Some(huge)), 0);
        // A budget stated under the heap limit chooses the arenas, not the
        // room: that stays what the heap limit holds past the line, and there
        // is none without a heap limit.
        let within = |heap, stated| dirty_room_for(Some(arenas_within(heap, stated, Ok(need))));
        assert_eq!(within(Some(12 << 30), Some(need)), at(12 << 30));
        assert_eq!(within(Some(12 << 30), Some(4 * need)), at(12 << 30));
        assert_eq!(within(Some(2 * need - 1), Some(need)), 0);
        assert_eq!(within(None, Some(4 * need)), 0);
    }

    /// What is left dirty is counted until the room is spent; a write that
    /// would pass it is handed over whole and counts nothing, and so is every
    /// write when there is no room.
    #[test]
    fn what_is_left_dirty_stays_within_the_room() {
        use std::sync::atomic::{AtomicU64, Ordering::Acquire};
        let left = AtomicU64::new(0);
        assert!(left_dirty(&left, 40, 100));
        assert!(left_dirty(&left, 60, 100));
        assert_eq!(left.load(Acquire), 100);
        assert!(!left_dirty(&left, 1, 100));
        assert_eq!(left.load(Acquire), 100);
        let left = AtomicU64::new(0);
        assert!(!left_dirty(&left, 101, 100));
        assert!(left_dirty(&left, 100, 100));
        let left = AtomicU64::new(0);
        assert!(!left_dirty(&left, 1, 0));
        assert_eq!(left.load(Acquire), 0);
        let left = AtomicU64::new(u64::MAX);
        assert!(!left_dirty(&left, 1, u64::MAX));
    }

    /// Writers on several threads at once (both sides' parts are joined at
    /// once) fill the room exactly: no write is counted twice, and none is
    /// refused, or lost to a race with another, while there is room for it.
    #[test]
    fn what_is_left_dirty_is_counted_once_across_threads() {
        use std::sync::atomic::{AtomicU64, Ordering::Acquire};
        let left = AtomicU64::new(0);
        let room = 400_000;
        let start = std::sync::Barrier::new(8);
        let taken: u64 = std::thread::scope(|s| {
            let writers: Vec<_> = (0..8)
                .map(|_| {
                    s.spawn(|| {
                        start.wait();
                        (0..50_000).filter(|_| left_dirty(&left, 1, room)).count() as u64
                    })
                })
                .collect();
            writers.into_iter().map(|w| w.join().unwrap()).sum()
        });
        assert_eq!(taken, room);
        assert_eq!(left.load(Acquire), room);
    }

    /// Threads get an arena each from a limit of twice the need up, and not a
    /// byte below it; without a limit they always do, and without a need
    /// never under one.
    #[test]
    fn arenas_take_the_line() {
        let need = 300 << 20;
        assert_eq!(
            arenas(Some(2 * need), Ok(need)),
            Arenas::PerThread {
                limit: 2 * need,
                heap: Some(2 * need),
                need
            }
        );
        assert_eq!(
            arenas(Some(2 * need - 1), Ok(need)),
            Arenas::One {
                limit: 2 * need - 1,
                heap: Some(2 * need - 1),
                need: Ok(need)
            }
        );
        assert_eq!(arenas(None, Ok(need)), Arenas::Unlimited);
        assert_eq!(arenas(None, Err("why")), Arenas::Unlimited);
        assert_eq!(
            arenas(Some(u64::MAX), Err("why")),
            Arenas::One {
                limit: u64::MAX,
                heap: Some(u64::MAX),
                need: Err("why")
            }
        );
        // A need whose double overflows is past any limit.
        assert!(matches!(
            arenas(Some(u64::MAX), Ok(u64::MAX / 2 + 1)),
            Arenas::One { .. }
        ));
        assert!(
            arenas(Some(1 << 30), Ok(need))
                .describe()
                .contains("one a thread")
        );
        assert!(
            arenas(Some(1 << 29), Ok(need))
                .describe()
                .contains("every thread")
        );
    }

    /// A stated budget takes the line as a heap limit does, the smaller of
    /// the two choosing where there are both; and under one arena a thread
    /// counts its smaller figure.
    #[test]
    fn a_stated_budget_takes_the_arenas_line_as_a_heap_limit_does() {
        let need = 300 << 20;
        let one = |limit, heap| Arenas::One {
            limit,
            heap,
            need: Ok(need),
        };
        assert_eq!(arenas_within(None, None, Ok(need)), Arenas::Unlimited);
        assert_eq!(
            arenas_within(None, Some(2 * need), Ok(need)),
            Arenas::PerThread {
                limit: 2 * need,
                heap: None,
                need
            }
        );
        assert_eq!(
            arenas_within(None, Some(2 * need - 1), Ok(need)),
            one(2 * need - 1, None)
        );
        // The smaller of the two chooses, whichever it is.
        assert_eq!(
            arenas_within(Some(12 << 30), Some(need), Ok(need)),
            one(need, Some(12 << 30))
        );
        assert_eq!(
            arenas_within(Some(need), Some(12 << 30), Ok(need)),
            one(need, Some(need))
        );
        assert!(matches!(
            arenas_within(Some(12 << 30), Some(4 * need), Ok(need)),
            Arenas::PerThread { limit, .. } if limit == 4 * need
        ));
        assert!(matches!(
            arenas_within(None, Some(1 << 40), Err("why")),
            Arenas::One {
                need: Err("why"),
                ..
            }
        ));
        assert_eq!(
            arenas(Some(need), Ok(need)),
            arenas_within(Some(need), None, Ok(need))
        );
        // What the line says names the limit that chose.
        let said = arenas_within(Some(12 << 30), Some(need), Ok(need)).describe();
        assert!(said.contains("every thread") && said.contains("stated budget 300 MB"));
        let said = arenas_within(Some(need), Some(12 << 30), Ok(need)).describe();
        assert!(said.contains("heap limit 300 MB"));
        assert!(Arenas::Unlimited.describe().contains("no stated budget"));
        // And two figures that are on their sides of the line as it says.
        let odd = 26_258 * 1024 + 300;
        for (limit, need, says) in [
            (2 * need, need, "600 MB, at least 2x the 300 MB"),
            (2 * need - 1, need, "599 MB, under 2x the 300 MB"),
            (52_520 << 10, odd, "52520 KB, at least 2x the 26259 KB"),
            (52_516 << 10, odd, "51 MB, under 2x the 26 MB"),
            (
                2 * odd,
                odd,
                "53776984 bytes, at least 2x the 26888492 bytes",
            ),
            (2 * odd - 1, odd, "51 MB, under 2x the 26 MB"),
        ] {
            let said = arenas(Some(limit), Ok(need)).describe();
            assert!(said.contains(&format!("(heap limit {says} ")), "{said}");
        }
        let said = arenas_within(None, Some(2 * need - 1), Ok(need)).describe();
        assert!(
            said.contains("(stated budget 629145599 bytes, under 2x the 314572800 bytes "),
            "{said}"
        );
        // A thread's figure follows the arenas.
        assert_eq!(one(need, None).thread_need(), need::THREAD_SHARED);
        assert_eq!(Arenas::Unlimited.thread_need(), need::THREAD);
        assert_eq!(
            arenas_within(None, Some(2 * need), Ok(need)).thread_need(),
            need::THREAD
        );
    }

    /// Only `native` adds its terms, and only to text: it reads no other
    /// format, and refuses a Parquet input. Only `auto` reads two Parquet files
    /// without holding every value.
    #[test]
    fn each_engine_is_estimated_by_what_it_holds() {
        let text = Input::Text {
            rows: 200_000,
            fewest: 200_000,
            columns: 20,
            bytes: 200_000 * ENV_ROW_BYTES,
        };
        let parquet = Input::Parquet {
            rows: 200_000,
            columns: 20,
            bytes: 200_000 * ENV_ROW_BYTES,
        };
        let none = Outputs {
            report_rows: None,
            export: false,
        };
        for pair in [[text, text], [parquet, parquet], [text, parquet]] {
            let auto = need_of(pair, Engine::Auto, 4, none);
            // A named engine decodes a Parquet file's values, which `auto` does
            // beside text alone.
            let more = pair == [parquet, parquet];
            for engine in [Engine::Turbo, Engine::SortMerge] {
                let named = need_of(pair, engine, 4, none);
                assert_eq!(named > auto, more);
                assert!(named >= auto);
            }
        }
        assert_eq!(
            need_of([parquet, parquet], Engine::Native, 4, none),
            need_of([parquet, parquet], Engine::Turbo, 4, none)
        );
        let held = (need::TEXT_ROW + need::NATIVE_ROW) * 200_000
            + sixteenths_of(200_000 * ENV_ROW_BYTES, need::NATIVE_BYTES_16);
        assert_eq!(
            need_of([text, text], Engine::Native, 4, none),
            need_of([text, text], Engine::Auto, 4, none) + 2 * (held - need::TEXT_ROW * 200_000)
        );
        // It writes an export from the rows it holds.
        let exp = Outputs {
            report_rows: None,
            export: true,
        };
        assert_eq!(
            need_of([text, text], Engine::Native, 4, exp),
            need_of([text, text], Engine::Native, 4, none)
        );
        assert!(
            need_of([text, text], Engine::Auto, 4, exp)
                > need_of([text, text], Engine::Auto, 4, none)
        );
        // With a report, the larger of what it holds with the copies of the
        // rows shown, and the report: it drops the one before it makes the
        // other.
        let rep = Outputs {
            report_rows: Some(50_000),
            export: false,
        };
        let report = need_of([text, text], Engine::Auto, 4, rep)
            - need_of([text, text], Engine::Auto, 4, none);
        let shown = 4 * 50_000;
        let copies = need::NATIVE_COPY_ROW * shown
            + sixteenths_of(shown * ENV_ROW_BYTES, need::NATIVE_COPY_BYTES_16);
        let holds = 2 * (held - need::TEXT_ROW * 200_000);
        assert!(holds + copies > report);
        assert_eq!(
            need_of([text, text], Engine::Native, 4, rep),
            need_of([text, text], Engine::Auto, 4, none) + holds + copies
        );
        assert!(
            need_of([text, text], Engine::Native, 4, rep)
                < need_of([text, text], Engine::Native, 4, none) + report
        );
        for pair in [[text, text], [parquet, parquet], [text, parquet]] {
            let auto = need_of(pair, Engine::Auto, 4, rep);
            for engine in [Engine::Turbo, Engine::SortMerge] {
                let named = need_of(pair, engine, 4, rep);
                assert_eq!(named > auto, pair == [parquet, parquet]);
                assert!(named >= auto);
            }
        }
        assert_eq!(
            need_of([parquet, parquet], Engine::Native, 4, rep),
            need_of([parquet, parquet], Engine::Turbo, 4, rep)
        );
    }

    /// `auto` hands a text pair `turbo` declines to `native`, rather than
    /// `sortmerge`, only under a heap limit below sortmerge's floor, which
    /// the estimate cannot know before the run. It need not: no estimate is
    /// small enough for a run there to get an arena a thread.
    #[test]
    fn no_run_under_sortmerge_s_floor_gets_an_arena_a_thread() {
        let empty = Input::Text {
            rows: 0,
            fewest: 0,
            columns: 1,
            bytes: 0,
        };
        let none = Outputs {
            report_rows: None,
            export: false,
        };
        let least = need_of([empty, empty], Engine::Auto, 1, none);
        let floor = crate::engine::SORTMERGE_FLOOR;
        assert!(least * ROOM_FOR_ARENAS > floor);
        assert!(matches!(
            arenas(Some(floor - 1), Ok(least)),
            Arenas::One { .. }
        ));
    }

    /// The runs of scripts/need_fit.py that the estimate is nearest to (its
    /// `table`): the pair, engine, threads and output, the rows of A and of B,
    /// the columns, the bytes of both (a Parquet file's as its pages expand), and
    /// the peak `VmData` in MB with no limit and an arena a thread, on 4 cores.
    const MEASURED: &str = "\
coded-hard-words-1000000 auto 4 none 1000000 1000000 3 78193960 287.4
csv-100 auto 64 both 101 101 20 37362 131.2
csv-1000000 auto 4 none 1000100 1000050 20 367930613 56.1
csv-hard-one-key-1000000 auto 4 none 1000000 1000000 3 75777804 94.9
csv-hard-one-key-1000000 auto 4 report 1000000 1000000 3 75777804 97.1
csv-long-keys auto 16 export 200000 200000 4 50800036 104.5
csv-long-keys-apart auto 4 export 200000 200000 4 51400036 78.2
csv-note4096-20000 auto 1 both 20002 20001 20 172811799 567.4
csv-note4096-20000 auto 1 export 20002 20001 20 172811799 213.4
csv-words-1000000 auto 16 report 1000000 1000000 3 58000024 81.1
ndjson-100 auto 64 report 101 101 20 89726 131.3
ndjson-100 auto 64 both 101 101 20 89726 130.0
ndjson-wide-100000 auto 16 none 16 16 100000 50489124 186.5
parquet-wide-100000 auto 4 export 16 16 100000 38799704 209.7
zstd-1000000 auto 64 report 1000100 1000050 20 160927949 624.3
zstd-1000000 auto 16 none 1000100 1000050 20 160927949 447.5
zstd-apart auto 16 export 200020 200010 20 42517233 305.3
zstd-changed auto 16 report 200020 200010 20 42324785 196.4
zstd-keys-1000000 auto 4 none 1000100 1000050 2 70496820 167.5
zstd-long-keys-apart auto 4 report 200000 200000 4 51291990 139.2
zstd-note1024-50000-apart auto 4 both 50005 50003 20 116854962 410.3
zstd-note256-50000-apart auto 4 both 50005 50003 20 39865338 188.1
zstd-note4096-20000-apart auto 16 export 20002 20001 20 169750548 389.7
zstd-note4096-20000-apart auto 16 both 20002 20001 20 169750548 554.3
csv-narrow-1000000 native 1 export 1000100 1000050 3 91735730 287.4
csv-narrow-1000000 native 1 none 1000100 1000050 3 91735730 287.4
csv-narrow-1000000 native 1 both 1000100 1000050 3 91735730 287.4
csv-narrow-1000000 native 1 report 1000100 1000050 3 91735730 287.4
csv-note4096-20000 native 4 both 20002 20001 20 172811799 665.1
csv-note4096-20000 native 1 report 20002 20001 20 172811799 665.1
csv-note4096-20000 native 1 none 20002 20001 20 172811799 342.5
csv-note4096-20000 native 1 export 20002 20001 20 172811799 342.5
csv-note4096-20000-apart native 1 export 20002 20001 20 172831800 342.5
csv-note4096-20000-apart native 1 none 20002 20001 20 172831800 342.4
csv-note4096-20000-apart native 1 both 20002 20001 20 172831800 614.4
csv-note4096-20000-apart native 4 report 20002 20001 20 172831800 614.4
parquet-integers-1000000 turbo 16 none 1000000 1000000 1 16549432 129.2
parquet-integers-1000000 turbo 16 report 1000000 1000000 1 16549432 129.8
parquet-integers-1000000 turbo 64 export 1000000 1000000 1 16549432 229.4
parquet-integers-1000000 turbo 64 both 1000000 1000000 1 16549432 229.0
parquet-note4096-20000 turbo 16 both 20002 20001 20 169730591 791.9
zstd-100 turbo 64 export 101 101 20 37070 128.8
zstd-1000000 turbo 64 none 1000100 1000050 20 160927949 1299.1
zstd-1000000 turbo 64 report 1000100 1000050 20 160927949 1316.7
zstd-integers-1000000 turbo 16 none 1000000 1000000 1 16549430 129.6
zstd-integers-1000000 turbo 16 report 1000000 1000000 1 16549430 129.5
zstd-integers-1000000 turbo 64 export 1000000 1000000 1 16549430 228.6
zstd-note4096-20000 turbo 64 both 20002 20001 20 169730538 962.4";

    /// The estimate is at least half as much again as every peak measured for
    /// the constants, and more than that of a pair that is `hard`.
    #[test]
    fn the_estimate_covers_what_was_measured() {
        const MB: u64 = 1 << 20;
        let text = |rows: u64, columns| Input::Text {
            rows,
            fewest: rows,
            columns,
            bytes: rows * ENV_ROW_BYTES,
        };
        let o = |report: bool, export| Outputs {
            report_rows: report.then_some(50_000),
            export,
        };
        let (none, rep, exp) = (o(false, false), o(true, false), o(false, true));
        for line in MEASURED.lines() {
            let words: Vec<&str> = line.split(' ').collect();
            let [what, engine, threads, output, a, b, columns, bytes, peak] = words[..] else {
                panic!("{line}");
            };
            let [threads, a, b, columns, bytes] =
                [threads, a, b, columns, bytes].map(|n| n.parse::<u64>().unwrap());
            let engine: Engine = engine.parse().unwrap();
            let outputs = o(output != "export", output != "report");
            let outputs = if output == "none" { none } else { outputs };
            // The bytes split as the rows are.
            let side = |rows: u64| {
                let bytes = bytes * rows / (a + b);
                if ["parquet", "zstd", "coded"]
                    .iter()
                    .any(|f| what.starts_with(f))
                {
                    Input::Parquet {
                        rows,
                        columns,
                        bytes,
                    }
                } else {
                    Input::Text {
                        rows,
                        fewest: rows,
                        columns,
                        bytes,
                    }
                }
            };
            let need = need_of([side(a), side(b)], engine, threads.max(4) as usize, outputs);
            let margin = if what.contains("-hard-") { 1.0 } else { 1.5 };
            let peak = peak.parse::<f64>().unwrap() * margin;
            // The estimate a run says is in whole megabytes.
            assert!(
                (need / MB + 1) as f64 >= peak,
                "{line}: {} MB estimated",
                need / MB
            );
        }
        // The same cells in rows four times as wide: a report or an export
        // of them needs more, a run with neither the same.
        let wide = |rows: u64| Input::Text {
            rows,
            fewest: rows,
            columns: 20,
            bytes: rows * ENV_ROW_BYTES * 4,
        };
        let narrow = [text(200_000, 20), text(200_000, 20)];
        let wider = [wide(200_000), wide(200_000)];
        assert_eq!(
            need_of(wider, Engine::Auto, 4, none),
            need_of(narrow, Engine::Auto, 4, none)
        );
        assert!(need_of(wider, Engine::Auto, 4, rep) > need_of(narrow, Engine::Auto, 4, rep));
        assert!(need_of(wider, Engine::Auto, 4, exp) > need_of(narrow, Engine::Auto, 4, exp));
        // Each output and each thread adds to it.
        let pair = [text(200_000, 20), text(200_000, 20)];
        let bare = need_of(pair, Engine::Auto, 4, none);
        assert!(need_of(pair, Engine::Auto, 4, rep) > bare);
        assert!(need_of(pair, Engine::Auto, 4, exp) > bare);
        assert_eq!(need_of(pair, Engine::Auto, 5, none), bare + need::THREAD);
        // The report shows at most so many rows, so past them it stops growing.
        let big = [text(10_000_000, 20), text(10_000_000, 20)];
        let bigger = [text(10_000_001, 20), text(10_000_000, 20)];
        let more = need_of(bigger, Engine::Auto, 4, rep) - need_of(big, Engine::Auto, 4, rep);
        assert_eq!(more, need::TEXT_ROW);
    }

    #[test]
    fn a_text_input_s_rows_and_columns_come_from_its_first_bytes() {
        // All of it: its lines.
        assert_eq!(text_rows(12, b"a,b\n1,2\n3,4\n", b""), (4, 4));
        assert_eq!(text_rows(12, b"a,b\n1,2", b"\n3,4\n"), (4, 4));
        // A sample: its lines, scaled to the file.
        let head = b"a,b\n".repeat(16 << 10);
        let sampled = |tail| text_rows(1 << 20, &head[..SAMPLE], tail);
        let rows = (1 << 18) + 16;
        assert_eq!(sampled(b""), (rows, rows));
        assert_eq!(sampled(&head[..SAMPLE]), (rows, rows));
        // Two that say unlike things: the most and the fewest.
        let long = [b"1,".as_slice(), &[b'x'; 1021], b"\n"].concat().repeat(64);
        assert_eq!(sampled(&long), (rows, 1040));
        let first = |s: &[u8]| FirstRow::of(s).columns();
        assert_eq!(first(b"account_id,txn_id,v\nA,1,2\n"), 3);
        assert_eq!(first(b"a\tb\tc\td\n"), 4);
        assert_eq!(first(b"only\n"), 1);
        assert_eq!(
            first(b"{\"account_id\":\"A\",\"txn_id\":\"T\",\"v\":1}\n{\"x\":2}\n"),
            3
        );
        // A name in quotes, a member in an object, a brace in a string.
        assert_eq!(first(b"\tb\tc\r\n1\t2\t3\r\n"), 3);
        assert_eq!(first(b"\xEF\xBB\xBFa;b\r1;2\r"), 2);
        let object = br#"{"a":{"b":":}\""},"c":[1,2],"d":"\\"}"#;
        assert_eq!(first(object), 4);
        // Of an array, the first object, on however many lines.
        let array = [b"[\n  ".as_slice(), object, b",\n  {\"x\": 1}\n]"].concat();
        assert_eq!(first(&array), 4);
        assert_eq!(first(b"[]"), 1);
        // Read in blocks, wherever they part.
        for at in 0..array.len() {
            let mut row = FirstRow::of(&array[..at]);
            row.read(&array[at..]);
            assert_eq!(row.columns(), 4, "{at}");
        }
    }

    /// The rows of a JSON array are its objects, on one line as on many, and
    /// those of a file whose lines end in a carriage return alone its lines.
    #[test]
    fn rows_that_no_line_feed_ends_are_counted() {
        let of = |text: &str| match text_input(text.as_bytes()) {
            Input::Text { rows, columns, .. } => (rows, columns),
            Input::Parquet { .. } => unreachable!(),
        };
        assert_eq!(of("[{\"a\":1},{\"a\":2} , {\"a\":3}]"), (3, 1));
        assert_eq!(of("a,b\r1,2\r3,4"), (3, 2));
        // More than is read: near the count, and not under it by much.
        let rows = 50_000;
        let object = |row: usize| format!("{{\"id\":{row},\"v\":{{\"w\":[1,2]}}}}");
        let objects: Vec<String> = (0..rows).map(object).collect();
        for apart in [",", ",\n", " ,\n  "] {
            let array = format!("[{}]", objects.join(apart));
            let (counted, columns) = of(&array);
            let near = rows as u64 * 9 / 10..rows as u64 * 12 / 10;
            assert!(near.contains(&counted), "{counted} apart by {apart:?}");
            assert_eq!(columns, 3);
        }
        let lines = "1,2,3\r".repeat(rows);
        let (counted, columns) = of(&format!("a,b,c\r{lines}"));
        assert!(
            (rows as u64..rows as u64 + 100).contains(&counted),
            "{counted}"
        );
        assert_eq!(columns, 3);
    }

    /// The columns of a first row longer than the sample are all counted, by
    /// the command line's reader as by the engines', and a file whose first
    /// row goes on past [`FIRST_ROW`] gets no estimate.
    #[test]
    fn a_first_row_longer_than_the_sample_is_read_to_its_end() {
        let path = std::env::temp_dir().join(format!("compara-first-row-{}", std::process::id()));
        let of = |text: &str| {
            std::fs::write(&path, text).unwrap();
            let read = file_input(&path, text.len() as u64, true);
            read.map(|(input, _)| (input, text_input(text.as_bytes())))
        };
        let names: Vec<String> = (0..60_000).map(|c| format!("c{c}")).collect();
        let members: Vec<String> = names.iter().map(|n| format!("\"{n}\":\"\"")).collect();
        let object = format!("{{{}}}", members.join(","));
        for text in [
            format!("{}\n{}\n", names.join(","), ",".repeat(59_999)),
            format!("{object}\n{object}\n"),
            format!("[{object},{object}]"),
        ] {
            let (read, planned) = of(&text).unwrap();
            assert_eq!(read, planned);
            assert_eq!(read.columns(), 60_000);
        }
        let long = "x".repeat(FIRST_ROW);
        assert!(of(&format!("a,{long}\n1,2\n")).is_err());
        std::fs::remove_file(path).unwrap();
    }

    /// A text input's lines are counted in blocks of at most 255 bytes, each
    /// in a byte: every block's count, a block of newlines alone included,
    /// adds up to the count a byte at a time.
    #[test]
    fn a_text_input_s_lines_are_counted_across_the_counting_blocks() {
        for len in [0, 1, 254, 255, 256, 509, 510, 511, 4096, SAMPLE - 1, SAMPLE] {
            let s: Vec<u8> = (0..len)
                .map(|i| {
                    if i % 3 == 0 || i % 254 == 7 {
                        b'\n'
                    } else {
                        b'x'
                    }
                })
                .collect();
            let n = s.iter().filter(|&&b| b == b'\n').count() as u64;
            assert_eq!(text_rows(len as u64, &s, b""), (n + 1, n + 1), "{len}");
        }
        let s = vec![b'\n'; 1000];
        assert_eq!(text_rows(1000, &s[..500], &s[500..]).0, 1001);
    }

    /// A file whose first sample holds a few long lines and whose rest is
    /// short ones: the head alone predicts under a fiftieth of its rows, the
    /// tail about all of them.
    #[test]
    fn a_text_input_s_rows_are_predicted_from_its_end_too() {
        let dir = std::env::temp_dir().join(format!("compara-tail-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("skewed.csv");
        let mut text = b"id,note\n".to_vec();
        let wide = vec![b'x'; 4000];
        let mut rows = 0u64;
        while text.len() < SAMPLE {
            text.extend_from_slice(format!("{rows},").as_bytes());
            text.extend_from_slice(&wide);
            text.push(b'\n');
            rows += 1;
        }
        while text.len() < 4 << 20 {
            text.extend_from_slice(format!("{rows},short note\n").as_bytes());
            rows += 1;
        }
        std::fs::write(&path, &text).unwrap();
        let spec = path.to_string_lossy().into_owned();
        let Ok(Input::Text {
            rows: predicted,
            fewest,
            columns,
            bytes,
        }) = input(&spec)
        else {
            panic!("no estimate for {spec}");
        };
        assert_eq!(columns, 2);
        assert_eq!(bytes, text.len() as u64);
        // Within a tenth of the rows there are (the tail's numbers are
        // longer than the middle's).
        assert!(
            predicted.abs_diff(rows) < rows / 10,
            "{predicted} of {rows}"
        );
        // From the head alone, short by more than the room an estimate has.
        let (head_only, _) = text_rows(text.len() as u64, &text[..SAMPLE], b"");
        assert!(head_only * 50 < rows, "{head_only} of {rows}");
        // The fewest rows are the head's, and a report is weighed by those: as
        // many rows more as the tail tells of take nothing off it.
        assert_eq!(fewest, head_only);
        let side = |rows| Input::Text {
            rows,
            fewest,
            columns,
            bytes,
        };
        let report = |rows| {
            let of = |report_rows| {
                let export = false;
                let outputs = Outputs {
                    report_rows,
                    export,
                };
                need_of([side(rows); 2], Engine::Auto, 4, outputs)
            };
            of(Some(1000)) - of(None)
        };
        assert!(report(predicted) >= report(fewest));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_local_file_directory_or_glob_is_estimated_and_nothing_else() {
        let dir = std::env::temp_dir().join(format!("compara-need-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let csv = dir.join("a.csv");
        std::fs::write(&csv, b"account_id,txn_id,v\nA,1,2\nB,2,3\n").unwrap();
        let bad_gz = dir.join("bad.gz");
        std::fs::write(&bad_gz, [0x1f, 0x8b, 8, 0, 0, 0, 0, 0]).unwrap();
        let bz2 = dir.join("a.bz2");
        std::fs::write(&bz2, b"BZh91AY&SY").unwrap();
        let spec = |p: &std::path::Path| p.to_string_lossy().into_owned();
        let three = Input::Text {
            rows: 4,
            fewest: 4,
            columns: 3,
            bytes: 32,
        };
        assert_eq!(input(&spec(&csv)), Ok(three));
        let parquet = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/snappy.parquet");
        assert_eq!(
            input(parquet),
            Ok(Input::Parquet {
                rows: 201,
                columns: 20,
                // What its pages expand to, as its footer says.
                bytes: crate::parquet::figures(std::path::Path::new(parquet))
                    .unwrap()
                    .expanded,
            })
        );
        assert_eq!(
            input(&spec(&bad_gz)),
            Err("a compressed input does not decompress")
        );
        assert_eq!(
            input(&spec(&bz2)),
            Err("an input is compressed in a format not read")
        );
        // A glob of one part is that part; the directory holds the broken ones.
        assert_eq!(input(&spec(&dir.join("*.csv"))), Ok(three));
        assert!(input(&spec(&dir)).is_err());
        assert!(input("-").is_err());
        assert!(input("s3://bucket/a.csv").is_err());
        let outputs = Outputs {
            report_rows: None,
            export: false,
        };
        assert!(estimated_need([&spec(&csv), "-"], Engine::Auto, 1, outputs).is_err());
        assert!(estimated_need([&spec(&csv), &spec(&csv)], Engine::Auto, 1, outputs).is_ok());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A directory or glob is the sum of its parts, as the comparison lists
    /// them, with the columns a Hive path adds; one of text and Parquet parts
    /// has no estimate, and one of more than [`MOST_PARTS`] equal parts is
    /// their sum too, from a sample of them.
    #[cfg(unix)]
    #[test]
    fn a_directory_s_rows_are_its_parts_rows() {
        let dir = std::env::temp_dir().join(format!("compara-parts-{}", std::process::id()));
        let (plain, hive, mixed, many) = (
            dir.join("plain"),
            dir.join("hive"),
            dir.join("mixed"),
            dir.join("many"),
        );
        for d in [
            &plain,
            &mixed,
            &many,
            &hive.join("day=1"),
            &hive.join("day=2"),
        ] {
            std::fs::create_dir_all(d).unwrap();
        }
        let part = |rows: usize| {
            let mut t = b"account_id,txn_id,v\n".to_vec();
            for i in 0..rows {
                t.extend_from_slice(format!("A{i},T{i},{i}\n").as_bytes());
            }
            t
        };
        std::fs::write(plain.join("1.csv"), part(10)).unwrap();
        std::fs::write(plain.join("2.csv"), part(20)).unwrap();
        std::fs::write(hive.join("day=1/p.csv"), part(5)).unwrap();
        std::fs::write(hive.join("day=2/p.csv"), part(6)).unwrap();
        std::fs::write(mixed.join("1.csv"), part(3)).unwrap();
        let parquet = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/snappy.parquet");
        std::fs::copy(parquet, mixed.join("2.parquet")).unwrap();
        for i in 0..=MOST_PARTS {
            std::fs::write(many.join(format!("{i:04}.csv")), part(1)).unwrap();
        }
        let spec = |p: &std::path::Path| p.to_string_lossy().into_owned();
        let size = |rows| part(rows).len() as u64;
        // Each part's lines, its header and the empty end counted, as for a
        // file, and its bytes.
        assert_eq!(
            input(&spec(&plain)),
            Ok(Input::Text {
                rows: 12 + 22,
                fewest: 12 + 22,
                columns: 3,
                bytes: size(10) + size(20),
            })
        );
        assert_eq!(
            input(&spec(&plain.join("2*"))),
            Ok(Input::Text {
                rows: 22,
                fewest: 22,
                columns: 3,
                bytes: size(20),
            })
        );
        assert_eq!(
            input(&spec(&hive)),
            Ok(Input::Text {
                rows: 7 + 8,
                fewest: 7 + 8,
                columns: 4,
                bytes: size(5) + size(6),
            })
        );
        assert_eq!(
            input(&spec(&mixed)),
            Err("a directory or glob holds text and Parquet parts")
        );
        assert_eq!(
            input(&spec(&many)),
            Ok(Input::Text {
                rows: (MOST_PARTS as u64 + 1) * 3,
                // One of the part that is not read.
                fewest: MOST_PARTS as u64 * 3 + 1,
                columns: 3,
                bytes: (MOST_PARTS as u64 + 1) * size(1),
            })
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A directory or glob of more than [`MOST_PARTS`] text parts is
    /// estimated from [`MOST_PARTS`] of them, the rest scaled by bytes: at no
    /// fewer rows than its parts hold, however unevenly its bytes are spread
    /// over them, and at all its bytes. One that holds a compressed or a
    /// Parquet part, wherever it is, has no estimate.
    #[cfg(unix)]
    #[test]
    fn a_directory_of_more_parts_is_estimated_from_a_sample_scaled_by_bytes() {
        let dir = std::env::temp_dir().join(format!("compara-sampled-{}", std::process::id()));
        let (uneven, gz, pq) = (dir.join("uneven"), dir.join("gz"), dir.join("pq"));
        for d in [&uneven, &gz, &pq] {
            std::fs::create_dir_all(d).unwrap();
        }
        // Rows of 12 to 30 bytes, varying within a part and between parts.
        let part = |n: usize, from: usize| {
            let mut t = b"account_id,txn_id,v\n".to_vec();
            for i in from..from + n {
                t.extend_from_slice(format!("A{i},T{i},{}\n", i * 7919 % 100_003).as_bytes());
            }
            t
        };
        // 500 parts: most of a few rows; one in five of hundreds, more than
        // the largest half of the sample reads, so that some are scaled; two
        // of thousands, past both ends' samples.
        let (mut rows, mut bytes, mut from) = (0u64, 0u64, 0usize);
        for i in 0..500 {
            let n = match i {
                7 | 401 => 20_000,
                _ if i % 5 == 2 => 200 + i,
                _ => 1 + i % 9,
            };
            let t = part(n, from);
            from += n;
            rows += t.iter().filter(|&&b| b == b'\n').count() as u64 + 1;
            bytes += t.len() as u64;
            std::fs::write(uneven.join(format!("{i:04}.csv")), &t).unwrap();
            std::fs::write(gz.join(format!("{i:04}.csv")), &t).unwrap();
            std::fs::write(pq.join(format!("{i:04}.csv")), &t).unwrap();
        }
        let spec = |p: &std::path::Path| p.to_string_lossy().into_owned();
        let Ok(Input::Text {
            rows: r,
            fewest: f,
            columns: 3,
            bytes: b,
        }) = input(&spec(&uneven))
        else {
            panic!("{:?}", input(&spec(&uneven)));
        };
        assert_eq!(b, bytes);
        assert!(r >= rows && r <= rows + rows / 4, "{r} against {rows}");
        assert!(f <= rows && f >= 128, "{f} against {rows}");
        // One part of 500 compressed or Parquet, where no sample reads it.
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        std::io::Write::write_all(&mut gzip, &part(3, 0)).unwrap();
        std::fs::write(gz.join("0250.csv"), gzip.finish().unwrap()).unwrap();
        let sizes: Vec<u64> = (0..500)
            .map(|i| {
                let p = gz.join(format!("{i:04}.csv"));
                std::fs::metadata(p).unwrap().len()
            })
            .collect();
        assert!(!sample(&sizes)[250]);
        assert_eq!(
            input(&spec(&gz)),
            Err("a directory or glob of more than 128 parts holds compressed parts")
        );
        let parquet = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/snappy.parquet");
        std::fs::copy(parquet, pq.join("0250.csv")).unwrap();
        assert_eq!(
            input(&spec(&pq)),
            Err("a directory or glob of more than 128 parts holds Parquet parts")
        );
        assert_eq!(MOST_PARTS, 128, "the refusals above name it");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// [`sample`] reads [`MOST_PARTS`] parts: the largest half, the first
    /// of equal ones, and the other half spread over the rest from its first.
    #[test]
    fn a_sample_is_the_largest_parts_and_the_rest_spread() {
        for n in [MOST_PARTS + 1, 200, 500, 2000, 100_000] {
            // Every 7th part is larger, by more the later it comes.
            let sizes: Vec<u64> = (0..n as u64)
                .map(|i| if i % 7 == 3 { 1000 + i } else { 10 })
                .collect();
            let read = sample(&sizes);
            assert_eq!(read.iter().filter(|&&r| r).count(), MOST_PARTS, "{n}");
            let mut largest: Vec<usize> = (0..n).filter(|i| i % 7 == 3).collect();
            largest.reverse();
            largest.truncate(MOST_PARTS / 2);
            assert!(largest.iter().all(|&i| read[i]), "{n}");
            let first_rest = (0..n).find(|i| !largest.contains(i)).unwrap();
            assert!(read[first_rest], "{n}");
        }
        // Equal parts: the first half in path order, then every other one.
        let read = sample(&[5; MOST_PARTS * 2]);
        let picked: Vec<usize> = (0..read.len()).filter(|&i| read[i]).collect();
        let half = MOST_PARTS / 2;
        assert_eq!(picked[..half], (0..half).collect::<Vec<_>>());
        assert_eq!(
            picked[half..],
            (0..half).map(|k| half + 3 * k).collect::<Vec<_>>()
        );
    }

    /// A zstd file whose frames say what they expand to is estimated from
    /// that, frame by frame, skippable frames stepped over; one that does not
    /// say, and every gzip file, from the most a compressed input may expand
    /// to, and as a part, where that is not worth a sample of each, not at all.
    #[cfg(unix)]
    #[test]
    fn a_compressed_input_is_estimated_only_where_its_expansion_is_bounded() {
        use std::io::Write;
        let dir = std::env::temp_dir().join(format!("compara-zst-{}", std::process::id()));
        let parts = dir.join("parts");
        std::fs::create_dir_all(&parts).unwrap();
        let mut text = b"account_id,txn_id,v\n".to_vec();
        for i in 0..20_000 {
            text.extend_from_slice(format!("A{i:06},T{i:06},{i:06}\n").as_bytes());
        }
        let lines = text.iter().filter(|&&b| b == b'\n').count() as u64;
        let spec = |p: &std::path::Path| p.to_string_lossy().into_owned();
        let write = |name: &str, bytes: &[u8]| {
            let p = dir.join(name);
            std::fs::write(&p, bytes).unwrap();
            spec(&p)
        };
        // One frame with its size, as `zstd file` writes it.
        let one = zstd::bulk::compress(&text, 3).unwrap();
        let one_spec = write("one.csv.zst", &one);
        let rows = |s: &str| match input(s) {
            Ok(Input::Text {
                rows, columns: 3, ..
            }) => rows,
            other => panic!("{s}: {other:?}"),
        };
        let exact = rows(&one_spec);
        // Its bytes are what its frame says it expands to.
        assert!(matches!(
            input(&one_spec),
            Ok(Input::Text { bytes, .. }) if bytes == text.len() as u64
        ));
        assert!(exact.abs_diff(lines) <= lines / 20, "{exact} of {lines}");
        // Two such frames, a skippable frame between them: the two sizes.
        let mut two = one.clone();
        two.extend_from_slice(&[0x50, 0x2a, 0x4d, 0x18, 3, 0, 0, 0, 9, 9, 9]);
        two.extend_from_slice(&one);
        assert_eq!(
            zstd_frames(
                std::path::Path::new(&write("two.csv.zst", &two)),
                two.len() as u64
            )
            .map(|f| f.content),
            Some(Some(2 * text.len() as u64))
        );
        // A frame cut short is not stepped over.
        let cut = write("cut.csv.zst", &one[..one.len() - 1]);
        assert_eq!(
            zstd_frames(std::path::Path::new(&cut), one.len() as u64 - 1),
            None
        );
        // A stream with no size: the most it may expand to.
        let streamed = zstd::stream::encode_all(&text[..], 3).unwrap();
        let streamed_spec = write("streamed.csv.zst", &streamed);
        let frames = zstd_frames(std::path::Path::new(&streamed_spec), streamed.len() as u64);
        assert_eq!(frames.map(|f| f.content), Some(None));
        let bound = crate::source::expansion_bound(streamed.len() as u64).unwrap();
        assert!(rows(&streamed_spec) >= bound / text.len() as u64 * lines);
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(&text).unwrap();
        let gz = gz.finish().unwrap();
        let gz_spec = write("a.csv.gz", &gz);
        assert!(rows(&gz_spec) >= bound / text.len() as u64 * lines);
        // A file that expands to less than a sample: its lines.
        let small = write("small.csv.gz", &{
            let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            e.write_all(b"account_id,txn_id,v\nA,1,2\n").unwrap();
            e.finish().unwrap()
        });
        assert_eq!(rows(&small), 3);
        // As parts, only the sized frame is estimated.
        std::fs::write(parts.join("1.csv.zst"), &one).unwrap();
        assert_eq!(rows(&spec(&parts)), exact);
        std::fs::write(parts.join("2.csv.gz"), &gz).unwrap();
        assert_eq!(
            input(&spec(&parts)),
            Err("a gzip input does not say what it expands to")
        );
        // The decoder's window counts toward the need.
        let outputs = Outputs {
            report_rows: None,
            export: false,
        };
        let csv = write("a.csv", &text);
        assert!(
            estimated_need([&one_spec, &one_spec], Engine::Auto, 1, outputs).unwrap()
                > estimated_need([&csv, &csv], Engine::Auto, 1, outputs).unwrap()
                    + 2 * ZSTD_DECODER
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Skippable frames count toward the walk's bound as blocks do: a file of
    /// 8-byte skippable frames is walked no further than one of blocks, and
    /// past the bound its frames give no estimate.
    #[cfg(unix)]
    #[test]
    fn skippable_frames_count_toward_the_walk_bound() {
        let dir = std::env::temp_dir().join(format!("compara-skip-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let empty = [0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0];
        let frames = |name: &str, head: &[u8], skippable: usize| {
            let mut bytes = head.to_vec();
            for _ in 0..skippable {
                bytes.extend_from_slice(&empty);
            }
            let p = dir.join(name);
            std::fs::write(&p, &bytes).unwrap();
            let got = zstd_frames(&p, bytes.len() as u64);
            (p, bytes.len() as u64, got)
        };
        let bound = MOST_ZSTD_STEPS as usize;
        // As many as the bound: stepped over, nothing to expand to.
        let (_, _, at) = frames("at.zst", &[], bound);
        assert_eq!(
            at,
            Some(ZstdFrames {
                content: Some(0),
                window: 0
            })
        );
        // One more, or 40,000 after a sized frame: no estimate from the frames.
        assert_eq!(frames("past.zst", &[], bound + 1).2, None);
        let mut text = b"account_id,txn_id,v\n".to_vec();
        for i in 0..20_000 {
            text.extend_from_slice(format!("A{i:06},T{i:06},{i:06}\n").as_bytes());
        }
        let one = zstd::bulk::compress(&text, 3).unwrap();
        let (p, bytes, many) = frames("many.csv.zst", &one, 40_000);
        assert_eq!(many, None);
        // The input is estimated as one whose frames do not say: from the most
        // it may expand to.
        assert!(matches!(
            input(&p.to_string_lossy()),
            Ok(Input::Text { bytes: b, .. })
                if Some(b) == crate::source::expansion_bound(bytes)
        ));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A zstd file whose content ends within the sample and is followed by
    /// more skippable frames than the walk's bound is estimated without the
    /// sample streaming them: the room is spent after [`SAMPLE_ROOM`]
    /// compressed bytes and the estimate uses the expansion bound.
    /// A small file without them is still sized to its content.
    #[cfg(unix)]
    #[test]
    fn a_skippable_heavy_zstd_file_is_not_streamed_past_the_sample_room() {
        let dir = std::env::temp_dir().join(format!("compara-sample-room-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mut text = b"account_id,txn_id,v\n".to_vec();
        for i in 0..200 {
            text.extend_from_slice(format!("A{i:06},T{i:06},{i:06}\n").as_bytes());
        }
        let one = zstd::bulk::compress(&text, 3).unwrap();
        let plain = dir.join("plain.csv.zst");
        std::fs::write(&plain, &one).unwrap();
        let mut heavy = one.clone();
        let empty = [0x50, 0x2a, 0x4d, 0x18, 0, 0, 0, 0];
        let skippable = 45_000usize;
        for _ in 0..skippable {
            heavy.extend_from_slice(&empty);
        }
        let heavy_path = dir.join("heavy.csv.zst");
        std::fs::write(&heavy_path, &heavy).unwrap();
        let bytes = heavy.len() as u64;
        assert!(
            bytes > SAMPLE_ROOM,
            "the fixture must pass the room: {bytes} <= {SAMPLE_ROOM}"
        );
        assert!(skippable > MOST_ZSTD_STEPS as usize);
        // The small file: its content ends in the sample within the room.
        assert!(matches!(
            input(&plain.to_string_lossy()),
            Ok(Input::Text {
                rows: 202,
                fewest: 202,
                columns: 3,
                bytes: b,
            }) if b == text.len() as u64
        ));
        // The heavy one: the walk gives up at its bound and the sample stops
        // at its room, so the size is the expansion bound, not the sample's
        // bytes.
        let bound = crate::source::expansion_bound(bytes).unwrap();
        assert!(matches!(
            input(&heavy_path.to_string_lossy()),
            Ok(Input::Text {
                columns: 3,
                bytes: b,
                ..
            }) if b == bound
        ));
        // Measured smaller than it is (it grew since the measurement): the
        // room still cuts the sample, which is neither a decode error nor a
        // size taken from the short head.
        let stale = crate::source::expansion_bound(1000).unwrap();
        assert!(matches!(
            compressed(&heavy_path, 1000, "zstd", true),
            Ok((
                Input::Text {
                    columns: 3,
                    bytes: b,
                    ..
                },
                _
            )) if b == stale
        ));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A file longer than the size the walk was given (one grown since its
    /// size was read) gives no estimate past that size, and no overflow.
    #[cfg(unix)]
    #[test]
    fn a_file_grown_past_its_size_gives_no_estimate() {
        let dir = std::env::temp_dir().join(format!("compara-grown-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("grown.csv.zst");
        let one = zstd::bulk::compress(b"id,v\n1,2\n", 3).unwrap();
        std::fs::write(&p, &one).unwrap();
        assert!(zstd_frames(&p, one.len() as u64).is_some());
        for short in [1, 2, 4, 5, 7] {
            assert_eq!(zstd_frames(&p, short), None, "{short}");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[cfg(all(target_os = "linux", target_pointer_width = "64", not(miri)))]
    #[test]
    fn vm_data_is_read_from_its_line() {
        let status = b"Name:\tcompara\nVmPeak:\t  999 kB\nVmData:\t  118536 kB\nVmStk:\t 132 kB\n";
        assert_eq!(rlimit::vm_data(status), Some(118_536 * 1024));
        assert_eq!(rlimit::vm_data(b"Name:\tx\nVmStk:\t 132 kB\n"), None);
        assert_eq!(rlimit::vm_data(b"Name:\tx\nVmData:\t kB\n"), None);
        assert_eq!(
            rlimit::vm_data(b"Name:\tx\nVmData:\t99999999999999999999 kB\n"),
            None
        );
        // This process has a heap, and reading it needs none.
        assert!(data_in_use().is_some_and(|b| b > 0));
    }

    /// Held by the tests that count readings and reallocations as under way,
    /// or as waiting, so that none finds another's.
    #[cfg(all(target_os = "linux", target_pointer_width = "64", not(miri)))]
    static GATE: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// How long `wait` takes, with `held` let go of after 5 s so that a wait
    /// without an end of its own fails here rather than hanging.
    #[cfg(all(target_os = "linux", target_pointer_width = "64", not(miri)))]
    fn waited_for<T: Send>(held: T, wait: impl FnOnce()) -> std::time::Duration {
        let (done, is_done) = std::sync::mpsc::channel::<()>();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                let _ = is_done.recv_timeout(std::time::Duration::from_secs(5));
                drop(held);
            });
            let since = std::time::Instant::now();
            wait();
            let waited = since.elapsed();
            drop(done);
            waited
        })
    }

    /// A reading waits for a large reallocation under way, and for no
    /// longer than [`MOVE_WAIT`]: a thread stopped inside one, or one that
    /// never ends, costs a reading that long, not a hang. So does a reading
    /// for a reallocation, and a reallocation that waits for one is let go
    /// first for no longer than [`TURN_WAIT`]. A small one is not counted,
    /// and is not waited for.
    #[cfg(all(target_os = "linux", target_pointer_width = "64", not(miri)))]
    #[test]
    fn readings_and_reallocations_wait_for_each_other_a_bounded_time() {
        use std::sync::atomic::Ordering::SeqCst;
        let _alone = GATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let small = moving(MOVED_FROM - 1);
        assert_eq!(MOVING.load(SeqCst), 0);
        drop(small);
        let read = || assert!(data_in_use().is_some());
        let most = std::time::Duration::from_secs(5);
        let waited = waited_for(moving(MOVED_FROM), read);
        assert!(
            waited >= MOVE_WAIT && waited < most,
            "read during a reallocation after {waited:?}"
        );
        let waited = waited_for(reading(), || drop(moving(MOVED_FROM)));
        assert!(
            waited >= MOVE_WAIT && waited < most,
            "reallocated during a reading after {waited:?}"
        );
        let waited = waited_for(Waiting::new(), read);
        assert!(
            waited >= TURN_WAIT && waited < most,
            "read before a waiting reallocation after {waited:?}"
        );
        assert_eq!((MOVING.load(SeqCst), WAITING.load(SeqCst)), (0, 0));
    }

    /// A reallocation that waits for a reading to end does not count as under
    /// way meanwhile: the next reading, once it has held off for it, is taken
    /// beside the first, not at the end of [`MOVE_WAIT`].
    #[cfg(all(target_os = "linux", target_pointer_width = "64", not(miri)))]
    #[test]
    fn a_waiting_reallocation_does_not_hold_up_a_reading() {
        use std::sync::atomic::Ordering::SeqCst;
        let _alone = GATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // The best of a few: a busy machine may add to any one of them.
        let least = (0..5)
            .map(|_| {
                let first = reading();
                std::thread::scope(|scope| {
                    scope.spawn(|| drop(moving(MOVED_FROM)));
                    let started = std::time::Instant::now();
                    while WAITING.load(SeqCst) == 0 && started.elapsed() < MOVE_WAIT {
                        std::thread::yield_now();
                    }
                    let since = std::time::Instant::now();
                    drop(reading());
                    let waited = since.elapsed();
                    drop(first);
                    waited
                })
            })
            .min();
        assert!(
            least.is_some_and(|w| w < MOVE_WAIT / 2),
            "the second reading waited {least:?} for a waiting reallocation"
        );
    }

    /// A reallocation that waits for a reading to end goes before the next
    /// one. Two threads take readings in turn, each held until the other's
    /// has started, so that one is always under way unless the next lets the
    /// reallocation go first: it then never starts, and the one under way
    /// ends after 5 ms.
    #[cfg(all(target_os = "linux", target_pointer_width = "64", not(miri)))]
    #[test]
    fn a_waiting_reallocation_goes_before_the_next_reading() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
        const MOVES: usize = 10;
        let _alone = GATE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (started, stop) = (AtomicUsize::new(0), AtomicBool::new(false));
        let mut late = 0;
        std::thread::scope(|scope| {
            for first in 0..2 {
                let (started, stop) = (&started, &stop);
                scope.spawn(move || {
                    let mut n = first;
                    while !stop.load(SeqCst) {
                        if started.load(SeqCst) != n {
                            std::thread::yield_now();
                            continue;
                        }
                        let read = reading();
                        started.store(n + 1, SeqCst);
                        let since = std::time::Instant::now();
                        while started.load(SeqCst) == n + 1
                            && since.elapsed() < std::time::Duration::from_millis(5)
                        {
                            std::thread::yield_now();
                        }
                        drop(read);
                        n += 2;
                    }
                });
            }
            while started.load(SeqCst) < 2 {
                std::thread::yield_now();
            }
            for _ in 0..MOVES {
                let since = std::time::Instant::now();
                drop(moving(MOVED_FROM));
                late += usize::from(since.elapsed() >= MOVE_WAIT);
            }
            stop.store(true, SeqCst);
        });
        // On a busy machine the scheduler may keep one of the three threads
        // off for longer than a wait lasts.
        assert!(
            late <= MOVES / 2,
            "{late} of {MOVES} reallocations waited {MOVE_WAIT:?} for readings"
        );
    }
}
