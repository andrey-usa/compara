//! Scoped threads that degrade to doing the work here.
//!
//! [`std::thread::Scope::spawn`] panics when the OS will not give it a thread,
//! and under a memory budget that is exactly when it happens: a thread wants a
//! stack, a stack is a private anonymous mapping, and since Linux 4.7 that is
//! what `RLIMIT_DATA` bounds. So the run that has just discovered it is short of
//! memory answers with
//!
//! ```text
//! thread '<unnamed>' panicked at library/std/src/thread/scoped.rs:206:46:
//! failed to spawn thread: Os { code: 11, kind: WouldBlock }
//! ```
//!
//! and exit 101, where every other port in this repository says `error: out of
//! memory` and exits 2. With `RUST_BACKTRACE=1` set it does not even manage
//! that: printing the panic takes the backtrace lock, symbolising allocates,
//! that allocation fails too, and the allocation error hook reaches for the
//! lock its own thread is already holding. The process hangs, which on a
//! benchmark runner is worse than either — an abort at least lets the harness
//! move on to the next port.
//!
//! None of that is a failure worth reporting. A thread the OS refuses means one
//! fewer core, not a wrong answer, and this port already says so in
//! [`crate::engine`]'s sweep: *a thread that cannot be spawned is not a failure,
//! it is the same work, done here*. That was a comment describing something the
//! code did not do. This module is the part that does it.
//!
//! A spawn the OS grants can still take the process down. Before a new thread
//! runs anything, the runtime maps it an alternate signal stack (for the
//! message a stack overflow prints), and when that mapping is refused it
//! aborts: exit 134, "failed to allocate an alternative stack", with no error
//! the caller could see. The stack itself needs no new memory when the C
//! library hands back a cached one from a finished thread, so the spawn
//! succeeds after a comparison has taken the last of its heap -- measured,
//! a 2M-row JSON pair at a `ulimit -d` anywhere in a 44 KB band aborted on
//! every run. So [`spawn_scoped`] looks first: under a heap limit, a thread is
//! started only when a stack and its setting-up still fit under it, and
//! otherwise it is refused the way the OS refuses one. It then waits for the
//! thread to be set up before going on: looking alone left a burst of lanes,
//! each counted against room the one before had not taken yet, and the fused
//! join on a 200,000-row pair still aborted at 17 of 752 limits scanned.
//! Nor is the thread that starts one the only one taking room: while a lane
//! is being set up, its siblings already at work, or the fused join's index
//! build on the main thread, could take it: the fused join still aborted in
//! 8 of 690 runs at the limits where it had aborted before. So while any
//! thread is being set up, every other thread's allocation waits for it (see
//! [`wait_for_set_up`]).

use std::thread::{Builder, Scope, ScopedJoinHandle};

/// What a new thread maps for itself besides its stack before its work
/// starts: the alternate signal stack (16 KB here, more where the CPU's
/// signal frame is larger), the C library's first heap for the thread
/// (132 KB), and the page or two of slack the stack mapping carries.
const SET_UP: u64 = 256 << 10;

/// The stack a thread gets from [`Builder::new`]: `RUST_MIN_STACK`, read as
/// the runtime reads it, or the runtime's 2 MB.
fn runtime_stack() -> u64 {
    static SIZE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
    *SIZE.get_or_init(|| {
        std::env::var_os("RUST_MIN_STACK")
            .and_then(|s| s.to_str()?.parse().ok())
            .unwrap_or(2 << 20)
    })
}

/// Whether `RUST_MIN_STACK` names a stack: then every thread gets that one,
/// as from [`Builder::new`].
fn stack_named() -> bool {
    static NAMED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *NAMED.get_or_init(|| std::env::var_os("RUST_MIN_STACK").is_some())
}

/// What a thread started here is for, which sets its stack under a heap
/// limit.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Work {
    /// An engine's work on inputs already here: a lane, a sort, a read-ahead,
    /// a Parquet decode. Under a heap limit it runs on [`ENGINE_STACK`].
    Engine,
    /// Opening an input, which may run a transfer -- an async runtime, TLS
    /// and an object store's client -- or a thread such a transfer starts.
    /// It keeps the runtime's stack: nothing here bounds how deep those go.
    Input,
}

/// The stack an engine's thread gets under a heap limit, unless
/// `RUST_MIN_STACK` names one.
///
/// A stack is a private mapping, and `RLIMIT_DATA` counts all of it whether
/// or not a thread touches it. Three of the runtime's 2 MB stacks were 6 MB
/// of the 20 MB a named sortmerge started from, for threads that went no
/// deeper than 19 KB. Measured, painting each stack at its thread's start
/// and reading it at the end: the deepest of 11,000 engine threads in the
/// test suite (release optimizations) was 70 KB, the report's deflate, then
/// 65 KB inflating a gzip Parquet page; in an unoptimized build those two
/// were 303 and 139 KB. The deepest recursion an engine has is the Parquet
/// footer's, 64 levels, a few KB. `tests/out_of_memory.rs` runs all three
/// under a heap limit, so a stack too small for them fails there.
///
/// Half a megabyte, too, is the least for which glibc hands a thread the
/// 2 MB stack a finished thread left in its cache (it takes one up to four
/// times the size asked for): smaller, and the stack of the thread that
/// opened B, which keeps the runtime's, would stay mapped beside them.
/// Without a limit, threads keep the runtime's stack, unless they work for a
/// call under a stated budget ([`small_stacks_unlimited`]).
///
/// What the smaller stack saves goes to the data, not to more threads:
/// [`STACK_SHARE`] still counts each thread at the runtime's stack. Counted
/// at its own, the share let four times as many start under a tight limit,
/// each with batches or an index part and a C library heap of its own, and
/// they took more than the stacks gave back. On builds that start sortmerge
/// from 4 MB, the 200,000- and 2M-row pairs and one whose every key repeats,
/// 4 to 24 MB, threads 4 and 16: refused in 200 of 794 runs, up to 22.5 MB,
/// against 17, up to 7.5 MB, with each counted at the runtime's.
pub(crate) const ENGINE_STACK: u64 = 512 << 10;

/// The stack a thread for `work` is started on.
fn stack_size(work: Work) -> u64 {
    if work == Work::Engine && !stack_named() && crate::memory::heap_limit().is_some() {
        ENGINE_STACK
    } else {
        runtime_stack()
    }
}

/// Whether threads started without a heap limit take the stacks they take
/// under one ([`builder`]): where they work for a call under a stated budget
/// ([`Budgeted`]), or a stated budget chose one arena for all threads
/// ([`crate::memory::Arenas::One`]). A stack counts in what the process
/// holds whether or not a thread touches it: sixteen of the runtime's took
/// 32 MB where the smaller take 8.
///
/// It goes by the budget and not by the arenas alone because a library call
/// chooses none: nothing there calls [`crate::memory::arenas_for`], and its
/// decisions count each thread as the command line's do, from the budget and
/// the run's planning estimate ([`crate::memory::thread_need_planned`]), at
/// [`crate::memory::need::THREAD_SHARED`] below twice that estimate. With the runtime's stacks, a library compare of
/// gen-data's 200,000-row plain Parquet pair under `auto` at 16 threads held
/// 84 MB at the 47 MB the command line names.
fn small_stacks_unlimited() -> bool {
    BUDGETED.try_with(std::cell::Cell::get).unwrap_or(false)
        || matches!(
            crate::memory::arenas_chosen(),
            Some(crate::memory::Arenas::One { .. })
        )
}

thread_local! {
    /// Whether this thread works for a call under a stated budget: set by
    /// [`Budgeted`] on the thread that makes the call, and carried to every
    /// thread started from it here ([`carried`]).
    static BUDGETED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Marks the calling thread as working for a call under a stated budget, or
/// not, until dropped: the threads it starts here then take the stack an
/// engine's thread takes under a heap limit ([`small_stacks_unlimited`]).
/// Only the threads of this call: another call in the same process, without
/// a budget, keeps the runtime's stacks, and the host's own threads and its
/// allocator's settings are not touched.
pub(crate) struct Budgeted(bool);

impl Budgeted {
    /// For a call whose budget someone `stated` ([`crate::memory::stated`]).
    pub(crate) fn enter(stated: bool) -> Self {
        Budgeted(BUDGETED.replace(stated))
    }
}

impl Drop for Budgeted {
    fn drop(&mut self) {
        BUDGETED.set(self.0);
    }
}

/// `f`, to run on a new thread with this thread's [`BUDGETED`].
fn carried<T, F: FnOnce() -> T + Send>(f: F) -> impl FnOnce() -> T + Send {
    let budgeted = BUDGETED.try_with(std::cell::Cell::get).unwrap_or(false);
    move || {
        BUDGETED.set(budgeted);
        f()
    }
}

/// [`Builder::new`], with the stack for `work` under a heap limit.
fn builder(work: Work) -> Builder {
    if work == Work::Engine && !stack_named() {
        Builder::new().stack_size(ENGINE_STACK as usize)
    } else {
        Builder::new()
    }
}

/// Whether a new thread fits under the heap limit: room for its `stack` and
/// its [`SET_UP`], with the threads started here that hold a stack ([`LIVE`]),
/// each counted at the runtime's, inside [`STACK_SHARE`] of the limit; `None`
/// without a limit (or where what is in use cannot be read). Whether the C library has a stack cached is not
/// knowable from here, so one is always counted; near the limit that refuses
/// a thread a little early, which costs a core and not an answer. Nor does a
/// thread take room promised to work under way ([`crate::memory::promise`]).
fn fits(stack: u64) -> Option<bool> {
    let limit = crate::memory::heap_limit()?;
    let used = crate::memory::data_in_use()?;
    let stacks = (LIVE.load(std::sync::atomic::Ordering::Acquire) as u64 + 1)
        .saturating_mul(runtime_stack());
    Some(
        stacks <= limit / STACK_SHARE
            && used
                .saturating_add(crate::memory::promised())
                .saturating_add(stack)
                .saturating_add(SET_UP)
                <= limit,
    )
}

/// The part of the heap limit thread stacks may take at once: a third.
///
/// The C library keeps a finished thread's stack mapped for the next one
/// (glibc, up to 40 MB), and a mapped stack counts against the limit whether
/// or not a thread runs on it. So the most threads alive at once is what the
/// stacks hold for the rest of the run. Without a share, `turbo` at 16 threads
/// under a 28 MB limit started twelve lanes, 24 MB of stacks, and then could
/// not fit a 512 KB index; its fallback to `sortmerge` started with 27 of its
/// 28 MB already mapped and was refused, where a named `sortmerge` answered
/// (the 2M-row pair: every run from 24 to 32 MB; the 200,000-row pair, 24 to
/// 36 MB). A third leaves the rest of the limit to the data, and the stacks
/// it does keep are those the engine taking over starts its own threads on:
/// `sortmerge` runs on up to three besides the first, 6 MB counted, a third
/// of 18 MB.
const STACK_SHARE: u64 = 3;

/// Whether this run's heap limit is far from what it needs: at least
/// [`crate::memory::ROOM_FOR_ARENAS`] times its estimate, the line from
/// which its threads also get an arena each
/// ([`crate::memory::Arenas::PerThread`]). Its threads then start as they do
/// without a limit, with no look at the room and no wait for their set-up:
/// that gate is for a run that may come near its limit, where a thread start
/// would take the last of it, and it cost a run far from its limit a tenth of
/// its wall time (newline-delimited JSON, 200,000 rows a side, at four threads
/// on four cores, under limits of 1 GB and 12.8 GB, 2.3 and 29 times its
/// estimate: 1.09 to 1.11 times the time without a limit through the gate,
/// 0.98 to 1.02 past it). An engine's thread keeps its smaller stack
/// ([`ENGINE_STACK`]), so the run still maps no more than it did. Anywhere
/// else -- no estimate, the limit under the line, a command that makes none
/// -- every start goes through the gate, as before.
fn far_from_limit() -> bool {
    matches!(
        crate::memory::arenas_chosen(),
        Some(crate::memory::Arenas::PerThread { .. })
    )
}

/// Threads started under a heap limit whose stacks the C library cannot hand
/// to the next thread yet: those at work, and those finished but not joined,
/// whose stacks are kept for the join. [`STACK_SHARE`] bounds how many.
static LIVE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// One thread's place in [`LIVE`], shared by the thread and its [`Handle`]:
/// taken before the thread starts, and given back by whichever of the two is
/// done last -- the handle once joined or let go, the thread once its work
/// ends. A thread joined gives its stack back at the join; one let go, as it
/// exits.
struct Live(std::sync::atomic::AtomicU8);

impl Live {
    const WORK_DONE: u8 = 1;
    const HANDLE_GONE: u8 = 2;

    fn take() -> std::sync::Arc<Self> {
        LIVE.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        std::sync::Arc::new(Live(std::sync::atomic::AtomicU8::new(0)))
    }

    fn end(&self, which: u8) {
        let was = self.0.fetch_or(which, std::sync::atomic::Ordering::AcqRel);
        // The last of the two to end: the other's mark is there, not this one's.
        if was == (Self::WORK_DONE | Self::HANDLE_GONE) & !which {
            LIVE.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
}

/// Held by the new thread while its work runs, a panic included; dropped
/// unrun with the closure when the spawn fails.
struct Working(std::sync::Arc<Live>);

impl Drop for Working {
    fn drop(&mut self) {
        self.0.end(Live::WORK_DONE);
    }
}

/// [`ScopedJoinHandle`], counted in [`LIVE`] until joined or let go.
pub struct Handle<'s, T> {
    inner: Option<ScopedJoinHandle<'s, T>>,
    live: Option<std::sync::Arc<Live>>,
}

impl<'s, T> Handle<'s, T> {
    /// [`ScopedJoinHandle::join`].
    pub fn join(mut self) -> std::thread::Result<T> {
        self.inner.take().expect("a handle not yet joined").join()
    }
}

impl<T> Drop for Handle<'_, T> {
    fn drop(&mut self) {
        if let Some(live) = &self.live {
            live.end(Live::HANDLE_GONE);
        }
    }
}

/// Threads started under a heap limit and not yet set up; while there are
/// any, other threads' allocations wait (see [`wait_for_set_up`]).
static SETTING_UP: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

thread_local! {
    /// Whether this thread is starting one: its own allocations, for the new
    /// thread's handle and closure, do not wait for the set-up they precede.
    static STARTING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };

    /// Whether this thread is at work: one started here, from the moment its
    /// work begins, or one that has started another. A thread being set up is
    /// not, and must not wait: the runtime allocates on it before its work
    /// begins (the record of its guard page, at some starts), and waiting for
    /// its own set-up held each such start for the whole [`SET_UP_WAIT`]
    /// (measured: two in seventy starts of a 16-lane comparison, 0.4 s each).
    static RUNNING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// How long an allocation waits for a set-up at most. A set-up is a few
/// system calls, tens of microseconds; this is for a thread the scheduler has
/// not run yet on a busy machine. Past it the allocation goes ahead, as it
/// would have without the wait.
const SET_UP_WAIT: std::time::Duration = std::time::Duration::from_millis(200);

/// Called by the global allocator ([`crate::hugepages`]) before every
/// allocation: returns at once unless a thread is being set up under a heap
/// limit, and then waits until it is. The room [`fits`] counted for the new
/// thread is taken by the thread itself and not by another's allocation in
/// the meantime -- a refused allocation is a clear error, a refused set-up is
/// the abort.
///
/// Only allocations through the global allocator wait; the C library's own
/// and raw mappings do not, the thread starting a new one does not wait for
/// its own, and a thread not at work here (see [`RUNNING`]) does not wait:
/// one being set up, or one a library started that never starts one here.
///
/// Waiting covers the allocations that come after a start is counted, not
/// those already under way: one that passed here a moment before can land
/// after [`fits`] has looked, on room it did not see taken. Measured: a
/// Parquet pair, 200,000 rows against 100,000, at 16 threads under a limit
/// in a 20 KB band, aborted in 25 of 140 runs, the lanes already started
/// each growing a megabyte of row handles; counted, in none. So an
/// allocation of [`FLIGHT_FROM`] or more is counted in [`IN_FLIGHT`] until
/// it returns, which the [`Flight`] given back here marks, and a start
/// looks at the room only once none are under way ([`flights_landed`]).
#[inline]
pub fn wait_for_set_up(size: usize) -> Flight {
    if size >= FLIGHT_FROM {
        return take_off();
    }
    if SETTING_UP.load(std::sync::atomic::Ordering::Relaxed) != 0 {
        wait_for_set_up_slowly();
    }
    Flight(false)
}

/// The size from which an allocation under way is counted. A larger one can
/// be anything -- a megabyte of row handles, the measured case -- and is rare
/// enough among allocations that counting it costs nothing that shows. A
/// smaller one grows a heap by at most itself and the C library's 128 KB of
/// padding, and the 256 KB of [`SET_UP`] mostly has that to spare: of 435
/// starts measured, 434 took at most their stack and 144 KB (the alternate
/// stack, 12 KB, and at times the thread's first heap, 132 KB); the other saw
/// 792 KB more taken during its set-up, an allocation under way. Counting
/// every allocation would close the rest of the gap, at a shared counter
/// that every thread touches twice per allocation.
const FLIGHT_FROM: usize = 64 << 10;

/// Allocations of [`FLIGHT_FROM`] or more under way on threads that wait for
/// a set-up (see [`RUNNING`]): past [`wait_for_set_up`] with no start
/// counted, and not yet returned.
static IN_FLIGHT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// An allocation under way, counted in [`IN_FLIGHT`] until dropped, or not
/// counted at all.
#[must_use]
pub struct Flight(bool);

impl Drop for Flight {
    #[inline]
    fn drop(&mut self) {
        if self.0 {
            IN_FLIGHT.fetch_sub(1, std::sync::atomic::Ordering::Release);
        }
    }
}

/// A large allocation's way past the gate: counted first, then let go only
/// if no start is counted -- in that order, and a start's in the other
/// ([`Starting::begin`], then [`flights_landed`]), so that of the two at
/// least one sees the other. Otherwise it waits for the set-up, as any
/// allocation does, and tries again.
#[inline(never)]
fn take_off() -> Flight {
    if !waits_here() {
        return Flight(false);
    }
    loop {
        IN_FLIGHT.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if SETTING_UP.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            return Flight(true);
        }
        IN_FLIGHT.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
        wait_for_set_up_slowly();
    }
}

/// Waits, in a start already counted, until no allocation that passed the
/// gate before it is still under way, so that what [`fits`] reads is what
/// is in use. Nothing under way waits for this start: an allocation under
/// way is inside the C library, which does not call back here.
fn flights_landed() {
    let mut turns = 0u32;
    while IN_FLIGHT.load(std::sync::atomic::Ordering::SeqCst) != 0 {
        if turns < YIELDS {
            turns += 1;
            std::thread::yield_now();
        } else {
            std::thread::sleep(NAP);
        }
    }
}

/// Whether this thread's allocations wait for a set-up: it is at work here
/// and not starting one itself.
fn waits_here() -> bool {
    // `try_with`: during this thread's own teardown the flag is gone, and an
    // allocation then has nothing to wait for that it could not race anyway.
    !STARTING.try_with(std::cell::Cell::get).unwrap_or(true)
        && RUNNING.try_with(std::cell::Cell::get).unwrap_or(false)
}

#[cold]
fn wait_for_set_up_slowly() {
    wait_for_set_up_within(SET_UP_WAIT);
}

/// [`wait_for_set_up`]'s wait, bounded at `most`.
fn wait_for_set_up_within(most: std::time::Duration) {
    if !waits_here() {
        return;
    }
    let since = std::time::Instant::now();
    let mut turns = 0u32;
    while SETTING_UP.load(std::sync::atomic::Ordering::Acquire) != 0 && since.elapsed() < most {
        // A few turns given up, then sleeps: with more threads than cores,
        // threads that only yield keep the new one from the core its set-up
        // needs (measured: 16 lanes on 4 cores, three times the wall time).
        if turns < YIELDS {
            turns += 1;
            std::thread::yield_now();
        } else {
            std::thread::sleep(NAP);
        }
    }
}

/// How often a waiting allocation yields before it sleeps, and for how long.
const YIELDS: u32 = 4;
const NAP: std::time::Duration = std::time::Duration::from_micros(50);

/// This thread, starting another under a heap limit: counted in
/// [`SETTING_UP`] from before the room is looked at until the count is handed
/// to the new thread ([`Starting::hand_over`]), or until this is dropped -- a
/// refusal, a spawn error, a panic -- so that no way out leaves the count
/// behind, and every later allocation waiting out [`SET_UP_WAIT`].
struct Starting {
    was: bool,
    counted: bool,
}

impl Starting {
    fn begin() -> Self {
        let was = STARTING.replace(true);
        RUNNING.set(true);
        // SeqCst, against an allocation's count of itself (see `take_off`).
        SETTING_UP.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Starting { was, counted: true }
    }

    /// The count, moved into the new thread's closure: released when the
    /// closure begins, or when it is dropped without having run.
    fn hand_over(&mut self, set_up: std::sync::Arc<SetUp>) -> Counted {
        self.counted = false;
        Counted(set_up)
    }
}

impl Drop for Starting {
    fn drop(&mut self) {
        if self.counted {
            SETTING_UP.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
        STARTING.set(self.was);
    }
}

/// A thread's place in [`SETTING_UP`], held by its closure until the closure
/// begins: dropping it is the new thread's word that it is set up.
struct Counted(std::sync::Arc<SetUp>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.finished();
    }
}

/// One start at a time under a heap limit, from the look at the room to the
/// new thread's set-up: two threads starting one each at once both saw room
/// for one, and the second set-up found none (measured: 3 of 100 runs of a
/// 16-lane comparison at one limit aborted). Held only around a start, which
/// a set-up keeps to tens of microseconds; a lock, not a count, so that it
/// allocates nothing.
fn one_start() -> std::sync::MutexGuard<'static, ()> {
    static ONE: std::sync::Mutex<()> = std::sync::Mutex::new(());
    ONE.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// What a refused thread is: a bare kind, since an error with a message
/// would allocate, at the limit. Every caller does the work on its own
/// thread instead, or goes without the read-ahead it was for, so it never
/// reaches the user; were one to pass it on, [`crate::Error`]'s conversion
/// would still say the limit and what to do.
fn refused() -> std::io::Error {
    std::io::ErrorKind::OutOfMemory.into()
}

/// A new thread's word that the runtime has set it up -- its signal stack,
/// its first heap -- and its work has begun. Until then the thread that
/// started it waits, so that neither its own next allocation nor the next
/// thread's check takes the room that set-up was counted on.
struct SetUp {
    done: std::sync::atomic::AtomicBool,
    starter: std::thread::Thread,
}

impl SetUp {
    fn new() -> std::sync::Arc<Self> {
        std::sync::Arc::new(SetUp {
            done: std::sync::atomic::AtomicBool::new(false),
            starter: std::thread::current(),
        })
    }

    fn finished(&self) {
        SETTING_UP.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        self.done.store(true, std::sync::atomic::Ordering::Release);
        self.starter.unpark();
    }

    fn wait(&self) {
        while !self.done.load(std::sync::atomic::Ordering::Acquire) {
            std::thread::park();
        }
    }
}

/// Work that is either running on its own thread or already finished.
pub enum Task<'s, T> {
    /// On a thread of its own; `join` waits for it.
    Running(Handle<'s, T>),
    /// The OS refused a thread, so it ran on the caller's.
    Done(T),
}

impl<'s, T> Task<'s, T> {
    /// The result, once it exists. `Err` is a panic in the work, exactly as
    /// [`ScopedJoinHandle::join`] reports one.
    pub fn join(self) -> std::thread::Result<T> {
        match self {
            Task::Running(h) => h.join(),
            Task::Done(v) => Ok(v),
        }
    }
}

/// [`Builder::spawn_scoped`] of an engine's work ([`Work::Engine`]),
/// refused up front when there is no room for the thread under the heap
/// limit, as the OS would have refused it. Under a limit, returns once the
/// thread is set up (see [`SetUp`]). Every thread here is started through it,
/// [`spawn_scoped_for`] or [`spawn_named`]; a refusal is handled where it
/// already was, by doing the work on the calling thread.
pub fn spawn_scoped<'s, 'e, T, F>(scope: &'s Scope<'s, 'e>, f: F) -> std::io::Result<Handle<'s, T>>
where
    F: FnOnce() -> T + Send + 's,
    T: Send + 's,
{
    spawn_scoped_for(scope, Work::Engine, f)
}

/// [`spawn_scoped`], for `work` of either kind.
pub fn spawn_scoped_for<'s, 'e, T, F>(
    scope: &'s Scope<'s, 'e>,
    work: Work,
    f: F,
) -> std::io::Result<Handle<'s, T>>
where
    F: FnOnce() -> T + Send + 's,
    T: Send + 's,
{
    let bare = |handle| Handle {
        inner: Some(handle),
        live: None,
    };
    let f = carried(f);
    if crate::memory::heap_limit().is_none() {
        let builder = if small_stacks_unlimited() {
            builder(work)
        } else {
            Builder::new()
        };
        return builder.spawn_scoped(scope, f).map(bare);
    }
    if far_from_limit() {
        return builder(work).spawn_scoped(scope, f).map(bare);
    }
    let stack = stack_size(work);
    let _one = one_start();
    let mut starting = Starting::begin();
    flights_landed();
    match fits(stack) {
        None => {
            drop(starting);
            builder(work).spawn_scoped(scope, f).map(bare)
        }
        Some(false) => {
            drop(starting);
            Err(refused())
        }
        Some(true) => {
            let set_up = SetUp::new();
            let counted = starting.hand_over(std::sync::Arc::clone(&set_up));
            let live = Live::take();
            let working = Working(std::sync::Arc::clone(&live));
            // Made first, so that a failed spawn, which drops the closure and
            // with it `working`, gives the place back as it drops this.
            let mut handle = Handle {
                inner: None,
                live: Some(live),
            };
            handle.inner = Some(builder(work).spawn_scoped(scope, move || {
                RUNNING.set(true);
                drop(counted);
                let _working = working;
                f()
            })?);
            set_up.wait();
            Ok(handle)
        }
    }
}

/// [`std::thread::Builder::spawn`] of a named thread, the same way. Its work
/// is a transfer's ([`Work::Input`]), on the runtime's stack.
pub fn spawn_named<T, F>(name: &str, f: F) -> std::io::Result<std::thread::JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let named = Builder::new().name(name.into());
    if crate::memory::heap_limit().is_none() || far_from_limit() {
        return named.spawn(f);
    }
    let stack = stack_size(Work::Input);
    let _one = one_start();
    let mut starting = Starting::begin();
    flights_landed();
    match fits(stack) {
        None => {
            drop(starting);
            named.spawn(f)
        }
        Some(false) => {
            drop(starting);
            Err(refused())
        }
        Some(true) => {
            let set_up = SetUp::new();
            let counted = starting.hand_over(std::sync::Arc::clone(&set_up));
            // The callers of this one join in their own time, or never; it is
            // counted until its work ends, as a thread let go.
            let live = Live::take();
            live.end(Live::HANDLE_GONE);
            let working = Working(live);
            let handle = named.spawn(move || {
                RUNNING.set(true);
                drop(counted);
                let _working = working;
                f()
            })?;
            set_up.wait();
            Ok(handle)
        }
    }
}

/// `f` on a scoped thread, or on this one if the OS refuses.
///
/// `f` is taken by reference and must be `Fn`, because the fallback has to be
/// able to call it after `spawn_scoped` has taken a copy: an `io::Error` does
/// not hand the closure back.
///
/// The fallback runs `f` here and now rather than at `join`, which serialises
/// this task with whatever the caller does next. That is the point — the work
/// still happens, on the thread that is already running.
pub fn spawn<'s, 'e, T, F>(scope: &'s Scope<'s, 'e>, f: &'s F) -> Task<'s, T>
where
    F: Fn() -> T + Sync + 's,
    T: Send + 's,
{
    match spawn_scoped(scope, f) {
        Ok(h) => Task::Running(h),
        Err(_) => Task::Done(f()),
    }
}

/// The work a thread is started for, in bytes a Parquet file's pages expand
/// to: decoding fewer is done before a thread has started and ended. Measured
/// on pairs of 40 columns, both files of a column read at once or in turn:
/// columns of 1 KB took half the time in turn, of 60 KB 17% less, of 125 KB
/// 10% less, of 250 KB the same and of 1 MB a fifth more.
pub(crate) const OWN_THREAD: u64 = 128 << 10;

/// How many of `threads` threads `work` ([`OWN_THREAD`]) is worth, this one
/// among them.
pub(crate) fn worth(threads: usize, work: u64) -> usize {
    let most = usize::try_from(work / OWN_THREAD).unwrap_or(usize::MAX);
    threads.min(most).max(1)
}

/// [`spawn`], for the common shape of one task per part index.
pub fn spawn_at<'s, 'e, T, F>(scope: &'s Scope<'s, 'e>, f: &'s F, part: usize) -> Task<'s, T>
where
    F: Fn(usize) -> T + Sync + 's,
    T: Send + 's,
{
    match spawn_scoped(scope, move || f(part)) {
        Ok(h) => Task::Running(h),
        Err(_) => Task::Done(f(part)),
    }
}

/// A value exactly one call can take.
///
/// [`spawn`] needs `Fn`, and a task that consumes something it was given -- a
/// file to prepare, a buffer to fill -- is `FnOnce`. Putting the value here
/// makes the body callable twice by type and once in fact: whichever thread gets
/// there first takes it, and the other gets `None`. Since only one of the two
/// ever runs, that second call does not happen.
pub struct Once<T>(std::sync::Mutex<Option<T>>);

impl<T> Once<T> {
    pub fn new(value: T) -> Self {
        Once(std::sync::Mutex::new(Some(value)))
    }

    /// The value, once. `None` afterwards, and `None` if the lock was poisoned
    /// by a panic -- neither is worth a panic of its own.
    pub fn take(&self) -> Option<T> {
        self.0.lock().ok().and_then(|mut held| held.take())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn no_thread_is_started_for_less_than_its_work() {
        for (work, of_four) in [(0, 1), (1, 1), (2, 2), (3, 3), (4, 4), (9, 4)] {
            assert_eq!(worth(4, work * OWN_THREAD), of_four, "{work}");
        }
        assert_eq!(worth(4, 2 * OWN_THREAD - 1), 1);
        assert_eq!(worth(1, u64::MAX), 1);
        assert_eq!(worth(4, u64::MAX), 4);
    }

    #[test]
    fn a_thread_gives_its_place_back_once_whichever_ends_last() {
        // Only threads started under a heap limit take a place: without one,
        // the count moves here alone.
        if crate::memory::heap_limit().is_some() {
            return;
        }
        let before = LIVE.load(Ordering::Acquire);
        for [first, last] in [
            [Live::WORK_DONE, Live::HANDLE_GONE],
            [Live::HANDLE_GONE, Live::WORK_DONE],
        ] {
            let live = Live::take();
            assert_eq!(LIVE.load(Ordering::Acquire), before + 1);
            live.end(first);
            assert_eq!(LIVE.load(Ordering::Acquire), before + 1);
            live.end(last);
            assert_eq!(LIVE.load(Ordering::Acquire), before);
        }
    }

    #[test]
    fn spawn_runs_the_work_once() {
        let seen = AtomicUsize::new(0);
        let each = |i: usize| {
            seen.fetch_add(1, Ordering::Relaxed);
            i * 2
        };
        let out: Vec<usize> = std::thread::scope(|scope| {
            let hs: Vec<_> = (0..8).map(|i| spawn_at(scope, &each, i)).collect();
            hs.into_iter().map(|h| h.join().unwrap()).collect()
        });
        assert_eq!(out, vec![0, 2, 4, 6, 8, 10, 12, 14]);
        assert_eq!(seen.load(Ordering::Relaxed), 8);
    }

    #[test]
    fn spawn_without_an_index_works_too() {
        let f = || 41 + 1;
        let got = std::thread::scope(|scope| spawn(scope, &f).join().unwrap());
        assert_eq!(got, 42);
    }

    #[test]
    fn a_panic_in_the_work_is_reported_not_swallowed() {
        let f = || -> usize { panic!("deliberate") };
        let got = std::thread::scope(|scope| {
            let h = spawn(scope, &f);
            h.join()
        });
        assert!(got.is_err());
    }

    #[test]
    fn once_gives_the_value_up_exactly_once() {
        let held = Once::new(String::from("a.csv"));
        assert_eq!(held.take().as_deref(), Some("a.csv"));
        assert_eq!(held.take(), None);
    }

    /// `Done` is not a special case the caller has to know about: it joins the
    /// same way and carries the same value.
    #[test]
    fn an_already_finished_task_joins() {
        let t: Task<'_, u32> = Task::Done(7);
        assert_eq!(t.join().unwrap(), 7);
    }

    /// The tests that move [`SETTING_UP`] hold the turn a start holds (see
    /// [`one_start`]), one at a time and apart from every real start: when
    /// the test process runs under a heap limit, the other tests' threads
    /// are started through the gated path and move the count too.
    fn setting_up_test() -> std::sync::MutexGuard<'static, ()> {
        one_start()
    }

    /// While a thread is being set up, another thread's allocation waits until
    /// it is, and the thread starting it does not wait for its own. The wait
    /// is given a bound no busy machine reaches, so that returning before it
    /// is the set-up's end and not the bound's.
    #[test]
    fn an_allocation_waits_for_a_thread_being_set_up() {
        use std::time::{Duration, Instant};
        let _one = setting_up_test();
        const NEVER: Duration = Duration::from_secs(60);
        let (counted, count) = std::sync::mpsc::channel();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let starter = std::thread::spawn(move || {
            let starting = Starting::begin();
            let at = Instant::now();
            wait_for_set_up_within(NEVER);
            let own = at.elapsed();
            counted.send(()).unwrap();
            released.recv().unwrap();
            drop(starting);
            own
        });
        count.recv().unwrap();
        // A thread not at work -- one being set up -- goes ahead.
        let idle = std::thread::spawn(|| {
            let at = Instant::now();
            wait_for_set_up_within(NEVER);
            at.elapsed()
        });
        assert!(idle.join().unwrap() < Duration::from_secs(30));
        let at = Instant::now();
        let waiter = std::thread::spawn(move || {
            RUNNING.set(true);
            wait_for_set_up_within(NEVER);
            at.elapsed()
        });
        std::thread::sleep(Duration::from_millis(50));
        release.send(()).unwrap();
        let waited = waiter.join().unwrap();
        assert!(starter.join().unwrap() < NEVER);
        assert!(waited >= Duration::from_millis(50), "{waited:?}");
        assert!(waited < NEVER, "{waited:?}");
        assert_eq!(SETTING_UP.load(std::sync::atomic::Ordering::Acquire), 0);
    }

    /// A set-up that never ends holds an allocation for the bound and no more.
    #[test]
    fn an_allocation_waits_no_longer_than_its_bound() {
        use std::time::{Duration, Instant};
        let _one = setting_up_test();
        let starting = std::thread::spawn(Starting::begin).join();
        RUNNING.set(true);
        let at = Instant::now();
        wait_for_set_up_within(Duration::from_millis(30));
        let waited = at.elapsed();
        // The guard was made on a thread that has ended; dropping it here
        // releases the count, and sets this thread's flag back to what that
        // thread's was, which is this one's too.
        drop(starting);
        assert!(waited >= Duration::from_millis(30), "{waited:?}");
        assert!(waited < Duration::from_secs(60), "{waited:?}");
        assert_eq!(SETTING_UP.load(std::sync::atomic::Ordering::Acquire), 0);
    }

    /// A start looks at the room only once the large allocations already
    /// under way have returned: one that passed the gate a moment before the
    /// start was counted would otherwise land on room the start counted as
    /// free. One that comes after the start is counted waits for its set-up.
    #[test]
    fn a_start_looks_at_the_room_once_allocations_under_way_have_landed() {
        use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
        use std::time::Duration;
        let _one = setting_up_test();
        // Flags, not channels: the allocation under way must not allocate.
        static AT: AtomicU8 = AtomicU8::new(0);
        static LANDED: AtomicBool = AtomicBool::new(false);
        AT.store(0, Ordering::Release);
        LANDED.store(false, Ordering::Release);
        let under_way = std::thread::spawn(|| {
            RUNNING.set(true);
            let flight = wait_for_set_up(FLIGHT_FROM);
            AT.store(1, Ordering::Release);
            while AT.load(Ordering::Acquire) != 2 {
                std::hint::spin_loop();
            }
            LANDED.store(true, Ordering::Release);
            drop(flight);
        });
        while AT.load(Ordering::Acquire) != 1 {
            std::thread::yield_now();
        }
        let start = std::thread::spawn(|| {
            let starting = Starting::begin();
            flights_landed();
            let seen = LANDED.load(Ordering::Acquire);
            // Counted now: a large allocation waits for the set-up.
            let later = std::thread::spawn(|| {
                RUNNING.set(true);
                drop(wait_for_set_up(FLIGHT_FROM));
            });
            std::thread::sleep(Duration::from_millis(50));
            assert!(
                !later.is_finished(),
                "a large allocation went ahead of a set-up"
            );
            drop(starting);
            later.join().unwrap();
            seen
        });
        std::thread::sleep(Duration::from_millis(100));
        AT.store(2, Ordering::Release);
        under_way.join().unwrap();
        assert!(
            start.join().unwrap(),
            "the start looked at the room before the allocation under way landed"
        );
        assert_eq!(IN_FLIGHT.load(Ordering::Acquire), 0);
        assert_eq!(SETTING_UP.load(Ordering::Acquire), 0);
    }

    /// No way out of starting a thread leaves it counted as being set up:
    /// not a panic before the spawn, and not a closure dropped without
    /// having run (what a refused spawn does with it).
    #[test]
    fn a_start_given_up_leaves_nothing_counted() {
        use std::sync::atomic::Ordering::Acquire;
        let _one = setting_up_test();
        let panicked = std::panic::catch_unwind(|| {
            let _starting = Starting::begin();
            assert_eq!(SETTING_UP.load(Acquire), 1);
            panic!("given up between counting and spawning");
        });
        assert!(panicked.is_err());
        assert_eq!(SETTING_UP.load(Acquire), 0);
        assert!(!STARTING.get());

        let mut starting = Starting::begin();
        let set_up = SetUp::new();
        let counted = starting.hand_over(std::sync::Arc::clone(&set_up));
        let closure = move || {
            drop(counted);
        };
        drop(starting);
        assert_eq!(SETTING_UP.load(Acquire), 1, "handed over, still counted");
        drop(closure);
        assert_eq!(SETTING_UP.load(Acquire), 0);
        set_up.wait();
    }

    /// A thread the OS starts but that has no room left to set itself up runs
    /// its work here instead of taking the process down. The runtime maps an
    /// alternate signal stack for every thread it starts, on that thread and
    /// before the work, and when the mapping is refused it aborts (exit 134,
    /// "failed to allocate an alternative stack"). A stack from the C
    /// library's cache of finished threads' stacks needs no new memory, so the
    /// spawn itself succeeds at a heap limit that is already full -- which is
    /// how a comparison that had just taken the last of its heap met it.
    ///
    /// The abort is the whole process, so the case runs in a child: this test
    /// binary again, running only this test, with the limit set inside.
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    #[test]
    fn a_thread_with_no_room_to_start_runs_its_work_here() {
        const CHILD: &str = "COMPARA_TEST_NO_ROOM_FOR_A_THREAD";
        if std::env::var_os(CHILD).is_some() {
            no_room::run();
            return;
        }
        let exe = std::env::current_exe().expect("the test binary");
        let mut child = std::process::Command::new(exe)
            .args([
                "--exact",
                "parallel::tests::a_thread_with_no_room_to_start_runs_its_work_here",
                "--test-threads=1",
                "--nocapture",
            ])
            .env(CHILD, "1")
            // With a backtrace asked for, the panic's report allocates at the
            // limit and deadlocks in the allocation error hook instead of
            // aborting; the deadline below is for that.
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
            use std::io::Read;
            let _ = pipe.read_to_string(&mut stderr);
        }
        assert!(
            status.is_some_and(|s| s.success()),
            "the child ended with {status:?} (None: it hung):\n{stderr}"
        );
    }

    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    mod no_room {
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

        fn data_limit() -> RLimit {
            let mut now = RLimit { cur: 0, max: 0 };
            // SAFETY: `now` is a valid, writable rlimit for the call to fill.
            assert_eq!(unsafe { getrlimit(RLIMIT_DATA, &mut now) }, 0);
            now
        }

        fn set_soft_data_limit(cur: u64, max: u64) {
            let new = RLimit { cur, max };
            // SAFETY: a valid rlimit whose soft limit is at most the hard one.
            assert_eq!(unsafe { setrlimit(RLIMIT_DATA, &new) }, 0);
        }

        /// What `RLIMIT_DATA` is measured against: `VmData`, in bytes.
        fn data_in_use() -> u64 {
            let status = std::fs::read_to_string("/proc/self/status").expect("/proc");
            let line = status
                .lines()
                .find(|l| l.starts_with("VmData:"))
                .expect("VmData");
            let kb: String = line.chars().filter(char::is_ascii_digit).collect();
            kb.parse::<u64>().expect("a number") * 1024
        }

        pub fn run() {
            // A finished, joined thread: its stack goes to the C library's
            // cache, and the heap it allocated from keeps free room for the
            // next thread's own few allocations.
            std::thread::scope(|scope| {
                let warm = std::thread::Builder::new().spawn_scoped(scope, || {
                    std::hint::black_box(vec![1u8; 64 << 10]);
                });
                warm.expect("a thread with no limit")
                    .join()
                    .expect("joined");
            });
            let was = data_limit();
            // With room under a limit, the thread is started and waited for
            // until it is set up; the work runs there.
            set_soft_data_limit(data_in_use() + (64 << 20), was.max);
            let there = || std::thread::current().id();
            let ran_on = std::thread::scope(|scope| super::super::spawn(scope, &there).join());
            assert_ne!(ran_on.expect("the work ran"), std::thread::current().id());
            // One start at a time: a start waits while another has the turn.
            {
                use std::sync::atomic::{AtomicBool, Ordering};
                let turn = super::super::one_start();
                let started = AtomicBool::new(false);
                std::thread::scope(|scope| {
                    let starter = std::thread::Builder::new()
                        .spawn_scoped(scope, || {
                            std::thread::scope(|inner| {
                                let h = super::super::spawn_scoped(inner, || ()).expect("room");
                                started.store(true, Ordering::Release);
                                h.join().expect("joined");
                            });
                        })
                        .expect("a thread with room for it");
                    std::thread::sleep(std::time::Duration::from_millis(50));
                    let early = started.load(Ordering::Acquire);
                    drop(turn);
                    starter.join().expect("joined");
                    assert!(!early, "a start went ahead of the one under way");
                });
                assert!(started.load(Ordering::Acquire));
            }
            let used = data_in_use();
            // Full to the page: nothing left for a new mapping.
            set_soft_data_limit(used, was.max);
            let work = || 6 * 7;
            let got = std::thread::scope(|scope| super::super::spawn(scope, &work).join());
            set_soft_data_limit(was.cur, was.max);
            assert_eq!(got.expect("the work ran"), 42);
        }
    }
}

/// The failure a run reports when lanes take numbered jobs in order (from a
/// shared counter) and any of them may fail: the one with the lowest job
/// number, as a single lane taking the jobs in that order would meet first.
/// Without it the error depends on which lane failed first, so one input
/// gave different errors from run to run on a machine with more cores.
///
/// A lane asks [`FirstFailure::wanted`] before each job: jobs after a known
/// failure are skipped, jobs before it still run (one of them may fail
/// first, by number). Every job before the reported one has run to the end.
pub struct FirstFailure<E> {
    first: std::sync::atomic::AtomicUsize,
    error: std::sync::Mutex<Option<E>>,
}

impl<E> Default for FirstFailure<E> {
    fn default() -> Self {
        FirstFailure {
            first: std::sync::atomic::AtomicUsize::new(usize::MAX),
            error: std::sync::Mutex::new(None),
        }
    }
}

impl<E> FirstFailure<E> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether job `at` can still change the outcome: no job before it has
    /// failed.
    pub fn wanted(&self, at: usize) -> bool {
        at < self.first.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Job `at` failed with `error`; kept if no earlier job has failed.
    pub fn note(&self, at: usize, error: E) {
        let mut kept = self.error.lock().unwrap_or_else(|e| e.into_inner());
        if at < self.first.load(std::sync::atomic::Ordering::Acquire) {
            self.first.store(at, std::sync::atomic::Ordering::Release);
            *kept = Some(error);
        }
    }

    /// `Err` with the first failure by job number, if any job failed.
    pub fn into_result(self) -> Result<(), E> {
        match self.error.into_inner().unwrap_or_else(|e| e.into_inner()) {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod first_failure_tests {
    use super::FirstFailure;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Lanes racing through jobs where several fail: the lowest-numbered
    /// failure wins, every time, however many lanes run.
    #[test]
    fn the_lowest_numbered_failure_wins_whatever_the_timing() {
        let failing = [7usize, 3, 12];
        for lanes in [1, 2, 4, 8] {
            for _ in 0..50 {
                let (next, failed) = (AtomicUsize::new(0), FirstFailure::new());
                let ran: Vec<AtomicUsize> = (0..20).map(|_| AtomicUsize::new(0)).collect();
                std::thread::scope(|scope| {
                    for _ in 0..lanes {
                        scope.spawn(|| {
                            loop {
                                let at = next.fetch_add(1, Ordering::Relaxed);
                                if at >= 20 || !failed.wanted(at) {
                                    return;
                                }
                                // Later jobs finish sooner, so a later failure
                                // is often met first.
                                std::thread::sleep(std::time::Duration::from_micros(
                                    ((20 - at) * 50) as u64,
                                ));
                                ran[at].store(1, Ordering::Relaxed);
                                if failing.contains(&at) {
                                    failed.note(at, at);
                                    return;
                                }
                            }
                        });
                    }
                });
                assert_eq!(failed.into_result(), Err(3), "{lanes} lanes");
                assert!(
                    ran[..3].iter().all(|r| r.load(Ordering::Relaxed) == 1),
                    "jobs before it ran"
                );
            }
        }
    }
}
