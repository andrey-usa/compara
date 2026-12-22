//! What a heap-limit check reads as in use is not raised by a block another
//! thread of this process is moving.
//!
//! glibc grows a block that is a mapping of its own with `mremap`, and when
//! the next mapping is in the way the kernel moves it. Linux (6.18's
//! `move_vma`) counts the new mapping before it unmaps the old one, and
//! `/proc/self/status` reads that count without a lock, so a reading taken
//! in that moment holds the block twice: here a 16 MB block grown to 32 MB
//! reads as 48 MB, a state `RLIMIT_DATA` never checks (it checks the growth
//! alone). A check that took that reading refused room the process had.
//!
//! No test harness: the size from which glibc maps a block on its own is set
//! before any other thread allocates, as `main` sets it, and the harness
//! runs each test on a thread of its own.

#[cfg(all(target_os = "linux", target_env = "gnu", target_pointer_width = "64"))]
#[global_allocator]
static ALLOCATOR: compara::hugepages::HugePages = compara::hugepages::HugePages;

#[cfg(all(target_os = "linux", target_env = "gnu", target_pointer_width = "64"))]
fn main() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    const MB: u64 = 1 << 20;
    const BLOCK: usize = 16 << 20;
    const PAGE: usize = 4096;
    let set_limit = |bytes: u64| {
        let mut old = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: `old` is a valid out-pointer for getrlimit.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_DATA, &mut old) }, 0);
        let new = libc::rlimit {
            rlim_cur: bytes.min(old.rlim_max),
            rlim_max: old.rlim_max,
        };
        // SAFETY: sets this process's own soft data limit, below its hard one.
        assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_DATA, &new) }, 0);
    };
    let in_use = || compara::memory::data_in_use().expect("VmData");

    // A limit nothing here comes near, for now; with it, a block of 128 KB
    // or more is a mapping of its own, as under any heap limit.
    set_limit(in_use() + 1024 * MB);
    compara::memory::one_heap_under_limit();

    let stop = AtomicBool::new(false);
    let go = AtomicBool::new(false);
    let (moved, stayed) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let (mut checks, mut refused, mut most) = (0u64, 0u64, 0u64);
    let mut base = 0;
    let mut limit = 0;
    std::thread::scope(|scope| {
        let mover = scope.spawn(|| {
            while !go.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            while !stop.load(Ordering::Acquire) {
                // A block of its own, a page mapped right after it so that it
                // cannot grow in place, then grown to twice its size: moved.
                let mut block: Vec<u8> = Vec::with_capacity(BLOCK);
                let end = (block.as_ptr() as usize + BLOCK).next_multiple_of(PAGE);
                // SAFETY: asks for a fresh page at `end` and replaces nothing
                // (MAP_FIXED_NOREPLACE); where something is mapped there
                // already it fails, and that blocks the growth as well.
                let after = unsafe {
                    libc::mmap(
                        end as *mut libc::c_void,
                        PAGE,
                        libc::PROT_READ | libc::PROT_WRITE,
                        libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_FIXED_NOREPLACE,
                        -1,
                        0,
                    )
                };
                let was = block.as_ptr();
                block.reserve_exact(2 * BLOCK);
                if block.as_ptr() == was {
                    stayed.fetch_add(1, Ordering::Relaxed);
                } else {
                    moved.fetch_add(1, Ordering::Relaxed);
                }
                drop(block);
                if after as usize == end {
                    // SAFETY: the page mapped above, unmapped once.
                    unsafe { libc::munmap(after, PAGE) };
                }
            }
        });
        // What is in use with the mover started and holding nothing yet.
        base = in_use();
        // The most it holds is its 32 MB block and a page or two; 8 MB of
        // room above that for a promise of 4 MB. A reading that holds the
        // moved block twice, 16 MB more, leaves none.
        limit = base + 40 * MB;
        set_limit(limit);
        go.store(true, Ordering::Release);
        let since = std::time::Instant::now();
        while since.elapsed() < std::time::Duration::from_secs(3) {
            checks += 1;
            match compara::memory::promise(4 * MB) {
                Ok(room) => drop(room),
                Err(short) => {
                    refused += 1;
                    most = most.max(short.used);
                }
            }
        }
        stop.store(true, Ordering::Release);
        mover.join().expect("the mover");
    });
    set_limit(u64::MAX);
    let (moved, stayed) = (moved.into_inner(), stayed.into_inner());
    println!(
        "moves {moved} (grown in place {stayed}), checks {checks}, refused {refused}, \
         most read {} KB over the use before the mover's block",
        most.saturating_sub(base) >> 10
    );
    assert!(
        moved > 100,
        "the block moved {moved} times and grew in place {stayed}: nothing was tested"
    );
    // Read with no wait for the move, 1 check in 25 to 40 is refused. With
    // it, none is unless the scheduler stops a thread inside a move or a
    // reading for longer than either waits: 1 in 1,000 leaves a busy machine
    // room for that.
    assert!(
        refused <= checks / 1000,
        "{refused} of {checks} promises of 4 MB were refused under a limit {} MB above \
         what was in use before a 32 MB block, read as up to {} MB over it",
        (limit - base) >> 20,
        most.saturating_sub(base) >> 20
    );
}

#[cfg(not(all(target_os = "linux", target_env = "gnu", target_pointer_width = "64")))]
fn main() {}
