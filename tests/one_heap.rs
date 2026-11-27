//! Under a heap limit, what threads free goes back to the system, where any
//! thread can have it: [`compara::memory::one_heap_under_limit`] has glibc
//! keep one arena for every thread. With an arena for each thread, a block a
//! thread freed stays mapped writable in that thread's arena, the limit goes
//! on counting it, and no thread attached elsewhere can use it: under
//! `--engine auto`, up to 16 MB of a 24 MB limit when `turbo` handed a pair
//! to `sortmerge`.
//!
//! No test harness: the setting has to be made before any other thread
//! allocates, as `main` makes it, and the harness runs each test on a thread
//! of its own.

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn main() {
    const MB: usize = 1 << 20;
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

    // A limit nothing here comes near yet.
    set_limit(in_use() + 1024 * MB as u64);
    compara::memory::one_heap_under_limit();

    let start = in_use();
    // glibc raises the size from which a block gets a mapping of its own to
    // that of the largest such block freed: after this one, blocks up to 16 MB
    // come from the arena of the thread that asks.
    drop(std::hint::black_box(vec![1u8; 16 * MB]));
    // Every thread is started before any takes its block, so the few bytes
    // starting one takes are not left between the blocks.
    let ready = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            std::thread::Builder::new()
                .stack_size(64 << 10)
                .spawn_scoped(scope, || {
                    ready.wait();
                    let block = std::hint::black_box(vec![1u8; 8 * MB]);
                    ready.wait();
                    drop(block);
                })
                .expect("thread");
        }
    });
    compara::memory::release_free();
    let left = in_use().saturating_sub(start);
    set_limit(u64::MAX);
    // In an arena each, the eight blocks stayed mapped: 64 MB.
    assert!(
        left < 16 * MB as u64,
        "{} MB of the 64 MB eight threads freed is still mapped",
        left >> 20
    );
    println!("one_heap: {} KB left mapped", left >> 10);
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn main() {}
