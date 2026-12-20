//! Under a stated budget (`--memory`) with no heap limit, a large block is a
//! mapping of its own whatever was freed before it, as under a heap limit
//! (`tests/one_heap.rs`): where [`compara::memory::arenas_for`] chooses one
//! arena for the budget, it also keeps the size from which glibc maps a block
//! on its own. Left to itself, glibc raises that size to the largest mapped
//! block freed, and a block under it is a stretch of the heap that goes on
//! counting after it is freed, so what a run held under its budget turned on
//! the order its threads freed their blocks.
//!
//! No test harness: the setting has to be made before any other thread
//! allocates, as `main` makes it, and the harness runs each test on a thread
//! of its own.

#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn main() {
    use compara::memory::{Arenas, arenas_for, data_in_use, heap_limit};
    const MB: usize = 1 << 20;
    if heap_limit().is_some() {
        // A heap limit keeps the size whatever the budget: nothing to show.
        println!("budget_heap: skipped under a heap limit");
        return;
    }
    let in_use = || data_in_use().expect("VmData");
    // A 64 MB budget for a run estimated at 100 MB: one arena.
    let chosen = arenas_for(Ok(100 * MB as u64), Some(64 * MB as u64));
    assert!(matches!(chosen, Arenas::One { .. }), "{chosen:?}");

    let start = in_use();
    drop(std::hint::black_box(vec![1u8; 16 * MB]));
    let block = std::hint::black_box(vec![1u8; 8 * MB]);
    let held = in_use().saturating_sub(start);
    drop(block);
    let kept = in_use().saturating_sub(start);
    assert!(held >= 8 * MB as u64, "the 8 MB block was not counted");
    assert!(
        kept < MB as u64,
        "{} KB of an 8 MB block freed after a 16 MB one is still counted under a stated budget",
        kept >> 10
    );
    println!(
        "budget_heap: {} KB of a freed 8 MB block left mapped",
        kept >> 10
    );
}

#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn main() {}
