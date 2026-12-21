//! Large buffers on transparent huge pages.
//!
//! A comparison allocates most of its memory a few large buffers at a time --
//! a hash per row, a decoded Parquet column, a match list -- and touches each
//! page of them once while filling it. With four-kilobyte pages that is a
//! fault per page: on the 2M-row Parquet pair about seventy thousand of them,
//! a fifth of the process's CPU time spent in the kernel, and more of it once
//! four threads fault at once. Linux keeps huge pages for regions that ask
//! (`transparent_hugepage` is `madvise` on most distributions), so the
//! allocator asks for every buffer of a few megabytes or more: one fault per
//! two megabytes. The same request the C library makes under
//! `GLIBC_TUNABLES=glibc.malloc.hugetlb=1`, without needing the environment.
//!
//! Smaller allocations pass straight through, and so does everything on other
//! systems. The advice is only advice: where the kernel has no huge pages to
//! give, the buffer gets small ones, as it would have anyway.

use std::alloc::{GlobalAlloc, Layout, System};

/// The system allocator, advising huge pages for large buffers.
pub struct HugePages;

/// Buffers this large or larger are advised; below it a buffer spans too few
/// huge pages to be worth a system call.
#[cfg(target_os = "linux")]
const FROM: usize = 4 << 20;

#[cfg(target_os = "linux")]
const MADV_HUGEPAGE: std::ffi::c_int = 14;
#[cfg(target_os = "linux")]
const PAGE: usize = 4096;

#[cfg(target_os = "linux")]
fn advise(p: *mut u8, size: usize) {
    use std::ffi::{c_int, c_void};
    unsafe extern "C" {
        fn madvise(addr: *mut c_void, len: usize, advice: c_int) -> c_int;
    }
    if size < FROM || p.is_null() {
        return;
    }
    // madvise takes a page-aligned start; the pages around the buffer are its
    // allocator's own and harmless to advise. The kernel backs only the whole
    // two-megabyte stretches inside with huge pages.
    let start = p as usize & !(PAGE - 1);
    let end = (p as usize + size).next_multiple_of(PAGE);
    // SAFETY: the range covers memory the allocator mapped for this buffer,
    // rounded out to its pages; MADV_HUGEPAGE changes no contents and a
    // failure (an old kernel, THP compiled out) leaves the range as it was.
    unsafe {
        madvise(start as *mut c_void, end - start, MADV_HUGEPAGE);
    }
}

#[cfg(not(target_os = "linux"))]
fn advise(_: *mut u8, _: usize) {}

/// Calls `attempt` again after giving back a chunk of the reserve, while it
/// fails, the request is one the reserve is for and any of it is left (see
/// [`crate::alloc::release_reserve`]). A null is passed through otherwise.
/// While a new thread is being set up under a heap limit, waits for that
/// first, and a large request is counted as under way until it returns
/// ([`crate::parallel::wait_for_set_up`]).
#[inline]
fn retried(size: usize, mut attempt: impl FnMut() -> *mut u8) -> *mut u8 {
    let _under_way = crate::parallel::wait_for_set_up(size);
    let mut p = attempt();
    while p.is_null() && crate::alloc::reserve_covers(size) && crate::alloc::release_reserve() {
        p = attempt();
    }
    p
}

// SAFETY: every call is forwarded to `System` with the caller's arguments, and
// the advice afterwards neither moves nor frees the block, nor does noting a
// large block's address ([`crate::memory::grew`]), which allocates nothing
// and touches only this thread's own slots, nor counting a reallocation
// under way ([`crate::memory::moving`]), two atomic counters. A failed call is
// made again with the same arguments, after a reserve chunk is freed.
unsafe impl GlobalAlloc for HugePages {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwarded as given.
        let p = retried(layout.size(), || unsafe { System.alloc(layout) });
        advise(p, layout.size());
        p
    }

    #[inline]
    // SAFETY: the caller meets `GlobalAlloc::alloc_zeroed`'s contract (a layout of
    // non-zero size); it is passed on unchanged, and `advise` only hints at the
    // returned block, so the contract is `System`'s own.
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: forwarded as given.
        let p = retried(layout.size(), || unsafe { System.alloc_zeroed(layout) });
        advise(p, layout.size());
        p
    }

    #[inline]
    // SAFETY: the caller meets `GlobalAlloc::dealloc`'s contract (`ptr` came from
    // this allocator with this same `layout`, and is not used again); every
    // allocation here is `System`'s, so `System` frees it.
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarded as given.
        unsafe { System.dealloc(ptr, layout) }
    }

    #[inline]
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = retried(new_size, || {
            // A block that may be a mapping of its own may be moved by the
            // kernel and counted twice for a moment: no reading of what is in
            // use is taken meanwhile ([`crate::memory::data_in_use`]).
            let _moving = crate::memory::moving(layout.size());
            // SAFETY: forwarded as given; a failed realloc leaves `ptr` as it
            // was, so it is valid for the next attempt.
            unsafe { System.realloc(ptr, layout, new_size) }
        });
        // A block that grew past the line, or moved to a fresh mapping, has
        // not been advised yet.
        advise(p, new_size);
        if !p.is_null() && layout.size().max(new_size) >= crate::memory::GROWN_FROM {
            crate::memory::grew(ptr as usize, p as usize, new_size);
        }
        p
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    /// The advice `madvise` is given is the C library's number for huge
    /// pages; another number would be other advice (14 is MADV_HUGEPAGE, 4
    /// would be MADV_DONTNEED, which drops the buffer's contents).
    #[test]
    fn the_advice_is_the_c_library_s() {
        assert_eq!(super::MADV_HUGEPAGE, libc::MADV_HUGEPAGE);
    }
}
