//! What flate2 allocates for a compressor, measured. The report's gzip asks
//! the allocator for these blocks before making a compressor
//! (`compara::report::COMPRESSOR_STATE`), because flate2 allocates them with
//! no way to refuse; a flate2 that asks for other sizes would make that check
//! a guess again, so this test counts what it asks for and fails first.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::{Cell, RefCell};

use flate2::write::GzEncoder;
use flate2::{Compress, Compression, FlushCompress};

/// The system allocator, noting the size of every block asked for on a
/// thread that is counting.
struct Counting;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ASKED: RefCell<Vec<(usize, usize)>> = const { RefCell::new(Vec::new()) };
}

fn note(layout: Layout) {
    // Off while the note itself is pushed, which may allocate.
    if COUNTING.with(|c| c.replace(false)) {
        ASKED.with(|a| a.borrow_mut().push((layout.size(), layout.align())));
        COUNTING.with(|c| c.set(true));
    }
}

// SAFETY: every call is forwarded to `System` unchanged; the note is made
// beside it and touches no block.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout);
        // SAFETY: forwarded as given.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout);
        // SAFETY: forwarded as given.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: forwarded as given.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note(Layout::from_size_align(new_size, layout.align()).expect("a valid layout"));
        // SAFETY: forwarded as given.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static COUNT: Counting = Counting;

/// The blocks `f` asks for on this thread, in order: (size, alignment).
fn asked<T>(f: impl FnOnce() -> T) -> (T, Vec<(usize, usize)>) {
    ASKED.with(|a| a.borrow_mut().clear());
    COUNTING.with(|c| c.set(true));
    let made = f();
    COUNTING.with(|c| c.set(false));
    (made, ASKED.with(|a| std::mem::take(&mut *a.borrow_mut())))
}

/// The sizes, checked to be blocks the C library serves as it serves a byte
/// buffer of the same size: no alignment above the 16 bytes malloc gives
/// every block, so the check's `Vec<u8>` of each size is the same request.
fn sizes(asked: &[(usize, usize)]) -> Vec<usize> {
    for &(size, align) in asked {
        assert!(align <= 16, "a block of {size} bytes aligned to {align}");
    }
    asked.iter().map(|&(size, _)| size).collect()
}

#[test]
fn a_compressor_asks_for_the_blocks_the_report_checks_room_for() {
    let (c, got) = asked(|| Compress::new(Compression::new(6), false));
    assert_eq!(sizes(&got), compara::report::COMPRESSOR_STATE);
    drop(c);
}

#[test]
fn a_gzip_encoder_asks_for_the_blocks_the_report_checks_room_for() {
    let (e, got) = asked(|| GzEncoder::new(Vec::<u8>::new(), Compression::new(6)));
    assert_eq!(sizes(&got), compara::report::GZ_ENCODER_STATE);
    drop(e);
}

/// Compressing allocates nothing more: what a block's compressor holds is
/// what `Compress::new` made, so the report's gzip workers compress without
/// taking their turn to allocate.
#[test]
fn compressing_allocates_nothing() {
    let data: Vec<u8> = (0..1u32 << 18)
        .map(|i| b'a' + (i.wrapping_mul(2_654_435_761) >> 28) as u8)
        .collect();
    let mut c = Compress::new(Compression::new(6), false);
    let mut out = Vec::with_capacity(data.len() + (1 << 16));
    let ((), got) = asked(|| {
        c.compress_vec(&data, &mut out, FlushCompress::None)
            .expect("compress");
        c.compress_vec(&[], &mut out, FlushCompress::Full)
            .expect("flush");
        c.compress_vec(&data, &mut out, FlushCompress::Finish)
            .expect("finish");
    });
    assert_eq!(got, []);
}
