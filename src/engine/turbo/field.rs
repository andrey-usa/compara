//! A field packed into one word, and the SWAR scanning that finds one.
//!
//! Both halves are shared by every reader here — CSV, newline-delimited JSON and
//! Parquet — because they all end up describing a value the same way: a run of
//! bytes somewhere, addressed by offset and length rather than copied into a
//! string. What differs between the formats is where those bytes live and how
//! they are escaped, which is [`super::slab`]'s business, not this module's.

/// A field packed into one word: offset, length, and whether it needs unescaping.
///
/// 40 bits of offset addresses a terabyte and 23 bits of length a field of eight
/// megabytes, which is more than a cell has any business being.
pub(super) type Field = u64;

/// A field that is not there at all: a short row, a missing JSON key, a null.
pub(super) const ABSENT: Field = u64::MAX;
/// A field too long for the packed length. Reported rather than truncated: the
/// length is masked into 23 bits, so silently packing an over-long field would
/// corrupt its value instead of failing.
pub(super) const TOO_LONG: Field = u64::MAX - 1;

const OFFSET_MASK: u64 = (1 << 40) - 1;
const LENGTH_SHIFT: u32 = 40;
const LENGTH_MASK: u64 = (1 << 23) - 1;
const ESCAPED: u64 = 1 << 63;

/// The longest field this packing can address.
pub(super) const MAX_FIELD_LEN: u64 = LENGTH_MASK;

pub(super) fn pack(offset: u64, len: u64, escaped: bool) -> Field {
    if len > MAX_FIELD_LEN {
        return TOO_LONG;
    }
    (offset & OFFSET_MASK)
        | ((len & LENGTH_MASK) << LENGTH_SHIFT)
        | if escaped { ESCAPED } else { 0 }
}

pub(super) fn offset_of(f: Field) -> usize {
    (f & OFFSET_MASK) as usize
}

pub(super) fn len_of(f: Field) -> usize {
    ((f >> LENGTH_SHIFT) & LENGTH_MASK) as usize
}

pub(super) fn is_escaped(f: Field) -> bool {
    f & ESCAPED != 0
}

/// Whether the word describes bytes at all, as opposed to one of the sentinels.
pub(super) fn is_real(f: Field) -> bool {
    f != ABSENT && f != TOO_LONG
}

// ---------------------------------------------------------------------------
// Scanning: SWAR, or a vector register where the CPU has one
// ---------------------------------------------------------------------------
//
// Every scan comes in two widths: eight bytes at a time with SWAR, which needs no
// CPU feature at all, and thirty-two (AVX2) or sixty-four (AVX-512BW) with a
// vector compare. Which one runs is a type, `Swar` or `Wide`, carried by the
// functions that scan, so each width is compiled as its own copy and the choice
// is not re-made inside a loop.
//
// A build for a vector unit -- `-C target-cpu=x86-64-v3`, `+avx2` or `+avx512bw`
// -- compiles the vector compare inline and always takes `Wide`. A baseline
// x86-64 build, which is what a release ships and a plain `cargo build` makes,
// asks the CPU once whether it has AVX2 (`Wide::detect`); each parsing entry
// point in `text` then runs a copy of itself compiled for AVX2 (`*_wide`, marked
// `#[target_feature]`), into which every scan below inlines, or its SWAR copy.
// The check is a cached load and a branch per row, where a check and a call per
// scan would land between every field and the next. On aarch64, NEON is
// baseline, so every build takes `Wide` with a thirty-two-byte step; the
// `*_wide` copies there carry `#[target_feature(enable = "neon")]` and the
// one-bit-per-byte mask below is unchanged, so no caller changes.

/// The width a scan steps in. Implemented by `Swar` and `Wide` only.
pub(crate) trait Scan: Copy {
    const WIDE: bool;
    /// The bytes one step of this scan covers. `Swar`'s is never read: the
    /// wide loops sit behind `if S::WIDE`, which monomorphizes it away.
    const STEP: usize;
    /// One bit per byte of the register at `at` that is `a` or `b`. Only asked
    /// of the wide scans, and only where `at + Self::STEP <= data.len()`.
    fn hits(self, data: &[u8], at: usize, a: u8, b: u8) -> u64;
    /// One bit per byte where `x` at `xi` and `y` at `yi` hold the same byte.
    /// Only asked of `Wide`, and only where a whole register fits in each.
    fn same(self, x: &[u8], xi: usize, y: &[u8], yi: usize) -> u64;
    /// `run`, compiled for this scan's registers in a function of its own: for
    /// what few calls of a hot function reach, whose locals would take the
    /// registers of all of them.
    fn apart<R>(self, run: impl FnOnce(Self) -> R) -> R;
}

/// The widest scan this CPU has: for a loop to ask once, before its first row.
/// Asked in every row, the features `std` keeps are a dozen loads and tests.
#[derive(Clone, Copy)]
pub(super) enum Widest {
    #[cfg(target_arch = "x86_64")]
    Wide512(Wide512),
    Wide(Wide),
    Swar,
}

impl Widest {
    #[inline(always)]
    pub(super) fn detect() -> Widest {
        #[cfg(target_arch = "x86_64")]
        if let Some(w) = Wide512::detect() {
            return Widest::Wide512(w);
        }
        Wide::detect().map_or(Widest::Swar, Widest::Wide)
    }
}

/// Eight bytes at a time, on any CPU.
#[derive(Clone, Copy)]
pub(super) struct Swar;

impl Scan for Swar {
    const WIDE: bool = false;
    const STEP: usize = 8;
    #[inline(always)]
    fn hits(self, _: &[u8], _: usize, _: u8, _: u8) -> u64 {
        0
    }
    #[inline(always)]
    fn same(self, _: &[u8], _: usize, _: &[u8], _: usize) -> u64 {
        0
    }
    #[inline(always)]
    fn apart<R>(self, run: impl FnOnce(Self) -> R) -> R {
        run(self)
    }
}

/// A vector register at a time. Holding one is the proof that the CPU has the
/// instructions: the field is private, and [`Wide::detect`] is the only way to
/// make one.
#[derive(Clone, Copy)]
pub(crate) struct Wide(());

impl Wide {
    /// `Some` where this CPU can scan wide. Asked of the CPU once per process
    /// (`std` caches it); every later call is a load and a test.
    #[inline(always)]
    pub(crate) fn detect() -> Option<Wide> {
        #[cfg(all(target_arch = "x86_64", target_feature = "avx2"))]
        return Some(Wide(()));
        #[cfg(all(target_arch = "x86_64", not(target_feature = "avx2")))]
        // POPCNT and BMI1 ride along: every CPU with AVX2 has them, and the
        // wide functions count and find bits with them.
        return (std::arch::is_x86_feature_detected!("avx2")
            && std::arch::is_x86_feature_detected!("popcnt")
            && std::arch::is_x86_feature_detected!("bmi1"))
        .then_some(Wide(()));
        #[cfg(target_arch = "aarch64")]
        // NEON is baseline on aarch64: no run-time detection needed.
        return Some(Wide(()));
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        return None;
    }
}

impl Scan for Wide {
    const WIDE: bool = true;
    const STEP: usize = 32;
    #[inline(always)]
    fn hits(self, data: &[u8], at: usize, a: u8, b: u8) -> u64 {
        debug_assert!(at + Self::STEP <= data.len());
        #[cfg(target_arch = "x86_64")]
        // Safety: `self` exists, so the CPU has AVX2 (`Wide::detect`), and the
        // caller has checked the bounds. Inside a function compiled for AVX2
        // this inlines to the few instructions it is.
        return unsafe { avx2_hits(data, at, a, b) };
        #[cfg(target_arch = "aarch64")]
        // Safety: `self` exists, so this is aarch64 with baseline NEON
        // (`Wide::detect`), and the caller has checked the bounds.
        return unsafe { neon_hits(data, at, a, b) };
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        {
            let _ = (data, at, a, b);
            unreachable!("no Wide scan off x86-64 and aarch64")
        }
    }

    #[inline(always)]
    fn same(self, x: &[u8], xi: usize, y: &[u8], yi: usize) -> u64 {
        debug_assert!(xi + Self::STEP <= x.len() && yi + Self::STEP <= y.len());
        #[cfg(target_arch = "x86_64")]
        // Safety: `self` exists, so the CPU has AVX2, and the caller has
        // checked both bounds.
        return unsafe { avx2_same(x, xi, y, yi) };
        #[cfg(target_arch = "aarch64")]
        // Safety: `self` exists, so this is aarch64 with baseline NEON, and
        // the caller has checked both bounds.
        return unsafe { neon_same(x, xi, y, yi) };
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        {
            let _ = (x, xi, y, yi);
            unreachable!("no Wide scan off x86-64 and aarch64")
        }
    }

    #[inline(always)]
    fn apart<R>(self, run: impl FnOnce(Self) -> R) -> R {
        // Safety: `self` exists, so the CPU has AVX2, BMI1 and POPCNT on
        // x86-64, or NEON on aarch64.
        unsafe { apart_wide(self, run) }
    }
}

/// [`Scan::apart`] for AVX2 in a baseline x86-64 build, and for NEON on aarch64.
///
/// # Safety
/// Holding a `Wide` is the proof the CPU has AVX2, or NEON on aarch64; nothing else is required.
#[cfg_attr(
    all(target_arch = "x86_64", not(target_feature = "avx2")),
    target_feature(enable = "avx2,popcnt,bmi1")
)]
#[cfg_attr(target_arch = "aarch64", target_feature(enable = "neon"))]
#[inline(never)]
// Safety: `w: Wide` proves the CPU has AVX2, BMI1 and POPCNT on x86-64, or NEON on aarch64, which this fn's `target_feature`
// enables; the body is a safe call, so the feature is the only requirement.
unsafe fn apart_wide<R>(w: Wide, run: impl FnOnce(Wide) -> R) -> R {
    run(w)
}

/// Sixty-four bytes at a time, x86-64 with AVX-512BW only. Holding one is the
/// proof that the CPU has AVX-512BW: the field is private, and
/// [`Wide512::detect`] is the only way to make one.
#[cfg(target_arch = "x86_64")]
#[derive(Clone, Copy)]
pub(super) struct Wide512(());

#[cfg(target_arch = "x86_64")]
impl Wide512 {
    /// `Some` where this CPU can scan sixty-four bytes a step. Asked of the
    /// CPU once per process (`std` caches it); every later call is a load and
    /// a test.
    #[inline(always)]
    pub(super) fn detect() -> Option<Wide512> {
        #[cfg(target_feature = "avx512bw")]
        return Some(Wide512(()));
        #[cfg(not(target_feature = "avx512bw"))]
        // Every CPU with AVX-512BW also has POPCNT and BMI1, which the wide
        // functions count and find bits with.
        return (std::arch::is_x86_feature_detected!("avx512bw")
            && std::arch::is_x86_feature_detected!("popcnt")
            && std::arch::is_x86_feature_detected!("bmi1"))
        .then_some(Wide512(()));
    }
}

#[cfg(target_arch = "x86_64")]
impl Scan for Wide512 {
    const WIDE: bool = true;
    const STEP: usize = 64;
    #[inline(always)]
    fn hits(self, data: &[u8], at: usize, a: u8, b: u8) -> u64 {
        debug_assert!(at + Self::STEP <= data.len());
        // Safety: `self` exists, so the CPU has AVX-512BW (`Wide512::detect`),
        // and the caller has checked the bounds.
        unsafe { avx512_hits(data, at, a, b) }
    }
    #[inline(always)]
    fn same(self, x: &[u8], xi: usize, y: &[u8], yi: usize) -> u64 {
        debug_assert!(xi + Self::STEP <= x.len() && yi + Self::STEP <= y.len());
        // Safety: `self` exists, so the CPU has AVX-512BW (`Wide512::detect`),
        // and the caller has checked both bounds.
        unsafe { avx512_same(x, xi, y, yi) }
    }
    #[inline(always)]
    fn apart<R>(self, run: impl FnOnce(Self) -> R) -> R {
        // Safety: `self` exists, so the CPU has AVX-512BW, BMI1 and POPCNT.
        unsafe { apart_wide512(self, run) }
    }
}

/// [`Scan::apart`] for AVX-512BW in a baseline x86-64 build.
///
/// # Safety
/// Holding a `Wide512` is the proof the CPU has AVX-512BW; nothing else is required.
#[cfg(target_arch = "x86_64")]
#[cfg_attr(
    not(target_feature = "avx512bw"),
    target_feature(enable = "avx512bw,popcnt,bmi1")
)]
#[inline(never)]
// Safety: `w: Wide512` proves the CPU has AVX-512BW, BMI1 and POPCNT, which this fn's `target_feature`
// enables; the body is a safe call, so the feature is the only requirement.
unsafe fn apart_wide512<R>(w: Wide512, run: impl FnOnce(Wide512) -> R) -> R {
    run(w)
}

/// The AVX-512BW compare of a chunk against two bytes.
///
/// # Safety
/// The CPU has AVX-512BW, and `at + 64 <= data.len()`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512bw")]
#[inline]
unsafe fn avx512_hits(data: &[u8], at: usize, a: u8, b: u8) -> u64 {
    use std::arch::x86_64::*;
    // Safety: the bounds are the caller's promise.
    let chunk = unsafe { _mm512_loadu_si512(data.as_ptr().add(at) as *const _) };
    _mm512_cmpeq_epi8_mask(chunk, _mm512_set1_epi8(a as i8))
        | _mm512_cmpeq_epi8_mask(chunk, _mm512_set1_epi8(b as i8))
}

/// The AVX-512BW byte-for-byte compare of two registers' worth.
///
/// # Safety
/// The CPU has AVX-512BW, `xi + 64 <= x.len()` and `yi + 64 <= y.len()`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512bw")]
#[inline]
unsafe fn avx512_same(x: &[u8], xi: usize, y: &[u8], yi: usize) -> u64 {
    use std::arch::x86_64::*;
    // Safety: the bounds are the caller's promise.
    let (a, b) = unsafe {
        (
            _mm512_loadu_si512(x.as_ptr().add(xi) as *const _),
            _mm512_loadu_si512(y.as_ptr().add(yi) as *const _),
        )
    };
    _mm512_cmpeq_epi8_mask(a, b)
}

/// The AVX2 byte-for-byte compare of two registers' worth.
///
/// # Safety
/// The CPU has AVX2, `xi + 32 <= x.len()` and `yi + 32 <= y.len()`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[inline]
#[allow(dead_code)] // unused in an AVX-512 build
unsafe fn avx2_same(x: &[u8], xi: usize, y: &[u8], yi: usize) -> u64 {
    use std::arch::x86_64::*;
    // Safety: the bounds are the caller's promise.
    let (a, b) = unsafe {
        (
            _mm256_loadu_si256(x.as_ptr().add(xi) as *const _),
            _mm256_loadu_si256(y.as_ptr().add(yi) as *const _),
        )
    };
    _mm256_movemask_epi8(_mm256_cmpeq_epi8(a, b)) as u32 as u64
}

/// The AVX2 compare.
///
/// # Safety
/// The CPU has AVX2, and `at + 32 <= data.len()`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,popcnt,bmi1")]
#[inline]
#[allow(dead_code)] // unused in an AVX-512 build
unsafe fn avx2_hits(data: &[u8], at: usize, a: u8, b: u8) -> u64 {
    use std::arch::x86_64::*;
    // Safety: the bounds are the caller's promise.
    let chunk = unsafe { _mm256_loadu_si256(data.as_ptr().add(at) as *const _) };
    let equal = _mm256_or_si256(
        _mm256_cmpeq_epi8(chunk, _mm256_set1_epi8(a as i8)),
        _mm256_cmpeq_epi8(chunk, _mm256_set1_epi8(b as i8)),
    );
    _mm256_movemask_epi8(equal) as u32 as u64
}

/// The top bit of each byte of the 32 bytes in `lo` and `hi`, packed into
/// bit `i` of the result for byte `i`. NEON has no movemask instruction, so
/// the bits are packed by weight: byte `i` is weighted by `2^(i % 8)`, and
/// the weighted bytes are summed. The weights are distinct powers of two,
/// so every partial sum is a piece of the mask, not an approximation.
///
/// The sum is a pairwise reduction, not a horizontal add: `vaddv_u8`
/// collapses eight bytes in one slow cross-lane step, while `vpaddq_u8`
/// adds neighbours in their own lanes. Three pairwise adds take the 32
/// weighted bytes down to the 4 mask bytes -- pairs sum to two-bit pieces,
/// those to four-bit pieces, those to whole mask bytes -- and no step can
/// carry into the next piece, because the weights summed at each step are
/// distinct powers of two whose total fits the byte (the last step's total
/// is at most 255, exactly a full mask byte). One lane extract reads the
/// finished mask out.
///
/// The weight has to meet a full byte, not a single bit: a compare byte is
/// `0xFF` for a match and `0x00` otherwise, so ANDing it with its weight
/// gives the weight for a match and zero for a miss. Shifting the top bit
/// down to bit 0 first would break this -- `1 & 2`, `1 & 4` and so on are
/// all zero, so every lane but the first of each half would be dropped
/// (only mask bits 0, 8, 16 and 24 would survive).
///
/// A 4-bits-per-byte mask (`vshrn`) would be fewer instructions here, but it
/// does not fit what the callers count and find: they take `trailing_zeros` of
/// a one-bit-per-byte mask as wide as the register, so a 4-bit mask means
/// changing every caller. The one-bit mask keeps the callers untouched.
///
/// # Safety
/// None beyond the caller's value: the lanes are plain arithmetic, and no
/// memory is touched.
#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn neon_movemask(
    lo: std::arch::aarch64::uint8x16_t,
    hi: std::arch::aarch64::uint8x16_t,
) -> u32 {
    use std::arch::aarch64::*;
    // Safety: the lanes are plain arithmetic on values the caller built.
    const WEIGHTS: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128];
    let weights = unsafe { vld1q_u8(WEIGHTS.as_ptr()) };
    let w_lo = unsafe { vandq_u8(lo, weights) };
    let w_hi = unsafe { vandq_u8(hi, weights) };
    let pairs = unsafe { vpaddq_u8(w_lo, w_hi) };
    let quads = unsafe { vpaddq_u8(pairs, pairs) };
    let bytes = unsafe { vpaddq_u8(quads, quads) };
    unsafe { vgetq_lane_u32(vreinterpretq_u32_u8(bytes), 0) }
}

/// The NEON compare of two registers' worth: one bit per byte of `x` at `xi`
/// that equals `y` at `yi`.
///
/// # Safety
/// NEON is baseline on aarch64, `xi + 32 <= x.len()` and `yi + 32 <= y.len()`.
#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
#[inline]
unsafe fn neon_same(x: &[u8], xi: usize, y: &[u8], yi: usize) -> u64 {
    use std::arch::aarch64::*;
    // Safety: the bounds are the caller's promise.
    let (a_lo, a_hi, b_lo, b_hi) = unsafe {
        (
            vld1q_u8(x.as_ptr().add(xi)),
            vld1q_u8(x.as_ptr().add(xi + 16)),
            vld1q_u8(y.as_ptr().add(yi)),
            vld1q_u8(y.as_ptr().add(yi + 16)),
        )
    };
    let mask = unsafe { neon_movemask(vceqq_u8(a_lo, b_lo), vceqq_u8(a_hi, b_hi)) };
    mask as u64
}

/// The NEON compare.
///
/// # Safety
/// NEON is baseline on aarch64, and `at + 32 <= data.len()`.
#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
#[inline]
unsafe fn neon_hits(data: &[u8], at: usize, a: u8, b: u8) -> u64 {
    use std::arch::aarch64::*;
    // Safety: the bounds are the caller's promise.
    let (lo, hi) = unsafe {
        (
            vld1q_u8(data.as_ptr().add(at)),
            vld1q_u8(data.as_ptr().add(at + 16)),
        )
    };
    // No `unsafe` here: inside a function with `target_feature(enable =
    // "neon")`, the NEON intrinsics need no unsafe block, and clippy denies
    // the unused one. The loads above keep theirs: raw-pointer arithmetic
    // is unsafe, and so is the `neon_movemask` call below.
    let (ba, bb) = (vdupq_n_u8(a), vdupq_n_u8(b));
    let eq_lo = vorrq_u8(vceqq_u8(lo, ba), vceqq_u8(lo, bb));
    let eq_hi = vorrq_u8(vceqq_u8(hi, ba), vceqq_u8(hi, bb));
    let mask = unsafe { neon_movemask(eq_lo, eq_hi) };
    mask as u64
}

const ONES: u64 = 0x0101_0101_0101_0101;
const HIGH: u64 = 0x8080_8080_8080_8080;

fn broadcast(b: u8) -> u64 {
    (b as u64) * ONES
}

/// Sets the high bit of every byte of `word` that equals `target`.
///
/// `diff - ONES` borrows across a byte only where that byte was zero, and
/// `!diff` cancels the false positives the borrow creates, so what survives
/// marks exactly the matching bytes.
#[inline(always)]
fn match_bits(word: u64, target: u64) -> u64 {
    let diff = word ^ target;
    (diff.wrapping_sub(ONES)) & !diff & HIGH
}

/// The high bit of every byte of `word` equal to `target`, and of no other.
///
/// [`match_bits`] is the classic zero-byte trick, and it is exact only about
/// the *lowest* matching byte: subtracting ones from the whole word lets a
/// borrow out of a matching byte disturb the byte above it, which shows up
/// exactly when that byte is `target ^ 1` -- after a comma, that is `-`, so
/// every negative number in a CSV triggers it. Everything that only ever takes
/// `trailing_zeros` of the result is therefore right; a cursor that wants every
/// match in the word is not.
///
/// Forcing each byte's high bit before the subtraction stops the borrow: no
/// byte is then below 0x80, so subtracting one never carries into its
/// neighbour. The result marks *non*-matching bytes, so it is complemented.
#[inline(always)]
fn match_bits_all(word: u64, target: u64) -> u64 {
    let diff = word ^ target;
    !(diff | ((diff | HIGH).wrapping_sub(ONES))) & HIGH
}

/// A left-to-right cursor over the delimiters of one row.
///
/// [`next_of2`] begins a fresh scan at every field, which costs twice over: a
/// word straddling a field boundary is loaded once for the field that ends in
/// it and again for the field that starts there, and the two broadcasts are
/// recomputed for each of a row's twenty fields. Fields are found strictly in
/// order, so the scan can keep what it has -- the chunk it loaded and the
/// matches in it that no field has claimed yet -- and read every byte once.
///
/// **Only worth it for a vector step, which is why the row parse uses it only
/// with `Wide`.** Fields here average 9.2 bytes, so an eight-byte step rarely
/// spans a boundary and there is almost nothing to reuse: measured interleaved
/// against the plain scan, SWAR came out 3.8% slower in this port and 0.7%
/// slower in Zig, the bookkeeping costing more than it saves. A thirty-two-byte
/// step covers three and a half fields, so the plain scan loads the same bytes
/// three or four times over, and the cursor is 15.0% faster here and 12.9% in
/// Zig.
///
/// Instruction count says the opposite of all that -- the exact mask above is
/// two more ALU operations per word, and callgrind reports the cursor as a
/// regression. What it removes is *loads*. This one had to be settled by the
/// clock.
///
/// `next` takes the position to resume from rather than assuming the previous
/// result, because a quoted field is walked by `skip_quoted` and the cursor has
/// to be told to seek past its body.
pub(super) struct Delims<'a, S: Scan> {
    scan: S,
    data: &'a [u8],
    a: u8,
    b: u8,
    ba: u64,
    bb: u64,
    /// Where the held chunk begins, and the matches in it not yet returned.
    held: usize,
    bits: u64,
    /// Whether `bits` came from a vector compare (one bit per byte) or from
    /// SWAR (the high bit of each byte).
    wide: bool,
    /// The first byte no chunk has covered yet.
    scanned: usize,
}

impl<'a, S: Scan> Delims<'a, S> {
    #[inline(always)]
    pub(super) fn new(scan: S, data: &'a [u8], from: usize, end: usize, a: u8, b: u8) -> Self {
        Delims {
            scan,
            data: &data[..end.min(data.len())],
            a,
            b,
            ba: broadcast(a),
            bb: broadcast(b),
            held: 0,
            bits: 0,
            wide: false,
            scanned: from,
        }
    }

    #[inline(always)]
    fn lowest(&self, bits: u64) -> usize {
        self.held
            + if self.wide {
                bits.trailing_zeros() as usize
            } else {
                (bits.trailing_zeros() >> 3) as usize
            }
    }

    /// The offset of the first byte at or after `from` that is `a` or `b`, or
    /// `end` -- the same answer [`next_of2`] gives, without rescanning.
    ///
    /// The held matches are the common answer -- a 32-byte chunk covers three
    /// or four fields -- so that part is inlined into the parse loop and only a
    /// new chunk is a call. As one function it was not inlined at all: 1.24B of
    /// the CSV run's 7.1B instructions were this function, most of them the
    /// call and the few lines below.
    #[inline(always)]
    pub(super) fn next(&mut self, from: usize) -> usize {
        while self.bits != 0 {
            let at = self.lowest(self.bits);
            self.bits &= self.bits - 1;
            if at >= from {
                return at;
            }
        }
        self.refill(from)
    }

    /// `next` once the held matches are spent: scans on from `from`, or from the
    /// first byte no chunk has covered, whichever is later.
    ///
    /// Inlined, so the cursor's fields can live in registers. As a call it took
    /// `&mut self`, which puts the whole struct on the stack: a `perf` profile
    /// of the 10M CSV run on an EPYC 7763 had the parse loop reloading `held`,
    /// `bits` and `wide` from the stack for every field. C++ measured the same
    /// cursor 10-14% faster once its state was held in locals.
    #[inline(always)]
    fn refill(&mut self, from: usize) -> usize {
        let mut at = from.max(self.scanned);
        if S::WIDE {
            while at + S::STEP <= self.data.len() {
                let mut hits = self.scan.hits(self.data, at, self.a, self.b);
                self.held = at;
                self.wide = true;
                self.scanned = at + S::STEP;
                while hits != 0 {
                    let idx = at + hits.trailing_zeros() as usize;
                    hits &= hits - 1;
                    if idx >= from {
                        self.bits = hits;
                        return idx;
                    }
                }
                at += S::STEP;
            }
        }
        while at + 8 <= self.data.len() {
            let word = word_at(self.data, at);
            let mut hits = match_bits_all(word, self.ba) | match_bits_all(word, self.bb);
            self.held = at;
            self.wide = false;
            self.scanned = at + 8;
            while hits != 0 {
                let idx = at + (hits.trailing_zeros() >> 3) as usize;
                hits &= hits - 1;
                if idx >= from {
                    self.bits = hits;
                    return idx;
                }
            }
            at += 8;
        }
        let mut t = from.max(at);
        while t < self.data.len() {
            if self.data[t] == self.a || self.data[t] == self.b {
                self.scanned = t + 1;
                return t;
            }
            t += 1;
        }
        self.scanned = self.data.len();
        self.data.len()
    }
}

#[inline(always)]
fn word_at(data: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(data[at..at + 8].try_into().expect("eight bytes"))
}

/// The scan a caller outside the dispatched parse gets: `Wide` in a build for a
/// vector unit, `Swar` otherwise. Only the setup paths use it -- the header,
/// opening a file -- where a row's worth of bytes is all that is scanned.
#[cfg(all(
    target_arch = "x86_64",
    any(target_feature = "avx2", target_feature = "avx512bw")
))]
#[inline(always)]
fn fixed() -> Wide {
    Wide(())
}
#[cfg(target_arch = "aarch64")]
#[inline(always)]
fn fixed() -> Wide {
    Wide(())
}
#[cfg(not(any(
    all(
        target_arch = "x86_64",
        any(target_feature = "avx2", target_feature = "avx512bw")
    ),
    target_arch = "aarch64"
)))]
#[inline(always)]
fn fixed() -> Swar {
    Swar
}

/// [`next_of2_with`] at the build's fixed width.
pub(super) fn next_of2(data: &[u8], from: usize, end: usize, a: u8, b: u8) -> usize {
    next_of2_with(fixed(), data, from, end, a, b)
}

/// [`next_of1_with`] at the build's fixed width.
pub(super) fn next_of1(data: &[u8], from: usize, end: usize, target: u8) -> usize {
    next_of1_with(fixed(), data, from, end, target)
}

/// [`skip_quoted_with`] at the build's fixed width.
pub(super) fn skip_quoted(data: &[u8], from: usize, end: usize) -> usize {
    skip_quoted_with(fixed(), data, from, end)
}

/// The offset of the first byte at or after `from` that is `a` or `b`, or `end`.
///
/// The slice is cut to `end` first, which is not tidiness: it makes `at + 8 <=
/// data.len()` the loop condition, so the compiler can see that the eight-byte
/// read inside cannot be out of range and drops the bounds check it would
/// otherwise emit on every step of a scan over gigabytes.
#[inline(always)]
pub(super) fn next_of2_with<S: Scan>(
    scan: S,
    data: &[u8],
    from: usize,
    end: usize,
    a: u8,
    b: u8,
) -> usize {
    let data = &data[..end.min(data.len())];
    let mut at = from;
    if S::WIDE {
        while at + S::STEP <= data.len() {
            let hits = scan.hits(data, at, a, b);
            if hits != 0 {
                return at + hits.trailing_zeros() as usize;
            }
            at += S::STEP;
        }
    }
    let (ba, bb) = (broadcast(a), broadcast(b));
    while at + 8 <= data.len() {
        let word = word_at(data, at);
        let hits = match_bits(word, ba) | match_bits(word, bb);
        if hits != 0 {
            return at + (hits.trailing_zeros() >> 3) as usize;
        }
        at += 8;
    }
    while at < data.len() {
        if data[at] == a || data[at] == b {
            return at;
        }
        at += 1;
    }
    end
}

/// The offset of the first byte at or after `from` that is `a`, `b` or `c`,
/// or `end`.
#[inline(always)]
pub(super) fn next_of3_with<S: Scan>(
    scan: S,
    data: &[u8],
    from: usize,
    end: usize,
    a: u8,
    b: u8,
    c: u8,
) -> usize {
    let data = &data[..end.min(data.len())];
    let mut at = from;
    if S::WIDE {
        while at + S::STEP <= data.len() {
            let hits = scan.hits(data, at, a, b) | scan.hits(data, at, c, c);
            if hits != 0 {
                return at + hits.trailing_zeros() as usize;
            }
            at += S::STEP;
        }
    }
    let (ba, bb, bc) = (broadcast(a), broadcast(b), broadcast(c));
    while at + 8 <= data.len() {
        let word = word_at(data, at);
        let hits = match_bits(word, ba) | match_bits(word, bb) | match_bits(word, bc);
        if hits != 0 {
            return at + (hits.trailing_zeros() >> 3) as usize;
        }
        at += 8;
    }
    while at < data.len() {
        if data[at] == a || data[at] == b || data[at] == c {
            return at;
        }
        at += 1;
    }
    end
}

/// The offset of the first byte at or after `from` that is `a`, `b` or a
/// control character (below 0x20), or `end`, eight bytes a step.
///
/// What a JSON string's scan stops at where a line feed in it matters: the
/// control characters are one subtraction where a third byte to match was a
/// subtraction and an exclusive or, and its constant. `word - 0x20..` borrows
/// out of exactly the bytes below 0x20 (a byte from 0x80 up is left out by
/// `!word`, as in [`match_bits`]), and like it marks the lowest such byte
/// exactly, which is the one taken.
#[inline(always)]
pub(super) fn next_of2_or_control(data: &[u8], from: usize, end: usize, a: u8, b: u8) -> usize {
    let data = &data[..end.min(data.len())];
    let mut at = from;
    let (ba, bb, below) = (broadcast(a), broadcast(b), broadcast(0x20));
    while at + 8 <= data.len() {
        let word = word_at(data, at);
        let control = word.wrapping_sub(below) & !word & HIGH;
        let hits = match_bits(word, ba) | match_bits(word, bb) | control;
        if hits != 0 {
            return at + (hits.trailing_zeros() >> 3) as usize;
        }
        at += 8;
    }
    while at < data.len() {
        if data[at] == a || data[at] == b || data[at] < 0x20 {
            return at;
        }
        at += 1;
    }
    end
}

/// The offset of the first `target` at or after `from`, or `end`.
#[inline(always)]
pub(super) fn next_of1_with<S: Scan>(
    scan: S,
    data: &[u8],
    from: usize,
    end: usize,
    target: u8,
) -> usize {
    let data = &data[..end.min(data.len())];
    let mut at = from;
    if S::WIDE {
        while at + S::STEP <= data.len() {
            let hits = scan.hits(data, at, target, target);
            if hits != 0 {
                return at + hits.trailing_zeros() as usize;
            }
            at += S::STEP;
        }
    }
    let bt = broadcast(target);
    while at + 8 <= data.len() {
        let hits = match_bits(word_at(data, at), bt);
        if hits != 0 {
            return at + (hits.trailing_zeros() >> 3) as usize;
        }
        at += 8;
    }
    while at < data.len() {
        if data[at] == target {
            return at;
        }
        at += 1;
    }
    end
}

/// How many `target` bytes there are in `data[from..end]`.
///
/// Only the chunked index build needs this, and only for the quote character:
/// the number of quotes before a position is what says whether that position is
/// inside a quoted field. Counting whole words at a time keeps it far cheaper
/// than the parsing it makes parallel.
pub(super) fn count_byte(data: &[u8], from: usize, end: usize, target: u8) -> usize {
    let data = &data[..end.min(data.len())];
    let bt = broadcast(target);
    let mut n = 0usize;
    let mut at = from;
    while at + 8 <= data.len() {
        n += match_bits(word_at(data, at), bt).count_ones() as usize;
        at += 8;
    }
    while at < data.len() {
        if data[at] == target {
            n += 1;
        }
        at += 1;
    }
    n
}

/// How many newlines there are in `data[from..end]`, and how many of those
/// end an empty line: follow another newline, or stand at the start of `data`.
///
/// The second count is what the first overstates as rows: a directory's parts
/// are joined with every header after the first blanked to newlines
/// (`many::placed`), so where small parts crowd, most lines are empty.
pub(super) fn count_lines(data: &[u8], from: usize, end: usize) -> (usize, usize) {
    let end = end.min(data.len());
    if from >= end {
        return (0, 0);
    }
    let first = usize::from(data[from] == b'\n');
    let after = from == 0 || data[from - 1] == b'\n';
    let (mut lines, mut empty) = (first, first & usize::from(after));
    // Each byte beside the one before it, counted into a byte a block, which
    // the compiler vectorises. A block is the most a byte holds rounded down
    // to whole 32-byte steps of the vector loop, so no block but the last has
    // a scalar tail.
    const BLOCK: usize = 224;
    let (this, before) = (&data[from + 1..end], &data[from..end - 1]);
    for (a, b) in this.chunks(BLOCK).zip(before.chunks(BLOCK)) {
        let (mut l, mut e) = (0u8, 0u8);
        for (&x, &y) in a.iter().zip(b) {
            let n = u8::from(x == b'\n');
            l += n;
            e += n & u8::from(y == b'\n');
        }
        lines += usize::from(l);
        empty += usize::from(e);
    }
    (lines, empty)
}

/// Walks past a quoted field's body, returning the offset after its closing quote.
/// A doubled quote inside is content, not the end.
#[inline(always)]
pub(super) fn skip_quoted_with<S: Scan>(scan: S, data: &[u8], from: usize, end: usize) -> usize {
    let mut at = from;
    loop {
        let q = next_of1_with(scan, data, at, end, b'"');
        if q >= end {
            return end;
        }
        if q + 1 < end && data[q + 1] == b'"' {
            at = q + 2;
            continue;
        }
        return q + 1;
    }
}

/// Where each of the first `ends.len()` fields of the row starting at `from`
/// ends -- the offset of the delimiter or newline after it -- for a row whose
/// fields there are plain: not empty, and every byte from 1 to 127 but a
/// quote, a carriage return or a newline, so not quoted either. Such a
/// field's value is its bytes as they stand. Answers `false` where one of
/// them is not plain, or the row or the data ends before the last of them
/// does: the field walk reads those.
///
/// Eight bytes at a time, stopping at the delimiter and at any byte below
/// 0x23 or past 0x7f: the quote (0x22), the carriage return, the newline and
/// a zero byte are among them, and so are a space, `!` and the other control
/// bytes, which are content and passed over. Each test is exact about the
/// lowest byte it marks (a borrow disturbs only the bytes above the one it
/// comes from), so the lowest bit of their union is the first stop.
pub(super) fn plain_leading_fields(
    data: &[u8],
    from: usize,
    delimiter: u8,
    ends: &mut [usize],
) -> bool {
    let refused = |b: u8| matches!(b, 0 | b'"' | b'\r' | b'\n') || b >= 0x80;
    if ends.is_empty() || refused(delimiter) {
        return false;
    }
    const LOW: u64 = 0x23 * ONES;
    let d = broadcast(delimiter);
    let mut start = from;
    let mut pos = from;
    let mut k = 0;
    loop {
        let at = if pos + 8 <= data.len() {
            let w = word_at(data, pos);
            let stop = (((w.wrapping_sub(LOW) & !w) | w) & HIGH) | match_bits(w, d);
            if stop == 0 {
                pos += 8;
                continue;
            }
            pos + (stop.trailing_zeros() / 8) as usize
        } else {
            match data[pos..]
                .iter()
                .position(|&b| !(0x23..0x80).contains(&b) || b == delimiter)
            {
                Some(i) => pos + i,
                None => return false,
            }
        };
        let b = data[at];
        if b != delimiter && b != b'\n' {
            if refused(b) {
                return false;
            }
            pos = at + 1;
            continue;
        }
        if at == start || (at - start) as u64 > MAX_FIELD_LEN {
            return false;
        }
        ends[k] = at;
        k += 1;
        if k == ends.len() {
            return true;
        }
        if b == b'\n' {
            return false;
        }
        start = at + 1;
        pos = start;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::guarded::every;

    #[test]
    fn scanning_crosses_the_word_boundary() {
        let d = b"aaaaaaaaaaaa,x\nbb";
        assert_eq!(next_of2(d, 0, d.len(), b',', b'\n'), 12);
        assert_eq!(next_of2(d, 13, d.len(), b',', b'\n'), 14);
        assert_eq!(next_of2(d, 15, d.len(), b',', b'\n'), d.len());
        assert_eq!(next_of1(d, 0, d.len(), b'x'), 13);
    }

    #[test]
    #[cfg_attr(
        miri,
        ignore = "safe code only: the native run covers it, and every case takes hours here"
    )]
    fn a_control_character_stops_the_scan_as_a_byte_at_a_time_scan_does() {
        // Every byte value at every place of two words and the tail, after
        // bytes that borrow (0x00, 0x1f) or sit at the edges (0x20, 0x7f,
        // 0x80, 0xff), so a borrow that marks a byte above the first is seen.
        let fill = [b'a', 0x00, 0x1f, 0x20, 0x7f, 0x80, 0xff, b' '];
        for len in 1..20usize {
            for at in 0..len {
                for v in 0..=255u8 {
                    for &f in &fill {
                        let mut d = vec![b'x'; len];
                        if at > 0 {
                            d[at - 1] = f;
                        }
                        d[at] = v;
                        for from in 0..len {
                            let want = d[from..]
                                .iter()
                                .position(|&c| c == b'"' || c == b'\\' || c < 0x20)
                                .map_or(len, |p| from + p);
                            let got = next_of2_or_control(&d, from, len, b'"', b'\\');
                            assert_eq!(got, want, "{d:?} from {from}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn counting_matches_a_byte_at_a_time() {
        let d = b"a\"b\"\"c\"d\"e\"\"\"f";
        for from in 0..d.len() {
            let want = d[from..].iter().filter(|&&b| b == b'"').count();
            assert_eq!(count_byte(d, from, d.len(), b'"'), want, "from {from}");
        }
    }

    #[test]
    fn lines_and_empty_lines_are_counted_as_a_byte_at_a_time_count_does() {
        let want = |d: &[u8], from: usize, end: usize| {
            let mut n = (0, 0);
            for at in from..end {
                if d[at] == b'\n' {
                    n.0 += 1;
                    if at == 0 || d[at - 1] == b'\n' {
                        n.1 += 1;
                    }
                }
            }
            n
        };
        // Runs of newlines, a newline at each end, and 0x0b, the byte after a
        // newline that the zero-byte trick misreads.
        let d = b"\n\nab\n\n\n\x0b\ncd\n\n\n\n\n\n\n\n\n\nef\n\x0b\x0bgh\n\n\x0b\n\n";
        for from in 0..d.len() {
            for end in from..=d.len() {
                assert_eq!(
                    count_lines(d, from, end),
                    want(d, from, end),
                    "{from}..{end}"
                );
            }
        }
        // Long enough for several counting blocks of 224 bytes, with a run of
        // newlines across each block's edge and a block of newlines alone.
        let long: Vec<u8> = (0..1200)
            .map(|i| match i {
                220..=230 | 440..=700 => b'\n',
                _ if i % 7 == 0 || i % 11 == 0 => b'\n',
                _ => b'x',
            })
            .collect();
        // Under Miri, which interprets every step, every 13th end (and the
        // last): 13 is prime to every block and vector width, so the ends
        // still fall at each offset within them, at a thirteenth of the cost.
        let stride = if cfg!(miri) { 13 } else { 1 };
        for from in [0, 1, 2, 222, 223, 224, 225, 447, 448, 449, 600, 1199] {
            let ends = (from..=long.len()).step_by(stride).chain([long.len()]);
            for end in ends {
                let got = count_lines(&long, from, end);
                assert_eq!(got, want(&long, from, end), "{from}..{end}");
            }
        }
    }

    #[test]
    fn a_doubled_quote_is_content() {
        let d = b"\"a\"\"b\",rest";
        assert_eq!(skip_quoted(d, 1, d.len()), 6);
    }

    /// The widths have to agree wherever a vector step could start, end or
    /// straddle a match. Only runs where the CPU has the vector width: elsewhere
    /// there is one width and nothing to compare.
    #[test]
    fn both_widths_find_the_same_bytes() {
        let Some(w) = Wide::detect() else { return };
        // Plain bytes with the searched-for ones mixed in, over several vector
        // steps so every alignment is crossed.
        let mut d = Vec::new();
        let mut x = 0x2545_f491_u32;
        for _ in 0..300 {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            d.push(match x % 11 {
                0 => b',',
                1 => b'\n',
                2 => b'"',
                _ => b'a' + (x % 26) as u8,
            });
        }
        // Cut at lengths that end a register at every place, each against an
        // unreadable page: a register read past the data faults. Under Miri,
        // each place once, and every seventh start counted down from the end.
        let full = d;
        let cuts = if cfg!(miri) { Wide::STEP } else { 64 };
        for (len, end) in (0..=cuts).flat_map(|cut| {
            let len = full.len() - cut;
            [
                (len, len),
                (len, len - 1),
                (len, 100),
                (len, 64),
                (len, 33),
                (len, 7),
            ]
        }) {
            let d = crate::guarded::Guarded::ending(&full[..len]);
            let mut wide = Delims::new(w, &d, 0, end, b',', b'\n');
            let mut swar = Delims::new(Swar, &d, 0, end, b',', b'\n');
            let mut at = 0;
            loop {
                let want = next_of2_with(Swar, &d, at, end, b',', b'\n');
                assert_eq!(next_of2_with(w, &d, at, end, b',', b'\n'), want);
                assert_eq!(wide.next(at), want, "wide cursor from {at} to {end}");
                assert_eq!(swar.next(at), want, "SWAR cursor from {at} to {end}");
                if want >= end {
                    break;
                }
                at = want + 1;
            }
            for from in (0..end).rev().step_by(every(7)) {
                assert_eq!(
                    next_of1_with(w, &d, from, end, b'"'),
                    next_of1_with(Swar, &d, from, end, b'"'),
                );
                assert_eq!(
                    skip_quoted_with(w, &d, from, end),
                    skip_quoted_with(Swar, &d, from, end),
                );
            }
        }
    }

    /// The sixty-four-byte width against `Swar`, over the same randomized
    /// data as [`both_widths_find_the_same_bytes`]. Skipped, with a printed
    /// line, where the CPU lacks AVX-512BW.
    #[test]
    fn wide512_finds_the_same_bytes() {
        #[cfg(target_arch = "x86_64")]
        if let Some(w) = Wide512::detect() {
            let mut d = Vec::new();
            let mut x = 0x2545_f491_u32;
            for _ in 0..300 {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                d.push(match x % 11 {
                    0 => b',',
                    1 => b'\n',
                    2 => b'"',
                    _ => b'a' + (x % 26) as u8,
                });
            }
            // Cut at lengths that end a register at every place, each against an
            // unreadable page: a register read past the data faults.
            let full = d;
            for (len, end) in (0..=64).flat_map(|cut| {
                let len = full.len() - cut;
                [
                    (len, len),
                    (len, len - 1),
                    (len, 100),
                    (len, 64),
                    (len, 33),
                    (len, 7),
                ]
            }) {
                let d = crate::guarded::Guarded::ending(&full[..len]);
                let mut wide = Delims::new(w, &d, 0, end, b',', b'\n');
                let mut swar = Delims::new(Swar, &d, 0, end, b',', b'\n');
                let mut at = 0;
                loop {
                    let want = next_of2_with(Swar, &d, at, end, b',', b'\n');
                    assert_eq!(next_of2_with(w, &d, at, end, b',', b'\n'), want);
                    assert_eq!(wide.next(at), want, "wide512 cursor from {at} to {end}");
                    assert_eq!(swar.next(at), want, "SWAR cursor from {at} to {end}");
                    if want >= end {
                        break;
                    }
                    at = want + 1;
                }
                for from in 0..end {
                    assert_eq!(
                        next_of1_with(w, &d, from, end, b'"'),
                        next_of1_with(Swar, &d, from, end, b'"'),
                    );
                    assert_eq!(
                        skip_quoted_with(w, &d, from, end),
                        skip_quoted_with(Swar, &d, from, end),
                    );
                }
            }
            return;
        }
        #[cfg(target_arch = "x86_64")]
        println!("wide512_finds_the_same_bytes: no AVX-512BW on this CPU, skipped");
        #[cfg(not(target_arch = "x86_64"))]
        println!("wide512_finds_the_same_bytes: x86-64 only, skipped");
    }

    /// `Wide512`'s masks against a byte at a time, the same reference as
    /// [`wide_masks_match_a_byte_at_a_time`]. Skipped, with a printed line,
    /// where the CPU lacks AVX-512BW.
    #[test]
    fn wide512_masks_match_a_byte_at_a_time() {
        #[cfg(target_arch = "x86_64")]
        if let Some(w) = Wide512::detect() {
            let mut x = 0x9e37_79b9_u32;
            let mut next = || {
                x ^= x << 13;
                x ^= x >> 17;
                x ^= x << 5;
                x
            };
            let mut d = Vec::new();
            for _ in 0..300 {
                d.push((next() % 251) as u8);
            }
            for a in 0..=255u8 {
                for b in [a, a.wrapping_add(1), a.wrapping_sub(1), 0, 255] {
                    for at in 0..=(d.len() - Wide512::STEP) {
                        let mut want = 0u64;
                        for i in 0..Wide512::STEP {
                            if d[at + i] == a || d[at + i] == b {
                                want |= 1 << i;
                            }
                        }
                        assert_eq!(w.hits(&d, at, a, b), want, "hits at {at} for {a}/{b}");
                    }
                }
            }
            let mut e = Vec::new();
            for _ in 0..300 {
                e.push((next() % 251) as u8);
            }
            for xi in 0..=(d.len() - Wide512::STEP) {
                for yi in 0..=(e.len() - Wide512::STEP) {
                    let mut want = 0u64;
                    for i in 0..Wide512::STEP {
                        if d[xi + i] == e[yi + i] {
                            want |= 1 << i;
                        }
                    }
                    assert_eq!(w.same(&d, xi, &e, yi), want, "same at {xi}/{yi}");
                }
            }
            return;
        }
        #[cfg(target_arch = "x86_64")]
        println!("wide512_masks_match_a_byte_at_a_time: no AVX-512BW on this CPU, skipped");
        #[cfg(not(target_arch = "x86_64"))]
        println!("wide512_masks_match_a_byte_at_a_time: x86-64 only, skipped");
    }

    /// `Wide`'s masks against a byte at a time, for every delimiter value and
    /// every offset a vector step can start at. Only runs where the CPU has
    /// the vector width: elsewhere there is one width and nothing to compare.
    /// `Swar` has no `hits`/`same` of its own -- its path is the `match_bits`
    /// fallback in the `next_of*_with` functions, which
    /// `both_widths_find_the_same_bytes` already compares end to end -- so
    /// the reference here is the scalar definition of the mask itself.
    #[test]
    fn wide_masks_match_a_byte_at_a_time() {
        let Some(w) = Wide::detect() else { return };
        let mut x = 0x9e37_79b9_u32;
        let mut next = || {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x
        };
        // Random data with every byte value present, over several vector steps.
        let mut d = Vec::new();
        for _ in 0..300 {
            d.push((next() % 251) as u8);
        }
        // Every delimiter value, paired with a second one that is sometimes
        // the same, sometimes a neighbour, sometimes far away. Under Miri,
        // every seventeenth value at every fifth offset, counted down from the
        // last so that the load ending at the data's end is always one.
        for a in (0..=255u8).step_by(every(17)) {
            for b in [a, a.wrapping_add(1), a.wrapping_sub(1), 0, 255] {
                for at in (0..=(d.len() - Wide::STEP)).rev().step_by(every(5)) {
                    let mut want = 0u64;
                    for i in 0..Wide::STEP {
                        if d[at + i] == a || d[at + i] == b {
                            want |= 1 << i;
                        }
                    }
                    assert_eq!(w.hits(&d, at, a, b), want, "hits at {at} for {a}/{b}");
                }
            }
        }
        // `same` over two random slices, at every offset pair that fits (under
        // Miri every fifth and every thirteenth, again from the last).
        let mut e = Vec::new();
        for _ in 0..300 {
            e.push((next() % 251) as u8);
        }
        for xi in (0..=(d.len() - Wide::STEP)).rev().step_by(every(5)) {
            for yi in (0..=(e.len() - Wide::STEP)).rev().step_by(every(13)) {
                let mut want = 0u64;
                for i in 0..Wide::STEP {
                    if d[xi + i] == e[yi + i] {
                        want |= 1 << i;
                    }
                }
                assert_eq!(w.same(&d, xi, &e, yi), want, "same at {xi}/{yi}");
            }
        }
    }

    #[test]
    fn an_over_long_field_is_a_sentinel_rather_than_a_truncation() {
        assert_eq!(pack(0, MAX_FIELD_LEN + 1, false), TOO_LONG);
        let f = pack(1 << 30, MAX_FIELD_LEN, true);
        assert_eq!(offset_of(f), 1 << 30);
        assert_eq!(len_of(f), MAX_FIELD_LEN as usize);
        assert!(is_escaped(f));
    }

    /// The word-at-a-time walk of a row's leading fields against a byte at a
    /// time, on rows of bytes drawn mostly from the ones that stop it.
    #[test]
    fn plain_leading_fields_is_the_byte_walk() {
        fn walk(data: &[u8], from: usize, d: u8, n: usize) -> Option<Vec<usize>> {
            let refused = |b: u8| matches!(b, 0 | b'"' | b'\r' | b'\n') || b >= 0x80;
            let (mut ends, mut start, mut i) = (Vec::new(), from, from);
            while ends.len() < n {
                let b = *data.get(i)?;
                if b == d || b == b'\n' {
                    if i == start || (b == b'\n' && ends.len() + 1 < n) {
                        return None;
                    }
                    ends.push(i);
                    start = i + 1;
                } else if refused(b) {
                    return None;
                }
                i += 1;
            }
            Some(ends)
        }
        let alphabet = b"ab,;\t \"\r\n!\x00\x01\x7f\x80\xe9-0";
        let mut seed = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..20_000 {
            let len = (next() % 40) as usize;
            let data: Vec<u8> = (0..len)
                .map(|_| {
                    let r = next();
                    if r % 3 == 0 {
                        alphabet[(r >> 8) as usize % alphabet.len()]
                    } else {
                        b'k'
                    }
                })
                .collect();
            let d = b",;\t"[(next() % 3) as usize];
            let n = 1 + (next() % 3) as usize;
            let from = if len == 0 { 0 } else { (next() as usize) % len };
            let mut ends = vec![0; n];
            let got = plain_leading_fields(&data, from, d, &mut ends).then_some(ends);
            assert_eq!(
                got,
                walk(&data, from, d, n),
                "{data:?} from {from} delimiter {d} n {n}"
            );
        }
    }
}
