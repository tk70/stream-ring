//! The aarch64 versions: `STNP` stores, `LDNP` loads, `PRFM PLDL1STRM` and `DC CIVAC`.

use core::arch::asm;
use core::ptr;

use super::CACHE_LINE_BYTES;

#[inline(always)]
pub(super) unsafe fn store_line(dst: *mut u8, src: *const u8) {
    unsafe {
        asm!(
            "ldp q0, q1, [{src}]",
            "ldp q2, q3, [{src}, #32]",
            "stnp q0, q1, [{dst}]",
            "stnp q2, q3, [{dst}, #32]",
            "ldp q0, q1, [{src}, #64]",
            "ldp q2, q3, [{src}, #96]",
            "stnp q0, q1, [{dst}, #64]",
            "stnp q2, q3, [{dst}, #96]",
            src = in(reg) src,
            dst = in(reg) dst,
            out("v0") _,
            out("v1") _,
            out("v2") _,
            out("v3") _,
            options(nostack, preserves_flags),
        );
    }
}

// The loads are Rust's, so the compiler can schedule them ahead, or forward a value just put
// together. `dst` needs no alignment, but `STNP` on two lines at once would leave both part written.
#[inline(always)]
pub(super) unsafe fn store_32(dst: *mut u8, src: *const u8) {
    use core::arch::aarch64::uint8x16_t;
    // SAFETY: the caller's: `src` holds 32 bytes.
    let (low, high): (uint8x16_t, uint8x16_t) = unsafe {
        (
            ptr::read_unaligned(src.cast()),
            ptr::read_unaligned(src.add(16).cast()),
        )
    };
    unsafe {
        asm!(
            "stnp {0:q}, {1:q}, [{dst}]",
            in(vreg) low,
            in(vreg) high,
            dst = in(reg) dst,
            options(nostack, preserves_flags),
        );
    }
}

#[inline(always)]
pub(super) unsafe fn store_line_value(dst: *mut u8, src: *const u8) {
    use core::arch::aarch64::uint8x16_t;
    // SAFETY: the caller's: `src` holds a line.
    let q: [uint8x16_t; 8] =
        core::array::from_fn(|k| unsafe { ptr::read_unaligned(src.add(16 * k).cast()) });
    unsafe {
        asm!(
            "stnp {0:q}, {1:q}, [{dst}]",
            "stnp {2:q}, {3:q}, [{dst}, #32]",
            "stnp {4:q}, {5:q}, [{dst}, #64]",
            "stnp {6:q}, {7:q}, [{dst}, #96]",
            in(vreg) q[0],
            in(vreg) q[1],
            in(vreg) q[2],
            in(vreg) q[3],
            in(vreg) q[4],
            in(vreg) q[5],
            in(vreg) q[6],
            in(vreg) q[7],
            dst = in(reg) dst,
            options(nostack, preserves_flags),
        );
    }
}

#[inline(always)]
pub(super) fn fence() {
    unsafe { asm!("dmb ishst", options(nostack, preserves_flags)) };
}

// Plain loads, each 64-byte line of `src` right after a `PRFM PLDL1STRM` of it, which hints the
// line is read once. On Apple's M4, `LDNP` measured no different from plain loads, and the hint
// made the producer on another core about a fifth faster (bench research/streaming_strategy.rs).
//
// The hints follow `src`'s lines, not 64-byte steps from `src`: from an unaligned `src` each step
// reaches into the next line, which its plain loads would bring in ahead of that line's hint. They
// stay inside the copy, since past it are bytes the producer may still be writing. Apple's
// 128-byte lines get two each.
#[inline]
pub(super) unsafe fn load_bytes(mut dst: *mut u8, mut src: *const u8, mut len: usize) {
    // Bytes before `src`'s first line boundary, or all of them if the copy ends first.
    let head = (src.addr().wrapping_neg() % CACHE_LINE_BYTES).min(len);
    if head > 0 {
        prefetch_nt(src);
        unsafe {
            ptr::copy_nonoverlapping(src, dst, head);
            (dst, src) = (dst.add(head), src.add(head));
        }
        len -= head;
    }
    // `src` is on a line boundary now, or nothing is left.
    for _ in 0..len / CACHE_LINE_BYTES {
        prefetch_nt(src);
        unsafe {
            copy_line(dst, src);
            (dst, src) = (dst.add(CACHE_LINE_BYTES), src.add(CACHE_LINE_BYTES));
        }
    }
    let tail = len % CACHE_LINE_BYTES;
    if tail > 0 {
        prefetch_nt(src);
        unsafe { ptr::copy_nonoverlapping(src, dst, tail) };
    }
}

#[inline(always)]
pub(super) unsafe fn copy_line(dst: *mut u8, src: *const u8) {
    unsafe { ptr::copy_nonoverlapping(src, dst, CACHE_LINE_BYTES) };
}

// `src` and `dst` need no alignment.
#[inline(always)]
pub(super) unsafe fn load_line_nt(dst: *mut u8, src: *const u8) {
    unsafe {
        asm!(
            "ldnp q0, q1, [{src}]",
            "ldnp q2, q3, [{src}, #32]",
            "stp q0, q1, [{dst}]",
            "stp q2, q3, [{dst}, #32]",
            src = in(reg) src,
            dst = in(reg) dst,
            out("v0") _,
            out("v1") _,
            out("v2") _,
            out("v3") _,
            options(nostack, preserves_flags),
        );
    }
}

#[inline(always)]
pub(super) fn prefetch_nt(p: *const u8) {
    // SAFETY: a prefetch never faults and changes nothing but the caches.
    unsafe { asm!("prfm pldl1strm, [{}]", in(reg) p, options(nostack, preserves_flags, readonly)) };
}

#[inline(always)]
pub(super) unsafe fn flush_line(p: *const u8) {
    unsafe { asm!("dc civac, {}", in(reg) p, options(nostack, preserves_flags)) };
}

#[inline(always)]
pub(super) fn can_flush() -> bool {
    true
}
