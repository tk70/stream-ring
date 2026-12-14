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

#[inline(always)]
pub(super) fn fence() {
    unsafe { asm!("dmb ishst", options(nostack, preserves_flags)) };
}

// Each whole 64 bytes with `load_line_nt`, which needs no alignment here, the tail plainly.
#[inline]
pub(super) unsafe fn load_bytes(mut dst: *mut u8, mut src: *const u8, mut len: usize) {
    while len >= CACHE_LINE_BYTES {
        unsafe {
            load_line_nt(dst, src);
            (dst, src) = (dst.add(CACHE_LINE_BYTES), src.add(CACHE_LINE_BYTES));
        }
        len -= CACHE_LINE_BYTES;
    }
    unsafe { ptr::copy_nonoverlapping(src, dst, len) };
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
