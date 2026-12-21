//! For other targets and Miri: plain loads and stores, so the Release store that publishes the
//! stores needs no fence, and no prefetches or flushes.

use core::ptr;

use super::{CACHE_LINE_BYTES, LINE_BYTES, STORE_32_BYTES};

#[inline(always)]
pub(super) unsafe fn store_line(dst: *mut u8, src: *const u8) {
    unsafe { ptr::copy_nonoverlapping(src, dst, LINE_BYTES) };
}

#[inline(always)]
pub(super) unsafe fn store_32(dst: *mut u8, src: *const u8) {
    unsafe { ptr::copy_nonoverlapping(src, dst, STORE_32_BYTES) };
}

#[inline(always)]
pub(super) fn fence() {}

#[inline]
pub(super) unsafe fn load_bytes(dst: *mut u8, src: *const u8, len: usize) {
    unsafe { ptr::copy_nonoverlapping(src, dst, len) };
}

#[inline(always)]
pub(super) unsafe fn copy_line(dst: *mut u8, src: *const u8) {
    unsafe { ptr::copy_nonoverlapping(src, dst, CACHE_LINE_BYTES) };
}

#[inline(always)]
pub(super) unsafe fn load_line_nt(dst: *mut u8, src: *const u8) {
    unsafe { ptr::copy_nonoverlapping(src, dst, CACHE_LINE_BYTES) };
}

#[inline(always)]
pub(super) fn prefetch_nt(_: *const u8) {}

#[inline(always)]
pub(super) unsafe fn flush_line(_: *const u8) {}

#[inline(always)]
pub(super) fn can_flush() -> bool {
    false
}

// The intrinsics take values, so the compiler can already forward a local line to them.
#[inline(always)]
pub(super) unsafe fn store_line_value(dst: *mut u8, src: *const u8) {
    unsafe { store_line(dst, src) }
}
