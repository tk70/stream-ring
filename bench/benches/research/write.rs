// Ways the producer writes a slice into the ring and publishes it. Each copies `src` to `dst`, as
// long, in whole 128-byte lines, and moves `head`, the bytes the consumer may read, as it does.

use core::sync::atomic::{AtomicUsize, Ordering};

use stream_ring::nt::{self, fence, store_line};

use crate::Write;

// Bytes `store_line` writes.
const LINE: usize = nt::LINE_BYTES;

// Plain stores, then `head` past them. The Release store orders them.
pub struct Memcpy;

impl Write for Memcpy {
    const NAME: &str = "memcpy";

    unsafe fn write_slice(src: &[u8], dst: &mut [u8], at: usize, head: &AtomicUsize) {
        unsafe { write_slice_memcpy(src, dst) };
        head.store(at + dst.len(), Ordering::Release);
    }
}

// As a lockstep producer releasing before each push: `head` past the slices before this one, then
// this one's non-temporal stores, so the fence waits on stores issued a slice ago.
pub struct NtCursorBefore;

impl Write for NtCursorBefore {
    const NAME: &str = "nt, cursor before";

    unsafe fn write_slice(src: &[u8], dst: &mut [u8], at: usize, head: &AtomicUsize) {
        if at > 0 {
            publish(at, head);
        }
        unsafe { write_slice_nt(src, dst) };
    }

    fn finish(end: usize, head: &AtomicUsize) {
        publish(end, head);
    }
}

// As a lockstep producer releasing after each push: this slice's non-temporal stores, then `head`
// past them, so the fence waits on all of them.
pub struct NtCursorAfter;

impl Write for NtCursorAfter {
    const NAME: &str = "nt, cursor after";

    unsafe fn write_slice(src: &[u8], dst: &mut [u8], at: usize, head: &AtomicUsize) {
        unsafe { write_slice_nt(src, dst) };
        publish(at + dst.len(), head);
    }
}

// Whatever `copy_from_slice` does: memcpy.
unsafe fn write_slice_memcpy(src: &[u8], dst: &mut [u8]) {
    dst.copy_from_slice(src);
}

// Each line: stream-ring's non-temporal line store.
unsafe fn write_slice_nt(src: &[u8], dst: &mut [u8]) {
    assert_eq!(src.len(), dst.len());
    debug_assert!(dst.as_ptr().addr().is_multiple_of(LINE) && dst.len().is_multiple_of(LINE));
    let (src, dst, lines) = (src.as_ptr(), dst.as_mut_ptr(), dst.len() / LINE);
    for at in (0..lines).map(|i| i * LINE) {
        unsafe { store_line(dst.add(at), src.add(at)) };
    }
}

// Makes the first `end` bytes visible: the fence orders the non-temporal stores before the Release
// store of `head`.
fn publish(end: usize, head: &AtomicUsize) {
    fence();
    head.store(end, Ordering::Release);
}
