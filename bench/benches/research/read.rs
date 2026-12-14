// Ways the consumer copies a published slice out of the ring. Each copies `src` to `dst`, as long,
// in whole lines of `LINE`. The flushes evict every line of the slice from every cache level.

use stream_ring::nt::{self, copy_line, flush_line, load_line_nt, prefetch_nt};

use crate::Read;

// Bytes `copy_line` and `load_line_nt` copy: a cache line, but on Apple's cores, whose lines are
// twice as long, half of one.
const LINE: usize = nt::CACHE_LINE_BYTES;
// Lines the lagged flushes trail the copy by.
const FLUSH_LAG: usize = 8;

macro_rules! strategies {
    ($($strategy:ident, $name:literal, $read:ident;)*) => {$(
        pub struct $strategy;

        impl Read for $strategy {
            const NAME: &str = $name;

            unsafe fn read_slice(src: &[u8], dst: &mut [u8]) {
                unsafe { $read(src, dst) }
            }
        }
    )*};
}

strategies! {
    Memcpy, "memcpy", read_slice_memcpy;
    PrefetchNt, "prefetch nt", read_slice_prefetch_nt;
    NtLoad, "nt load", read_slice_nt_load;
    FlushMixed, "flush in loop", read_slice_flush_mixed;
    FlushLagged, "flush 8 behind", read_slice_flush_lagged;
    FlushAfter, "flush after", read_slice_flush_after;
}

// The starts of `src` and `dst`, and their lines.
fn lines(src: &[u8], dst: &mut [u8]) -> (*const u8, *mut u8, usize) {
    assert_eq!(src.len(), dst.len());
    debug_assert!(src.as_ptr().addr().is_multiple_of(LINE) && src.len().is_multiple_of(LINE));
    (src.as_ptr(), dst.as_mut_ptr(), src.len() / LINE)
}

// Whatever `copy_from_slice` does: memcpy.
unsafe fn read_slice_memcpy(src: &[u8], dst: &mut [u8]) {
    dst.copy_from_slice(src);
}

// Each line: a non-temporal prefetch, then the line's loads right after it.
unsafe fn read_slice_prefetch_nt(src: &[u8], dst: &mut [u8]) {
    let (src, dst, lines) = lines(src, dst);
    for at in (0..lines).map(|i| i * LINE) {
        unsafe {
            prefetch_nt(src.add(at));
            copy_line(dst.add(at), src.add(at));
        }
    }
}

// Each line: non-temporal loads, then plain stores.
unsafe fn read_slice_nt_load(src: &[u8], dst: &mut [u8]) {
    let (src, dst, lines) = lines(src, dst);
    for at in (0..lines).map(|i| i * LINE) {
        unsafe { load_line_nt(dst.add(at), src.add(at)) };
    }
}

// Each line: its loads, then its flush.
unsafe fn read_slice_flush_mixed(src: &[u8], dst: &mut [u8]) {
    let (src, dst, lines) = lines(src, dst);
    for at in (0..lines).map(|i| i * LINE) {
        unsafe {
            copy_line(dst.add(at), src.add(at));
            flush_line(src.add(at));
        }
    }
}

// The flushes trail the copy by `FLUSH_LAG` lines: the first lines are copied, then each next line
// is copied and the one `FLUSH_LAG` back flushed, then the lines left are flushed.
unsafe fn read_slice_flush_lagged(src: &[u8], dst: &mut [u8]) {
    let (src, dst, lines) = lines(src, dst);
    let first = lines.min(FLUSH_LAG);
    for at in (0..first).map(|i| i * LINE) {
        unsafe { copy_line(dst.add(at), src.add(at)) };
    }
    for at in (first..lines).map(|i| i * LINE) {
        unsafe {
            copy_line(dst.add(at), src.add(at));
            flush_line(src.add(at - FLUSH_LAG * LINE));
        }
    }
    for at in (lines - first..lines).map(|i| i * LINE) {
        unsafe { flush_line(src.add(at)) };
    }
}

// Every line copied, then every line flushed.
unsafe fn read_slice_flush_after(src: &[u8], dst: &mut [u8]) {
    let (src, dst, lines) = lines(src, dst);
    for at in (0..lines).map(|i| i * LINE) {
        unsafe { copy_line(dst.add(at), src.add(at)) };
    }
    for at in (0..lines).map(|i| i * LINE) {
        unsafe { flush_line(src.add(at)) };
    }
}
