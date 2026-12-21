//! The x86_64 versions: streaming stores as wide as the build enables, aligned line loads,
//! `PREFETCHNTA`, `MOVNTDQA`, and `CLFLUSHOPT` where the CPU has it.

use core::arch::asm;
use core::arch::x86_64::*;
use core::sync::atomic::{AtomicU8, Ordering};

use super::CACHE_LINE_BYTES as CACHE_LINE;

#[cfg(target_feature = "avx512f")]
#[inline(always)]
pub(super) unsafe fn store_line(dst: *mut u8, src: *const u8) {
    let (dst, src) = (dst.cast::<__m512i>(), src.cast::<__m512i>());
    unsafe {
        _mm512_stream_si512(dst, _mm512_loadu_si512(src));
        _mm512_stream_si512(dst.add(1), _mm512_loadu_si512(src.add(1)));
    }
}

// The 256-bit stream store needs only AVX, which AVX2 implies.
#[cfg(all(target_feature = "avx", not(target_feature = "avx512f")))]
#[inline(always)]
pub(super) unsafe fn store_line(dst: *mut u8, src: *const u8) {
    let (dst, src) = (dst.cast::<__m256i>(), src.cast::<__m256i>());
    unsafe {
        _mm256_stream_si256(dst, _mm256_loadu_si256(src));
        _mm256_stream_si256(dst.add(1), _mm256_loadu_si256(src.add(1)));
        _mm256_stream_si256(dst.add(2), _mm256_loadu_si256(src.add(2)));
        _mm256_stream_si256(dst.add(3), _mm256_loadu_si256(src.add(3)));
    }
}

#[cfg(not(target_feature = "avx"))]
#[inline(always)]
pub(super) unsafe fn store_line(dst: *mut u8, src: *const u8) {
    let (dst, src) = (dst.cast::<__m128i>(), src.cast::<__m128i>());
    unsafe {
        _mm_stream_si128(dst, _mm_loadu_si128(src));
        _mm_stream_si128(dst.add(1), _mm_loadu_si128(src.add(1)));
        _mm_stream_si128(dst.add(2), _mm_loadu_si128(src.add(2)));
        _mm_stream_si128(dst.add(3), _mm_loadu_si128(src.add(3)));
        _mm_stream_si128(dst.add(4), _mm_loadu_si128(src.add(4)));
        _mm_stream_si128(dst.add(5), _mm_loadu_si128(src.add(5)));
        _mm_stream_si128(dst.add(6), _mm_loadu_si128(src.add(6)));
        _mm_stream_si128(dst.add(7), _mm_loadu_si128(src.add(7)));
    }
}

// The 256-bit stream store needs only AVX. Builds with AVX-512 use it too: 32 bytes are half a
// 512-bit store.
#[cfg(target_feature = "avx")]
#[inline(always)]
pub(super) unsafe fn store_32(dst: *mut u8, src: *const u8) {
    unsafe { _mm256_stream_si256(dst.cast(), _mm256_loadu_si256(src.cast())) };
}

#[cfg(not(target_feature = "avx"))]
#[inline(always)]
pub(super) unsafe fn store_32(dst: *mut u8, src: *const u8) {
    let (dst, src) = (dst.cast::<__m128i>(), src.cast::<__m128i>());
    unsafe {
        _mm_stream_si128(dst, _mm_loadu_si128(src));
        _mm_stream_si128(dst.add(1), _mm_loadu_si128(src.add(1)));
    }
}

#[inline(always)]
pub(super) fn fence() {
    // SAFETY: SSE is part of the x86_64 baseline. The call still needs `unsafe`: only a
    // `#[target_feature]` caller can make it safely, and `inline(always)` rules that out.
    unsafe { _mm_sfence() };
}

// Plain loads, then flushes: x86 has no non-temporal load for write-back memory. `MOVNTDQA`
// differs from a plain load only on write-combining memory, and `PREFETCHNTA`, ahead of the
// copy or right before each load, measured no different from plain loads. Without
// `CLFLUSHOPT` nothing is evicted: `CLFLUSH` serializes, which slows the copy severalfold.
//
// The copy is memcpy: the flushes come after it, so it needs no lines of its own. glibc's picks
// the CPU's widest copy at run time, where a build for the x86-64 baseline has only SSE2. Against
// a copy of aligned lines with inline moves for the ends, on a Raptor Lake: as fast on a ring
// read from memory, up to 7 times faster on the ends, and the consumer 7-9% faster in the
// interleaved pollution bench. glibc stores a copy of 14 MiB or more there non-temporally, which
// takes `dst` out of the caches.
#[inline]
pub(super) unsafe fn load_bytes(dst: *mut u8, src: *const u8, len: usize) {
    unsafe { core::ptr::copy_nonoverlapping(src, dst, len) };
    if can_flush() {
        // The lines the copy read to the end: from the one `src` starts inside, up to the one the
        // copy ends inside, which stays for the copy that reads the rest of it.
        let mut line = src.map_addr(|a| a & !(CACHE_LINE - 1));
        let end = src.wrapping_add(len).map_addr(|a| a & !(CACHE_LINE - 1));
        while line < end {
            // SAFETY: the CPU has `CLFLUSHOPT`. The line shares its page with bytes of the copy,
            // so it's mapped.
            unsafe { flush_line(line) };
            line = line.wrapping_add(CACHE_LINE);
        }
    }
}

// In two halves, with aligned loads.
// The 256-bit loads need only AVX, which AVX2 implies.
#[cfg(target_feature = "avx")]
#[inline(always)]
pub(super) unsafe fn copy_line(dst: *mut u8, src: *const u8) {
    let (dst, src) = (dst.cast::<__m256i>(), src.cast::<__m256i>());
    unsafe {
        let (low, high) = (_mm256_load_si256(src), _mm256_load_si256(src.add(1)));
        _mm256_storeu_si256(dst, low);
        _mm256_storeu_si256(dst.add(1), high);
    }
}

// In quarters, with aligned loads.
#[cfg(not(target_feature = "avx"))]
#[inline(always)]
pub(super) unsafe fn copy_line(dst: *mut u8, src: *const u8) {
    let (dst, src) = (dst.cast::<__m128i>(), src.cast::<__m128i>());
    unsafe {
        let quarters = [0, 1, 2, 3].map(|i| _mm_load_si128(src.add(i)));
        for (i, quarter) in quarters.into_iter().enumerate() {
            _mm_storeu_si128(dst.add(i), quarter);
        }
    }
}

// `VMOVNTDQA` in two halves. The 256-bit form needs AVX2.
#[cfg(target_feature = "avx2")]
#[inline(always)]
pub(super) unsafe fn load_line_nt(dst: *mut u8, src: *const u8) {
    let (dst, src) = (dst.cast::<__m256i>(), src.cast::<__m256i>());
    unsafe {
        let (low, high) = (
            _mm256_stream_load_si256(src),
            _mm256_stream_load_si256(src.add(1)),
        );
        _mm256_storeu_si256(dst, low);
        _mm256_storeu_si256(dst.add(1), high);
    }
}

// `MOVNTDQA` in quarters.
#[cfg(all(target_feature = "sse4.1", not(target_feature = "avx2")))]
#[inline(always)]
pub(super) unsafe fn load_line_nt(dst: *mut u8, src: *const u8) {
    let (dst, src) = (dst.cast::<__m128i>(), src.cast::<__m128i>());
    unsafe {
        let quarters = [0, 1, 2, 3].map(|i| _mm_stream_load_si128(src.add(i)));
        for (i, quarter) in quarters.into_iter().enumerate() {
            _mm_storeu_si128(dst.add(i), quarter);
        }
    }
}

// `MOVNTDQA` needs SSE4.1, which the x86_64 baseline lacks.
#[cfg(not(target_feature = "sse4.1"))]
#[inline(always)]
pub(super) unsafe fn load_line_nt(dst: *mut u8, src: *const u8) {
    unsafe { copy_line(dst, src) };
}

#[inline(always)]
pub(super) fn prefetch_nt(p: *const u8) {
    // SAFETY: as in `fence`. A prefetch never faults.
    unsafe { _mm_prefetch::<_MM_HINT_NTA>(p.cast()) };
}

#[inline(always)]
pub(super) unsafe fn flush_line(p: *const u8) {
    unsafe { asm!("clflushopt [{}]", in(reg) p, options(nostack, preserves_flags)) };
}

// Whether the CPU has `CLFLUSHOPT`: 0 until checked, then 1 for no, 2 for yes. std can't tell
// yet: `is_x86_feature_detected!("clflushopt")` is unstable.
static CLFLUSHOPT: AtomicU8 = AtomicU8::new(0);

#[inline]
pub(super) fn can_flush() -> bool {
    match CLFLUSHOPT.load(Ordering::Relaxed) {
        0 => detect_clflushopt(),
        known => known == 2,
    }
}

// The first call's check, out of line: inlined, its `CPUID`s doubled the size of every caller.
#[cold]
#[inline(never)]
fn detect_clflushopt() -> bool {
    // CPUID leaf 7, subleaf 0: EBX bit 23.
    let has = __get_cpuid_max(0).0 >= 7 && __cpuid_count(7, 0).ebx & (1 << 23) != 0;
    CLFLUSHOPT.store(1 + u8::from(has), Ordering::Relaxed);
    has
}

// The intrinsics take values, so the compiler can already forward a local line to them.
#[inline(always)]
pub(super) unsafe fn store_line_value(dst: *mut u8, src: *const u8) {
    unsafe { store_line(dst, src) }
}
