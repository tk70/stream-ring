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
#[inline]
pub(super) unsafe fn load_bytes(dst: *mut u8, src: *const u8, len: usize) {
    if can_flush() {
        unsafe { copy_lines::<true>(dst, src, len) };
    } else {
        unsafe { copy_lines::<false>(dst, src, len) };
    }
}

/// `load_bytes`: plain loads up to `src`'s first line boundary, whole lines with aligned loads,
/// then plain loads for the rest. With `FLUSH`, it then flushes each line it read to the end.
///
/// # Safety
/// As `load_bytes`, and with `FLUSH` the CPU has `CLFLUSHOPT`.
#[inline(always)]
unsafe fn copy_lines<const FLUSH: bool>(mut dst: *mut u8, mut src: *const u8, mut len: usize) {
    // The first line to flush: the one `src` starts inside, which the copy reads to the end
    // unless it ends first.
    let mut flush = src.map_addr(|a| a & !(CACHE_LINE - 1));
    // Bytes before the first line boundary.
    let head = (src as usize).wrapping_neg() % CACHE_LINE;
    if head > 0 {
        if len < head {
            return unsafe { copy_short(dst, src, len) };
        }
        unsafe {
            copy_short(dst, src, head);
            (dst, src) = (dst.add(head), src.add(head));
        }
        len -= head;
    }
    for _ in 0..len / CACHE_LINE {
        unsafe {
            copy_line(dst, src);
            (dst, src) = (dst.add(CACHE_LINE), src.add(CACHE_LINE));
        }
    }
    unsafe { copy_short(dst, src, len % CACHE_LINE) };
    // The lines the copy read to the end: those before the one at `src`, which the tail, if any,
    // ends inside.
    if FLUSH {
        while flush < src {
            // SAFETY: only with `FLUSH`, so the CPU has `CLFLUSHOPT`. The line shares its page
            // with bytes of the copy, so it's mapped.
            unsafe { flush_line(flush) };
            flush = flush.wrapping_add(CACHE_LINE);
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

/// Copies `len` bytes, under a line, widest moves first.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of `len` bytes.
#[inline(always)]
unsafe fn copy_short(mut dst: *mut u8, mut src: *const u8, len: usize) {
    debug_assert!(len < CACHE_LINE);
    unsafe {
        if len & 32 != 0 {
            copy_as::<[u8; 32]>(&mut dst, &mut src);
        }
        if len & 16 != 0 {
            copy_as::<u128>(&mut dst, &mut src);
        }
        if len & 8 != 0 {
            copy_as::<u64>(&mut dst, &mut src);
        }
        if len & 4 != 0 {
            copy_as::<u32>(&mut dst, &mut src);
        }
        if len & 2 != 0 {
            copy_as::<u16>(&mut dst, &mut src);
        }
        if len & 1 != 0 {
            copy_as::<u8>(&mut dst, &mut src);
        }
    }
}

/// Copies a `T` in one move, then moves both pointers past it. A `T` of `[u8; 16]` would also
/// leave its value on the stack, which `u128` doesn't.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of `size_of::<T>()` bytes.
#[inline(always)]
unsafe fn copy_as<T>(dst: &mut *mut u8, src: &mut *const u8) {
    unsafe {
        let value = src.cast::<T>().read_unaligned();
        dst.cast::<T>().write_unaligned(value);
        *dst = dst.add(size_of::<T>());
        *src = src.add(size_of::<T>());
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
        0 => {
            // CPUID leaf 7, subleaf 0: EBX bit 23.
            let has = __get_cpuid_max(0).0 >= 7 && __cpuid_count(7, 0).ebx & (1 << 23) != 0;
            CLFLUSHOPT.store(1 + u8::from(has), Ordering::Relaxed);
            has
        }
        known => known == 2,
    }
}
