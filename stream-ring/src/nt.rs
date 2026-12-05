pub(crate) const LINE_BYTES: u64 = 128;

pub(crate) use imp::{fence, load_bytes, store_line};

#[cfg(all(target_arch = "aarch64", not(miri)))]
mod imp {
    use core::arch::asm;
    use core::ptr;

    /// Copies `len` bytes from `src` to `dst`, reading `src` with non-temporal loads. The stores
    /// to `dst` are plain, so the copy stays cached. A tail under 64 bytes uses plain loads.
    ///
    /// `LDNP` doesn't keep the ordering an address dependency gives, so an Acquire load or fence
    /// must order these reads after the store that published `src`.
    ///
    /// # Safety
    /// `src` is valid for reads and `dst` for writes of `len` bytes, and they don't overlap.
    #[inline]
    pub(crate) unsafe fn load_bytes(mut dst: *mut u8, mut src: *const u8, mut len: usize) {
        while len >= 64 {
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
                src = src.add(64);
                dst = dst.add(64);
            }
            len -= 64;
        }
        unsafe { ptr::copy_nonoverlapping(src, dst, len) };
    }

    /// # Safety
    /// `src` is valid for reads and `dst` for writes of `LINE_BYTES` bytes, `dst` is aligned to 16.
    #[inline(always)]
    pub(crate) unsafe fn store_line(dst: *mut u8, src: *const u8) {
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
    pub(crate) fn fence() {
        unsafe { asm!("dmb ishst", options(nostack, preserves_flags)) };
    }
}

#[cfg(all(target_arch = "x86_64", not(miri)))]
mod imp {
    use core::arch::x86_64::*;

    use super::LINE_BYTES;

    // `store_line` writes exactly 128 bytes.
    const _: () = assert!(LINE_BYTES == 128);

    /// # Safety
    /// `src` is valid for reads and `dst` for writes of `LINE_BYTES` bytes, `dst` is aligned to
    /// `LINE_BYTES`.
    #[cfg(target_feature = "avx512f")]
    #[inline(always)]
    pub(crate) unsafe fn store_line(dst: *mut u8, src: *const u8) {
        let (dst, src) = (dst.cast::<__m512i>(), src.cast::<__m512i>());
        unsafe {
            _mm512_stream_si512(dst, _mm512_loadu_si512(src));
            _mm512_stream_si512(dst.add(1), _mm512_loadu_si512(src.add(1)));
        }
    }

    /// # Safety
    /// `src` is valid for reads and `dst` for writes of `LINE_BYTES` bytes, `dst` is aligned to
    /// `LINE_BYTES`.
    // The 256-bit stream store needs only AVX, which AVX2 implies.
    #[cfg(all(target_feature = "avx", not(target_feature = "avx512f")))]
    #[inline(always)]
    pub(crate) unsafe fn store_line(dst: *mut u8, src: *const u8) {
        let (dst, src) = (dst.cast::<__m256i>(), src.cast::<__m256i>());
        unsafe {
            _mm256_stream_si256(dst, _mm256_loadu_si256(src));
            _mm256_stream_si256(dst.add(1), _mm256_loadu_si256(src.add(1)));
            _mm256_stream_si256(dst.add(2), _mm256_loadu_si256(src.add(2)));
            _mm256_stream_si256(dst.add(3), _mm256_loadu_si256(src.add(3)));
        }
    }

    /// # Safety
    /// `src` is valid for reads and `dst` for writes of `LINE_BYTES` bytes, `dst` is aligned to
    /// `LINE_BYTES`.
    #[cfg(not(target_feature = "avx"))]
    #[inline(always)]
    pub(crate) unsafe fn store_line(dst: *mut u8, src: *const u8) {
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

    /// Copies `len` bytes from `src` to `dst` with plain loads. x86 has no non-temporal load for
    /// write-back memory: `MOVNTDQA` differs from a plain load only on write-combining memory.
    ///
    /// # Safety
    /// `src` is valid for reads and `dst` for writes of `len` bytes, and they don't overlap.
    #[inline]
    pub(crate) unsafe fn load_bytes(dst: *mut u8, src: *const u8, len: usize) {
        unsafe { core::ptr::copy_nonoverlapping(src, dst, len) };
    }

    #[inline(always)]
    pub(crate) fn fence() {
        // SAFETY: SSE is part of the x86_64 baseline. The call still needs `unsafe`: only a
        // `#[target_feature]` caller can make it safely, and `inline(always)` rules that out.
        unsafe { _mm_sfence() };
    }
}

// Plain stores: the Release store that publishes them needs no extra fence.
#[cfg(any(miri, not(any(target_arch = "aarch64", target_arch = "x86_64"))))]
mod imp {
    /// # Safety
    /// `src` is valid for reads and `dst` for writes of `len` bytes, and they don't overlap.
    #[inline]
    pub(crate) unsafe fn load_bytes(dst: *mut u8, src: *const u8, len: usize) {
        unsafe { core::ptr::copy_nonoverlapping(src, dst, len) };
    }

    /// # Safety
    /// `src` is valid for reads and `dst` for writes of `LINE_BYTES` bytes, and they don't overlap.
    #[inline(always)]
    pub(crate) unsafe fn store_line(dst: *mut u8, src: *const u8) {
        unsafe { core::ptr::copy_nonoverlapping(src, dst, super::LINE_BYTES as usize) };
    }

    #[inline(always)]
    pub(crate) fn fence() {}
}
