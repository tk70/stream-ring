//! Low-level streaming stores, loads and cache controls.
//!
//! The ring endpoints handle alignment and ordering. When using these
//! primitives directly, call [`fence`] before publishing streaming stores.
//! Cache effects depend on the processor and memory type. Miri uses the fallback.
//!
//! | | x86_64 | aarch64 | elsewhere |
//! |---|---|---|---|
//! | [`store_line`] | `MOVNTDQ`, the widest the build enables | `STNP` | plain stores |
//! | [`store_32`] | `VMOVNTDQ` with AVX, else two `MOVNTDQ` | one `STNP` of two Q registers | plain stores |
//! | [`fence`] | `SFENCE` | `DMB ISHST` | nothing |
//! | [`load_bytes`] | memcpy, then `CLFLUSHOPT` if the CPU has it | plain loads, each line after `PRFM PLDL1STRM` | plain loads |
//! | [`copy_line`] | plain loads | plain loads | plain loads |
//! | [`load_line_nt`] | `MOVNTDQA` in SSE4.1 builds, else plain loads | `LDNP` | plain loads |
//! | [`prefetch_nt`] | `PREFETCHNTA` | `PRFM PLDL1STRM` | nothing |
//! | [`flush_line`] | `CLFLUSHOPT` | `DC CIVAC` | nothing |
//! | [`can_flush`] | if the CPU has `CLFLUSHOPT` | always | never |

/// Transfer size and required destination alignment for [`store_line`], in bytes.
pub const LINE_BYTES: usize = 128;

/// Transfer size and required source alignment for [`copy_line`] and [`load_line_nt`].
/// This fixed 64-byte stride can be smaller than a hardware cache line.
pub const CACHE_LINE_BYTES: usize = 64;

// The x86_64 and aarch64 versions move exactly these.
const _: () = assert!(LINE_BYTES == 128 && CACHE_LINE_BYTES == 64);

/// Copies 128 bytes from `src` to `dst` with non-temporal stores where supported.
/// Use [`fence`] before publishing the result to another thread.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of [`LINE_BYTES`] bytes, `dst` is aligned to
/// [`LINE_BYTES`], and they don't overlap. Every byte of `src` is initialized: on some targets the
/// bytes pass through vector values.
#[inline(always)]
pub unsafe fn store_line(dst: *mut u8, src: *const u8) {
    unsafe { imp::store_line(dst, src) }
}

/// Transfer size and required destination alignment for [`store_32`], in bytes.
pub const STORE_32_BYTES: usize = 32;

/// Copies 32 bytes from `src` to `dst` with non-temporal stores where supported.
/// Use [`fence`] before publishing the result to another thread.
///
/// Write consecutive blocks together so the CPU can combine them into full
/// cache lines. Partial lines can incur extra memory traffic.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of [`STORE_32_BYTES`] bytes, `dst` is aligned to
/// [`STORE_32_BYTES`], and they don't overlap. Every byte of `src` is initialized: on some targets
/// the bytes pass through vector values.
#[inline(always)]
pub unsafe fn store_32(dst: *mut u8, src: *const u8) {
    unsafe { imp::store_32(dst, src) }
}

/// Like [`store_line`], but exposes the source loads to the compiler so it
/// can forward a freshly generated line from registers on AArch64.
///
/// # Safety
/// As [`store_line`]. Element types without padding, as the rings require, leave no byte of a
/// line uninitialized.
#[inline(always)]
pub(crate) unsafe fn store_line_value(dst: *mut u8, src: *const u8) {
    unsafe { imp::store_line_value(dst, src) }
}

/// Orders earlier non-temporal stores before subsequent stores.
///
/// Call once per batch, before the release store that publishes it. A release
/// store alone does not order x86-64 streaming stores.
#[inline(always)]
pub fn fence() {
    imp::fence();
}

/// Copies `len` bytes using the default consumer strategy. Neither pointer
/// needs special alignment.
///
/// On x86-64 with `CLFLUSHOPT`, evicts each 64-byte source line whose last
/// byte was copied. On AArch64, issues a streaming prefetch before reading
/// each 64-byte source line. Otherwise uses a plain copy.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of `len` bytes, and they don't overlap.
#[inline(always)]
pub unsafe fn load_bytes(dst: *mut u8, src: *const u8, len: usize) {
    unsafe { imp::load_bytes(dst, src, len) }
}

/// Copies 64 bytes with ordinary loads and stores.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of [`CACHE_LINE_BYTES`] bytes, `src` is aligned
/// to [`CACHE_LINE_BYTES`], and they don't overlap. Every byte of `src` is initialized: on some
/// targets the bytes pass through vector values.
#[inline(always)]
pub unsafe fn copy_line(dst: *mut u8, src: *const u8) {
    unsafe { imp::copy_line(dst, src) }
}

/// Copies 64 bytes with non-temporal loads where supported and ordinary stores.
///
/// On x86-64, `MOVNTDQA` requires a build with SSE4.1 and only provides
/// streaming behavior on write-combining memory. On AArch64, `LDNP` does
/// not preserve address-dependency ordering. Use an acquire load before
/// reading data published by another thread.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of [`CACHE_LINE_BYTES`] bytes, `src` is aligned
/// to [`CACHE_LINE_BYTES`], and they don't overlap. Every byte of `src` is initialized: on some
/// targets the bytes pass through vector values.
#[inline(always)]
pub unsafe fn load_line_nt(dst: *mut u8, src: *const u8) {
    unsafe { imp::load_line_nt(dst, src) }
}

/// Hints that the cache line containing `p` will be read once, soon.
/// The processor may ignore the hint.
#[inline(always)]
pub fn prefetch_nt(p: *const u8) {
    imp::prefetch_nt(p);
}

/// Requests writeback and eviction of the hardware cache line containing `p`.
/// This affects the whole line, even when `p` points into its middle.
///
/// # Safety
/// [`can_flush`] must return `true` and `p` must lie on a readable mapped page.
#[inline(always)]
pub unsafe fn flush_line(p: *const u8) {
    unsafe { imp::flush_line(p) }
}

/// Returns whether this implementation supports [`flush_line`].
///
/// Checks `CLFLUSHOPT` once at runtime on x86-64. Assumes user-mode
/// `DC CIVAC` on AArch64. Returns `false` on other targets and under Miri.
#[inline]
pub fn can_flush() -> bool {
    imp::can_flush()
}

// The versions for this target.
cfg_select! {
    all(target_arch = "x86_64", not(miri)) => {
        mod x86_64;
        use x86_64 as imp;
    }
    all(target_arch = "aarch64", not(miri)) => {
        mod aarch64;
        use aarch64 as imp;
    }
    _ => {
        mod fallback;
        use fallback as imp;
    }
}
