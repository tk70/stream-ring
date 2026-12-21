//! Non-temporal and cache-control primitives: the ones stream-ring streams with, and a few more to
//! build other ways to stream from.
//!
//! Each has an x86_64 and an aarch64 version, and a plain one for other targets and Miri:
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
//!
//! The copies store to their destination with plain stores, so what they copy stays cached.

/// Bytes [`store_line`] writes, and the alignment its destination needs: two 64-byte cache lines,
/// or one of Apple's 128-byte lines.
pub const LINE_BYTES: usize = 128;

/// Bytes [`copy_line`] and [`load_line_nt`] copy, and the alignment their source needs: a cache
/// line on x86_64 and most aarch64 cores. Apple's cores have 128-byte lines, so there a
/// [`flush_line`] every `CACHE_LINE_BYTES` evicts each line twice.
pub const CACHE_LINE_BYTES: usize = 64;

// The x86_64 and aarch64 versions move exactly these.
const _: () = assert!(LINE_BYTES == 128 && CACHE_LINE_BYTES == 64);

/// Writes the [`LINE_BYTES`] at `src` to `dst` with non-temporal stores, which go to memory
/// without filling the caches.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of [`LINE_BYTES`] bytes, `dst` is aligned to
/// [`LINE_BYTES`], and they don't overlap. Every byte of `src` is initialized: on some targets the
/// bytes pass through vector values.
#[inline(always)]
pub unsafe fn store_line(dst: *mut u8, src: *const u8) {
    unsafe { imp::store_line(dst, src) }
}

/// Bytes [`store_32`] writes, and the alignment its destination needs.
pub const STORE_32_BYTES: usize = 32;

/// Writes the [`STORE_32_BYTES`] at `src` to `dst` with non-temporal stores: a piece of a line,
/// for copies whose runs don't start or end on line boundaries.
///
/// The stores go to memory whole only for lines written whole, and soon: a run of `store_32`s to
/// consecutive addresses, with nothing else stored in between, writes whole every line it covers
/// but the first and last. Interleaving runs to several places, or leaving a line part written,
/// can cost a partial write to memory, or a read of the line, which is what non-temporal stores
/// are there to avoid.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of [`STORE_32_BYTES`] bytes, `dst` is aligned to
/// [`STORE_32_BYTES`], and they don't overlap. Every byte of `src` is initialized: on some targets
/// the bytes pass through vector values.
#[inline(always)]
pub unsafe fn store_32(dst: *mut u8, src: *const u8) {
    unsafe { imp::store_32(dst, src) }
}

/// [`store_line`] for a line the caller has just put together, in a local the compiler can keep in
/// registers: the stores take their values from Rust loads it can forward, rather than from loads
/// in the asm, which force the line through memory. The same stores as [`store_line`].
///
/// # Safety
/// As [`store_line`]. Element types without padding, as the rings require, leave no byte of a
/// line uninitialized.
#[inline(always)]
pub(crate) unsafe fn store_line_value(dst: *mut u8, src: *const u8) {
    unsafe { imp::store_line_value(dst, src) }
}

/// Orders the non-temporal stores before it before the stores after it: call it between
/// [`store_line`]s or [`store_32`]s and the Release store that publishes them. x86_64's
/// non-temporal stores are weakly ordered, so a Release store alone doesn't order them.
#[inline(always)]
pub fn fence() {
    imp::fence();
}

/// Copies `len` bytes from `src` to `dst` the way stream-ring's consumer reads the ring, keeping
/// what it reads out of the caches as far as the target allows.
///
/// On x86_64, memcpy, and with `CLFLUSHOPT` (see [`can_flush`]) each line the copy reads to its
/// end is evicted once the copy is done. A line the copy ends inside stays, for the copy that
/// reads the rest of it. On aarch64, plain loads, each [`CACHE_LINE_BYTES`] line of `src`, aligned
/// or not, right after a `PRFM PLDL1STRM` of it, which hints the line is read once. No hint
/// reaches past the bytes copied.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of `len` bytes, and they don't overlap.
#[inline(always)]
pub unsafe fn load_bytes(dst: *mut u8, src: *const u8, len: usize) {
    unsafe { imp::load_bytes(dst, src, len) }
}

/// Copies the [`CACHE_LINE_BYTES`] at `src` to `dst` with plain loads and stores.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of [`CACHE_LINE_BYTES`] bytes, `src` is aligned
/// to [`CACHE_LINE_BYTES`], and they don't overlap. Every byte of `src` is initialized: on some
/// targets the bytes pass through vector values.
#[inline(always)]
pub unsafe fn copy_line(dst: *mut u8, src: *const u8) {
    unsafe { imp::copy_line(dst, src) }
}

/// Copies the [`CACHE_LINE_BYTES`] at `src` to `dst` with non-temporal loads and plain stores.
///
/// x86_64's `MOVNTDQA` needs SSE4.1 enabled in the build, else the loads are plain, and on
/// ordinary write-back memory it loads as a plain load does: it differs only on write-combining
/// memory. aarch64's `LDNP` drops the ordering an address dependency gives: an Acquire load must
/// order these reads after the store that published `src`.
///
/// # Safety
/// `src` is valid for reads and `dst` for writes of [`CACHE_LINE_BYTES`] bytes, `src` is aligned
/// to [`CACHE_LINE_BYTES`], and they don't overlap. Every byte of `src` is initialized: on some
/// targets the bytes pass through vector values.
#[inline(always)]
pub unsafe fn load_line_nt(dst: *mut u8, src: *const u8) {
    unsafe { imp::load_line_nt(dst, src) }
}

/// Hints that the line holding `p` will be read soon and not again, so the CPU can fetch it with
/// little pollution of the caches. Only a hint: `p` may be any address, since a prefetch never
/// faults.
#[inline(always)]
pub fn prefetch_nt(p: *const u8) {
    imp::prefetch_nt(p);
}

/// Evicts the cache line holding `p` from every cache level, writing it back first if it's dirty:
/// no data is lost.
///
/// # Safety
/// [`can_flush`] returned true, and `p` is on a page mapped readable: any address in the same
/// 64-byte line as a byte of a live allocation is.
#[inline(always)]
pub unsafe fn flush_line(p: *const u8) {
    unsafe { imp::flush_line(p) }
}

/// Whether [`flush_line`] can run here: on x86_64 if the CPU has `CLFLUSHOPT`, which Intel's
/// cores have since Skylake and AMD's since Zen, checked on the first call; always on aarch64,
/// where Linux and macOS let user code run `DC CIVAC`; never elsewhere.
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
