use core::ptr;

use crate::nt;

/// Evict in 128-byte units so we never evict half-read 128-byte hardware lines.
const LINE: usize = nt::LINE_BYTES;
/// Width of a single copy and stride between cache maintenance instructions.
const CACHE_LINE: usize = nt::CACHE_LINE_BYTES;
/// Match the research benchmark's 512-byte lag.
const FLUSH_LAG: usize = 4;

/// Selects how a [`Consumer`](super::Consumer) copies data and manages cache residency.
///
/// ```
/// use stream_ring::lockstep::{Memcpy, StreamRing};
///
/// let (producer, consumer) = StreamRing::<u32, 2, Memcpy>::new(1024);
/// ```
///
/// | Operation | Policy hook |
/// |---|---|
/// | Slice pop | [`copy`](Self::copy) only |
/// | `pop` | Ordinary loads, then [`before_release`](Self::before_release) |
/// | Chunk commit | `before_release` on the committed prefix, even if unread |
/// | `peek` or borrowing a chunk | None |
///
/// Each hook handles one contiguous byte range in one channel. A read that
/// wraps passes two ranges. The allocation starts and ends on 128-byte
/// boundaries, but a range can start or end anywhere within a line.
///
/// [`FlushAfter`] and [`FlushLagged`] evict a line only when the range reaches
/// its end. Both fall back to [`Memcpy`] when [`nt::can_flush`] is false.
pub trait ConsumerPolicy {
    /// Copies exactly `len` bytes from `src` to `dst`. Defaults to a plain copy.
    /// Implementations must preserve the bytes and keep accesses within the
    /// supplied ranges. The producer may be writing beyond `src + len`.
    ///
    /// # Safety
    /// `src` points to `len` published bytes protected from writes for this call.
    /// An acquire load of the producer's head must precede the read. `dst`
    /// must be writable for `len` bytes and outside the ring.
    #[inline]
    unsafe fn copy(dst: *mut u8, src: *const u8, len: usize) {
        // SAFETY: the caller's.
        unsafe { ptr::copy_nonoverlapping(src, dst, len) };
    }

    /// Runs before a pop or chunk commit returns space to the producer.
    /// Defaults to no action. Slice pops use [`copy`](Self::copy) instead.
    ///
    /// # Safety
    /// `src` points to `len` contiguous, published bytes in one channel.
    /// The consumer must retain them for the duration of this call.
    #[inline]
    unsafe fn before_release(_src: *const u8, _len: usize) {}
}

/// Default slice copy via [`nt::load_bytes`]: streaming prefetch on AArch64,
/// post-copy eviction on x86-64 with `CLFLUSHOPT`, plain copies elsewhere.
/// Single-element pops and chunk commits perform no cache maintenance.
pub struct Auto;

impl ConsumerPolicy for Auto {
    #[inline]
    unsafe fn copy(dst: *mut u8, src: *const u8, len: usize) {
        // SAFETY: the caller's.
        unsafe { nt::load_bytes(dst, src, len) };
    }
}

/// Plain memory copies without explicit prefetch or eviction.
pub struct Memcpy;

impl ConsumerPolicy for Memcpy {}

/// Issues a [streaming prefetch](nt::prefetch_nt) before copying each
/// 64-byte source line with ordinary loads, including partial lines.
pub struct PrefetchNt;

impl ConsumerPolicy for PrefetchNt {
    #[inline]
    unsafe fn copy(dst: *mut u8, src: *const u8, len: usize) {
        // SAFETY: the caller's.
        unsafe { copy_run::<Prefetched>(dst, src, len, |_| {}) };
    }
}

/// Uses [`nt::load_line_nt`] for aligned 64-byte blocks and ordinary loads
/// for partial blocks. On x86-64, `MOVNTDQA` on normal write-back memory
/// behaves like an ordinary load.
pub struct NtLoad;

impl ConsumerPolicy for NtLoad {
    #[inline]
    unsafe fn copy(dst: *mut u8, src: *const u8, len: usize) {
        // SAFETY: the caller's.
        unsafe { copy_run::<NonTemporal>(dst, src, len, |_| {}) };
    }
}

/// Evicts source lines 512 bytes behind the copy, then evicts any remaining
/// completed lines. For single pops and chunk commits, behaves like [`FlushAfter`].
pub struct FlushLagged;

impl ConsumerPolicy for FlushLagged {
    #[inline]
    unsafe fn copy(dst: *mut u8, src: *const u8, len: usize) {
        if !nt::can_flush() {
            // SAFETY: the caller's.
            return unsafe { Memcpy::copy(dst, src, len) };
        }
        // The oldest ring line read to its end and not flushed yet. Lines are read to the end in
        // order from this one.
        let mut next = line_start(src);
        // SAFETY: the caller's. `copy_run` hands over only ring lines it read to the end, so
        // `next` trails them, and the lines left end inside the run.
        unsafe {
            copy_run::<Plain>(dst, src, len, |line| {
                if line.addr() - next.addr() >= FLUSH_LAG * LINE {
                    flush_ring_line(next);
                    next = next.wrapping_add(LINE);
                }
            });
            flush_ring_lines(next, src.wrapping_add(len));
        }
    }

    #[inline]
    unsafe fn before_release(src: *const u8, len: usize) {
        // SAFETY: the caller's.
        unsafe { flush_read(src, len) };
    }
}

/// Copies each contiguous range with [`Memcpy`], then evicts completed
/// 128-byte source lines. Also evicts completed lines on pop and chunk commit.
pub struct FlushAfter;

impl ConsumerPolicy for FlushAfter {
    #[inline]
    unsafe fn copy(dst: *mut u8, src: *const u8, len: usize) {
        // SAFETY: the caller's.
        unsafe {
            ptr::copy_nonoverlapping(src, dst, len);
            flush_read(src, len);
        }
    }

    #[inline]
    unsafe fn before_release(src: *const u8, len: usize) {
        // SAFETY: the caller's.
        unsafe { flush_read(src, len) };
    }
}

/// How a policy loads the whole cache lines of a copy. The pieces of lines at a run's ends take
/// plain loads whatever the policy: a whole-line load there would reach past the run.
trait Loads {
    /// Before the loads of each piece, at `src`.
    #[inline(always)]
    fn before(_src: *const u8) {}

    /// Copies the cache line at `src` to `dst`.
    ///
    /// # Safety
    /// As [`nt::copy_line`].
    #[inline(always)]
    unsafe fn line(dst: *mut u8, src: *const u8) {
        // SAFETY: the caller's.
        unsafe { nt::copy_line(dst, src) };
    }
}

/// Plain loads.
struct Plain;

impl Loads for Plain {}

/// Plain loads, each piece after a non-temporal prefetch of its line.
struct Prefetched;

impl Loads for Prefetched {
    #[inline(always)]
    fn before(src: *const u8) {
        nt::prefetch_nt(src);
    }
}

/// Non-temporal loads of whole lines.
struct NonTemporal;

impl Loads for NonTemporal {
    #[inline(always)]
    unsafe fn line(dst: *mut u8, src: *const u8) {
        // SAFETY: the caller's.
        unsafe { nt::load_line_nt(dst, src) };
    }
}

/// Splits the copy at aligned source boundaries so each prefetch precedes
/// the first load from its line. Reports each completed 128-byte ring line.
///
/// # Safety
/// As [`ConsumerPolicy::copy`].
#[inline(always)]
unsafe fn copy_run<L: Loads>(
    mut dst: *mut u8,
    mut src: *const u8,
    mut len: usize,
    mut read_to_end: impl FnMut(*const u8),
) {
    // Bytes before `src`'s first cache line boundary, or all of them if the run ends first.
    let head = (src.addr().wrapping_neg() % CACHE_LINE).min(len);
    if head > 0 {
        L::before(src);
        // SAFETY: the first `head` bytes of the run, and of `dst`.
        unsafe {
            ptr::copy_nonoverlapping(src, dst, head);
            (dst, src) = (dst.add(head), src.add(head));
        }
        len -= head;
        // Ends a ring line only if it reached a cache line boundary.
        if src.addr().is_multiple_of(LINE) {
            read_to_end(src.wrapping_sub(LINE));
        }
    }
    // `src` is on a cache line boundary now, or nothing is left.
    for _ in 0..len / CACHE_LINE {
        L::before(src);
        // SAFETY: a whole cache line of the run, aligned, and as many bytes of `dst`.
        unsafe {
            L::line(dst, src);
            (dst, src) = (dst.add(CACHE_LINE), src.add(CACHE_LINE));
        }
        if src.addr().is_multiple_of(LINE) {
            read_to_end(src.wrapping_sub(LINE));
        }
    }
    // Ends inside a cache line, so it ends no ring line.
    let tail = len % CACHE_LINE;
    if tail > 0 {
        L::before(src);
        // SAFETY: the rest of the run, and of `dst`.
        unsafe { ptr::copy_nonoverlapping(src, dst, tail) };
    }
}

/// Evicts completed ring lines when cache maintenance is available.
///
/// # Safety
/// `src..src + len` is a run of a ring.
#[inline(always)]
unsafe fn flush_read(src: *const u8, len: usize) {
    if nt::can_flush() {
        // SAFETY: `can_flush` is true, and the line `src` is in is the run's first.
        unsafe { flush_ring_lines(line_start(src), src.wrapping_add(len)) };
    }
}

/// Flushes the ring lines from `line` on that end by `end`.
///
/// # Safety
/// `nt::can_flush()`, `line` starts a ring line, and `end` is in the same ring or one past it.
#[inline(always)]
unsafe fn flush_ring_lines(mut line: *const u8, end: *const u8) {
    while line.addr() + LINE <= end.addr() {
        // SAFETY: the caller's. The line ends by `end`, so it's in the ring.
        unsafe { flush_ring_line(line) };
        line = line.wrapping_add(LINE);
    }
}

/// Evicts the ring line at `line` from every cache level: its two 64-byte cache lines, which on
/// Apple's 128-byte lines is the one line twice.
///
/// # Safety
/// `nt::can_flush()`, and `line` starts a ring line.
#[inline(always)]
unsafe fn flush_ring_line(line: *const u8) {
    // SAFETY: the caller checked `can_flush`. Both are in the ring line, so in the ring's
    // allocation.
    unsafe {
        nt::flush_line(line);
        nt::flush_line(line.wrapping_add(CACHE_LINE));
    }
}

/// The start of the ring line holding `p`.
#[inline(always)]
fn line_start(p: *const u8) -> *const u8 {
    p.map_addr(|a| a & !(LINE - 1))
}
