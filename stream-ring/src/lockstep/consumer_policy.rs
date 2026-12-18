use core::ptr;

use crate::nt;

/// A line of the ring: what the flushing policies flush at once, and the alignment of the lines
/// every run lies in. One cache line on Apple's cores, two elsewhere.
const LINE: usize = nt::LINE_BYTES;
/// Bytes `nt::copy_line` and `nt::load_line_nt` copy, and `nt::flush_line` evicts at least.
const CACHE_LINE: usize = nt::CACHE_LINE_BYTES;
/// Ring lines [`FlushLagged`]'s flushes trail its copy by: 512 bytes, the 8 lines of 64 the
/// research benchmark trails by.
const FLUSH_LAG: usize = 4;

/// How the consumer reads published bytes out of the rings, and what it leaves of them in its
/// caches. Chosen at compile time, like [`ProducerPolicy`](super::ProducerPolicy) for the other
/// end.
///
/// The hooks take runs: bytes of one ring that don't wrap, between the consumer's `tail` and the
/// producer's `head`. A read across the ring's end is two runs. A ring is whole lines of
/// [`nt::LINE_BYTES`], aligned to it, so every line a run touches is in the ring. Past a run's end
/// may be bytes the producer is still writing, so a hook loads, prefetches and flushes nothing
/// there: the flushing policies flush only the lines a read reaches the end of, and the line it
/// ends inside waits for the read that finishes it. That one flushes the line whole, the bytes
/// the earlier read took included, so each line is flushed once, by whichever read path gets to
/// its end.
///
/// What each read path hands the policy:
/// - `pop_entire_slice` and `pop_partial_slice` copy with [`copy`](Self::copy).
/// - `pop` and `peek` read their element with plain loads under every policy: a hint or a
///   non-temporal load for each element would cost more than it saves. `pop` then hands the
///   element to [`before_release`](Self::before_release). `peek` releases nothing, so it hands
///   over nothing.
/// - A `ReadChunk` is read in place by the user's own loads, so no policy changes how it's
///   loaded. `commit` and `commit_all` hand what they release to
///   [`before_release`](Self::before_release), where the flushing policies flush it, all three
///   alike: a flush can't interleave with loads the policy doesn't make.
///
/// The flushing policies, [`FlushLagged`] and [`FlushAfter`], evict what the
/// consumer read from every cache level with [`nt::flush_line`]. They flush whole ring lines, each
/// as its two 64-byte cache lines: on Apple's cores, whose cache lines are 128 bytes, flushing
/// half of one evicts all of it, so a copy would fetch the other half again, and at the end of a
/// read would evict bytes past it. Where the CPU can't flush ([`nt::can_flush`]: x86_64 without
/// `CLFLUSHOPT`, targets other than x86_64 and aarch64), they copy as [`Memcpy`] and flush
/// nothing.
pub trait ConsumerPolicy {
    /// Copies the run of `len` bytes at `src` to `dst`.
    ///
    /// # Safety
    /// `src..src + len` is a run of a ring, published, read after an Acquire load of `head`, and
    /// nothing writes it meanwhile. `dst` is valid for writes of `len` bytes and isn't in the ring.
    #[inline]
    unsafe fn copy(dst: *mut u8, src: *const u8, len: usize) {
        // SAFETY: the caller's.
        unsafe { ptr::copy_nonoverlapping(src, dst, len) };
    }

    /// Before the consumer releases the run of `len` bytes at `src`, which it read some other
    /// way than with [`copy`](Self::copy): popped, or in place through a `ReadChunk`. Once
    /// released, they're the producer's to overwrite.
    ///
    /// # Safety
    /// `src..src + len` is a run of a ring, published, and the consumer holds it until the
    /// release.
    #[inline]
    unsafe fn before_release(_src: *const u8, _len: usize) {}
}

/// The default: copies with [`nt::load_bytes`], the way measured best on each target to keep
/// what the consumer reads out of its caches. On aarch64, a `PRFM PLDL1STRM` before each cache
/// line's plain loads, as [`PrefetchNt`]. On x86_64, plain loads, then a `CLFLUSHOPT` of each
/// 64-byte line read to its end where the CPU has it, much as [`FlushAfter`], which flushes
/// whole ring lines. Elsewhere plain loads, as [`Memcpy`]. Pops and chunks get nothing more.
pub struct Auto;

impl ConsumerPolicy for Auto {
    #[inline]
    unsafe fn copy(dst: *mut u8, src: *const u8, len: usize) {
        // SAFETY: the caller's.
        unsafe { nt::load_bytes(dst, src, len) };
    }
}

/// Plain loads, with `copy_from_slice`'s memcpy, and nothing more: what the consumer reads
/// stays in its caches until something evicts it. The baseline the others are measured
/// against.
pub struct Memcpy;

impl ConsumerPolicy for Memcpy {}

/// Each cache line of a copy: [`nt::prefetch_nt`] of it, then its plain loads right after. The
/// hint says the line is read once, so the CPU can fetch it with little pollution of the
/// caches. On aarch64 `PRFM PLDL1STRM`, which on Apple's M4 made the producer on another core
/// about a fifth faster. On x86_64 `PREFETCHNTA`, which measured no different from plain loads.
/// Nothing elsewhere.
pub struct PrefetchNt;

impl ConsumerPolicy for PrefetchNt {
    #[inline]
    unsafe fn copy(dst: *mut u8, src: *const u8, len: usize) {
        // SAFETY: the caller's.
        unsafe { copy_run::<Prefetched>(dst, src, len, |_| {}) };
    }
}

/// Each whole cache line of a copy: non-temporal loads with [`nt::load_line_nt`], then plain
/// stores. The pieces of lines at a run's ends take plain loads, since a whole line there would
/// reach past the run. On aarch64 `LDNP`, which on Apple's M4 measured no different from plain
/// loads. On x86_64 `MOVNTDQA` in builds with SSE4.1, which on ordinary memory loads as a plain
/// load does, else plain loads. Plain loads elsewhere. `LDNP` needs the Acquire load of `head`
/// that every read follows.
pub struct NtLoad;

impl ConsumerPolicy for NtLoad {
    #[inline]
    unsafe fn copy(dst: *mut u8, src: *const u8, len: usize) {
        // SAFETY: the caller's.
        unsafe { copy_run::<NonTemporal>(dst, src, len, |_| {}) };
    }
}

/// Plain loads, with the flushes trailing the copy by 4 ring lines, 512 bytes, as far as the
/// research benchmark's 8 cache lines: each flush comes well after its line's loads, not right on
/// them. The lines left when the copy ends are flushed after it. A flushing policy, as
/// [`ConsumerPolicy`] describes.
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

/// Plain loads of the whole run, then a flush of every ring line it read to its end. A flushing
/// policy, as [`ConsumerPolicy`] describes.
pub struct FlushAfter;

impl ConsumerPolicy for FlushAfter {
    #[inline]
    unsafe fn copy(dst: *mut u8, src: *const u8, len: usize) {
        if !nt::can_flush() {
            // SAFETY: the caller's.
            return unsafe { Memcpy::copy(dst, src, len) };
        }
        // SAFETY: the caller's, and the line `src` is in is the run's first.
        unsafe {
            copy_run::<Plain>(dst, src, len, |_| {});
            flush_ring_lines(line_start(src), src.wrapping_add(len));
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
        prefetch(src);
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

/// Copies the run of `len` bytes at `src` to `dst` with `L`'s loads, in pieces that don't cross a
/// cache line: the bytes before `src`'s first line boundary, whole lines, then the rest. Right
/// after the piece that reads a ring line to its end, hands the line's start to `read_to_end`.
///
/// The pieces follow `src`'s lines, not 64-byte steps from `src`, as `nt::load_bytes` does on
/// aarch64: each hint comes before any load of its line, and only whole lines take whole-line
/// loads.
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

/// What the flushing policies do before releasing a run they didn't copy: flush every ring line
/// it reaches the end of.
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
        flush(line);
        flush(line.wrapping_add(CACHE_LINE));
    }
}

/// The start of the ring line holding `p`.
#[inline(always)]
fn line_start(p: *const u8) -> *const u8 {
    p.map_addr(|a| a & !(LINE - 1))
}

// Every hint and flush the policies issue goes through these two, so the tests can see where.

#[inline(always)]
fn prefetch(p: *const u8) {
    #[cfg(test)]
    tests::issued(tests::Op::Prefetch, p);
    nt::prefetch_nt(p);
}

/// # Safety
/// As [`nt::flush_line`].
#[inline(always)]
unsafe fn flush(p: *const u8) {
    #[cfg(test)]
    tests::issued(tests::Op::Flush, p);
    // SAFETY: the caller's.
    unsafe { nt::flush_line(p) };
}

#[cfg(test)]
mod tests;
