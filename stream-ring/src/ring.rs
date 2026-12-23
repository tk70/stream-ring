use core::cell::UnsafeCell;
use core::marker::PhantomData;
use core::mem::MaybeUninit;
use core::slice;

use crate::line::{LINE_BYTES, Line, line_of, tiles_line};
use crate::nt;

/// One channel's bytes: a power-of-two number of lines, at least one. Positions in the stream map
/// to the ring modulo its length. Uninitialized until written.
pub(crate) struct Ring {
    lines: Box<[UnsafeCell<Line>]>,
}

impl Ring {
    /// Rounds `bytes` up to a power of two, at least one line.
    pub(crate) fn new(bytes: u64) -> Self {
        let bytes = bytes
            .checked_next_power_of_two()
            .expect("capacity overflow")
            .max(LINE_BYTES);
        let lines = usize::try_from(bytes / LINE_BYTES).expect("capacity overflow");
        Self {
            // A line is `MaybeUninit` bytes, so an uninitialized one is valid.
            lines: unsafe { Box::new_uninit_slice(lines).assume_init() },
        }
    }

    /// Caches the allocation address and wrap mask for an endpoint.
    pub(crate) fn ptr(&self) -> RingPtr {
        RingPtr {
            base: self.lines.as_ptr().cast_mut().cast(),
            mask: self.lines.len() as u64 * LINE_BYTES - 1,
        }
    }

    /// Writes `value` to every slot with non-temporal stores. Only for power-of-two `T`. The
    /// caller fences.
    pub(crate) fn fill<T: Copy>(&mut self, value: T) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        // What repeats along the ring: a line of elements, or one element of several lines.
        let line;
        let (pattern, pattern_lines) = if const { tiles_line::<T>() } {
            line = line_of(value);
            (line.0.as_ptr().cast::<u8>(), 1)
        } else {
            let lines = size_of::<T>() / LINE_BYTES as usize;
            ((&raw const value).cast::<u8>(), lines)
        };
        for (i, dst) in self.lines.iter_mut().enumerate() {
            let src = pattern.wrapping_add(i % pattern_lines * LINE_BYTES as usize);
            // SAFETY: a whole line of the pattern, initialized since `T` has no padding. `dst` is
            // a `Line`, so aligned to `LINE_BYTES`, and `&mut self` rules out other access to it.
            unsafe { nt::store_line(dst.get_mut().0.as_mut_ptr().cast(), src) };
        }
    }
}

/// Each endpoint keeps the base and wrap mask next to its local cursors to avoid
/// dereferencing shared state on every access. The endpoint must keep the ring alive.
#[derive(Clone, Copy)]
pub(crate) struct RingPtr {
    base: *mut u8, // derived from the ring's `UnsafeCell`s, so writes through it are allowed
    mask: u64,     // length in bytes - 1
}

// SAFETY: an address and a mask. What may be done through them is up to the end that holds them,
// which follows the ring's protocol on whatever thread it runs.
unsafe impl Send for RingPtr {}
unsafe impl Sync for RingPtr {}

impl RingPtr {
    /// Length in bytes.
    #[inline]
    pub(crate) fn capacity(&self) -> u64 {
        self.mask + 1
    }

    /// The byte at stream position `position`.
    #[inline]
    pub(crate) fn at(&self, position: u64) -> *mut u8 {
        self.base.wrapping_add((position & self.mask) as usize)
    }

    /// The `len` bytes from stream position `position`, split where the ring wraps.
    ///
    /// # Safety
    /// The ring is alive, `len` is at most its length, and nothing writes those bytes while the
    /// slices live.
    pub(crate) unsafe fn slices(
        &self,
        position: u64,
        len: u64,
    ) -> (&[MaybeUninit<u8>], &[MaybeUninit<u8>]) {
        debug_assert!(len <= self.capacity());
        let ring = self.base.cast_const().cast::<MaybeUninit<u8>>();
        let start = position & self.mask;
        let first = len.min(self.capacity() - start);
        unsafe {
            (
                slice::from_raw_parts(ring.add(start as usize), first as usize),
                slice::from_raw_parts(ring, (len - first) as usize),
            )
        }
    }

    /// Splits a byte range at wraparound. Keep allocation-wide pointer provenance:
    /// a policy may flush the line starting just before the first byte of a run.
    #[inline]
    pub(crate) fn runs(&self, position: u64, len: u64) -> [(*const u8, usize); 2] {
        debug_assert!(len <= self.capacity());
        let start = position & self.mask;
        let first = len.min(self.capacity() - start);
        [
            (self.base.wrapping_add(start as usize), first as usize),
            (self.base, (len - first) as usize),
        ]
    }
}

/// The element of `T` at stream position `position`.
///
/// # Safety
/// The producer published those bytes, and nothing writes them meanwhile.
#[inline]
pub(crate) unsafe fn read_element<T: Copy>(ring: &RingPtr, position: u64) -> T {
    // Power-of-two elements sit at multiples of their size, so they never straddle the ring end,
    // and are aligned. The size check folds at compile time.
    if size_of::<T>().is_power_of_two() {
        return unsafe { ring.at(position).cast::<T>().read() };
    }
    let (first, second) = unsafe { ring.slices(position, size_of::<T>() as u64) };
    if second.is_empty() {
        return unsafe { first.as_ptr().cast::<T>().read() };
    }
    let mut value = MaybeUninit::uninit();
    join(first, second, bytes_mut(slice::from_mut(&mut value)));
    unsafe { value.assume_init() }
}

/// Copies the elements from stream position `position` into `out`, keeping the ring out of the
/// cache as far as the target allows.
///
/// # Safety
/// The producer published those bytes, and an Acquire load of its cursor came before this call.
/// Nothing writes them meanwhile.
pub(crate) unsafe fn read_into<T: Copy>(ring: &RingPtr, position: u64, out: &mut [T]) {
    let (first, second) = unsafe { ring.slices(position, size_of_val(out) as u64) };
    join_nt(first, second, bytes_mut(out));
}

/// A chunk's position in one channel, in elements rather than bytes.
///
/// For `i < len`, element `i` is at `ring.add((start + i) & mask)`.
/// Read only those elements while the chunk is borrowed. The producer may
/// write elsewhere in the allocation, even if `new_prefaulted` initialized
/// every slot. Initialization alone does not permit a shared slice over the
/// entire ring.
pub struct RawChannel<'a, T> {
    /// Base of the channel allocation, not necessarily the start of the chunk.
    pub ring: *const T,
    /// Channel capacity minus one. Apply after adding an offset to `start`.
    pub mask: usize,
    /// Index of the first element in the chunk.
    pub start: usize,
    /// Number of elements in the chunk, including any that wrap.
    pub len: usize,
    _chunk: PhantomData<&'a [T]>,
}

impl<T> RawChannel<'_, T> {
    /// The `len` elements of `ring` from stream position `position`. Only for power-of-two `T`.
    pub(crate) fn new(ring: &RingPtr, position: u64, len: usize) -> Self {
        let size = size_of::<T>() as u64;
        debug_assert!(size.is_power_of_two());
        Self {
            ring: ring.base.cast_const().cast(),
            mask: (ring.mask / size) as usize,
            start: ((position & ring.mask) / size) as usize,
            len,
            _chunk: PhantomData,
        }
    }
}

// Only for ring bytes the producer published: whole, aligned elements.
pub(crate) fn elements<T>(bytes: &[MaybeUninit<u8>]) -> &[T] {
    unsafe { slice::from_raw_parts(bytes.as_ptr().cast(), bytes.len() / size_of::<T>()) }
}

// Only for writing ring bytes the producer published: whole elements.
fn bytes_mut<T>(elements: &mut [T]) -> &mut [MaybeUninit<u8>] {
    unsafe { slice::from_raw_parts_mut(elements.as_mut_ptr().cast(), size_of_val(elements)) }
}

fn join(first: &[MaybeUninit<u8>], second: &[MaybeUninit<u8>], out: &mut [MaybeUninit<u8>]) {
    let (out_first, out_second) = out.split_at_mut(first.len());
    out_first.copy_from_slice(first);
    out_second.copy_from_slice(second);
}

// `join` reading the ring with `nt::load_bytes`: the consumer reads these bytes once, so they
// shouldn't push its own data out of the cache. Only after an Acquire load of `head`.
fn join_nt(first: &[MaybeUninit<u8>], second: &[MaybeUninit<u8>], out: &mut [MaybeUninit<u8>]) {
    let (out_first, out_second) = out.split_at_mut(first.len());
    assert_eq!(out_second.len(), second.len());
    // SAFETY: each source has the length of its destination, and the ring never overlaps `out`.
    unsafe {
        nt::load_bytes(
            out_first.as_mut_ptr().cast(),
            first.as_ptr().cast(),
            first.len(),
        );
        nt::load_bytes(
            out_second.as_mut_ptr().cast(),
            second.as_ptr().cast(),
            second.len(),
        );
    }
}
