use core::cell::UnsafeCell;
use core::marker::PhantomData;
use core::mem::MaybeUninit;
use core::slice;

use crate::line::{LINE_BYTES, Line};
use crate::nt;

/// One channel's bytes: a power-of-two number of lines, at least one. Positions in the stream map
/// to the ring modulo its length. Uninitialized until written.
pub(crate) struct Ring {
    lines: Box<[UnsafeCell<Line>]>,
    mask: u64, // length in bytes - 1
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
            mask: bytes - 1,
        }
    }

    /// Length in bytes.
    pub(crate) fn capacity(&self) -> u64 {
        self.mask + 1
    }

    pub(crate) fn mask(&self) -> u64 {
        self.mask
    }

    pub(crate) fn as_ptr(&self) -> *const u8 {
        self.lines.as_ptr().cast()
    }

    /// The byte at stream position `position`.
    #[inline]
    pub(crate) fn at(&self, position: u64) -> *mut u8 {
        let ring = self.lines.as_ptr().cast_mut().cast::<u8>();
        ring.wrapping_add((position & self.mask) as usize)
    }

    /// The `len` bytes from stream position `position`, split where the ring wraps.
    ///
    /// # Safety
    /// `len` is at most the ring's length, and nothing writes those bytes while the slices live.
    pub(crate) unsafe fn slices(
        &self,
        position: u64,
        len: u64,
    ) -> (&[MaybeUninit<u8>], &[MaybeUninit<u8>]) {
        debug_assert!(len <= self.capacity());
        let ring = self.as_ptr().cast::<MaybeUninit<u8>>();
        let start = position & self.mask;
        let first = len.min(self.capacity() - start);
        unsafe {
            (
                slice::from_raw_parts(ring.add(start as usize), first as usize),
                slice::from_raw_parts(ring, (len - first) as usize),
            )
        }
    }

    /// Writes `line` over every line with non-temporal stores. The caller fences.
    pub(crate) fn fill(&mut self, line: &Line) {
        for dst in self.lines.iter_mut() {
            // SAFETY: both are whole `Line`s, so aligned to `LINE_BYTES`, and `&mut self` rules
            // out any other access to `dst`.
            unsafe { nt::store_line(dst.get_mut().0.as_mut_ptr().cast(), line.0.as_ptr().cast()) };
        }
    }
}

/// The element of `T` at stream position `position`.
///
/// # Safety
/// The producer published those bytes, and nothing writes them meanwhile.
pub(crate) unsafe fn read_element<T: Copy>(ring: &Ring, position: u64) -> T {
    let (first, second) = unsafe { ring.slices(position, size_of::<T>() as u64) };
    // Power-of-two elements never straddle the ring end. The size check folds at compile time.
    if size_of::<T>().is_power_of_two() || second.is_empty() {
        return elements(first)[0];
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
pub(crate) unsafe fn read_into<T: Copy>(ring: &Ring, position: u64, out: &mut [T]) {
    let (first, second) = unsafe { ring.slices(position, size_of_val(out) as u64) };
    join_nt(first, second, bytes_mut(out));
}

/// Element `i` of the chunk is at `ring[(start + i) & mask]`, for `i < len`.
pub struct RawChannel<'a, T> {
    pub ring: *const T,
    pub mask: usize,
    pub start: usize,
    pub len: usize,
    _chunk: PhantomData<&'a [T]>,
}

impl<T> RawChannel<'_, T> {
    /// The `len` elements of `ring` from stream position `position`. Only for power-of-two `T`.
    pub(crate) fn new(ring: &Ring, position: u64, len: usize) -> Self {
        let size = size_of::<T>() as u64;
        debug_assert!(size.is_power_of_two());
        Self {
            ring: ring.as_ptr().cast(),
            mask: (ring.mask() / size) as usize,
            start: ((position & ring.mask()) / size) as usize,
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
