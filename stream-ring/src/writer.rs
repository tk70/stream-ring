use core::hint::cold_path;
use core::ptr;

use crate::line::{LINE_BYTES, Line};
use crate::nt;
use crate::ring::RingPtr;

/// The producer side of `N` rings that advance together: the bytes written to them, and the bytes
/// staged, one line for each ring, until the line is full. Full lines go to the rings with
/// non-temporal stores.
///
/// The caller keeps the staging lines and the rings where its cache lines want them, and passes
/// them in. It checks room, and decides when the consumer gets to see `written`.
pub(crate) struct Writer {
    staged: u64,  // nonzero only while `written` is a multiple of LINE_BYTES
    written: u64, // end of the bytes in the rings
}

impl Writer {
    pub(crate) const fn new() -> Self {
        Self {
            staged: 0,
            written: 0,
        }
    }

    /// End of the bytes in the rings: what the consumer may be given.
    #[inline]
    pub(crate) fn written(&self) -> u64 {
        self.written
    }

    /// Bytes that can be written while the consumer is at `tail`, in rings of `capacity` bytes.
    /// Staged bytes count as used, so `flush_staged` never needs room of its own.
    #[inline]
    pub(crate) fn room(&self, capacity: u64, tail: u64) -> u64 {
        debug_assert!(self.written >= tail);
        let ring_room = capacity - (self.written - tail);

        // Must subtract staged capacity, in case the user fills entire ring and then issues `flush()` with stage non-empty.
        debug_assert!(ring_room >= self.staged);
        ring_room - self.staged
    }

    /// Writes `len` elements from each of `input`, and returns whether `written` moved.
    /// `before_emit` gets `written` before the first non-temporal store.
    ///
    /// # Safety
    /// Each of `input` points at `len` elements, which take at most [`room`](Self::room) bytes.
    /// `rings` are alive, and are the rings `staging` stages for.
    #[inline]
    pub(crate) unsafe fn write<T, const N: usize>(
        &mut self,
        staging: &mut [Line; N],
        rings: &[RingPtr; N],
        input: [*const T; N],
        len: usize,
        before_emit: impl FnOnce(u64),
    ) -> bool {
        let byte_len = (len * size_of::<T>()) as u64;

        if self.staged + byte_len < LINE_BYTES && self.written.is_multiple_of(LINE_BYTES) {
            // Only add to the staged line. Nothing reaches the rings.
            self.stage(staging, input, 0, len as u64);
            return false;
        }

        let written = self.written;
        self.write_slow(
            staging,
            rings,
            input.map(|p| p.cast()),
            byte_len,
            before_emit,
        );
        self.written != written
    }

    // Out of line, so `write` stays small enough to inline into the typed push.
    #[inline(never)]
    fn write_slow<const N: usize>(
        &mut self,
        staging: &mut [Line; N],
        rings: &[RingPtr; N],
        input: [*const u8; N],
        byte_len: u64,
        before_emit: impl FnOnce(u64),
    ) {
        debug_assert!(self.staged == 0 || self.staged + byte_len >= LINE_BYTES);

        let mut head = self.written;

        let start = head + self.staged; // stream position of input[0]
        let end = start + byte_len;

        // The user might have used `flush` leaving the line partially visible. Finish it with plain stores.
        let partially_visible = head % LINE_BYTES;
        if partially_visible != 0 {
            cold_path();
            let count = (LINE_BYTES - partially_visible).min(byte_len);
            copy_to_rings(rings, input, head, count);
            head += count;
        }

        before_emit(self.written);

        // If staging has started, keep staging until the line is full.
        if self.staged != 0 {
            self.stage(staging, input, 0, LINE_BYTES - self.staged);
            emit_line(rings, staged_lines(staging), 0, head);
            self.staged = 0;
            head += LINE_BYTES;
        }

        // Emit full lines with non-temporal stores directly.
        while end - head >= LINE_BYTES {
            emit_line(rings, input, head - start, head);
            head += LINE_BYTES;
        }

        // Stage what is left
        let left = end - head;
        if left != 0 {
            self.stage(staging, input, byte_len - left, left);
        }

        self.written = head;
    }

    /// `write` for one element of a power-of-two size, which never crosses a line boundary.
    /// Returns whether `written` moved.
    ///
    /// # Safety
    /// `size_of::<T>()` is a power of two, at most `LINE_BYTES`, and at most [`room`](Self::room).
    /// `rings` are alive, and are the rings `staging` stages for.
    #[inline]
    pub(crate) unsafe fn write_single<T: Copy, const N: usize>(
        &mut self,
        staging: &mut [Line; N],
        rings: &[RingPtr; N],
        value: [T; N],
        before_emit: impl FnOnce(u64),
    ) -> bool {
        let size = size_of::<T>() as u64;
        debug_assert!(size.is_power_of_two() && size <= LINE_BYTES);

        let head = self.written;
        debug_assert!((head + self.staged).is_multiple_of(size));

        // The user might have used `flush` leaving the line partially visible. Finish it with plain stores.
        let partially_visible = head % LINE_BYTES;
        if partially_visible != 0 {
            cold_path();
            debug_assert!(self.staged == 0);
            for (ring, v) in rings.iter().zip(value) {
                unsafe { ring.at(head).cast::<T>().write(v) };
            }
            self.written = head + size;
            return true;
        }

        // Stage. Read `staged` once: the compiler can't tell the writes leave it unchanged.
        let at = self.staged as usize;
        for (line, v) in staging.iter_mut().zip(value) {
            unsafe { line.0.as_mut_ptr().add(at).cast::<T>().write(v) };
        }

        self.staged += size;
        if self.staged < LINE_BYTES {
            // Nothing reaches the rings.
            return false;
        }

        before_emit(head);

        // The line is full. Emit it with non-temporal stores, which need the fence.
        emit_line(rings, staged_lines(staging), 0, head);
        self.staged = 0;
        self.written = head + LINE_BYTES;

        true
    }

    /// Writes the staged bytes to the rings with plain stores, after `written`, and returns
    /// whether there were any. The write that staged them made room for them.
    ///
    /// # Safety
    /// `rings` are alive, and are the rings `staging` stages for.
    pub(crate) unsafe fn flush_staged<const N: usize>(
        &mut self,
        staging: &[Line; N],
        rings: &[RingPtr; N],
    ) -> bool {
        if self.staged == 0 {
            return false;
        }
        copy_to_rings(rings, staged_lines(staging), self.written, self.staged);
        self.written += self.staged;
        self.staged = 0;
        true
    }

    // `src_offset` and `len` are in `T`.
    fn stage<T, const N: usize>(
        &mut self,
        staging: &mut [Line; N],
        src: [*const T; N],
        src_offset: u64,
        len: u64,
    ) {
        let bytes = len * size_of::<T>() as u64;
        debug_assert!(self.staged + bytes <= LINE_BYTES);
        let at = self.staged as usize;
        for (line, src) in staging.iter_mut().zip(src) {
            let src = src.wrapping_add(src_offset as usize);
            let dst = line.0.as_mut_ptr().wrapping_add(at).cast::<T>();
            unsafe { ptr::copy_nonoverlapping(src, dst, len as usize) };
        }
        self.staged += bytes;
    }
}

fn staged_lines<const N: usize>(staging: &[Line; N]) -> [*const u8; N] {
    core::array::from_fn(|channel| staging[channel].0.as_ptr().cast())
}

fn emit_line<const N: usize>(
    rings: &[RingPtr; N],
    src: [*const u8; N],
    src_offset: u64,
    position: u64,
) {
    debug_assert!(position.is_multiple_of(LINE_BYTES));
    for (ring, src) in rings.iter().zip(src) {
        unsafe {
            nt::store_line(
                ring.at(position),
                src.wrapping_byte_add(src_offset as usize),
            )
        };
    }
}

fn copy_to_rings<const N: usize>(
    rings: &[RingPtr; N],
    src: [*const u8; N],
    position: u64,
    len: u64,
) {
    // Whole lines never cross the end of the ring, so a copy inside one line can't wrap.
    debug_assert!(position % LINE_BYTES + len <= LINE_BYTES);
    for (ring, src) in rings.iter().zip(src) {
        unsafe { ptr::copy_nonoverlapping(src, ring.at(position), len as usize) };
    }
}
