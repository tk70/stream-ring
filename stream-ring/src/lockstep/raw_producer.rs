use core::marker::PhantomData;
use core::ptr;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::policy::Policy;
use super::shared::{LINE_BYTES, Line, Shared};
use crate::nt;

// `pub` only so `Policy` can name it; the module is private.
pub struct Producer<const N: usize, P: Policy> {
    shared: Arc<Shared<N>>,
    staging: [Line; N],
    staged: u64,  // nonzero only while `written` is a multiple of LINE_BYTES
    written: u64, // end of the bytes in the ring; `head` catches up at the next publish
    _policy: PhantomData<P>,
}

impl<const N: usize, P: Policy> Producer<N, P> {
    pub(crate) fn new(shared: Arc<Shared<N>>) -> Self {
        Self {
            shared,
            staging: [Line::UNINIT; N],
            staged: 0,
            written: 0,
            _policy: PhantomData,
        }
    }

    /// # SAFETY
    /// Every slice in `input` has at least `len` elements.
    #[inline]
    pub(crate) unsafe fn push<T>(&mut self, input: &[&[T]; N], len: usize) -> bool {
        let byte_len = (len * size_of::<T>()) as u64;

        let head = self.written;
        let tail = self.shared.tail.0.load(Ordering::Acquire);

        if byte_len > self.room(head, tail) {
            core::hint::cold_path();
            // Let the consumer drain the staged bytes. A push that fits only without them would
            // otherwise fail until the user flushes.
            self.flush();
            return false;
        }

        if self.staged + byte_len < LINE_BYTES && head.is_multiple_of(LINE_BYTES) {
            // Only add to the staged line. Nothing becomes visible, so no fence and no `head` store.
            self.stage(input.map(|s| s.as_ptr()), 0, len as u64);
        } else {
            // Full path
            self.push_slow(input.map(|s| s.as_ptr().cast()), byte_len);
        }
        true
    }

    // Out of line, so `push` stays small enough to inline into the typed push.
    #[inline(never)]
    fn push_slow(&mut self, input: [*const u8; N], byte_len: u64) {
        debug_assert!(self.staged == 0 || self.staged + byte_len >= LINE_BYTES);

        let mut head = self.written;

        let start = head + self.staged; // stream position of input[0]
        let end = start + byte_len;

        // The user might have used `flush` leaving the line partially visible. Finish it with plain stores.
        let partially_visible = head % LINE_BYTES;
        if partially_visible != 0 {
            core::hint::cold_path();
            let count = (LINE_BYTES - partially_visible).min(byte_len);
            self.copy_to_ring(input, head, count);
            head += count;
        }

        P::before_emit(self);

        // If staging has started, keep staging until the line is full.
        if self.staged != 0 {
            self.stage(input, 0, LINE_BYTES - self.staged);
            self.emit_line(self.staged_lines(), 0, head);
            self.staged = 0;
            head += LINE_BYTES;
        }

        // Emit full lines with non-temporal stores directly.
        while end - head >= LINE_BYTES {
            self.emit_line(input, head - start, head);
            head += LINE_BYTES;
        }

        // Stage what is left
        let left = end - head;
        if left != 0 {
            self.stage(input, byte_len - left, left);
        }

        self.written = head;
        P::after_push(self);
    }

    /// Optimized version for single element push, that is of power-of-2 size.
    /// Such element never crosses line boundary allowing for simpler implementation.
    ///
    /// # SAFETY
    /// `size_of::<T>()` is a power of two, at most `LINE_BYTES`.
    #[inline]
    pub(crate) unsafe fn push_single<T: Copy>(&mut self, value: [T; N]) -> bool {
        let size = size_of::<T>() as u64;
        debug_assert!(size.is_power_of_two() && size <= LINE_BYTES);

        let head = self.written;
        let tail = self.shared.tail.0.load(Ordering::Acquire);
        debug_assert!((head + self.staged).is_multiple_of(size));

        if size > self.room(head, tail) {
            core::hint::cold_path();
            self.flush();
            return false;
        }

        // The user might have used `flush` leaving the line partially visible. Finish it with plain stores.
        let partially_visible = head % LINE_BYTES;
        if partially_visible != 0 {
            core::hint::cold_path();
            debug_assert!(self.staged == 0);
            for (channel, v) in value.into_iter().enumerate() {
                unsafe { self.ring_at(channel, head).cast::<T>().write(v) };
            }
            self.written = head + size;
            P::after_push(self);
            return true;
        }

        // Stage. Read `staged` once: the compiler can't tell the writes leave it unchanged.
        let at = self.staged as usize;
        for (line, v) in self.staging.iter_mut().zip(value) {
            unsafe { line.0.as_mut_ptr().add(at).cast::<T>().write(v) };
        }

        self.staged += size;
        if self.staged < LINE_BYTES {
            // Nothing becomes visible, so no fence and no `head` store.
            return true;
        }

        P::before_emit(self);

        // The line is full. Emit it with non-temporal stores, which need the fence.
        self.emit_line(self.staged_lines(), 0, head);
        self.staged = 0;
        self.written = head + LINE_BYTES;
        P::after_push(self);

        true
    }

    // Out of line: `push` calls it and has to stay small.
    #[inline(never)]
    pub(crate) fn flush(&mut self) {
        if self.staged != 0 {
            // The push that staged these bytes already made room for them.
            self.copy_to_ring(self.staged_lines(), self.written, self.staged);
            self.written += self.staged;
            self.staged = 0;
        }
        self.publish();
    }

    // Makes everything `written` visible to the consumer.
    pub(crate) fn publish(&self) {
        // Relaxed: only the producer writes `head`.
        if self.shared.head.0.load(Ordering::Relaxed) == self.written {
            return;
        }
        // The fence orders the non-temporal stores before it, the Release store the plain ones.
        nt::fence();
        self.shared.head.0.store(self.written, Ordering::Release);
    }

    /// Bytes that can be pushed. Staged bytes count as used, so `flush` never needs room of its own.
    pub(crate) fn free(&self) -> u64 {
        let head = self.written;
        let tail = self.shared.tail.0.load(Ordering::Acquire);
        self.room(head, tail)
    }

    pub(crate) fn capacity(&self) -> u64 {
        self.shared.capacity()
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        Arc::strong_count(&self.shared) < 2
    }

    fn room(&self, head: u64, tail: u64) -> u64 {
        debug_assert!(head >= tail);
        let ring_capacity = self.capacity() - (head - tail);

        // Must subtract staged capacity, in case the user fills entire ring and then issues `flush()` with stage non-empty.
        debug_assert!(ring_capacity >= self.staged);
        ring_capacity - self.staged
    }

    fn emit_line(&self, src: [*const u8; N], src_offset: u64, ring_offset: u64) {
        debug_assert!(ring_offset.is_multiple_of(LINE_BYTES));
        for (channel, src) in src.into_iter().enumerate() {
            let dst = self.ring_at(channel, ring_offset);
            unsafe { nt::store_line(dst, src.wrapping_byte_add(src_offset as usize)) };
        }
    }

    fn copy_to_ring(&self, src: [*const u8; N], ring_offset: u64, len: u64) {
        // Whole lines never cross the end of the ring, so a copy inside one line can't wrap.
        debug_assert!(ring_offset % LINE_BYTES + len <= LINE_BYTES);
        for (channel, src) in src.into_iter().enumerate() {
            let dst = self.ring_at(channel, ring_offset);
            unsafe { ptr::copy_nonoverlapping(src, dst, len as usize) };
        }
    }

    // `src_offset` and `len` are in `T`.
    fn stage<T>(&mut self, src: [*const T; N], src_offset: u64, len: u64) {
        let bytes = len * size_of::<T>() as u64;
        debug_assert!(self.staged + bytes <= LINE_BYTES);
        let at = self.staged as usize;
        for (line, src) in self.staging.iter_mut().zip(src) {
            let src = src.wrapping_add(src_offset as usize);
            let dst = line.0.as_mut_ptr().wrapping_add(at).cast::<T>();
            unsafe { ptr::copy_nonoverlapping(src, dst, len as usize) };
        }
        self.staged += bytes;
    }

    fn staged_lines(&self) -> [*const u8; N] {
        core::array::from_fn(|channel| self.staging[channel].0.as_ptr().cast())
    }

    #[inline]
    fn ring_at(&self, channel: usize, offset: u64) -> *mut u8 {
        let ring = self.shared.rings[channel].as_ptr().cast_mut().cast::<u8>();
        ring.wrapping_add((offset & self.shared.mask) as usize)
    }
}

impl<const N: usize, P: Policy> Drop for Producer<N, P> {
    fn drop(&mut self) {
        self.flush();
    }
}
