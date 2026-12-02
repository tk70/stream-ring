use core::ptr;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::shared::{LINE_BYTES, Line, Shared};
use crate::nt;

pub(crate) struct Producer<const N: usize> {
    shared: Arc<Shared<N>>,
    staging: [Line; N],
    staged: u64, // nonzero only while `head` is a multiple of LINE_BYTES
}

impl<const N: usize> Producer<N> {
    pub(crate) fn new(shared: Arc<Shared<N>>) -> Self {
        Self {
            shared,
            staging: [Line::UNINIT; N],
            staged: 0,
        }
    }

    /// # SAFETY
    /// Every pointer in `input` is valid for reads of `byte_len` bytes.
    pub(crate) unsafe fn push(&mut self, input: [*const u8; N], byte_len: u64) -> bool {
        if byte_len > self.free() {
            // Let the consumer drain the staged bytes. A push that fits only without them would
            // otherwise fail until the user flushes.
            self.flush();
            return false;
        }
        let mut head = self.head();
        let start = head + self.staged; // stream position of input[0]
        let end = start + byte_len;

        // The user might have used `flush` leaving the tile partially visible. Finish it with plain stores.
        let partially_visible = head % LINE_BYTES;
        if partially_visible != 0 {
            let count = (LINE_BYTES - partially_visible).min(byte_len);
            self.copy_to_ring(input, head, count);
            head += count;
        }

        // Top staging up to a full line and emit it, if this push reaches the line's end.
        // Otherwise the final `stage` below appends the whole push.
        if self.staged != 0 && end - head >= LINE_BYTES {
            self.stage(input, 0, LINE_BYTES - self.staged);
            self.emit_tile(self.staged_lines(), 0, head);
            self.staged = 0;
            head += LINE_BYTES;
        }

        // Emit tiles with non-temporal stores directly. Nothing is staged here.
        while end - head >= LINE_BYTES {
            self.emit_tile(input, head - start, head);
            head += LINE_BYTES;
        }

        // Stage what is left
        let left = end - head - self.staged;
        if left != 0 {
            self.stage(input, byte_len - left, left);
        }

        nt::fence();

        self.shared.head.0.store(head, Ordering::Release);

        true
    }

    pub(crate) fn flush(&mut self) {
        if self.staged == 0 {
            return;
        }
        let head = self.head();
        // The push that staged these bytes already made room for them.
        self.copy_to_ring(self.staged_lines(), head, self.staged);

        // Plain stores only, so the Release store orders them without a fence.
        self.shared
            .head
            .0
            .store(head + self.staged, Ordering::Release);
        self.staged = 0;
    }

    /// Bytes that can be pushed. Staged bytes count as used, so `flush` never needs room of its own.
    pub(crate) fn free(&self) -> u64 {
        let tail = self.shared.tail.0.load(Ordering::Acquire);
        self.capacity() - (self.head() + self.staged - tail)
    }

    pub(crate) fn capacity(&self) -> u64 {
        self.shared.capacity()
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        Arc::strong_count(&self.shared) < 2
    }

    // Only the producer writes `head`, so a Relaxed load sees its own last store.
    fn head(&self) -> u64 {
        self.shared.head.0.load(Ordering::Relaxed)
    }

    fn emit_tile(&self, src: [*const u8; N], src_offset: u64, ring_offset: u64) {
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

    fn stage(&mut self, src: [*const u8; N], src_offset: u64, len: u64) {
        debug_assert!(self.staged + len <= LINE_BYTES);
        let at = self.staged as usize;
        for (line, src) in self.staging.iter_mut().zip(src) {
            let src = src.wrapping_byte_add(src_offset as usize);
            let dst = line.0.as_mut_ptr().cast::<u8>().wrapping_add(at);
            unsafe { ptr::copy_nonoverlapping(src, dst, len as usize) };
        }
        self.staged += len;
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

impl<const N: usize> Drop for Producer<N> {
    fn drop(&mut self) {
        self.flush();
    }
}
