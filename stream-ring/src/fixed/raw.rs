use core::cell::UnsafeCell;
use core::mem::MaybeUninit;
use core::ptr;
use core::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::nt;
pub(crate) use crate::nt::LINE_BYTES;

#[repr(C, align(128))]
pub(crate) struct Line(pub(crate) [MaybeUninit<u8>; LINE_BYTES as usize]);

#[repr(align(128))]
pub(crate) struct CachePadded<T>(pub(crate) T);

// Positions are in bytes. Elements are a power of two no larger than a line, so every
// line boundary is an element boundary and `head` always ends on a whole element.
pub(crate) struct Shared<const N: usize> {
    pub(crate) rings: [Box<[UnsafeCell<Line>]>; N],
    pub(crate) mask: u64, // ring length in bytes - 1; the length is a power of two
    pub(crate) head: CachePadded<AtomicU64>,
    pub(crate) tail: CachePadded<AtomicU64>,
}

// SAFETY: the producer writes only past `head`, into bytes the consumer has released, and the
// consumer reads only between `tail` and `head`, so the threads never touch the same bytes.
unsafe impl<const N: usize> Sync for Shared<N> {}

pub(crate) struct Producer<const N: usize> {
    shared: Arc<Shared<N>>,
    staging: [Line; N],
    staged: u64, // nonzero only while `head` is a multiple of LINE_BYTES
}

impl<const N: usize> Producer<N> {
    /// # SAFETY
    /// Every pointer in `input` is valid for reads of `byte_len` bytes.
    pub(crate) unsafe fn push(&mut self, input: [*const u8; N], byte_len: u64) -> bool {
        let head = self.shared.head.0.load(Ordering::Relaxed);
        let tail = self.shared.tail.0.load(Ordering::Acquire);
        let capacity = self.shared.mask + 1; // bytes

        debug_assert!(head >= tail);
        let start = head + self.staged; // stream position of input[0]
        let end = start + byte_len;
        // Staged bytes count as used, so `flush` never needs room of its own.
        if end - tail > capacity {
            return false;
        }
        let mut head = head;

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
        let head = self.shared.head.0.load(Ordering::Relaxed);
        // The push that staged these bytes already made room for them.
        self.copy_to_ring(self.staged_lines(), head, self.staged);

        // Plain stores only, so the Release store orders them without a fence.
        self.shared
            .head
            .0
            .store(head + self.staged, Ordering::Release);
        self.staged = 0;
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
