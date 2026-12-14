use core::mem::MaybeUninit;
use core::slice;
use core::sync::atomic::{Ordering, fence};
use std::sync::Arc;

use super::shared::Shared;

pub(crate) struct Consumer<const N: usize> {
    shared: Arc<Shared<N>>,
}

impl<const N: usize> Consumer<N> {
    pub(crate) fn new(shared: Arc<Shared<N>>) -> Self {
        Self { shared }
    }

    /// Bytes published and not yet released.
    pub(crate) fn available(&self) -> u64 {
        let head = self.shared.head.0.load(Ordering::Acquire);
        let tail = self.shared.tail.0.load(Ordering::Relaxed); // Relaxed because only consumer writes this
        head - tail
    }

    /// The oldest `len` bytes of `channel`, split where the ring wraps.
    pub(crate) fn slices(
        &self,
        channel: usize,
        len: u64,
    ) -> (&[MaybeUninit<u8>], &[MaybeUninit<u8>]) {
        debug_assert!(len <= self.available());
        let ring = self.ring(channel).cast::<MaybeUninit<u8>>();
        let start = self.start();
        let first = len.min(self.capacity() - start);
        unsafe {
            (
                slice::from_raw_parts(ring.add(start as usize), first as usize),
                slice::from_raw_parts(ring, (len - first) as usize),
            )
        }
    }

    pub(crate) fn ring(&self, channel: usize) -> *const u8 {
        self.shared.rings[channel].as_ptr().cast()
    }

    /// Ring offset of the oldest byte.
    pub(crate) fn start(&self) -> u64 {
        let tail = self.shared.tail.0.load(Ordering::Relaxed);
        tail & self.shared.mask
    }

    pub(crate) fn mask(&self) -> u64 {
        self.shared.mask
    }

    pub(crate) fn capacity(&self) -> u64 {
        self.shared.capacity()
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        let abandoned = Arc::strong_count(&self.shared) < 2;
        if abandoned {
            // `strong_count` is a Relaxed load. The fence pairs it with the Release decrement in
            // the producer's drop, so the flush in that drop is visible to the reads that follow.
            fence(Ordering::Acquire);
        }
        abandoned
    }

    pub(crate) fn release(&mut self, len: u64) {
        debug_assert!(len <= self.available());
        let tail = self.shared.tail.0.load(Ordering::Relaxed); // Relaxed because only consumer writes this
        self.shared.tail.0.store(tail + len, Ordering::Release);
    }
}
