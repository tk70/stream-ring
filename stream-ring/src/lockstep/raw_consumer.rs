use core::hint::cold_path;
use core::marker::PhantomData;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::consumer_policy::ConsumerPolicy;
use super::shared::Shared;
use crate::abandoned;
use crate::ring::RingPtr;

// The consumer owns the tail. Its cached head is a lower bound on the
// producer's published position. Both count bytes per channel.
pub(crate) struct Consumer<const N: usize, C: ConsumerPolicy> {
    head: u64, // the producer's, as last loaded with Acquire: the bytes before it are readable
    tail: u64, // stream position of the oldest byte, as last stored
    rings: [RingPtr; N],
    shared: Arc<Shared<N>>,
    _policy: PhantomData<C>,
}

impl<const N: usize, C: ConsumerPolicy> Consumer<N, C> {
    pub(crate) fn new(shared: Arc<Shared<N>>) -> Self {
        Self {
            head: 0,
            tail: 0,
            rings: shared.ring_ptrs(),
            shared,
            _policy: PhantomData,
        }
    }

    /// Bytes published and not yet released, after loading the head.
    pub(crate) fn refresh(&mut self) -> u64 {
        self.head = self.shared.head.0.load(Ordering::Acquire);
        self.head - self.tail
    }

    /// Refreshes the head only when the cached range is shorter than `wanted`.
    /// The acquire load that supplied the head orders reads of the range.
    #[inline]
    pub(crate) fn available(&mut self, wanted: u64) -> u64 {
        if self.head - self.tail < wanted {
            cold_path();
            self.head = self.shared.head.0.load(Ordering::Acquire);
        }
        self.head - self.tail
    }

    /// Stream position of the oldest byte.
    #[inline]
    pub(crate) fn tail(&self) -> u64 {
        self.tail
    }

    /// Valid while `self` lives.
    pub(crate) fn ring(&self, channel: usize) -> &RingPtr {
        &self.rings[channel]
    }

    pub(crate) fn capacity(&self) -> u64 {
        self.rings[0].capacity()
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        abandoned::by_producer(&self.shared)
    }

    /// Copies from the tail using one policy call per contiguous range.
    /// The caller releases all channels together after the last copy.
    ///
    /// # Safety
    /// The bytes are published: `out` takes at most [`available`](Self::available) bytes.
    #[inline]
    pub(crate) unsafe fn copy<T: Copy>(&self, channel: usize, out: &mut [T]) {
        let dst = out.as_mut_ptr().cast::<u8>();
        let [(first, first_len), (second, second_len)] =
            self.rings[channel].runs(self.tail, size_of_val(out) as u64);
        // SAFETY: published runs of the ring, the caller's, which only the producer writes, and
        // only past `head`. `out` holds both back to back, and isn't in the ring.
        unsafe {
            C::copy(dst, first, first_len);
            if second_len > 0 {
                C::copy(dst.add(first_len), second, second_len);
            }
        }
    }

    /// Publishes the new tail after policy processing. Skip zero-length
    /// advances to avoid invalidating the producer's cached tail line.
    #[inline]
    pub(crate) fn release(&mut self, len: u64) {
        debug_assert!(len <= self.head - self.tail);
        if len == 0 {
            return;
        }
        self.tail += len;
        // Release: the reads of these bytes come before the producer can overwrite them.
        self.shared.tail.0.store(self.tail, Ordering::Release);
    }

    /// Runs `before_release` for single pops and chunk commits while the
    /// consumer still owns the bytes, then publishes the new tail.
    pub(crate) fn release_read(&mut self, len: u64) {
        for ring in &self.rings {
            for (src, run) in ring.runs(self.tail, len) {
                if run > 0 {
                    // SAFETY: published runs of the ring, which the consumer holds until the
                    // release below.
                    unsafe { C::before_release(src, run) };
                }
            }
        }
        self.release(len);
    }
}
