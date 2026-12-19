use core::marker::PhantomData;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::consumer_policy::ConsumerPolicy;
use super::shared::Shared;
use crate::abandoned;
use crate::ring::RingPtr;

pub(crate) struct Consumer<const N: usize, C: ConsumerPolicy> {
    rings: [RingPtr; N],
    shared: Arc<Shared<N>>,
    _policy: PhantomData<C>,
}

impl<const N: usize, C: ConsumerPolicy> Consumer<N, C> {
    pub(crate) fn new(shared: Arc<Shared<N>>) -> Self {
        Self {
            rings: shared.ring_ptrs(),
            shared,
            _policy: PhantomData,
        }
    }

    /// Bytes published and not yet released.
    pub(crate) fn available(&self) -> u64 {
        let head = self.shared.head.0.load(Ordering::Acquire);
        head - self.tail()
    }

    /// Stream position of the oldest byte.
    pub(crate) fn tail(&self) -> u64 {
        self.shared.tail.0.load(Ordering::Relaxed) // Relaxed because only consumer writes this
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

    /// Copies the elements from `tail`, the current [`tail`](Self::tail), of `channel` into `out`
    /// with the policy's `copy`: a run on each side of the ring's end, the second only if they
    /// wrap. Release them with [`release`](Self::release).
    ///
    /// # Safety
    /// The bytes are published: `out` takes at most [`available`](Self::available) bytes, whose
    /// Acquire load of `head` came first.
    #[inline]
    pub(crate) unsafe fn copy<T: Copy>(&self, channel: usize, tail: u64, out: &mut [T]) {
        let dst = out.as_mut_ptr().cast::<u8>();
        let [(first, first_len), (second, second_len)] =
            self.rings[channel].runs(tail, size_of_val(out) as u64);
        // SAFETY: published runs of the ring, the caller's, which only the producer writes, and
        // only past `head`. `out` holds both back to back, and isn't in the ring.
        unsafe {
            C::copy(dst, first, first_len);
            if second_len > 0 {
                C::copy(dst.add(first_len), second, second_len);
            }
        }
    }

    /// Releases `len` bytes from `tail`, the current [`tail`](Self::tail), copied out with
    /// [`copy`](Self::copy), which already did to them what the policy does. Taking the tail the
    /// caller loaded spares a load: an atomic one, which the compiler never drops.
    #[inline]
    pub(crate) fn release(&mut self, tail: u64, len: u64) {
        debug_assert!(tail == self.tail() && len <= self.available());
        self.shared.tail.0.store(tail + len, Ordering::Release);
    }

    /// Releases `len` bytes read some other way than with [`copy`](Self::copy), after the
    /// policy's `before_release` of them on each ring: before, while the producer can't write
    /// them yet.
    pub(crate) fn release_read(&mut self, len: u64) {
        let tail = self.tail();
        for ring in &self.rings {
            for (src, run) in ring.runs(tail, len) {
                if run > 0 {
                    // SAFETY: published runs of the ring, which the consumer holds until the
                    // release below.
                    unsafe { C::before_release(src, run) };
                }
            }
        }
        self.release(tail, len);
    }
}
