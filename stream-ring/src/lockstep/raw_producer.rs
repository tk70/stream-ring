use core::hint::cold_path;
use core::marker::PhantomData;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::producer_policy::ProducerPolicy;
use super::shared::Shared;
use crate::abandoned;
use crate::line::Line;
use crate::ring::RingPtr;
use crate::writer::Writer;

// First what every push reads, then the staging lines, which start on a line of their own.
#[repr(C)]
pub(crate) struct Producer<const N: usize, P: ProducerPolicy> {
    writer: Writer, // `written` runs ahead of `head` until the policy or `flush` publishes it
    tail: u64,      // the consumer's, when last loaded: the room it leaves is there at least
    rings: [RingPtr; N],
    shared: Arc<Shared<N>>,
    staging: [Line; N],
    _policy: PhantomData<P>,
}

impl<const N: usize, P: ProducerPolicy> Producer<N, P> {
    pub(crate) fn new(shared: Arc<Shared<N>>) -> Self {
        Self {
            writer: Writer::new(),
            tail: 0,
            rings: shared.ring_ptrs(),
            shared,
            staging: [Line::UNINIT; N],
            _policy: PhantomData,
        }
    }

    /// # SAFETY
    /// Every slice in `input` has at least `len` elements.
    #[inline]
    pub(crate) unsafe fn push<T>(&mut self, input: &[&[T]; N], len: usize) -> bool {
        let byte_len = (len * size_of::<T>()) as u64;

        if self.room_for(byte_len) < byte_len {
            cold_path();
            self.failed::<T>(byte_len);
            return false;
        }

        let shared = &*self.shared;
        let input = input.map(|s| s.as_ptr());
        // SAFETY: the caller's `len`, and the room checked above. `shared` keeps the rings alive.
        let moved = unsafe {
            self.writer
                .write(&mut self.staging, &self.rings, input, len, |written| {
                    P::before_emit(shared, written)
                })
        };
        if moved {
            P::after_push(shared, self.writer.written());
        }
        true
    }

    /// Optimized version for single element push, that is of power-of-2 size.
    /// Such element never crosses line boundary allowing for simpler implementation.
    ///
    /// # SAFETY
    /// `size_of::<T>()` is a power of two, at most `LINE_BYTES`.
    #[inline]
    pub(crate) unsafe fn push_single<T: Copy>(&mut self, value: [T; N]) -> bool {
        if self.room_for(size_of::<T>() as u64) < size_of::<T>() as u64 {
            cold_path();
            self.failed::<T>(size_of::<T>() as u64);
            return false;
        }

        let shared = &*self.shared;
        // SAFETY: the caller's size, and the room checked above. `shared` keeps the rings alive.
        let moved = unsafe {
            self.writer
                .write_single(&mut self.staging, &self.rings, value, |written| {
                    P::before_emit(shared, written)
                })
        };
        if moved {
            P::after_push(shared, self.writer.written());
        }
        true
    }

    /// After a push of `wanted` bytes didn't fit: publishes the lines written, and flushes the
    /// staged bytes too if the push couldn't fit even once the consumer drains everything else. A
    /// push that fits only without them would otherwise fail until the user flushes. Flushing
    /// every failure would leave a full ring publishing element by element.
    #[inline(never)]
    fn failed<T>(&mut self, wanted: u64) {
        // The consumer frees whole elements, so it can't drain the start of one the lines cut.
        let written = self.writer.written();
        let drainable = written - written % size_of::<T>() as u64;
        if self.writer.room(self.capacity(), drainable) < wanted {
            self.flush();
        } else {
            self.shared.publish(written);
        }
    }

    // Out of line: `push` calls it and has to stay small.
    #[inline(never)]
    pub(crate) fn flush(&mut self) {
        // SAFETY: `shared` keeps the rings alive.
        unsafe { self.writer.flush_staged(&self.staging, &self.rings) };
        self.shared.publish(self.writer.written());
    }

    /// Bytes that can be pushed, at least `wanted` if it can. Loads the tail only when the cached
    /// one leaves less than `wanted`.
    #[inline]
    fn room_for(&mut self, wanted: u64) -> u64 {
        let room = self.writer.room(self.capacity(), self.tail);
        if room >= wanted {
            return room;
        }
        cold_path();
        self.tail = self.shared.tail.0.load(Ordering::Acquire);
        self.writer.room(self.capacity(), self.tail)
    }

    /// Bytes that can be pushed. Staged bytes count as used, so `flush` never needs room of its own.
    #[inline]
    pub(crate) fn free(&self) -> u64 {
        let tail = self.shared.tail.0.load(Ordering::Acquire);
        self.writer.room(self.capacity(), tail)
    }

    pub(crate) fn capacity(&self) -> u64 {
        self.rings[0].capacity()
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        abandoned::by_consumer(&self.shared)
    }
}

impl<const N: usize, P: ProducerPolicy> Drop for Producer<N, P> {
    fn drop(&mut self) {
        self.flush();
    }
}
