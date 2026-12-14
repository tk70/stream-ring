use core::hint::cold_path;
use core::marker::PhantomData;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::policy::Policy;
use super::shared::Shared;
use crate::abandoned;
use crate::writer::Writer;

pub(crate) struct Producer<const N: usize, P: Policy> {
    shared: Arc<Shared<N>>,
    writer: Writer<N>, // `written` runs ahead of `head` until the policy or `flush` publishes it
    _policy: PhantomData<P>,
}

impl<const N: usize, P: Policy> Producer<N, P> {
    pub(crate) fn new(shared: Arc<Shared<N>>) -> Self {
        Self {
            shared,
            writer: Writer::new(),
            _policy: PhantomData,
        }
    }

    /// # SAFETY
    /// Every slice in `input` has at least `len` elements.
    #[inline]
    pub(crate) unsafe fn push<T>(&mut self, input: &[&[T]; N], len: usize) -> bool {
        let byte_len = (len * size_of::<T>()) as u64;

        if byte_len > self.free() {
            cold_path();
            // Let the consumer drain the staged bytes. A push that fits only without them would
            // otherwise fail until the user flushes.
            self.flush();
            return false;
        }

        let shared = &*self.shared;
        let input = input.map(|s| s.as_ptr());
        // SAFETY: the caller's `len`, and the room checked above.
        let moved = unsafe {
            self.writer.write(&shared.rings, input, len, |written| {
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
        if size_of::<T>() as u64 > self.free() {
            cold_path();
            self.flush();
            return false;
        }

        let shared = &*self.shared;
        // SAFETY: the caller's size, and the room checked above.
        let moved = unsafe {
            self.writer.write_single(&shared.rings, value, |written| {
                P::before_emit(shared, written)
            })
        };
        if moved {
            P::after_push(shared, self.writer.written());
        }
        true
    }

    // Out of line: `push` calls it and has to stay small.
    #[inline(never)]
    pub(crate) fn flush(&mut self) {
        self.writer.flush_staged(&self.shared.rings);
        self.shared.publish(self.writer.written());
    }

    /// Bytes that can be pushed. Staged bytes count as used, so `flush` never needs room of its own.
    #[inline]
    pub(crate) fn free(&self) -> u64 {
        let tail = self.shared.tail.0.load(Ordering::Acquire);
        self.writer.room(self.shared.capacity(), tail)
    }

    pub(crate) fn capacity(&self) -> u64 {
        self.shared.capacity()
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        abandoned::by_consumer(&self.shared)
    }
}

impl<const N: usize, P: Policy> Drop for Producer<N, P> {
    fn drop(&mut self) {
        self.flush();
    }
}
