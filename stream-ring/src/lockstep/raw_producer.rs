use core::hint::cold_path;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::shared::Shared;
use crate::abandoned;
use crate::line::Line;
use crate::nt;
use crate::ring::RingPtr;
use crate::writer::{Mark, Writer};

// First what every push reads, then the staging lines, which start on a line of their own.
//
// Positions in bytes. Every push, and every write, ends on a boundary, and `release` publishes up
// to the last boundary the rings hold, so the consumer only ever sees whole pushes. `written`, the
// end of the bytes in the rings, moves only when a push emits a line or finishes one `flush` left
// partly visible: so when it moves, it lands inside the push that moved it, and the last boundary
// at or below it is that push's end, if it lands there, else the push's start.
#[repr(C)]
pub(crate) struct Producer<const N: usize> {
    writer: Writer, // `written` runs ahead of `publishable`, which runs ahead of `published`
    tail: u64,      // the consumer's, when last loaded: the room it leaves is there at least
    publishable: u64, // the last boundary at or below `written`: what `release` publishes
    published: u64, // `head` as this end last stored it
    rings: [RingPtr; N],
    shared: Arc<Shared<N>>,
    staging: [Line; N],
}

impl<const N: usize> Producer<N> {
    pub(crate) fn new(shared: Arc<Shared<N>>) -> Self {
        Self {
            writer: Writer::new(),
            tail: 0,
            publishable: 0,
            published: 0,
            rings: shared.ring_ptrs(),
            shared,
            staging: [Line::UNINIT; N],
        }
    }

    /// # SAFETY
    /// Every slice in `input` has at least `len` elements.
    #[inline]
    pub(crate) unsafe fn push<T>(&mut self, input: &[&[T]; N], len: usize) -> bool {
        let byte_len = (len * size_of::<T>()) as u64;

        if self.room_for(byte_len) < byte_len {
            cold_path();
            self.failed(byte_len);
            return false;
        }

        let start = self.position();
        let input = input.map(|s| s.as_ptr());
        // SAFETY: the caller's `len`, and the room checked above. `shared` keeps the rings alive.
        let moved = unsafe {
            self.writer
                .write(&mut self.staging, &self.rings, input, len)
        };
        if moved {
            self.moved(start);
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
            self.failed(size_of::<T>() as u64);
            return false;
        }

        // SAFETY: the caller's size, and the room checked above. `shared` keeps the rings alive.
        let moved = unsafe {
            self.writer
                .write_single(&mut self.staging, &self.rings, value)
        };
        if moved {
            // An element never crosses a line, so `written` moved to its end.
            self.publishable = self.writer.written();
        }
        true
    }

    /// Reserves `len` elements of `T` and hands them to `fill`, which appends them through
    /// [`append`](Self::append). Returns false, calling nothing, when they don't fit. Ends on a
    /// boundary, wherever `fill` stopped. If `fill` panics, the write is undone: the stream ends
    /// where it started.
    ///
    /// # SAFETY
    /// `size_of::<T>()` is a power of two, at most `LINE_BYTES`. `fill` appends at most `len`
    /// elements of `T`, and no other type.
    #[inline]
    pub(crate) unsafe fn write<T>(&mut self, len: usize, fill: impl FnOnce(&mut Self)) -> bool {
        // Saturating: a `len` this large fails, rather than wrapping to a size that fits.
        let byte_len = (len as u64).saturating_mul(size_of::<T>() as u64);

        if self.room_for(byte_len) < byte_len {
            cold_path();
            self.failed(byte_len);
            return false;
        }

        let start = self.position();
        let written = self.writer.written();
        let undo = Undo {
            mark: self.writer.mark(),
            producer: &mut *self,
        };
        fill(undo.producer);
        // Done: nothing to undo. It holds only a borrow, so forgetting it leaks nothing.
        core::mem::forget(undo);
        if self.writer.written() != written {
            self.moved(start);
        }
        true
    }

    /// Appends `n` elements, element `i` from `f(i)`.
    ///
    /// # SAFETY
    /// Inside [`write`](Self::write)'s `fill`, with `T` of its, and `n` at most what it has left.
    #[inline(always)]
    pub(crate) unsafe fn append<T: Copy>(&mut self, n: usize, f: impl FnMut(usize) -> [T; N]) {
        // SAFETY: the caller's. `shared` keeps the rings alive.
        unsafe { self.writer.append(&mut self.staging, &self.rings, n, f) }
    }

    /// Publishes up to the last boundary the rings hold: every push before it, whole. Costs a
    /// fence and a store only when there is something new.
    #[inline]
    pub(crate) fn release(&mut self) {
        let publishable = self.publishable;
        if publishable != self.published {
            self.publish(publishable);
        }
    }

    // After a push that started at `start` moved `written`. The module comment says why.
    #[inline]
    fn moved(&mut self, start: u64) {
        let written = self.writer.written();
        debug_assert!(start < written && written <= self.position());
        self.publishable = if self.writer.staged() == 0 {
            written
        } else {
            start
        };
    }

    /// After a push of `wanted` bytes didn't fit: releases, and flushes the staged bytes too if the
    /// push couldn't fit even once the consumer drains all it could be given. A push that fits
    /// only without them would otherwise fail until the user flushes. Flushing every failure would
    /// leave a full ring publishing element by element.
    #[inline(never)]
    fn failed(&mut self, wanted: u64) {
        if self.writer.room(self.capacity(), self.publishable) < wanted {
            self.flush();
        } else {
            self.release();
        }
    }

    // Out of line: `push` calls it and has to stay small.
    #[inline(never)]
    pub(crate) fn flush(&mut self) {
        // SAFETY: `shared` keeps the rings alive.
        unsafe { self.writer.flush_staged(&self.staging, &self.rings) };
        // Nothing staged: `written` is where the last push ended.
        self.publishable = self.writer.written();
        self.release();
    }

    // The fence orders the non-temporal stores before it, the Release store the plain ones.
    #[inline]
    fn publish(&mut self, position: u64) {
        nt::fence();
        self.shared.head.0.store(position, Ordering::Release);
        self.published = position;
    }

    // End of everything pushed, staged bytes included: where the next push starts.
    #[inline]
    fn position(&self) -> u64 {
        self.writer.written() + self.writer.staged()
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

// Undoes a write whose `fill` panicked, unless disarmed.
struct Undo<'a, const N: usize> {
    producer: &'a mut Producer<N>,
    mark: Mark,
}

impl<const N: usize> Drop for Undo<'_, N> {
    #[cold]
    fn drop(&mut self) {
        let producer = &mut *self.producer;
        producer.writer.roll_back(self.mark);
        // With nothing staged, the stream ends in the rings, where the write started: on the
        // boundary of the push before it.
        if producer.writer.staged() == 0 {
            producer.publishable = producer.writer.written();
        }
    }
}

impl<const N: usize> Drop for Producer<N> {
    fn drop(&mut self) {
        self.flush();
    }
}
