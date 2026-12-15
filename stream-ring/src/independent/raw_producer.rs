use core::array;
use core::hint::cold_path;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::shared::{CursorPtr, Shared};
use crate::abandoned;
use crate::dirty::Dirty;
use crate::line::{LINE_BYTES, Line};
use crate::nt;
use crate::ring::RingPtr;
use crate::writer::Writer;

pub(crate) struct Producer {
    channels: Box<[Channel]>,
    dirty: Dirty,        // channels whose `written` moved since the last release
    shared: Arc<Shared>, // keeps the rings and cursors alive
}

// One channel's producer side: first the line every push touches, then the staging line. Lines of
// its own, so the consumer's writes never land on them.
#[repr(C, align(128))]
struct Channel {
    writer: Writer,
    tail: u64, // the consumer's tail as last loaded; the room it leaves can only have grown since
    ring: RingPtr,
    head_cursor: CursorPtr,
    tail_cursor: CursorPtr,
    staging: Line,
}

const _: () = assert!(size_of::<Channel>() == 2 * LINE_BYTES as usize);

impl Channel {
    /// Bytes the channel can take, at least `wanted` if it can. Loads the tail only when the
    /// cached one leaves less than `wanted`.
    #[inline]
    fn room_for(&mut self, wanted: u64) -> u64 {
        let capacity = self.ring.capacity();
        let room = self.writer.room(capacity, self.tail);
        if room >= wanted {
            return room;
        }
        cold_path();
        // SAFETY: the producer keeps `Shared` alive.
        self.tail = unsafe { self.tail_cursor.get() }.load(Ordering::Acquire);
        self.writer.room(capacity, self.tail)
    }
}

impl Producer {
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        let channels = (0..shared.channel_count())
            .map(|channel| Channel {
                writer: Writer::new(),
                tail: 0,
                ring: shared.rings[channel].ptr(),
                head_cursor: shared.head(channel),
                tail_cursor: shared.tail(channel),
                staging: Line::UNINIT,
            })
            .collect();
        Self {
            dirty: Dirty::new(shared.channel_count()),
            channels,
            shared,
        }
    }

    /// Bytes `channel` can take, at least `wanted` if it can. Loads its tail only when the cached
    /// one leaves less than `wanted`.
    #[inline]
    pub(crate) fn room_for(&mut self, channel: usize, wanted: u64) -> u64 {
        self.channels[channel].room_for(wanted)
    }

    /// # SAFETY
    /// `input` points at `len` elements.
    #[inline]
    pub(crate) unsafe fn push<T>(&mut self, channel: usize, input: *const T, len: usize) -> bool {
        let ch = &mut self.channels[channel];
        let byte_len = (len * size_of::<T>()) as u64;
        if ch.room_for(byte_len) < byte_len {
            return false;
        }
        // SAFETY: the caller's `len`, and the room checked above. `shared` keeps the ring alive.
        let moved = unsafe {
            ch.writer.write(
                array::from_mut(&mut ch.staging),
                array::from_ref(&ch.ring),
                [input],
                len,
                |_| {},
            )
        };
        if moved {
            self.dirty.set(channel);
        }
        true
    }

    /// `push` for one element of a power-of-two size.
    ///
    /// # SAFETY
    /// `size_of::<T>()` is a power of two, at most `LINE_BYTES`.
    #[inline]
    pub(crate) unsafe fn push_single<T: Copy>(&mut self, channel: usize, value: T) -> bool {
        let ch = &mut self.channels[channel];
        if ch.room_for(size_of::<T>() as u64) < size_of::<T>() as u64 {
            return false;
        }
        // SAFETY: the caller's size, and the room checked above. `shared` keeps the ring alive.
        let moved = unsafe {
            ch.writer.write_single(
                array::from_mut(&mut ch.staging),
                array::from_ref(&ch.ring),
                [value],
                |_| {},
            )
        };
        if moved {
            self.dirty.set(channel);
        }
        true
    }

    /// Makes what the channels wrote visible to the consumer, behind a single fence. Staged
    /// bytes stay with the producer.
    pub(crate) fn release(&mut self) {
        if self.dirty.is_empty() {
            return;
        }
        // Orders the non-temporal stores before it, the Release stores the plain ones.
        nt::fence();
        let channels = &self.channels;
        self.dirty.drain(|channel| {
            let ch = &channels[channel];
            // SAFETY: the producer keeps `Shared` alive.
            unsafe { ch.head_cursor.get() }.store(ch.writer.written(), Ordering::Release);
        });
    }

    /// `release`, after writing every channel's staged bytes to its ring with plain stores.
    pub(crate) fn flush(&mut self) {
        for (channel, ch) in self.channels.iter_mut().enumerate() {
            // SAFETY: `shared` keeps the ring alive.
            let staged = unsafe {
                ch.writer
                    .flush_staged(array::from_ref(&ch.staging), array::from_ref(&ch.ring))
            };
            if staged {
                self.dirty.set(channel);
            }
        }
        self.release();
    }

    /// Bytes `channel` can take, from a fresh load of its tail. Staged bytes count as used.
    pub(crate) fn free(&self, channel: usize) -> u64 {
        let ch = &self.channels[channel];
        // SAFETY: the producer keeps `Shared` alive.
        let tail = unsafe { ch.tail_cursor.get() }.load(Ordering::Acquire);
        ch.writer.room(ch.ring.capacity(), tail)
    }

    pub(crate) fn capacity(&self, channel: usize) -> u64 {
        self.channels[channel].ring.capacity()
    }

    pub(crate) fn channel_count(&self) -> usize {
        self.channels.len()
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        abandoned::by_consumer(&self.shared)
    }
}

impl Drop for Producer {
    fn drop(&mut self) {
        self.flush();
    }
}
