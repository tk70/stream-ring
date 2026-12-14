use core::array;
use core::hint::cold_path;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::shared::Shared;
use crate::abandoned;
use crate::nt;
use crate::writer::Writer;

pub(crate) struct Producer {
    shared: Arc<Shared>,
    channels: Box<[Channel]>,
}

// One channel's producer side.
struct Channel {
    writer: Writer<1>,
    tail: u64, // the consumer's tail as last loaded; the room it leaves can only have grown since
    published: u64, // the head the consumer was last given; `written` runs ahead until `release`
}

impl Producer {
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        let channels = (0..shared.channel_count())
            .map(|_| Channel {
                writer: Writer::new(),
                tail: 0,
                published: 0,
            })
            .collect();
        Self { shared, channels }
    }

    /// Whether `byte_len` bytes fit in `channel`. Loads its tail only when the cached one leaves
    /// too little room.
    #[inline]
    fn fits(&mut self, channel: usize, byte_len: u64) -> bool {
        self.room_for(channel, byte_len) >= byte_len
    }

    /// Bytes `channel` can take, at least `wanted` if it can. Loads its tail only when the cached
    /// one leaves less than `wanted`.
    #[inline]
    pub(crate) fn room_for(&mut self, channel: usize, wanted: u64) -> u64 {
        let ch = &mut self.channels[channel];
        let capacity = self.shared.rings[channel].capacity();
        let room = ch.writer.room(capacity, ch.tail);
        if room >= wanted {
            return room;
        }
        cold_path();
        ch.tail = self.shared.tail(channel).load(Ordering::Acquire);
        ch.writer.room(capacity, ch.tail)
    }

    /// # SAFETY
    /// `input` points at `len` elements.
    #[inline]
    pub(crate) unsafe fn push<T>(&mut self, channel: usize, input: *const T, len: usize) -> bool {
        if !self.fits(channel, (len * size_of::<T>()) as u64) {
            return false;
        }
        let ring = array::from_ref(&self.shared.rings[channel]);
        // SAFETY: the caller's `len`, and the room checked above.
        unsafe {
            self.channels[channel]
                .writer
                .write(ring, [input], len, |_| {})
        };
        true
    }

    /// `push` for one element of a power-of-two size.
    ///
    /// # SAFETY
    /// `size_of::<T>()` is a power of two, at most `LINE_BYTES`.
    #[inline]
    pub(crate) unsafe fn push_single<T: Copy>(&mut self, channel: usize, value: T) -> bool {
        if !self.fits(channel, size_of::<T>() as u64) {
            return false;
        }
        let ring = array::from_ref(&self.shared.rings[channel]);
        // SAFETY: the caller's size, and the room checked above.
        unsafe {
            self.channels[channel]
                .writer
                .write_single(ring, [value], |_| {})
        };
        true
    }

    /// Makes what every channel wrote visible to the consumer, behind a single fence. Staged
    /// bytes stay with the producer.
    pub(crate) fn release(&mut self) {
        let mut fenced = false;
        for (channel, ch) in self.channels.iter_mut().enumerate() {
            let written = ch.writer.written();
            if written == ch.published {
                continue;
            }
            if !fenced {
                // Orders the non-temporal stores before it, the Release stores the plain ones.
                nt::fence();
                fenced = true;
            }
            self.shared.head(channel).store(written, Ordering::Release);
            ch.published = written;
        }
    }

    /// `release`, after writing every channel's staged bytes to its ring with plain stores.
    pub(crate) fn flush(&mut self) {
        for (ch, ring) in self.channels.iter_mut().zip(&self.shared.rings) {
            ch.writer.flush_staged(array::from_ref(ring));
        }
        self.release();
    }

    /// Bytes `channel` can take, from a fresh load of its tail. Staged bytes count as used.
    pub(crate) fn free(&self, channel: usize) -> u64 {
        let tail = self.shared.tail(channel).load(Ordering::Acquire);
        self.channels[channel]
            .writer
            .room(self.capacity(channel), tail)
    }

    pub(crate) fn capacity(&self, channel: usize) -> u64 {
        self.shared.rings[channel].capacity()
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
