use core::hint::cold_path;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::shared::{CursorPtr, Shared};
use crate::abandoned;
use crate::dirty::Dirty;
use crate::ring::RingPtr;

pub(crate) struct Consumer {
    channels: Box<[Channel]>,
    dirty: Dirty,        // channels whose tail moved since the last release
    shared: Arc<Shared>, // keeps the rings and cursors alive
}

// Consumer-local state. Shared heads and tails live in separate packed arrays.
struct Channel {
    head: u64, // the producer's head as last loaded, with Acquire: the bytes before it are readable
    tail: u64, // end of the bytes read; the producer can't reuse them until `release`
    ring: RingPtr,
    head_cursor: CursorPtr,
    tail_cursor: CursorPtr,
}

/// Snapshot of a channel's readable byte range.
pub(crate) struct View {
    pub(crate) ring: RingPtr, // valid while the consumer lives
    pub(crate) tail: u64,     // stream position of the oldest unread byte
    pub(crate) available: u64,
}

impl Consumer {
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        let channels = (0..shared.channel_count())
            .map(|channel| Channel {
                head: 0,
                tail: 0,
                ring: shared.rings[channel].ptr(),
                head_cursor: shared.head(channel),
                tail_cursor: shared.tail(channel),
            })
            .collect();
        Self {
            dirty: Dirty::new(shared.channel_count()),
            channels,
            shared,
        }
    }

    /// Bytes `channel` holds to read, after loading its head.
    pub(crate) fn refresh(&mut self, channel: usize) -> u64 {
        let ch = &mut self.channels[channel];
        // SAFETY: the consumer keeps `Shared` alive.
        ch.head = unsafe { ch.head_cursor.get() }.load(Ordering::Acquire);
        ch.head - ch.tail
    }

    /// Refreshes the head only when the cached range is shorter than `wanted`.
    /// The acquire load that supplied the head orders reads of the range.
    #[inline]
    pub(crate) fn view(&mut self, channel: usize, wanted: u64) -> View {
        let ch = &mut self.channels[channel];
        if ch.head - ch.tail < wanted {
            cold_path();
            // SAFETY: the consumer keeps `Shared` alive.
            ch.head = unsafe { ch.head_cursor.get() }.load(Ordering::Acquire);
        }
        View {
            ring: ch.ring,
            tail: ch.tail,
            available: ch.head - ch.tail,
        }
    }

    /// Advances the local tail. Skip empty reads to avoid invalidating the
    /// producer's cached tail line at the next release.
    #[inline]
    pub(crate) fn advance(&mut self, channel: usize, len: u64) {
        let ch = &mut self.channels[channel];
        debug_assert!(len <= ch.head - ch.tail);
        if len == 0 {
            return;
        }
        ch.tail += len;
        // SAFETY: `channel` indexed `channels` above.
        unsafe { self.dirty.set(channel) };
    }

    /// Publishes only tails that advanced since the last release.
    pub(crate) fn release(&mut self) {
        let channels = &self.channels;
        self.dirty.drain(|channel| {
            let ch = &channels[channel];
            // Release: the reads of these bytes come before the producer can overwrite them.
            // SAFETY: the consumer keeps `Shared` alive.
            unsafe { ch.tail_cursor.get() }.store(ch.tail, Ordering::Release);
        });
    }

    pub(crate) fn capacity(&self, channel: usize) -> u64 {
        self.channels[channel].ring.capacity()
    }

    pub(crate) fn channel_count(&self) -> usize {
        self.channels.len()
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        abandoned::by_producer(&self.shared)
    }
}
