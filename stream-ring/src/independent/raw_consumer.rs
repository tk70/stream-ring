use core::hint::cold_path;
use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::shared::Shared;
use crate::abandoned;
use crate::ring::Ring;

pub(crate) struct Consumer {
    shared: Arc<Shared>,
    channels: Box<[Channel]>,
}

// One channel's consumer side.
#[derive(Default)]
struct Channel {
    head: u64, // the producer's head as last loaded, with Acquire: the bytes before it are readable
    tail: u64, // end of the bytes read; the producer can't reuse them until `release`
    published: u64, // the tail the producer was last given
}

impl Consumer {
    pub(crate) fn new(shared: Arc<Shared>) -> Self {
        let channels = (0..shared.channel_count())
            .map(|_| Channel::default())
            .collect();
        Self { shared, channels }
    }

    /// Bytes `channel` holds to read, after loading its head.
    pub(crate) fn refresh(&mut self, channel: usize) -> u64 {
        let ch = &mut self.channels[channel];
        ch.head = self.shared.head(channel).load(Ordering::Acquire);
        ch.head - ch.tail
    }

    /// Bytes `channel` holds to read, at least `wanted` if it holds them. Loads its head only when
    /// the cached one gives less than `wanted`.
    #[inline]
    pub(crate) fn available_for(&mut self, channel: usize, wanted: u64) -> u64 {
        let ch = &self.channels[channel];
        let available = ch.head - ch.tail;
        if available >= wanted {
            return available;
        }
        cold_path();
        self.refresh(channel)
    }

    /// Stream position of the oldest unread byte of `channel`.
    pub(crate) fn tail(&self, channel: usize) -> u64 {
        self.channels[channel].tail
    }

    pub(crate) fn ring(&self, channel: usize) -> &Ring {
        &self.shared.rings[channel]
    }

    /// Marks `len` more bytes of `channel` read. The producer sees them free after `release`.
    pub(crate) fn advance(&mut self, channel: usize, len: u64) {
        let ch = &mut self.channels[channel];
        debug_assert!(len <= ch.head - ch.tail);
        ch.tail += len;
    }

    /// Gives the producer back what every channel read.
    pub(crate) fn release(&mut self) {
        for (channel, ch) in self.channels.iter_mut().enumerate() {
            if ch.tail != ch.published {
                // Release: the reads of these bytes come before the producer can overwrite them.
                self.shared.tail(channel).store(ch.tail, Ordering::Release);
                ch.published = ch.tail;
            }
        }
    }

    pub(crate) fn capacity(&self, channel: usize) -> u64 {
        self.shared.rings[channel].capacity()
    }

    pub(crate) fn channel_count(&self) -> usize {
        self.channels.len()
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        abandoned::by_producer(&self.shared)
    }
}
