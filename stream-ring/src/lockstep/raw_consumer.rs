use core::sync::atomic::Ordering;
use std::sync::Arc;

use super::shared::Shared;
use crate::abandoned;
use crate::ring::Ring;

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
        head - self.tail()
    }

    /// Stream position of the oldest byte.
    pub(crate) fn tail(&self) -> u64 {
        self.shared.tail.0.load(Ordering::Relaxed) // Relaxed because only consumer writes this
    }

    pub(crate) fn ring(&self, channel: usize) -> &Ring {
        &self.shared.rings[channel]
    }

    pub(crate) fn capacity(&self) -> u64 {
        self.shared.capacity()
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        abandoned::by_producer(&self.shared)
    }

    pub(crate) fn release(&mut self, len: u64) {
        debug_assert!(len <= self.available());
        let tail = self.tail();
        self.shared.tail.0.store(tail + len, Ordering::Release);
    }
}
