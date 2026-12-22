use core::sync::atomic::AtomicU64;

use crate::line::CachePadded;
use crate::nt;
use crate::ring::{Ring, RingPtr};

// Both cursors count bytes per channel. `head` can end inside an element, and the consumer reads
// only the whole elements before it.
pub(crate) struct Shared<const N: usize> {
    pub(crate) rings: [Ring; N], // all of one length
    pub(crate) head: CachePadded<AtomicU64>,
    pub(crate) tail: CachePadded<AtomicU64>,
}

impl<const N: usize> Shared<N> {
    /// Rounds `bytes` up to a power of two, at least one line.
    pub(crate) fn new(bytes: u64) -> Self {
        Self {
            rings: core::array::from_fn(|_| Ring::new(bytes)),
            head: CachePadded(AtomicU64::new(0)),
            tail: CachePadded(AtomicU64::new(0)),
        }
    }

    /// Returns one base pointer and wrap mask per channel.
    pub(crate) fn ring_ptrs(&self) -> [RingPtr; N] {
        self.rings.each_ref().map(Ring::ptr)
    }

    /// Touches every page and orders initialization before endpoint handoff.
    pub(crate) fn fill<T: Copy>(&mut self, value: T) {
        for ring in &mut self.rings {
            ring.fill(value);
        }
        // Orders the non-temporal stores before whatever hands the ends to other threads.
        nt::fence();
    }
}

// SAFETY: the producer writes only past `head`, into bytes the consumer has released, and the
// consumer reads only between `tail` and `head`, so the threads never touch the same bytes.
unsafe impl<const N: usize> Sync for Shared<N> {}
