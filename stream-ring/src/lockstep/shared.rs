use core::sync::atomic::{AtomicU64, Ordering};

use crate::line::{CachePadded, Line};
use crate::nt;
use crate::ring::{Ring, RingPtr};

// Positions are in bytes. `head` can end inside an element, and the consumer reads only the
// whole elements before it.
// `pub` only so `ProducerPolicy` can name it; the module is private.
pub struct Shared<const N: usize> {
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

    /// Where the rings are, for an end to keep.
    pub(crate) fn ring_ptrs(&self) -> [RingPtr; N] {
        self.rings.each_ref().map(Ring::ptr)
    }

    /// Writes `line` over every line of every ring, with non-temporal stores: the writes fault
    /// the pages in, and leave the rings out of the cache.
    pub(crate) fn fill(&mut self, line: &Line) {
        for ring in &mut self.rings {
            ring.fill(line);
        }
        // Orders the non-temporal stores before whatever hands the ends to other threads.
        nt::fence();
    }

    /// Makes the bytes before `written` visible to the consumer.
    pub(crate) fn publish(&self, written: u64) {
        // Relaxed: only the producer writes `head`.
        if self.head.0.load(Ordering::Relaxed) == written {
            return;
        }
        // The fence orders the non-temporal stores before it, the Release store the plain ones.
        nt::fence();
        self.head.0.store(written, Ordering::Release);
    }
}

// SAFETY: the producer writes only past `head`, into bytes the consumer has released, and the
// consumer reads only between `tail` and `head`, so the threads never touch the same bytes.
unsafe impl<const N: usize> Sync for Shared<N> {}
