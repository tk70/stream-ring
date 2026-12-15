use core::ptr::NonNull;
use core::sync::atomic::AtomicU64;

use crate::line::{LINE_BYTES, Line};
use crate::nt;
use crate::ring::Ring;

const CURSORS_PER_LINE: usize = (LINE_BYTES / size_of::<AtomicU64>() as u64) as usize;

// The cursors of consecutive channels, packed, so publishing many channels touches few lines.
#[repr(C, align(128))]
struct CursorLine([AtomicU64; CURSORS_PER_LINE]);

// Positions are in bytes, one stream per channel. A channel's head can end inside an element, and
// the consumer reads only the whole elements before it.
pub(crate) struct Shared {
    pub(crate) rings: Box<[Ring]>,
    heads: Box<[CursorLine]>, // the producer stores them, the consumer loads them
    tails: Box<[CursorLine]>, // the consumer stores them, the producer loads them
}

impl Shared {
    /// A ring of `bytes` for each, rounded up to a power of two, at least one line.
    pub(crate) fn new(bytes: impl ExactSizeIterator<Item = u64>) -> Self {
        let lines = bytes.len().div_ceil(CURSORS_PER_LINE);
        let cursors = || (0..lines).map(|_| CursorLine(Default::default())).collect();
        Self {
            rings: bytes.map(Ring::new).collect(),
            heads: cursors(),
            tails: cursors(),
        }
    }

    pub(crate) fn channel_count(&self) -> usize {
        self.rings.len()
    }

    pub(crate) fn head(&self, channel: usize) -> CursorPtr {
        CursorPtr::new(&self.heads[channel / CURSORS_PER_LINE].0[channel % CURSORS_PER_LINE])
    }

    pub(crate) fn tail(&self, channel: usize) -> CursorPtr {
        CursorPtr::new(&self.tails[channel / CURSORS_PER_LINE].0[channel % CURSORS_PER_LINE])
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
}

// SAFETY: in each channel the producer writes only past its head, into bytes the consumer has
// released, and the consumer reads only between its tail and its head, so the threads never touch
// the same bytes.
unsafe impl Sync for Shared {}

/// A cursor in [`Shared`], for an end to keep next to its own state, so its hot paths never reach
/// through the `Arc`. Valid while the end holding it keeps the `Shared` alive.
#[derive(Clone, Copy)]
pub(crate) struct CursorPtr(NonNull<AtomicU64>);

// SAFETY: it only ever gives out `&AtomicU64`, which any thread may use.
unsafe impl Send for CursorPtr {}
unsafe impl Sync for CursorPtr {}

impl CursorPtr {
    fn new(cursor: &AtomicU64) -> Self {
        Self(NonNull::from(cursor))
    }

    /// # Safety
    /// The [`Shared`] holding the cursor is alive.
    #[inline]
    pub(crate) unsafe fn get(&self) -> &AtomicU64 {
        unsafe { self.0.as_ref() }
    }
}
