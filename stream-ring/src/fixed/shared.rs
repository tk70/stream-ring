use core::cell::UnsafeCell;
use core::mem::MaybeUninit;
use core::sync::atomic::AtomicU64;

pub(crate) use crate::nt::LINE_BYTES;

#[repr(C, align(128))]
pub(crate) struct Line(pub(crate) [MaybeUninit<u8>; LINE_BYTES as usize]);

impl Line {
    pub(crate) const UNINIT: Self = Self([MaybeUninit::uninit(); LINE_BYTES as usize]);
}

#[repr(align(128))]
pub(crate) struct CachePadded<T>(pub(crate) T);

// Positions are in bytes. Elements are a power of two no larger than a line, so every
// line boundary is an element boundary and `head` always ends on a whole element.
pub(crate) struct Shared<const N: usize> {
    pub(crate) rings: [Box<[UnsafeCell<Line>]>; N],
    pub(crate) mask: u64, // ring length in bytes - 1; the length is a power of two
    pub(crate) head: CachePadded<AtomicU64>,
    pub(crate) tail: CachePadded<AtomicU64>,
}

impl<const N: usize> Shared<N> {
    /// Rounds `bytes` up to a power of two, at least one line.
    pub(crate) fn new(bytes: u64) -> Self {
        let bytes = bytes
            .checked_next_power_of_two()
            .expect("capacity overflow")
            .max(LINE_BYTES);
        let lines = usize::try_from(bytes / LINE_BYTES).expect("capacity overflow");
        Self {
            // A line is `MaybeUninit` bytes, so an uninitialized one is valid.
            rings: core::array::from_fn(|_| unsafe { Box::new_uninit_slice(lines).assume_init() }),
            mask: bytes - 1,
            head: CachePadded(AtomicU64::new(0)),
            tail: CachePadded(AtomicU64::new(0)),
        }
    }

    /// Ring length in bytes.
    pub(crate) fn capacity(&self) -> u64 {
        self.mask + 1
    }
}

// SAFETY: the producer writes only past `head`, into bytes the consumer has released, and the
// consumer reads only between `tail` and `head`, so the threads never touch the same bytes.
unsafe impl<const N: usize> Sync for Shared<N> {}
