mod consumer_policy;
mod producer_policy;
mod raw_consumer;
mod raw_producer;
mod shared;

use core::array;
use core::marker::PhantomData;
use core::slice;
use std::sync::Arc;

use crate::line::{self, line_of};
use crate::ring::{self, elements};

pub use crate::ring::RawChannel;
pub use consumer_policy::{
    Auto, ConsumerPolicy, FlushAfter, FlushLagged, Memcpy, NtLoad, PrefetchNt,
};
pub use producer_policy::{Performance, ProducerPolicy, Visibility};

const fn elem_bytes<T, const N: usize>() -> u64 {
    assert!(N > 0);
    line::elem_bytes::<T>()
}

/// Makes the two ends of a ring of `N` channels of `T`. `P` decides when the producer's pushes
/// become visible, `C` how the consumer reads them out.
pub struct StreamRing<
    T: Copy,
    const N: usize,
    P: ProducerPolicy = Performance,
    C: ConsumerPolicy = Auto,
>(PhantomData<(T, P, C)>);

impl<T: Copy, const N: usize, P: ProducerPolicy, C: ConsumerPolicy> StreamRing<T, N, P, C> {
    #[allow(clippy::new_ret_no_self)]
    pub fn new(capacity: usize) -> (Producer<T, N, P>, Consumer<T, N, C>) {
        Self::split(Self::shared(capacity))
    }

    /// Like [`new`](Self::new), and first writes `fill` to every slot of every channel, so the
    /// producer never faults a page in. The ring is still empty: nothing is pushed.
    ///
    /// Each slot holds `fill` until the producer overwrites it, so the whole ring a
    /// [`RawChannel`] points at is initialized, not only its chunk. The stores are non-temporal:
    /// the rings don't end up in the cache. `T` must be a power of two in size, as for
    /// [`ReadChunk::as_raw`]: other elements have no fixed slots in the ring.
    pub fn new_prefaulted(capacity: usize, fill: T) -> (Producer<T, N, P>, Consumer<T, N, C>) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let mut shared = Self::shared(capacity);
        shared.fill(&line_of(fill));
        Self::split(shared)
    }

    fn shared(capacity: usize) -> shared::Shared<N> {
        let bytes = (capacity as u64)
            .checked_mul(Producer::<T, N, P>::ELEM_BYTES)
            .expect("capacity overflow");
        shared::Shared::new(bytes)
    }

    fn split(shared: shared::Shared<N>) -> (Producer<T, N, P>, Consumer<T, N, C>) {
        let shared = Arc::new(shared);
        let producer = Producer {
            raw: raw_producer::Producer::new(shared.clone()),
            _t: PhantomData,
        };
        let consumer = Consumer {
            raw: raw_consumer::Consumer::new(shared),
            _t: PhantomData,
        };
        (producer, consumer)
    }
}

pub struct Producer<T: Copy, const N: usize, P: ProducerPolicy = Performance> {
    raw: raw_producer::Producer<N, P>,
    _t: PhantomData<T>,
}

impl<T: Copy, const N: usize, P: ProducerPolicy> Producer<T, N, P> {
    const ELEM_BYTES: u64 = elem_bytes::<T, N>();

    pub fn push(&mut self, value: [T; N]) -> bool {
        if const { Self::ELEM_BYTES.is_power_of_two() } {
            // SAFETY: a power of two, at most a line (checked by `elem_bytes`).
            unsafe { self.raw.push_single(value) }
        } else {
            self.push_entire_slice(&value.each_ref().map(slice::from_ref))
        }
    }

    pub fn push_entire_slice(&mut self, input: &[&[T]; N]) -> bool {
        let len = channel_len(input.map(|s| s.len()));
        unsafe { self.raw.push(input, len) }
    }

    pub fn push_partial_slice(&mut self, input: &[&[T]; N]) -> usize {
        // At least one element, so when nothing fits the push fails, and flushes if it has to.
        let count = channel_len(input.map(|s| s.len())).min(self.slots().max(1));
        if self.push_entire_slice(&input.map(|s| &s[..count])) {
            count
        } else {
            0
        }
    }

    pub fn flush(&mut self) {
        self.raw.flush()
    }

    pub fn slots(&self) -> usize {
        (self.raw.free() / Self::ELEM_BYTES) as usize
    }

    pub fn is_full(&self) -> bool {
        self.slots() == 0
    }

    pub fn capacity(&self) -> usize {
        (self.raw.capacity() / Self::ELEM_BYTES) as usize
    }

    pub fn is_abandoned(&self) -> bool {
        self.raw.is_abandoned()
    }
}

/// The reading end. `C`, the [`ConsumerPolicy`], decides how it reads the ring, and what it
/// leaves of it in the cache.
pub struct Consumer<T: Copy, const N: usize, C: ConsumerPolicy = Auto> {
    raw: raw_consumer::Consumer<N, C>,
    _t: PhantomData<T>,
}

impl<T: Copy, const N: usize, C: ConsumerPolicy> Consumer<T, N, C> {
    const ELEM_BYTES: u64 = elem_bytes::<T, N>();

    /// Pops the oldest element, if there is one. Read with plain loads, then handed to the
    /// policy's [`before_release`](ConsumerPolicy::before_release).
    pub fn pop(&mut self) -> Option<[T; N]> {
        let value = self.peek()?;
        self.release_read(1);
        Some(value)
    }

    /// The oldest element, if there is one, left in place. Read with plain loads, whatever the
    /// policy.
    pub fn peek(&self) -> Option<[T; N]> {
        if self.is_empty() {
            return None;
        }
        let tail = self.raw.tail();
        Some(array::from_fn(|channel| self.element(channel, tail)))
    }

    pub fn pop_entire_slice(&mut self, output: &mut [&mut [T]; N]) -> bool {
        let len = channel_len(output.each_ref().map(|s| s.len()));
        if len > self.slots() {
            return false;
        }
        self.pop_into(output, len);
        true
    }

    pub fn pop_partial_slice(&mut self, output: &mut [&mut [T]; N]) -> usize {
        let count = channel_len(output.each_ref().map(|s| s.len())).min(self.slots());
        self.pop_into(output, count);
        count
    }

    /// The oldest `n` elements, read in place, if there are that many.
    pub fn read_chunk(&mut self, n: usize) -> Option<ReadChunk<'_, T, N, C>> {
        if n > self.slots() {
            return None;
        }
        Some(ReadChunk {
            consumer: self,
            len: n,
        })
    }

    pub fn slots(&self) -> usize {
        (self.raw.available() / Self::ELEM_BYTES) as usize
    }

    pub fn is_empty(&self) -> bool {
        self.slots() == 0
    }

    pub fn capacity(&self) -> usize {
        (self.raw.capacity() / Self::ELEM_BYTES) as usize
    }

    pub fn is_abandoned(&self) -> bool {
        self.raw.is_abandoned()
    }

    // The caller checked `slots`, whose Acquire load of `head` orders the reads. `tail` is loaded
    // once for every channel and the release: the compiler doesn't merge atomic loads.
    fn pop_into(&mut self, output: &mut [&mut [T]; N], count: usize) {
        let tail = self.raw.tail();
        for (channel, out) in output.iter_mut().enumerate() {
            // SAFETY: published, and only the producer writes, past `head`.
            unsafe { self.raw.copy(channel, tail, &mut out[..count]) };
        }
        self.raw.release(tail, count as u64 * Self::ELEM_BYTES);
    }

    // The caller checked `slots`, and `tail` is the consumer's.
    fn element(&self, channel: usize, tail: u64) -> T {
        // SAFETY: published, and only the producer writes, past `head`.
        unsafe { ring::read_element(self.raw.ring(channel), tail) }
    }

    // For elements read any other way than with `pop_into`.
    fn release_read(&mut self, count: usize) {
        self.raw.release_read(count as u64 * Self::ELEM_BYTES);
    }
}

/// The oldest elements, read in place by the user's own loads, so the policy changes nothing
/// about how they're loaded: it gets them only when they're committed.
pub struct ReadChunk<'a, T: Copy, const N: usize, C: ConsumerPolicy = Auto> {
    consumer: &'a mut Consumer<T, N, C>,
    len: usize,
}

impl<T: Copy, const N: usize, C: ConsumerPolicy> ReadChunk<'_, T, N, C> {
    pub fn as_slices(&self, channel: usize) -> (&[T], &[T]) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let bytes = self.len as u64 * Consumer::<T, N, C>::ELEM_BYTES;
        let raw = &self.consumer.raw;
        // SAFETY: the chunk was published, and borrows the consumer, so it isn't released.
        let (first, second) = unsafe { raw.ring(channel).slices(raw.tail(), bytes) };
        (elements(first), elements(second))
    }

    pub fn as_raw(&self, channel: usize) -> RawChannel<'_, T> {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let raw = &self.consumer.raw;
        RawChannel::new(raw.ring(channel), raw.tail(), self.len)
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Pops the first `n` elements of the chunk, after handing them to the policy's
    /// [`before_release`](ConsumerPolicy::before_release).
    pub fn commit(self, n: usize) {
        assert!(n <= self.len, "cannot commit more than the chunk holds");
        self.consumer.release_read(n);
    }

    /// Pops the whole chunk, as [`commit`](Self::commit) does.
    pub fn commit_all(self) {
        self.consumer.release_read(self.len);
    }
}

fn channel_len<const N: usize>(lens: [usize; N]) -> usize {
    let len = lens[0];
    assert!(
        lens.iter().all(|&l| l == len),
        "channels must have equal lengths"
    );
    len
}

/// ```compile_fail,E0080
/// let (_, mut consumer) = stream_ring::lockstep::StreamRing::<[u8; 3], 1>::new(1);
/// consumer.read_chunk(0).unwrap().as_slices(0);
/// ```
/// ```compile_fail,E0080
/// let (_, mut consumer) = stream_ring::lockstep::StreamRing::<[u8; 3], 1>::new(1);
/// consumer.read_chunk(0).unwrap().as_raw(0);
/// ```
/// ```compile_fail,E0080
/// stream_ring::lockstep::StreamRing::<[u8; 256], 1>::new(1);
/// ```
/// ```compile_fail,E0080
/// stream_ring::lockstep::StreamRing::<(), 1>::new(1);
/// ```
/// ```compile_fail,E0080
/// stream_ring::lockstep::StreamRing::<f32, 0>::new(1);
/// ```
/// ```compile_fail,E0080
/// stream_ring::lockstep::StreamRing::<[u8; 3], 1>::new_prefaulted(1, [0; 3]);
/// ```
#[cfg(doctest)]
pub struct RejectedElements;
