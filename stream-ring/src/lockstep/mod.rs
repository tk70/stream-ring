mod consumer_policy;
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

const fn elem_bytes<T, const N: usize>() -> u64 {
    assert!(N > 0);
    line::elem_bytes::<T>()
}

/// Makes the two ends of a ring of `N` channels of `T`. `C` decides how the consumer reads the
/// ring out. What the producer pushes becomes visible when it [releases](Producer::release) or
/// [flushes](Producer::flush).
///
/// `T` must have no padding: every byte of it initialized, as in `f32`, `[f32; 8]` or a
/// `#[repr(C)]` struct of such fields with no gaps. Lines of elements go to the ring through
/// vector registers, and a padding byte, uninitialized, in a vector value is undefined behaviour.
/// The compiler can't check this.
pub struct StreamRing<T: Copy, const N: usize, C: ConsumerPolicy = Auto>(PhantomData<(T, C)>);

impl<T: Copy, const N: usize, C: ConsumerPolicy> StreamRing<T, N, C> {
    #[allow(clippy::new_ret_no_self)]
    pub fn new(capacity: usize) -> (Producer<T, N>, Consumer<T, N, C>) {
        Self::split(Self::shared(capacity))
    }

    /// Like [`new`](Self::new), and first writes `fill` to every slot of every channel, so the
    /// producer never faults a page in. The ring is still empty: nothing is pushed.
    ///
    /// Each slot holds `fill` until the producer overwrites it, so the whole ring a
    /// [`RawChannel`] points at is initialized, not only its chunk. The stores are non-temporal:
    /// the rings don't end up in the cache. `T` must be a power of two in size, as for
    /// [`ReadChunk::as_raw`]: other elements have no fixed slots in the ring.
    pub fn new_prefaulted(capacity: usize, fill: T) -> (Producer<T, N>, Consumer<T, N, C>) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let mut shared = Self::shared(capacity);
        shared.fill(&line_of(fill));
        Self::split(shared)
    }

    fn shared(capacity: usize) -> shared::Shared<N> {
        let bytes = (capacity as u64)
            .checked_mul(Producer::<T, N>::ELEM_BYTES)
            .expect("capacity overflow");
        shared::Shared::new(bytes)
    }

    fn split(shared: shared::Shared<N>) -> (Producer<T, N>, Consumer<T, N, C>) {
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

/// The writing end. Pushes and writes become visible only when it [releases](Self::release) or
/// [flushes](Self::flush), and always whole: each push or write is a unit the consumer sees all
/// of, or none of.
///
/// Where to release is up to the user. The non-temporal stores are weakly ordered, so a release
/// fences before it publishes, which waits until the stores before it are done. Released before
/// the next push, it waits for the pushes before, and their stores have had time to finish: the
/// best throughput, and the newest push waits for the next release. Released right after a push,
/// the push is visible at once, and the release waits for its stores.
///
/// A push or write that doesn't fit releases, so the consumer can free the room it needs, and
/// flushes too if it wouldn't fit even once the consumer drained all it could be given: the
/// staged bytes hold room nothing else frees.
pub struct Producer<T: Copy, const N: usize> {
    raw: raw_producer::Producer<N>,
    // Invariant in `T`: a `Producer<&'static str>` that could pass for a `Producer<&'a str>` would
    // take a `&'a str` that the consumer pops as `&'static`.
    _t: PhantomData<(T, fn(T))>,
}

impl<T: Copy, const N: usize> Producer<T, N> {
    const ELEM_BYTES: u64 = elem_bytes::<T, N>();

    #[inline]
    pub fn push(&mut self, value: [T; N]) -> bool {
        if const { Self::ELEM_BYTES.is_power_of_two() } {
            // SAFETY: a power of two, at most a line (checked by `elem_bytes`).
            unsafe { self.raw.push_single(value) }
        } else {
            self.push_entire_slice(&value.each_ref().map(slice::from_ref))
        }
    }

    #[inline]
    pub fn push_entire_slice(&mut self, input: &[&[T]; N]) -> bool {
        let len = channel_len(input.map(|s| s.len()));
        unsafe { self.raw.push(input, len) }
    }

    #[inline]
    pub fn push_partial_slice(&mut self, input: &[&[T]; N]) -> usize {
        // At least one element, so when nothing fits the push fails, and flushes if it has to.
        let count = channel_len(input.map(|s| s.len())).min(self.slots().max(1));
        if self.push_entire_slice(&input.map(|s| &s[..count])) {
            count
        } else {
            0
        }
    }

    /// Reserves room for `len` elements and hands an [`Appender`] to `fill`, which appends them,
    /// in segments, without a buffer between: each element goes straight to the staging line, and
    /// each whole line from there to the rings with non-temporal stores. Returns false, calling
    /// nothing, when they don't fit.
    ///
    /// `len` is the most `fill` may append; it may append fewer. `T` must be a power of two in
    /// size, so an element never crosses a line. If `fill` panics, the write is undone, and the
    /// consumer never sees any of it.
    ///
    /// ```
    /// use stream_ring::lockstep::StreamRing;
    ///
    /// let (mut producer, _consumer) = StreamRing::<f32, 1>::new(64);
    /// let (re, im) = ([1.0f64, 2.0], [3.0f64, 4.0]);
    /// assert!(producer.write(4, |w| {
    ///     w.append_map(&re, |&v| [v as f32]);
    ///     w.append_map(&im, |&v| [v as f32]);
    /// }));
    /// ```
    #[inline]
    pub fn write(&mut self, len: usize, fill: impl FnOnce(&mut Appender<'_, T, N>)) -> bool {
        const { assert!(size_of::<T>().is_power_of_two()) };
        // SAFETY: a power of two, at most a line (checked by `elem_bytes`), and the `Appender`
        // appends `T`s, at most `len`.
        unsafe {
            self.raw.write::<T>(len, |raw| {
                fill(&mut Appender {
                    raw,
                    left: len,
                    _t: PhantomData,
                })
            })
        }
    }

    /// Publishes every push and write whose bytes are all in the ring. Every one that ends in the
    /// staged line waits, for a later release once later pushes fill that line, or for
    /// [`flush`](Self::flush). A fence and a store, and only when there is something new.
    #[inline]
    pub fn release(&mut self) {
        self.raw.release()
    }

    /// Writes the staged bytes to the ring with plain stores, and publishes everything pushed.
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

/// Appends the elements a [`Producer::write`] reserved, in order, a segment per call.
pub struct Appender<'a, T: Copy, const N: usize> {
    raw: &'a mut raw_producer::Producer<N>,
    left: usize,
    _t: PhantomData<T>,
}

impl<T: Copy, const N: usize> Appender<'_, T, N> {
    /// Appends `n` elements, element `i` from `f(i)`, `i` counting from 0 in this segment.
    ///
    /// # Panics
    /// If `n` is more than [`left`](Self::left).
    #[inline(always)]
    pub fn append_with(&mut self, n: usize, f: impl FnMut(usize) -> [T; N]) {
        assert!(n <= self.left, "appending more than the write reserved");
        self.left -= n;
        // SAFETY: in the write's `fill`, with its `T`, and no more than it has left.
        unsafe { self.raw.append(n, f) }
    }

    /// Appends an element made by `f` from each of `src`, in order.
    ///
    /// # Panics
    /// If `src` is longer than [`left`](Self::left).
    #[inline(always)]
    pub fn append_map<S>(&mut self, src: &[S], mut f: impl FnMut(&S) -> [T; N]) {
        // SAFETY: `append_with` asks for indices below `src.len()` only.
        self.append_with(src.len(), |i| f(unsafe { src.get_unchecked(i) }))
    }

    /// Elements the write still has room for.
    #[inline]
    pub fn left(&self) -> usize {
        self.left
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
    pub fn peek(&mut self) -> Option<[T; N]> {
        if self.is_empty() {
            return None;
        }
        Some(array::from_fn(|channel| self.element(channel)))
    }

    pub fn pop_entire_slice(&mut self, output: &mut [&mut [T]; N]) -> bool {
        let len = channel_len(output.each_ref().map(|s| s.len()));
        if len > self.available(len) {
            return false;
        }
        self.pop_into(output, len);
        true
    }

    pub fn pop_partial_slice(&mut self, output: &mut [&mut [T]; N]) -> usize {
        let len = channel_len(output.each_ref().map(|s| s.len()));
        let count = len.min(self.available(len));
        self.pop_into(output, count);
        count
    }

    /// The oldest `n` elements, read in place, if there are that many.
    pub fn read_chunk(&mut self, n: usize) -> Option<ReadChunk<'_, T, N, C>> {
        if n > self.available(n) {
            return None;
        }
        Some(ReadChunk {
            consumer: self,
            len: n,
        })
    }

    /// Elements there are to pop now. Loads the head.
    pub fn slots(&mut self) -> usize {
        (self.raw.refresh() / Self::ELEM_BYTES) as usize
    }

    /// Whether there is no element to pop now. Loads the head only if the last load left none.
    pub fn is_empty(&mut self) -> bool {
        self.available(1) == 0
    }

    pub fn capacity(&self) -> usize {
        (self.raw.capacity() / Self::ELEM_BYTES) as usize
    }

    pub fn is_abandoned(&self) -> bool {
        self.raw.is_abandoned()
    }

    /// Elements there are to pop, at least `wanted` if there are: loads the head only when the
    /// last load leaves fewer.
    #[inline]
    fn available(&mut self, wanted: usize) -> usize {
        let bytes = (wanted as u64).saturating_mul(Self::ELEM_BYTES);
        (self.raw.available(bytes) / Self::ELEM_BYTES) as usize
    }

    // The caller checked `available`, whose Acquire load of `head` orders the reads.
    fn pop_into(&mut self, output: &mut [&mut [T]; N], count: usize) {
        for (channel, out) in output.iter_mut().enumerate() {
            // SAFETY: published, and only the producer writes, past `head`.
            unsafe { self.raw.copy(channel, &mut out[..count]) };
        }
        self.raw.release(count as u64 * Self::ELEM_BYTES);
    }

    // The caller checked `available`.
    fn element(&self, channel: usize) -> T {
        // SAFETY: published, and only the producer writes, past `head`.
        unsafe { ring::read_element(self.raw.ring(channel), self.raw.tail()) }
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

/// ```compile_fail,E0505
/// let (mut producer, _consumer) = stream_ring::lockstep::StreamRing::<&'static str, 1>::new(64);
/// let text = String::from("freed before the consumer pops it");
/// producer.push([&text]);
/// drop(text);
/// ```
#[cfg(doctest)]
pub struct RejectedLifetimes;
