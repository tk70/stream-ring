mod consumer_policy;
mod raw_consumer;
mod raw_producer;
mod shared;

use core::array;
use core::marker::PhantomData;
use core::slice;
use std::sync::Arc;

use crate::line::{self, tiles_line};
use crate::ring::{self, elements};

pub use crate::ring::RawChannel;
pub use consumer_policy::{
    Auto, ConsumerPolicy, FlushAfter, FlushLagged, Memcpy, NtLoad, PrefetchNt,
};

const fn elem_bytes<T, const N: usize>() -> u64 {
    assert!(N > 0);
    line::elem_bytes::<T>()
}

/// Creates a [`Producer`] and a [`Consumer`] for `N` synchronized channels of `T`.
///
/// `N` must be positive. `T` must have a nonzero size, an alignment of at
/// most 128 bytes, and no padding or uninitialized bytes. `C` selects the
/// [`ConsumerPolicy`] and defaults to [`Auto`].
///
/// ```
/// use stream_ring::lockstep::StreamRing;
///
/// let (producer, consumer) = StreamRing::<u32, 3>::new(1024);
/// assert_eq!(producer.capacity(), 1024); // Per channel.
/// ```
pub struct StreamRing<T: Copy, const N: usize, C: ConsumerPolicy = Auto>(PhantomData<(T, C)>);

impl<T: Copy, const N: usize, C: ConsumerPolicy> StreamRing<T, N, C> {
    /// Creates an empty ring with room for at least `capacity` elements per channel.
    /// Each channel's allocation rounds up to a power of two in bytes, at least 128
    /// and at least one element.
    ///
    /// # Panics
    /// Panics if the allocation size overflows.
    #[allow(clippy::new_ret_no_self)]
    pub fn new(capacity: usize) -> (Producer<T, N>, Consumer<T, N, C>) {
        Self::split(Self::shared(capacity))
    }

    /// Like [`new`](Self::new), but writes `fill` to every slot during construction.
    /// The ring starts empty.
    ///
    /// This moves first-touch page faults to construction and initializes the
    /// entire allocation behind each [`RawChannel`]. Requires a power-of-two
    /// element size.
    pub fn new_prefaulted(capacity: usize, fill: T) -> (Producer<T, N>, Consumer<T, N, C>) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let mut shared = Self::shared(capacity);
        shared.fill(fill);
        Self::split(shared)
    }

    fn shared(capacity: usize) -> shared::Shared<N> {
        // At least one element: the smallest ring is a line, and an element can be larger.
        let bytes = (capacity.max(1) as u64)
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

/// Writes all `N` channels together for a single [`Consumer`], using non-temporal
/// stores for full lines on supported targets.
pub struct Producer<T: Copy, const N: usize> {
    raw: raw_producer::Producer<N>,
    // Invariant in `T`: a `Producer<&'static str>` that could pass for a `Producer<&'a str>` would
    // take a `&'a str` that the consumer pops as `&'static`.
    _t: PhantomData<(T, fn(T))>,
}

impl<T: Copy, const N: usize> Producer<T, N> {
    const ELEM_BYTES: u64 = elem_bytes::<T, N>();

    /// Appends one value per channel. Returns `false` if the ring is full.
    ///
    /// Success does not publish the element. Call [`release`](Self::release)
    /// to publish complete lines or [`flush`](Self::flush) to include staged data.
    ///
    /// A push or write that fails for lack of space publishes earlier data
    /// so the consumer can make room.
    #[inline]
    pub fn push(&mut self, value: [T; N]) -> bool {
        // A `const` condition, so `T` only ever compiles to one of the two.
        if const { tiles_line::<T>() } {
            // SAFETY: a power of two, at most a line.
            unsafe { self.raw.push_single(value) }
        } else {
            self.push_entire_slice(&value.each_ref().map(slice::from_ref))
        }
    }

    /// Appends one slice per channel, or returns `false` and appends nothing.
    /// The data does not become automatically visible to the [`Consumer`].
    /// See [`push`](Self::push) for publication details and full-ring behavior.
    ///
    /// # Panics
    /// Panics if the slices have different lengths.
    #[inline]
    pub fn push_entire_slice(&mut self, input: &[&[T]; N]) -> bool {
        let len = channel_len(input.map(|s| s.len()));
        unsafe { self.raw.push(input, len) }
    }

    /// Appends the longest prefix that fits, taking the same number of values
    /// The data does not become automatically visible to the [`Consumer`].
    /// See [`push`](Self::push) for publication details.
    ///
    /// # Panics
    /// Panics if the slices have different lengths.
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

    /// Generates up to `len` elements directly into the ring.
    /// Returns `false` without calling `fill` if `len` won't fit.
    /// See [`push`](Self::push) for publication details.
    ///
    /// Unused space remains free. If `fill` unwinds, only elements appended
    /// by this call are discarded.
    /// Requires a power-of-two size for `T`, at most 128 bytes.
    ///
    /// ```
    /// use stream_ring::lockstep::StreamRing;
    ///
    /// let (mut producer, mut consumer) = StreamRing::<f32, 2>::new(64);
    /// let points = [(1.0_f64, 2.0), (3.0, 4.0)];
    /// assert!(producer.write(points.len() + 1, |w| {
    ///     w.append_with(1, |_| [0.0, 0.0]);
    ///     w.append_map(&points, |&(x, y)| [x as f32, y as f32]);
    /// }));
    /// producer.flush();
    /// assert_eq!(consumer.slots(), 3);
    /// ```
    #[inline]
    pub fn write(&mut self, len: usize, fill: impl FnOnce(&mut Appender<'_, T, N>)) -> bool {
        const {
            assert!(
                tiles_line::<T>(),
                "`write` takes elements of a power-of-two size, at most 128 bytes"
            )
        };
        // SAFETY: a power of two, at most a line, and the `Appender` appends `T`s, at most `len`.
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

    /// Makes complete elements visible to the [`Consumer`] across all channels at once.
    /// The producer may stall until earlier non-temporal stores become globally visible.
    /// See [Hiding store latency](#hiding-store-latency).
    ///
    /// The producer stages partial 128-byte lines per channel. If any part of an element is still staged,
    /// `release` skips that element, so the consumer may see only a prefix of a push or write.
    /// To make **all** pushed elements visible now, call [`flush`](Self::flush).
    ///
    /// ```
    /// # use stream_ring::lockstep::StreamRing;
    /// let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(64);
    /// assert!(producer.push_entire_slice(&[&[7; 33]])); // One full line plus one u32.
    ///
    /// producer.release();
    /// for _ in 0..32 {
    ///     assert_eq!(consumer.pop(), Some([7]));
    /// }
    /// assert_eq!(consumer.pop(), None); // The last value is still staged.
    ///
    /// producer.flush();
    /// assert_eq!(consumer.pop(), Some([7]));
    /// ```
    ///
    /// # Hiding store latency
    ///
    /// One store fence and one cursor update publish all channels together.
    /// Immediately after a push, the fence can stall the producer for tens to hundreds of cycles.
    /// To hide this latency, do useful work between the push and `release`:
    ///
    /// ```
    /// # use stream_ring::lockstep::StreamRing;
    /// # let (mut producer, _consumer) = StreamRing::<u32, 1>::new(128);
    /// assert!(producer.push_entire_slice(&[&[1; 64]]));
    /// producer.release(); // May stall on the preceding stores.
    ///
    /// assert!(producer.push_entire_slice(&[&[2; 64]]));
    /// // Prepare the next batch while the stores complete.
    /// producer.release();
    /// ```
    ///
    /// If the consumer can tolerate a delay of one batch, publish at the start of the next iteration instead:
    ///
    /// ```
    /// # use stream_ring::lockstep::StreamRing;
    /// # let (mut producer, _consumer) = StreamRing::<u32, 1>::new(256);
    /// for batch in [[1; 64], [2; 64]] {
    ///     producer.release(); // Publish the previous batch.
    ///     assert!(producer.push_entire_slice(&[&batch]));
    ///     // Do independent work before the next fence.
    /// }
    /// producer.flush(); // Publish the final batch.
    /// ```
    #[inline]
    pub fn release(&mut self) {
        self.raw.release()
    }

    /// Makes **all** pushed elements visible to the [`Consumer`], including those [`release`](Self::release)
    /// leaves staged. Dropping the producer also flushes it.
    ///
    /// Like `release`, `flush` can stall the producer until earlier non-temporal stores become globally visible.
    /// See [Hiding store latency](#hiding-store-latency).
    ///
    /// The producer uses ordinary stores for staged bytes and for subsequent writes to the rest of each partial line.
    /// Flushing after every push can be slower than using a conventional SPSC ring.
    /// Prefer [`release`](Self::release) when the consumer can tolerate delayed visibility.
    pub fn flush(&mut self) {
        self.raw.flush()
    }

    /// Returns how many more elements fit. Staged data counts as used.
    pub fn slots(&self) -> usize {
        (self.raw.free() / Self::ELEM_BYTES) as usize
    }

    /// Returns `true` if there is no room for another element.
    pub fn is_full(&self) -> bool {
        self.slots() == 0
    }

    /// Returns the capacity in whole elements per channel. It can exceed the
    /// requested count because each allocation rounds up to a power of two
    /// in bytes, with a minimum of 128 bytes.
    pub fn capacity(&self) -> usize {
        (self.raw.capacity() / Self::ELEM_BYTES) as usize
    }

    /// Returns `true` if the consumer has been dropped.
    pub fn is_abandoned(&self) -> bool {
        self.raw.is_abandoned()
    }
}

/// Builds a single [`Producer::write`] from successive segments.
pub struct Appender<'a, T: Copy, const N: usize> {
    raw: &'a mut raw_producer::Producer<N>,
    left: usize,
    _t: PhantomData<T>,
}

impl<T: Copy, const N: usize> Appender<'_, T, N> {
    /// Calls `f` for each index in `0..n`, appending one value per channel.
    /// Each call to `append_with` starts at index zero.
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

    /// Maps each value in `src` to one `[T; N]` and appends the results in order.
    ///
    /// # Panics
    /// If `src` is longer than [`left`](Self::left).
    #[inline(always)]
    pub fn append_map<S>(&mut self, src: &[S], mut f: impl FnMut(&S) -> [T; N]) {
        // SAFETY: `append_with` asks for indices below `src.len()` only.
        self.append_with(src.len(), |i| f(unsafe { src.get_unchecked(i) }))
    }

    /// Returns how many more elements this write can append.
    #[inline]
    pub fn left(&self) -> usize {
        self.left
    }
}

/// Reads all `N` channels in FIFO order. Each pop or chunk commit immediately
/// returns space to the producer. `C` selects the [`ConsumerPolicy`].
pub struct Consumer<T: Copy, const N: usize, C: ConsumerPolicy = Auto> {
    raw: raw_consumer::Consumer<N, C>,
    _t: PhantomData<T>,
}

impl<T: Copy, const N: usize, C: ConsumerPolicy> Consumer<T, N, C> {
    const ELEM_BYTES: u64 = elem_bytes::<T, N>();

    /// Removes the oldest published element, or returns `None` if empty.
    /// The result contains one value per channel.
    pub fn pop(&mut self) -> Option<[T; N]> {
        let value = self.peek()?;
        self.release_read(1);
        Some(value)
    }

    /// Returns the next element without removing it, or `None` if empty.
    pub fn peek(&mut self) -> Option<[T; N]> {
        if self.is_empty() {
            return None;
        }
        Some(array::from_fn(|channel| self.element(channel)))
    }

    /// Fills one output slice per channel. If too few elements are available,
    /// returns `false` without changing the slices or consuming data.
    ///
    /// # Panics
    /// Panics if the slices have different lengths.
    pub fn pop_entire_slice(&mut self, output: &mut [&mut [T]; N]) -> bool {
        let len = channel_len(output.each_ref().map(|s| s.len()));
        if len > self.available(len) {
            return false;
        }
        self.pop_into(output, len);
        true
    }

    /// Pops as many elements as are available and fit in `output`. Returns the
    /// number copied into the start of each slice, leaving the rest unchanged.
    ///
    /// # Panics
    /// Panics if the slices have different lengths.
    pub fn pop_partial_slice(&mut self, output: &mut [&mut [T]; N]) -> usize {
        let len = channel_len(output.each_ref().map(|s| s.len()));
        let count = len.min(self.available(len));
        self.pop_into(output, count);
        count
    }

    /// Borrows the next `n` elements across all channels, or returns `None` if
    /// fewer are available. Dropping the chunk without committing consumes nothing.
    ///
    /// ```
    /// # use stream_ring::lockstep::StreamRing;
    /// let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(64);
    /// assert!(producer.push_entire_slice(&[&[1, 2, 3], &[10, 20, 30]]));
    /// producer.flush();
    ///
    /// let chunk = consumer.read_chunk(3).unwrap();
    /// let (first, second) = chunk.as_slices(1);
    /// assert_eq!(first.iter().chain(second).sum::<u32>(), 60);
    /// chunk.commit(2); // Advance both channels.
    /// assert_eq!(consumer.pop(), Some([3, 30]));
    /// ```
    pub fn read_chunk(&mut self, n: usize) -> Option<ReadChunk<'_, T, N, C>> {
        if n > self.available(n) {
            return None;
        }
        Some(ReadChunk {
            consumer: self,
            len: n,
        })
    }

    /// Returns the number of published, unread elements per channel.
    pub fn slots(&mut self) -> usize {
        (self.raw.refresh() / Self::ELEM_BYTES) as usize
    }

    /// Returns `true` if there are no published elements left to read.
    pub fn is_empty(&mut self) -> bool {
        self.available(1) == 0
    }

    /// Returns the capacity in whole elements per channel. It can exceed the
    /// requested count because each allocation rounds up to a power of two
    /// in bytes, with a minimum of 128 bytes.
    pub fn capacity(&self) -> usize {
        (self.raw.capacity() / Self::ELEM_BYTES) as usize
    }

    /// Returns `true` after the producer has flushed and been dropped.
    /// Unread elements remain available.
    pub fn is_abandoned(&self) -> bool {
        self.raw.is_abandoned()
    }

    /// Refreshes the cached head only if it accounts for fewer than `wanted` elements.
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

/// A borrowed prefix of all channels. Read individual channels in place and
/// commit the same number of elements across all of them.
pub struct ReadChunk<'a, T: Copy, const N: usize, C: ConsumerPolicy = Auto> {
    consumer: &'a mut Consumer<T, N, C>,
    len: usize,
}

impl<T: Copy, const N: usize, C: ConsumerPolicy> ReadChunk<'_, T, N, C> {
    /// Returns `channel` in read order, split at the end of the ring.
    /// The second slice is empty unless the chunk wraps.
    /// Requires a power-of-two size for `T`.
    ///
    /// # Panics
    /// Panics if `channel >= N`.
    pub fn as_slices(&self, channel: usize) -> (&[T], &[T]) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let bytes = self.len as u64 * Consumer::<T, N, C>::ELEM_BYTES;
        let raw = &self.consumer.raw;
        // SAFETY: the chunk was published, and borrows the consumer, so it isn't released.
        let (first, second) = unsafe { raw.ring(channel).slices(raw.tail(), bytes) };
        (elements(first), elements(second))
    }

    /// Returns the channel's base pointer and the chunk's range in elements.
    /// Requires a power-of-two size for `T`. See [`RawChannel`] for access limits.
    ///
    /// # Panics
    /// Panics if `channel >= N`.
    pub fn as_raw(&self, channel: usize) -> RawChannel<'_, T> {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let raw = &self.consumer.raw;
        RawChannel::new(raw.ring(channel), raw.tail(), self.len)
    }

    /// Number of elements per channel in this chunk.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` for a zero-length chunk.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Consumes the first `n` elements of every channel and returns their
    /// space to the producer. The rest remain available.
    ///
    /// # Panics
    /// Panics if `n` exceeds the chunk length.
    pub fn commit(self, n: usize) {
        assert!(n <= self.len, "cannot commit more than the chunk holds");
        self.consumer.release_read(n);
    }

    /// Consumes the entire chunk and returns its space to the producer.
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
/// let (mut producer, _) = stream_ring::lockstep::StreamRing::<[u8; 256], 1>::new(1);
/// producer.write(0, |_| {});
/// ```
/// ```compile_fail,E0080
/// #[derive(Clone, Copy)]
/// #[repr(align(256))]
/// struct Overaligned([u8; 256]);
/// stream_ring::lockstep::StreamRing::<Overaligned, 1>::new(1);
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
