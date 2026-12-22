mod raw_consumer;
mod raw_producer;
mod shared;

use core::marker::PhantomData;
use core::slice;
use std::sync::Arc;

use crate::line::{LINE_BYTES, elem_bytes, tiles_line};
use crate::ring::{self, RingPtr, elements};

pub use crate::ring::RawChannel;

/// Creates a [`Producer`] and a [`Consumer`] for independently sized channels of `T`.
///
/// `T` must have a nonzero size, an alignment of at most 128 bytes, and no
/// padding or uninitialized bytes.
///
/// ```
/// use stream_ring::independent::StreamRing;
///
/// let (producer, consumer) = StreamRing::<u32>::new(&[64, 1024]);
/// assert_eq!(producer.channel_count(), 2);
/// assert_eq!(consumer.capacity(1), 1024);
/// ```
pub struct StreamRing<T: Copy>(PhantomData<T>);

impl<T: Copy> StreamRing<T> {
    /// Creates one empty channel per entry in `capacities`.
    ///
    /// Each entry specifies a minimum number of elements. The allocation rounds
    /// up to a power of two in bytes. An empty slice creates zero channels.
    ///
    /// # Panics
    /// Panics if any requested channel occupies 128 bytes or less, or its size overflows.
    #[allow(clippy::new_ret_no_self)]
    pub fn new(capacities: &[usize]) -> (Producer<T>, Consumer<T>) {
        Self::split(Self::shared(capacities))
    }

    /// Like [`new`](Self::new), but writes `fill` to every slot during construction.
    /// The channels start empty.
    ///
    /// This moves first-touch page faults to construction and initializes the
    /// entire allocation behind each [`RawChannel`]. Requires a power-of-two
    /// element size.
    pub fn new_prefaulted(capacities: &[usize], fill: T) -> (Producer<T>, Consumer<T>) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let mut shared = Self::shared(capacities);
        shared.fill(fill);
        Self::split(shared)
    }

    fn shared(capacities: &[usize]) -> shared::Shared {
        let elem = Producer::<T>::ELEM_BYTES;
        let bytes = capacities.iter().map(|&capacity| {
            let bytes = (capacity as u64)
                .checked_mul(elem)
                .expect("capacity overflow");
            assert!(
                bytes > LINE_BYTES,
                "a channel must take more than one line ({LINE_BYTES} bytes)"
            );
            bytes
        });
        shared::Shared::new(bytes)
    }

    fn split(shared: shared::Shared) -> (Producer<T>, Consumer<T>) {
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

/// Writes to individual channels for a single [`Consumer`], using non-temporal
/// stores for full lines on supported targets.
pub struct Producer<T: Copy> {
    raw: raw_producer::Producer,
    // Invariant in `T`: a `Producer<&'static str>` that could pass for a `Producer<&'a str>` would
    // take a `&'a str` that the consumer pops as `&'static`.
    _t: PhantomData<(T, fn(T))>,
}

impl<T: Copy> Producer<T> {
    const ELEM_BYTES: u64 = elem_bytes::<T>();

    /// Appends `value` to `channel`. Returns `false` if the channel is full.
    ///
    /// Success does not publish the value. Call [`release`](Self::release)
    /// to publish complete lines or [`flush`](Self::flush) to include staged data.
    ///
    /// A push or write that fails for lack of space publishes earlier data
    /// so the consumer can make room.
    #[inline]
    pub fn push(&mut self, channel: usize, value: T) -> bool {
        // A `const` condition, so `T` only ever compiles to one of the two.
        if const { tiles_line::<T>() } {
            // SAFETY: a power of two, at most a line.
            unsafe { self.raw.push_single(channel, value) }
        } else {
            self.push_entire_slice(channel, slice::from_ref(&value))
        }
    }

    /// Appends all of `input` to `channel`, or returns `false` and appends nothing.
    ///
    /// Success does not make the data visible to the [`Consumer`].
    /// See [`push`](Self::push) for publication and full-channel behavior.
    #[inline]
    pub fn push_entire_slice(&mut self, channel: usize, input: &[T]) -> bool {
        // SAFETY: `input` has `input.len()` elements.
        unsafe { self.raw.push(channel, input.as_ptr(), input.len()) }
    }

    /// Appends the longest prefix of `input` that fits in `channel`.
    /// Returns the number of elements appended.
    ///
    /// Appended elements are not automatically visible to the [`Consumer`].
    /// See [`push`](Self::push) for publication details.
    #[inline]
    pub fn push_partial_slice(&mut self, channel: usize, input: &[T]) -> usize {
        let room = self.raw.room_for(channel, size_of_val(input) as u64);
        let count = input.len().min((room / Self::ELEM_BYTES) as usize);
        if count != 0 {
            let pushed = self.push_entire_slice(channel, &input[..count]);
            debug_assert!(pushed);
        } else if !input.is_empty() {
            self.raw.failed::<T>(channel, Self::ELEM_BYTES);
        }
        count
    }

    /// Generates up to `len` elements directly into `channel`.
    /// Returns `false` without calling `fill` if `len` won't fit.
    /// See [`push`](Self::push) for publication details.
    ///
    /// Unused space remains free. If `fill` unwinds, only elements appended
    /// by this call are discarded.
    /// Requires a power-of-two size for `T`, at most 128 bytes.
    ///
    /// ```
    /// use stream_ring::independent::StreamRing;
    ///
    /// let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    /// let values = [3u16, 5, 8];
    /// assert!(producer.write(0, values.len() + 1, |w| {
    ///     w.append_with(1, |_| values.len() as u32); // Length prefix.
    ///     w.append_map(&values, |&v| u32::from(v));
    /// }));
    /// producer.flush();
    /// assert_eq!(consumer.pop(0), Some(3));
    /// ```
    #[inline]
    pub fn write(
        &mut self,
        channel: usize,
        len: usize,
        fill: impl FnOnce(&mut Appender<'_, T>),
    ) -> bool {
        const {
            assert!(
                tiles_line::<T>(),
                "`write` takes elements of a power-of-two size, at most 128 bytes"
            )
        };
        // SAFETY: a power of two, at most a line, and the `Appender` appends `T`s, at most `len`.
        unsafe {
            self.raw.write::<T>(channel, len, |channel| {
                fill(&mut Appender {
                    channel,
                    left: len,
                    _t: PhantomData,
                })
            })
        }
    }

    /// Makes complete elements already written to each ring visible to the [`Consumer`].
    /// The producer may stall until earlier non-temporal stores become globally visible.
    /// See [Hiding store latency](#hiding-store-latency).
    ///
    /// The producer stages partial 128-byte lines per channel. If any part of an element is still staged,
    /// `release` skips that element, so the consumer may see only a prefix of a push or write.
    /// To make **all** pushed elements visible now, call [`flush`](Self::flush).
    ///
    /// ```
    /// # use stream_ring::independent::StreamRing;
    /// let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    /// assert!(producer.push_entire_slice(0, &[7; 33])); // One full line plus one u32.
    /// producer.release(); // May stall on the preceding stores.
    ///
    /// for _ in 0..32 {
    ///     assert_eq!(consumer.pop(0), Some(7));
    /// }
    /// assert_eq!(consumer.pop(0), None); // The last value is still staged.
    ///
    /// producer.flush();
    /// assert_eq!(consumer.pop(0), Some(7));
    /// ```
    ///
    /// # Hiding store latency
    ///
    /// Publication uses one store fence, then updates each changed channel separately.
    /// Immediately after a push, the fence can stall the producer for tens to hundreds of cycles.
    /// To hide this latency, do useful work between the push and `release`:
    ///
    /// ```
    /// # use stream_ring::independent::StreamRing;
    /// # let (mut producer, _consumer) = StreamRing::<u32>::new(&[64]);
    /// assert!(producer.push_entire_slice(0, &[7; 64]));
    /// // Prepare the next batch while the stores complete.
    /// producer.release();
    /// ```
    ///
    /// If the consumer can tolerate a delay of one batch, publish at the start of the next iteration instead:
    ///
    /// ```
    /// # use stream_ring::independent::StreamRing;
    /// # let (mut producer, _consumer) = StreamRing::<u32>::new(&[256]);
    /// for batch in [[1; 64], [2; 64]] {
    ///     producer.release(); // Publish the previous batch.
    ///     assert!(producer.push_entire_slice(0, &batch));
    ///     // Do independent work before the next fence.
    /// }
    /// producer.flush(); // Publish the final batch.
    /// ```
    pub fn release(&mut self) {
        self.raw.release();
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
        self.raw.flush();
    }

    /// Returns how many more elements `channel` can accept. Staged data counts as used.
    pub fn slots(&self, channel: usize) -> usize {
        (self.raw.free(channel) / Self::ELEM_BYTES) as usize
    }

    /// Returns `true` if `channel` has no room for another element.
    pub fn is_full(&self, channel: usize) -> bool {
        self.slots(channel) == 0
    }

    /// Returns the capacity of `channel` in whole elements. It can exceed the
    /// requested count because allocation rounds up to a power of two in bytes.
    pub fn capacity(&self, channel: usize) -> usize {
        (self.raw.capacity(channel) / Self::ELEM_BYTES) as usize
    }

    /// Number of channels.
    pub fn channel_count(&self) -> usize {
        self.raw.channel_count()
    }

    /// Returns `true` if the consumer has been dropped.
    pub fn is_abandoned(&self) -> bool {
        self.raw.is_abandoned()
    }
}

/// Builds a single [`Producer::write`] from successive segments.
pub struct Appender<'a, T: Copy> {
    channel: &'a mut raw_producer::Channel,
    left: usize,
    _t: PhantomData<T>,
}

impl<T: Copy> Appender<'_, T> {
    /// Appends `f(i)` for each index in `0..n`. Each call starts at index zero.
    ///
    /// # Panics
    /// If `n` is more than [`left`](Self::left).
    #[inline(always)]
    pub fn append_with(&mut self, n: usize, f: impl FnMut(usize) -> T) {
        assert!(n <= self.left, "appending more than the write reserved");
        self.left -= n;
        // SAFETY: in the write's `fill`, with its `T`, and no more than it has left.
        unsafe { self.channel.append(n, f) }
    }

    /// Appends `f(value)` for each value in `src`, in order.
    ///
    /// # Panics
    /// If `src` is longer than [`left`](Self::left).
    #[inline(always)]
    pub fn append_map<S>(&mut self, src: &[S], mut f: impl FnMut(&S) -> T) {
        // SAFETY: `append_with` asks for indices below `src.len()` only.
        self.append_with(src.len(), |i| f(unsafe { src.get_unchecked(i) }))
    }

    /// Returns how many more elements this write can append.
    #[inline]
    pub fn left(&self) -> usize {
        self.left
    }
}

/// Reads each channel in FIFO order. Call [`release`](Self::release) after
/// a batch of reads to let the producer reuse the space.
pub struct Consumer<T: Copy> {
    raw: raw_consumer::Consumer,
    _t: PhantomData<T>,
}

impl<T: Copy> Consumer<T> {
    const ELEM_BYTES: u64 = elem_bytes::<T>();

    /// Removes the oldest published element of `channel`, or returns `None` if empty.
    pub fn pop(&mut self, channel: usize) -> Option<T> {
        let value = self.peek(channel)?;
        self.raw.advance(channel, Self::ELEM_BYTES);
        Some(value)
    }

    /// Returns the next element of `channel` without removing it, or `None` if empty.
    pub fn peek(&mut self, channel: usize) -> Option<T> {
        let view = self.raw.view(channel, Self::ELEM_BYTES);
        if view.available < Self::ELEM_BYTES {
            return None;
        }
        // SAFETY: published, and the producer writes only past the head.
        Some(unsafe { ring::read_element(&view.ring, view.tail) })
    }

    /// Fills `output` with the next elements of `channel`. If too few are
    /// available, returns `false` without changing `output` or consuming data.
    pub fn pop_entire_slice(&mut self, channel: usize, output: &mut [T]) -> bool {
        let bytes = size_of_val(output) as u64;
        let view = self.raw.view(channel, bytes);
        if view.available < bytes {
            return false;
        }
        self.pop_into(channel, &view, output);
        true
    }

    /// Pops up to `output.len()` elements from `channel`. Returns the number
    /// copied into the start of `output`, leaving the rest unchanged.
    pub fn pop_partial_slice(&mut self, channel: usize, output: &mut [T]) -> usize {
        let view = self.raw.view(channel, size_of_val(output) as u64);
        let count = output
            .len()
            .min((view.available / Self::ELEM_BYTES) as usize);
        self.pop_into(channel, &view, &mut output[..count]);
        count
    }

    /// Borrows the next `n` elements of `channel`, or returns `None` if fewer
    /// are available. Dropping the chunk without committing consumes nothing.
    ///
    /// ```
    /// # use stream_ring::independent::StreamRing;
    /// let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    /// assert!(producer.push_entire_slice(0, &[2, 3, 5]));
    /// producer.flush();
    ///
    /// let chunk = consumer.read_chunk(0, 3).unwrap();
    /// let (first, second) = chunk.as_slices();
    /// assert_eq!(first.iter().chain(second).sum::<u32>(), 10);
    /// chunk.commit_all();
    /// consumer.release();
    /// ```
    pub fn read_chunk(&mut self, channel: usize, n: usize) -> Option<ReadChunk<'_, T>> {
        let bytes = (n as u64).saturating_mul(Self::ELEM_BYTES);
        let view = self.raw.view(channel, bytes);
        if view.available < bytes {
            return None;
        }
        Some(ReadChunk {
            consumer: self,
            channel,
            ring: view.ring,
            tail: view.tail,
            len: n,
        })
    }

    /// Returns space for all pops and chunk commits since the last release,
    /// across all channels. Until then, only the consumer sees the progress.
    pub fn release(&mut self) {
        self.raw.release();
    }

    /// Returns the number of published, unread elements in `channel`.
    pub fn slots(&mut self, channel: usize) -> usize {
        (self.raw.refresh(channel) / Self::ELEM_BYTES) as usize
    }

    /// Returns `true` if `channel` has no published elements left to read.
    pub fn is_empty(&mut self, channel: usize) -> bool {
        self.slots(channel) == 0
    }

    /// Returns the capacity of `channel` in whole elements. It can exceed the
    /// requested count because allocation rounds up to a power of two in bytes.
    pub fn capacity(&self, channel: usize) -> usize {
        (self.raw.capacity(channel) / Self::ELEM_BYTES) as usize
    }

    /// Number of channels.
    pub fn channel_count(&self) -> usize {
        self.raw.channel_count()
    }

    /// Returns `true` after the producer has flushed and been dropped.
    /// Unread elements remain available.
    pub fn is_abandoned(&self) -> bool {
        self.raw.is_abandoned()
    }

    // The caller checked that `view` holds `output.len()` elements.
    fn pop_into(&mut self, channel: usize, view: &raw_consumer::View, output: &mut [T]) {
        // SAFETY: published, and the producer writes only past the head.
        unsafe { ring::read_into(&view.ring, view.tail, output) };
        self.raw.advance(channel, size_of_val(output) as u64);
    }
}

/// A borrowed prefix of one channel. Commit only the elements you want to consume.
pub struct ReadChunk<'a, T: Copy> {
    consumer: &'a mut Consumer<T>,
    channel: usize,
    ring: RingPtr, // valid while it borrows the consumer
    tail: u64,
    len: usize,
}

impl<T: Copy> ReadChunk<'_, T> {
    /// Returns the elements in read order, split at the end of the ring.
    /// The second slice is empty unless the chunk wraps.
    /// Requires a power-of-two element size.
    pub fn as_slices(&self) -> (&[T], &[T]) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let bytes = self.len as u64 * Consumer::<T>::ELEM_BYTES;
        // SAFETY: the chunk was published, and borrows the consumer, so it isn't released.
        let (first, second) = unsafe { self.ring.slices(self.tail, bytes) };
        (elements(first), elements(second))
    }

    /// Returns the ring's base pointer and the chunk's range in elements.
    /// Requires a power-of-two element size. See [`RawChannel`] for access limits.
    pub fn as_raw(&self) -> RawChannel<'_, T> {
        const { assert!(size_of::<T>().is_power_of_two()) };
        RawChannel::new(&self.ring, self.tail, self.len)
    }

    /// Elements in the chunk.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` for a zero-length chunk.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Consumes the first `n` elements. The rest remain available.
    /// Call [`Consumer::release`] to return the space to the producer.
    ///
    /// # Panics
    /// Panics if `n` exceeds the chunk length.
    pub fn commit(self, n: usize) {
        assert!(n <= self.len, "cannot commit more than the chunk holds");
        self.consumer
            .raw
            .advance(self.channel, n as u64 * Consumer::<T>::ELEM_BYTES);
    }

    /// Consumes the entire chunk. Call [`Consumer::release`] to return the space.
    pub fn commit_all(self) {
        let len = self.len;
        self.commit(len);
    }
}

/// ```compile_fail,E0080
/// let (_, mut consumer) = stream_ring::independent::StreamRing::<[u8; 3]>::new(&[1]);
/// consumer.read_chunk(0, 0).unwrap().as_slices();
/// ```
/// ```compile_fail,E0080
/// let (_, mut consumer) = stream_ring::independent::StreamRing::<[u8; 3]>::new(&[1]);
/// consumer.read_chunk(0, 0).unwrap().as_raw();
/// ```
/// ```compile_fail,E0080
/// let (mut producer, _) = stream_ring::independent::StreamRing::<[u8; 256]>::new(&[1]);
/// producer.write(0, 0, |_| {});
/// ```
/// ```compile_fail,E0080
/// #[derive(Clone, Copy)]
/// #[repr(align(256))]
/// struct Overaligned([u8; 256]);
/// stream_ring::independent::StreamRing::<Overaligned>::new(&[1]);
/// ```
/// ```compile_fail,E0080
/// stream_ring::independent::StreamRing::<()>::new(&[1]);
/// ```
/// ```compile_fail,E0080
/// stream_ring::independent::StreamRing::<[u8; 3]>::new_prefaulted(&[1], [0; 3]);
/// ```
#[cfg(doctest)]
pub struct RejectedElements;

/// ```compile_fail,E0505
/// let (mut producer, _consumer) = stream_ring::independent::StreamRing::<&'static str>::new(&[64]);
/// let text = String::from("freed before the consumer pops it");
/// producer.push(0, &text);
/// drop(text);
/// ```
#[cfg(doctest)]
pub struct RejectedLifetimes;
