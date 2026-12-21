mod raw_consumer;
mod raw_producer;
mod shared;

use core::marker::PhantomData;
use core::slice;
use std::sync::Arc;

use crate::line::{LINE_BYTES, elem_bytes, line_of};
use crate::ring::{self, RingPtr, elements};

pub use crate::ring::RawChannel;

/// Makes the two ends of a set of channels, each a ring with its own capacity and cursors.
///
/// Neither end publishes on its own: the producer's pushes reach the consumer at
/// [`Producer::release`] or [`Producer::flush`], and the consumer's pops free room for the
/// producer at [`Consumer::release`]. Both ends load the other's cursor of a channel only when what
/// they last loaded isn't enough.
///
/// `T` must have no padding: every byte of it initialized, as in `f32`, `[f32; 8]` or a
/// `#[repr(C)]` struct of such fields with no gaps. Lines of elements go to the ring through
/// vector registers, and a padding byte, uninitialized, in a vector value is undefined behaviour.
/// The compiler can't check this.
pub struct StreamRing<T: Copy>(PhantomData<T>);

impl<T: Copy> StreamRing<T> {
    /// One channel for each of `capacities`, holding at least that many elements: its bytes are
    /// rounded up to a power of two.
    ///
    /// # Panics
    /// When a channel would take a line (128 bytes) or less. Up to a line less one byte stays
    /// staged until a [`flush`](Producer::flush), holding room the consumer can't free: in a ring
    /// of one line, pushes published with [`release`](Producer::release) alone would stall.
    #[allow(clippy::new_ret_no_self)]
    pub fn new(capacities: &[usize]) -> (Producer<T>, Consumer<T>) {
        Self::split(Self::shared(capacities))
    }

    /// Like [`new`](Self::new), and first writes `fill` to every slot of every channel, so the
    /// producer never faults a page in. The channels are still empty: nothing is pushed.
    ///
    /// Each slot holds `fill` until the producer overwrites it, so the whole ring a
    /// [`RawChannel`] points at is initialized, not only its chunk. The stores are non-temporal:
    /// the rings don't end up in the cache. `T` must be a power of two in size, as for
    /// [`ReadChunk::as_raw`]: other elements have no fixed slots in the ring.
    pub fn new_prefaulted(capacities: &[usize], fill: T) -> (Producer<T>, Consumer<T>) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let mut shared = Self::shared(capacities);
        shared.fill(&line_of(fill));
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

/// The writing end. Pushes stay with the producer until [`release`](Self::release) or
/// [`flush`](Self::flush). Dropping it flushes.
///
/// A push or write that doesn't fit releases, so the consumer can free the room it needs, and
/// flushes the channel's staged bytes too if it wouldn't fit even once the consumer drained the
/// channel: they hold room nothing else frees.
pub struct Producer<T: Copy> {
    raw: raw_producer::Producer,
    // Invariant in `T`: a `Producer<&'static str>` that could pass for a `Producer<&'a str>` would
    // take a `&'a str` that the consumer pops as `&'static`.
    _t: PhantomData<(T, fn(T))>,
}

impl<T: Copy> Producer<T> {
    const ELEM_BYTES: u64 = elem_bytes::<T>();

    /// Pushes `value` to `channel`. False, pushing nothing, when it doesn't fit.
    #[inline]
    pub fn push(&mut self, channel: usize, value: T) -> bool {
        if const { Self::ELEM_BYTES.is_power_of_two() } {
            // SAFETY: a power of two, at most a line (checked by `elem_bytes`).
            unsafe { self.raw.push_single(channel, value) }
        } else {
            self.push_entire_slice(channel, slice::from_ref(&value))
        }
    }

    /// Pushes all of `input` to `channel`. False, pushing nothing, when it doesn't all fit.
    #[inline]
    pub fn push_entire_slice(&mut self, channel: usize, input: &[T]) -> bool {
        // SAFETY: `input` has `input.len()` elements.
        unsafe { self.raw.push(channel, input.as_ptr(), input.len()) }
    }

    /// Pushes the front of `input` that fits to `channel`, and returns how many elements. When
    /// none fits, it fails as a push does.
    #[inline]
    pub fn push_partial_slice(&mut self, channel: usize, input: &[T]) -> usize {
        let room = self.raw.room_for(channel, size_of_val(input) as u64);
        let count = input.len().min((room / Self::ELEM_BYTES) as usize);
        if count != 0 {
            let pushed = self.push_entire_slice(channel, &input[..count]);
            debug_assert!(pushed);
        } else if !input.is_empty() {
            self.raw.failed(channel, Self::ELEM_BYTES);
        }
        count
    }

    /// Reserves room for `len` elements in `channel` and hands an [`Appender`] to `fill`, which
    /// appends them, in segments, without a buffer between: each element goes straight to the
    /// staging line, and each whole line from there to the ring with non-temporal stores. Returns
    /// false, calling nothing, when they don't fit.
    ///
    /// `len` is the most `fill` may append; it may append fewer. `T` must be a power of two in
    /// size, so an element never crosses a line. As with pushes, a [`release`](Self::release)
    /// publishes the lines written so far: the consumer may see the front of a write before the
    /// rest. If `fill` panics, the write is undone: what the consumer could see of it stays
    /// unpublished, and later pushes take its place.
    ///
    /// ```
    /// use stream_ring::independent::StreamRing;
    ///
    /// let (mut producer, _consumer) = StreamRing::<f32>::new(&[64]);
    /// let (re, im) = ([1.0f64, 2.0], [3.0f64, 4.0]);
    /// assert!(producer.write(0, 4, |w| {
    ///     w.append_map(&re, |&v| v as f32);
    ///     w.append_map(&im, |&v| v as f32);
    /// }));
    /// ```
    #[inline]
    pub fn write(
        &mut self,
        channel: usize,
        len: usize,
        fill: impl FnOnce(&mut Appender<'_, T>),
    ) -> bool {
        const { assert!(Self::ELEM_BYTES.is_power_of_two()) };
        // SAFETY: a power of two, at most a line (checked by `elem_bytes`), and the `Appender`
        // appends `T`s, at most `len`.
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

    /// Makes what was pushed to the channels visible to the consumer, behind a single fence.
    ///
    /// Bytes that start a new line stay staged with the producer: the consumer sees them once
    /// later pushes fill the line, or at [`flush`](Self::flush). After a flush has made part of a
    /// line visible, pushes into the rest of that line are published as they come.
    pub fn release(&mut self) {
        self.raw.release();
    }

    /// [`release`](Self::release), after writing every channel's staged bytes to its ring with
    /// plain stores. The next push to a channel completes its line with plain stores too.
    pub fn flush(&mut self) {
        self.raw.flush();
    }

    /// Elements `channel` can take now. Loads its tail.
    pub fn slots(&self, channel: usize) -> usize {
        (self.raw.free(channel) / Self::ELEM_BYTES) as usize
    }

    /// Whether `channel` can take no element now. Loads its tail.
    pub fn is_full(&self, channel: usize) -> bool {
        self.slots(channel) == 0
    }

    /// Elements `channel` holds when full.
    pub fn capacity(&self, channel: usize) -> usize {
        (self.raw.capacity(channel) / Self::ELEM_BYTES) as usize
    }

    /// Number of channels.
    pub fn channel_count(&self) -> usize {
        self.raw.channel_count()
    }

    /// Whether the consumer was dropped.
    pub fn is_abandoned(&self) -> bool {
        self.raw.is_abandoned()
    }
}

/// Appends the elements a [`Producer::write`] reserved in its channel, in order, a segment per
/// call.
pub struct Appender<'a, T: Copy> {
    channel: &'a mut raw_producer::Channel,
    left: usize,
    _t: PhantomData<T>,
}

impl<T: Copy> Appender<'_, T> {
    /// Appends `n` elements, element `i` from `f(i)`, `i` counting from 0 in this segment.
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

    /// Appends an element made by `f` from each of `src`, in order.
    ///
    /// # Panics
    /// If `src` is longer than [`left`](Self::left).
    #[inline(always)]
    pub fn append_map<S>(&mut self, src: &[S], mut f: impl FnMut(&S) -> T) {
        // SAFETY: `append_with` asks for indices below `src.len()` only.
        self.append_with(src.len(), |i| f(unsafe { src.get_unchecked(i) }))
    }

    /// Elements the write still has room for.
    #[inline]
    pub fn left(&self) -> usize {
        self.left
    }
}

/// The reading end. Pops free room for the producer at [`release`](Self::release).
pub struct Consumer<T: Copy> {
    raw: raw_consumer::Consumer,
    _t: PhantomData<T>,
}

impl<T: Copy> Consumer<T> {
    const ELEM_BYTES: u64 = elem_bytes::<T>();

    /// Pops the oldest element of `channel`, if there is one.
    pub fn pop(&mut self, channel: usize) -> Option<T> {
        let value = self.peek(channel)?;
        self.raw.advance(channel, Self::ELEM_BYTES);
        Some(value)
    }

    /// The oldest element of `channel`, if there is one, left in place.
    pub fn peek(&mut self, channel: usize) -> Option<T> {
        let view = self.raw.view(channel, Self::ELEM_BYTES);
        if view.available < Self::ELEM_BYTES {
            return None;
        }
        // SAFETY: published, and the producer writes only past the head.
        Some(unsafe { ring::read_element(&view.ring, view.tail) })
    }

    /// Fills `output` from `channel`. False, popping nothing, when `channel` holds fewer elements.
    pub fn pop_entire_slice(&mut self, channel: usize, output: &mut [T]) -> bool {
        let bytes = size_of_val(output) as u64;
        let view = self.raw.view(channel, bytes);
        if view.available < bytes {
            return false;
        }
        self.pop_into(channel, &view, output);
        true
    }

    /// Pops what `channel` holds into the front of `output`, and returns how many elements.
    pub fn pop_partial_slice(&mut self, channel: usize, output: &mut [T]) -> usize {
        let view = self.raw.view(channel, size_of_val(output) as u64);
        let count = output
            .len()
            .min((view.available / Self::ELEM_BYTES) as usize);
        self.pop_into(channel, &view, &mut output[..count]);
        count
    }

    /// The oldest `n` elements of `channel`, read in place, if it holds that many.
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

    /// Gives the producer back the room of what was popped from every channel.
    pub fn release(&mut self) {
        self.raw.release();
    }

    /// Elements `channel` holds now. Loads its head.
    pub fn slots(&mut self, channel: usize) -> usize {
        (self.raw.refresh(channel) / Self::ELEM_BYTES) as usize
    }

    /// Whether `channel` holds no element now. Loads its head.
    pub fn is_empty(&mut self, channel: usize) -> bool {
        self.slots(channel) == 0
    }

    /// Elements `channel` holds when full.
    pub fn capacity(&self, channel: usize) -> usize {
        (self.raw.capacity(channel) / Self::ELEM_BYTES) as usize
    }

    /// Number of channels.
    pub fn channel_count(&self) -> usize {
        self.raw.channel_count()
    }

    /// Whether the producer was dropped. Once it is, all it pushed is visible: its drop flushes.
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

/// The oldest elements of a channel, read in place. Committing them frees their room for the
/// producer at the next [`Consumer::release`].
pub struct ReadChunk<'a, T: Copy> {
    consumer: &'a mut Consumer<T>,
    channel: usize,
    ring: RingPtr, // valid while it borrows the consumer
    tail: u64,
    len: usize,
}

impl<T: Copy> ReadChunk<'_, T> {
    /// The chunk, split where the ring wraps.
    pub fn as_slices(&self) -> (&[T], &[T]) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let bytes = self.len as u64 * Consumer::<T>::ELEM_BYTES;
        // SAFETY: the chunk was published, and borrows the consumer, so it isn't released.
        let (first, second) = unsafe { self.ring.slices(self.tail, bytes) };
        (elements(first), elements(second))
    }

    /// The chunk as a pointer into the whole ring.
    pub fn as_raw(&self) -> RawChannel<'_, T> {
        const { assert!(size_of::<T>().is_power_of_two()) };
        RawChannel::new(&self.ring, self.tail, self.len)
    }

    /// Elements in the chunk.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the chunk holds no element.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Pops the first `n` elements of the chunk.
    pub fn commit(self, n: usize) {
        assert!(n <= self.len, "cannot commit more than the chunk holds");
        self.consumer
            .raw
            .advance(self.channel, n as u64 * Consumer::<T>::ELEM_BYTES);
    }

    /// Pops the whole chunk.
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
/// stream_ring::independent::StreamRing::<[u8; 256]>::new(&[1]);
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
