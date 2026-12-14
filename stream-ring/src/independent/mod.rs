mod raw_consumer;
mod raw_producer;
mod shared;

use core::marker::PhantomData;
use core::slice;
use std::sync::Arc;

use crate::line::{elem_bytes, line_of};
use crate::ring::{self, elements};

pub use crate::ring::RawChannel;

/// Makes the two ends of a set of channels, each a ring with its own capacity and cursors.
///
/// Neither end publishes on its own: the producer's pushes reach the consumer at
/// [`Producer::release`] or [`Producer::flush`], and the consumer's pops free room for the
/// producer at [`Consumer::release`]. Both ends load the other's cursor of a channel only when what
/// they last loaded isn't enough.
pub struct StreamRing<T: Copy>(PhantomData<T>);

impl<T: Copy> StreamRing<T> {
    /// One channel for each of `capacities`, holding at least that many elements: its bytes are
    /// rounded up to a power of two, at least a line.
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
            (capacity as u64)
                .checked_mul(elem)
                .expect("capacity overflow")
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
pub struct Producer<T: Copy> {
    raw: raw_producer::Producer,
    _t: PhantomData<T>,
}

impl<T: Copy> Producer<T> {
    const ELEM_BYTES: u64 = elem_bytes::<T>();

    /// Pushes `value` to `channel`. False, pushing nothing, when it doesn't fit.
    pub fn push(&mut self, channel: usize, value: T) -> bool {
        if const { Self::ELEM_BYTES.is_power_of_two() } {
            // SAFETY: a power of two, at most a line (checked by `elem_bytes`).
            unsafe { self.raw.push_single(channel, value) }
        } else {
            self.push_entire_slice(channel, slice::from_ref(&value))
        }
    }

    /// Pushes all of `input` to `channel`. False, pushing nothing, when it doesn't all fit.
    pub fn push_entire_slice(&mut self, channel: usize, input: &[T]) -> bool {
        // SAFETY: `input` has `input.len()` elements.
        unsafe { self.raw.push(channel, input.as_ptr(), input.len()) }
    }

    /// Pushes the front of `input` that fits to `channel`, and returns how many elements.
    pub fn push_partial_slice(&mut self, channel: usize, input: &[T]) -> usize {
        let room = self.raw.room_for(channel, size_of_val(input) as u64);
        let count = input.len().min((room / Self::ELEM_BYTES) as usize);
        if count != 0 {
            let pushed = self.push_entire_slice(channel, &input[..count]);
            debug_assert!(pushed);
        }
        count
    }

    /// Makes what was pushed to every channel visible to the consumer, behind a single fence.
    ///
    /// A channel's last bytes, short of a whole line, stay staged with the producer: the consumer
    /// sees them once later pushes complete the line, or at [`flush`](Self::flush).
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
        if self.raw.available_for(channel, Self::ELEM_BYTES) < Self::ELEM_BYTES {
            return None;
        }
        // SAFETY: published, and the producer writes only past the head.
        Some(unsafe { ring::read_element(self.raw.ring(channel), self.raw.tail(channel)) })
    }

    /// Fills `output` from `channel`. False, popping nothing, when `channel` holds fewer elements.
    pub fn pop_entire_slice(&mut self, channel: usize, output: &mut [T]) -> bool {
        let bytes = size_of_val(output) as u64;
        if self.raw.available_for(channel, bytes) < bytes {
            return false;
        }
        self.pop_into(channel, output);
        true
    }

    /// Pops what `channel` holds into the front of `output`, and returns how many elements.
    pub fn pop_partial_slice(&mut self, channel: usize, output: &mut [T]) -> usize {
        let available = self.raw.available_for(channel, size_of_val(output) as u64);
        let count = output.len().min((available / Self::ELEM_BYTES) as usize);
        self.pop_into(channel, &mut output[..count]);
        count
    }

    /// The oldest `n` elements of `channel`, read in place, if it holds that many.
    pub fn read_chunk(&mut self, channel: usize, n: usize) -> Option<ReadChunk<'_, T>> {
        let bytes = (n as u64).saturating_mul(Self::ELEM_BYTES);
        if self.raw.available_for(channel, bytes) < bytes {
            return None;
        }
        Some(ReadChunk {
            consumer: self,
            channel,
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

    // The caller checked that `channel` holds `output.len()` elements, with an Acquire load of
    // its head, which orders the reads.
    fn pop_into(&mut self, channel: usize, output: &mut [T]) {
        // SAFETY: published, and the producer writes only past the head.
        unsafe { ring::read_into(self.raw.ring(channel), self.raw.tail(channel), output) };
        self.raw.advance(channel, size_of_val(output) as u64);
    }
}

/// The oldest elements of a channel, read in place. Committing them frees their room for the
/// producer at the next [`Consumer::release`].
pub struct ReadChunk<'a, T: Copy> {
    consumer: &'a mut Consumer<T>,
    channel: usize,
    len: usize,
}

impl<T: Copy> ReadChunk<'_, T> {
    /// The chunk, split where the ring wraps.
    pub fn as_slices(&self) -> (&[T], &[T]) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let raw = &self.consumer.raw;
        let bytes = self.len as u64 * Consumer::<T>::ELEM_BYTES;
        // SAFETY: the chunk was published, and borrows the consumer, so it isn't released.
        let (first, second) =
            unsafe { raw.ring(self.channel).slices(raw.tail(self.channel), bytes) };
        (elements(first), elements(second))
    }

    /// The chunk as a pointer into the whole ring.
    pub fn as_raw(&self) -> RawChannel<'_, T> {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let raw = &self.consumer.raw;
        RawChannel::new(raw.ring(self.channel), raw.tail(self.channel), self.len)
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
