mod policy;
mod raw_consumer;
mod raw_producer;
mod shared;

use core::array;
use core::marker::PhantomData;
use core::mem::MaybeUninit;
use core::slice;
use std::sync::Arc;

use crate::nt;

pub use policy::{Performance, Policy, Visibility};

const fn elem_bytes<T, const N: usize>() -> u64 {
    assert!(N > 0);
    let size = size_of::<T>() as u64;
    assert!(size > 0 && size <= shared::LINE_BYTES);
    size
}

pub struct StreamRing<T: Copy, const N: usize, P: Policy = Visibility>(PhantomData<(T, P)>);

impl<T: Copy, const N: usize, P: Policy> StreamRing<T, N, P> {
    #[allow(clippy::new_ret_no_self)]
    pub fn new(capacity: usize) -> (Producer<T, N, P>, Consumer<T, N>) {
        Self::split(Self::shared(capacity))
    }

    /// Like [`new`](Self::new), and first writes `fill` to every slot of every channel, so the
    /// producer never faults a page in. The ring is still empty: nothing is pushed.
    ///
    /// Each slot holds `fill` until the producer overwrites it, so the whole ring a
    /// [`RawChannel`] points at is initialized, not only its chunk. The stores are non-temporal:
    /// the rings don't end up in the cache. `T` must be a power of two in size, as for
    /// [`ReadChunk::as_raw`]: other elements have no fixed slots in the ring.
    pub fn new_prefaulted(capacity: usize, fill: T) -> (Producer<T, N, P>, Consumer<T, N>) {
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

    fn split(shared: shared::Shared<N>) -> (Producer<T, N, P>, Consumer<T, N>) {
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

pub struct Producer<T: Copy, const N: usize, P: Policy = Visibility> {
    raw: raw_producer::Producer<N, P>,
    _t: PhantomData<T>,
}

impl<T: Copy, const N: usize, P: Policy> Producer<T, N, P> {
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
        // At least one element, so when nothing fits the push fails and flushes.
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

pub struct Consumer<T: Copy, const N: usize> {
    raw: raw_consumer::Consumer<N>,
    _t: PhantomData<T>,
}

impl<T: Copy, const N: usize> Consumer<T, N> {
    const ELEM_BYTES: u64 = elem_bytes::<T, N>();

    pub fn pop(&mut self) -> Option<[T; N]> {
        let value = self.peek()?;
        self.release(1);
        Some(value)
    }

    pub fn peek(&self) -> Option<[T; N]> {
        if self.is_empty() {
            return None;
        }
        Some(array::from_fn(|channel| self.element(channel)))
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

    pub fn read_chunk(&mut self, n: usize) -> Option<ReadChunk<'_, T, N>> {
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

    // The caller checked `slots`, whose Acquire load of `head` orders `join_nt`'s loads.
    fn pop_into(&mut self, output: &mut [&mut [T]; N], count: usize) {
        let bytes = count as u64 * Self::ELEM_BYTES;
        for (channel, out) in output.iter_mut().enumerate() {
            let (first, second) = self.raw.slices(channel, bytes);
            join_nt(first, second, bytes_mut(&mut out[..count]));
        }
        self.release(count);
    }

    fn element(&self, channel: usize) -> T {
        let (first, second) = self.raw.slices(channel, Self::ELEM_BYTES);
        // Power-of-two elements never straddle the ring end. The size check folds at compile time.
        if Self::ELEM_BYTES.is_power_of_two() || second.is_empty() {
            return elements(first)[0];
        }
        let mut value = MaybeUninit::uninit();
        join(first, second, bytes_mut(slice::from_mut(&mut value)));
        unsafe { value.assume_init() }
    }

    fn release(&mut self, count: usize) {
        self.raw.release(count as u64 * Self::ELEM_BYTES);
    }
}

pub struct ReadChunk<'a, T: Copy, const N: usize> {
    consumer: &'a mut Consumer<T, N>,
    len: usize,
}

impl<T: Copy, const N: usize> ReadChunk<'_, T, N> {
    pub fn as_slices(&self, channel: usize) -> (&[T], &[T]) {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let bytes = self.len as u64 * Consumer::<T, N>::ELEM_BYTES;
        let (first, second) = self.consumer.raw.slices(channel, bytes);
        (elements(first), elements(second))
    }

    pub fn as_raw(&self, channel: usize) -> RawChannel<'_, T> {
        const { assert!(size_of::<T>().is_power_of_two()) };
        let raw = &self.consumer.raw;
        RawChannel {
            ring: raw.ring(channel).cast(),
            mask: (raw.mask() / Consumer::<T, N>::ELEM_BYTES) as usize,
            start: (raw.start() / Consumer::<T, N>::ELEM_BYTES) as usize,
            len: self.len,
            _chunk: PhantomData,
        }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn commit(self, n: usize) {
        assert!(n <= self.len, "cannot commit more than the chunk holds");
        self.consumer.release(n);
    }

    pub fn commit_all(self) {
        self.consumer.release(self.len);
    }
}

// Element `i` of the chunk is at `ring[(start + i) & mask]`, for `i < len`.
pub struct RawChannel<'a, T> {
    pub ring: *const T,
    pub mask: usize,
    pub start: usize,
    pub len: usize,
    _chunk: PhantomData<&'a [T]>,
}

// A line of `fill`s, back to back. Only for power-of-two `T` at most a line, which tile it.
fn line_of<T: Copy>(fill: T) -> shared::Line {
    let mut line = shared::Line::UNINIT;
    let slots = line.0.as_mut_ptr().cast::<T>();
    for i in 0..shared::LINE_BYTES as usize / size_of::<T>() {
        // SAFETY: inside the line, and aligned: the line is, and `i * size_of::<T>()` is a
        // multiple of `T`'s alignment.
        unsafe { slots.add(i).write(fill) };
    }
    line
}

fn channel_len<const N: usize>(lens: [usize; N]) -> usize {
    let len = lens[0];
    assert!(
        lens.iter().all(|&l| l == len),
        "channels must have equal lengths"
    );
    len
}

// Only for ring bytes the producer published: whole, aligned elements.
fn elements<T>(bytes: &[MaybeUninit<u8>]) -> &[T] {
    unsafe { slice::from_raw_parts(bytes.as_ptr().cast(), bytes.len() / size_of::<T>()) }
}

// Only for writing ring bytes the producer published: whole elements.
fn bytes_mut<T>(elements: &mut [T]) -> &mut [MaybeUninit<u8>] {
    unsafe { slice::from_raw_parts_mut(elements.as_mut_ptr().cast(), size_of_val(elements)) }
}

fn join(first: &[MaybeUninit<u8>], second: &[MaybeUninit<u8>], out: &mut [MaybeUninit<u8>]) {
    let (out_first, out_second) = out.split_at_mut(first.len());
    out_first.copy_from_slice(first);
    out_second.copy_from_slice(second);
}

// `join` reading the ring with `nt::load_bytes`: the consumer reads these bytes once, so they
// shouldn't push its own data out of the cache. Only after an Acquire load of `head`.
fn join_nt(first: &[MaybeUninit<u8>], second: &[MaybeUninit<u8>], out: &mut [MaybeUninit<u8>]) {
    let (out_first, out_second) = out.split_at_mut(first.len());
    assert_eq!(out_second.len(), second.len());
    // SAFETY: each source has the length of its destination, and the ring never overlaps `out`.
    unsafe {
        nt::load_bytes(out_first.as_mut_ptr().cast(), first.as_ptr().cast(), first.len());
        nt::load_bytes(out_second.as_mut_ptr().cast(), second.as_ptr().cast(), second.len());
    }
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
