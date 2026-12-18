// The rings the benchmarks compare, through the same calls: stream-ring under each policy, and
// rtrb.

use std::marker::PhantomData;
use stream_ring::lockstep;

// A ring split into the ends the two threads take.
pub trait Ring {
    const NAME: &str;
    type Producer<T: Copy + Send>: Producer<T>;
    type Consumer<T: Copy + Send>: Consumer<T>;
    fn new<T: Copy + Send>(capacity: usize) -> (Self::Producer<T>, Self::Consumer<T>);
    // `new` with its buffer written through, so timed pushes fault no page in. Empty, and the
    // next push goes to the start of the buffer.
    fn new_prefaulted<T: Copy + Send>(
        capacity: usize,
        fill: T,
    ) -> (Self::Producer<T>, Self::Consumer<T>);
}

pub trait Producer<T>: Send {
    // Elements it holds, at least the `capacity` asked for.
    fn capacity(&self) -> usize;
    // False when the value doesn't fit.
    fn push(&mut self, value: T) -> bool;
    // False when the whole slice doesn't fit.
    fn push_entire_slice(&mut self, slice: &[T]) -> bool;
    fn flush(&mut self);
}

pub trait Consumer<T>: Send {
    // Elements it can pop now.
    fn slots(&self) -> usize;
    fn pop(&mut self) -> Option<T>;
    // False, popping nothing, when `buffer` can't be filled.
    fn pop_entire_slice(&mut self, buffer: &mut [T]) -> bool;
    // Elements popped into the front of `buffer`.
    fn pop_partial_slice(&mut self, buffer: &mut [T]) -> usize;
    // Hands every element in the ring to `read` where it lies, as two slices, then pops them.
    // Returns how many.
    fn read_chunk(&mut self, read: impl FnOnce(&[T], &[T])) -> usize;
}

// Non-temporal stores, and pops that keep what they read out of the cache. One channel, as rtrb
// has.
pub struct StreamRing<P>(PhantomData<P>);

pub trait Policy: lockstep::ProducerPolicy + Send {
    const NAME: &str;
}

impl Policy for lockstep::Visibility {
    const NAME: &str = "stream-ring<Visibility>";
}

impl Policy for lockstep::Performance {
    const NAME: &str = "stream-ring<Performance>";
}

impl<P: Policy> Ring for StreamRing<P> {
    const NAME: &str = P::NAME;
    type Producer<T: Copy + Send> = lockstep::Producer<T, 1, P>;
    type Consumer<T: Copy + Send> = lockstep::Consumer<T, 1>;

    fn new<T: Copy + Send>(capacity: usize) -> (Self::Producer<T>, Self::Consumer<T>) {
        lockstep::StreamRing::new(capacity)
    }

    fn new_prefaulted<T: Copy + Send>(
        capacity: usize,
        fill: T,
    ) -> (Self::Producer<T>, Self::Consumer<T>) {
        lockstep::StreamRing::new_prefaulted(capacity, fill)
    }
}

// `Type::method` paths name the inherent methods, which win over these of the same name.
impl<T: Copy + Send, P: Policy> Producer<T> for lockstep::Producer<T, 1, P> {
    fn capacity(&self) -> usize {
        lockstep::Producer::capacity(self)
    }

    fn push(&mut self, value: T) -> bool {
        lockstep::Producer::push(self, [value])
    }

    fn push_entire_slice(&mut self, slice: &[T]) -> bool {
        lockstep::Producer::push_entire_slice(self, &[slice])
    }

    fn flush(&mut self) {
        lockstep::Producer::flush(self);
    }
}

impl<T: Copy + Send> Consumer<T> for lockstep::Consumer<T, 1> {
    fn slots(&self) -> usize {
        lockstep::Consumer::slots(self)
    }

    fn pop(&mut self) -> Option<T> {
        lockstep::Consumer::pop(self).map(|[v]| v)
    }

    fn pop_entire_slice(&mut self, buffer: &mut [T]) -> bool {
        lockstep::Consumer::pop_entire_slice(self, &mut [buffer])
    }

    fn pop_partial_slice(&mut self, buffer: &mut [T]) -> usize {
        lockstep::Consumer::pop_partial_slice(self, &mut [buffer])
    }

    fn read_chunk(&mut self, read: impl FnOnce(&[T], &[T])) -> usize {
        let slots = self.slots();
        let chunk = lockstep::Consumer::read_chunk(self, slots).unwrap();
        let (first, second) = chunk.as_slices(0);
        read(first, second);
        chunk.commit_all();
        slots
    }
}

// Plain stores, and `copy_from_slice` into the buffer.
pub struct Rtrb;

impl Ring for Rtrb {
    const NAME: &str = "rtrb";
    type Producer<T: Copy + Send> = rtrb::Producer<T>;
    type Consumer<T: Copy + Send> = rtrb::Consumer<T>;

    fn new<T: Copy + Send>(capacity: usize) -> (Self::Producer<T>, Self::Consumer<T>) {
        rtrb::RingBuffer::new(capacity)
    }

    // rtrb writes its buffer only for pushes: one lap of `fill`, popped unread, which leaves it
    // empty with both ends back at the start.
    fn new_prefaulted<T: Copy + Send>(
        capacity: usize,
        fill: T,
    ) -> (Self::Producer<T>, Self::Consumer<T>) {
        let (mut producer, mut consumer) = rtrb::RingBuffer::new(capacity);
        let written = producer
            .write_chunk_uninit(capacity)
            .unwrap()
            .fill_from_iter(std::iter::repeat(fill));
        assert_eq!(written, capacity);
        consumer.read_chunk(capacity).unwrap().commit_all();
        (producer, consumer)
    }
}

// `Type::method` paths name the inherent methods, which win over these of the same name.
impl<T: Copy + Send> Producer<T> for rtrb::Producer<T> {
    fn capacity(&self) -> usize {
        self.buffer().capacity()
    }

    fn push(&mut self, value: T) -> bool {
        rtrb::Producer::push(self, value).is_ok()
    }

    fn push_entire_slice(&mut self, slice: &[T]) -> bool {
        rtrb::Producer::push_entire_slice(self, slice).is_ok()
    }

    // Every push is published already.
    fn flush(&mut self) {}
}

impl<T: Copy + Send> Consumer<T> for rtrb::Consumer<T> {
    fn slots(&self) -> usize {
        rtrb::Consumer::slots(self)
    }

    fn pop(&mut self) -> Option<T> {
        rtrb::Consumer::pop(self).ok()
    }

    fn pop_entire_slice(&mut self, buffer: &mut [T]) -> bool {
        rtrb::Consumer::pop_entire_slice(self, buffer).is_ok()
    }

    fn pop_partial_slice(&mut self, buffer: &mut [T]) -> usize {
        rtrb::Consumer::pop_partial_slice(self, buffer).0.len()
    }

    fn read_chunk(&mut self, read: impl FnOnce(&[T], &[T])) -> usize {
        let slots = self.slots();
        let chunk = rtrb::Consumer::read_chunk(self, slots).unwrap();
        let (first, second) = chunk.as_slices();
        read(first, second);
        chunk.commit_all();
        slots
    }
}
