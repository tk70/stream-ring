// The rings the benchmarks compare, through the same calls: stream-ring releasing before each
// push, after it, or once every 64 pushes, and rtrb.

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
    // `parts` back to back, as one unit, each element written by the ring's writer with no buffer
    // between: stream-ring's `write`, rtrb's `write_chunk_uninit`. False, writing nothing, when
    // they don't fit. Only power-of-two elements for stream-ring.
    fn write<const S: usize>(&mut self, parts: [&[T]; S]) -> bool;
    fn flush(&mut self);
}

pub trait Consumer<T>: Send {
    // Elements it can pop now.
    fn slots(&mut self) -> usize;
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
// has. Released around every push as `R` says.
pub struct StreamRing<R>(PhantomData<R>);

// Where the producer releases. Before each push: the release waits only for the stores of the
// pushes before it, and the newest push waits for the next release. After each push: the push is
// visible at once if all its bytes are in the ring, and the release waits for its stores. A push
// that ends in the staged line waits either way, until later pushes fill the line, so with small
// pushes most releases find nothing new.
pub trait Release: Send + 'static {
    const NAME: &str;
    // Before each push, else after. Only when `EVERY` is 1.
    const BEFORE: bool;
    // Pushes per release, released before every `EVERY`th push: more than 1 batches them, as a
    // producer releasing once per audio block does. A push that fails releases anyway, so with
    // pushes that fill the ring in fewer than `EVERY`, the ring is released when full.
    const EVERY: u32 = 1;
}

pub struct ReleaseEvery64;

impl Release for ReleaseEvery64 {
    const NAME: &str = "stream-ring<release every 64>";
    const BEFORE: bool = true; // unused: `EVERY` decides
    const EVERY: u32 = 64;
}

pub struct ReleaseAfter;

impl Release for ReleaseAfter {
    const NAME: &str = "stream-ring<release after>";
    const BEFORE: bool = false;
}

pub struct ReleaseBefore;

impl Release for ReleaseBefore {
    const NAME: &str = "stream-ring<release before>";
    const BEFORE: bool = true;
}

impl<R: Release> Ring for StreamRing<R> {
    const NAME: &str = R::NAME;
    type Producer<T: Copy + Send> = StreamRingProducer<T, R>;
    type Consumer<T: Copy + Send> = lockstep::Consumer<T, 1>;

    fn new<T: Copy + Send>(capacity: usize) -> (Self::Producer<T>, Self::Consumer<T>) {
        let (producer, consumer) = lockstep::StreamRing::new(capacity);
        (StreamRingProducer::new(producer), consumer)
    }

    fn new_prefaulted<T: Copy + Send>(
        capacity: usize,
        fill: T,
    ) -> (Self::Producer<T>, Self::Consumer<T>) {
        let (producer, consumer) = lockstep::StreamRing::new_prefaulted(capacity, fill);
        (StreamRingProducer::new(producer), consumer)
    }
}

// A stream-ring producer that releases around each push as `R` says.
pub struct StreamRingProducer<T: Copy, R> {
    producer: lockstep::Producer<T, 1>,
    pushes: u32, // since the last release, when `R::EVERY` batches them
    _release: PhantomData<R>,
}

impl<T: Copy, R: Release> StreamRingProducer<T, R> {
    fn new(producer: lockstep::Producer<T, 1>) -> Self {
        Self {
            producer,
            pushes: 0,
            _release: PhantomData,
        }
    }

    #[inline(always)]
    fn released(&mut self, push: impl FnOnce(&mut lockstep::Producer<T, 1>) -> bool) -> bool {
        if R::EVERY > 1 {
            self.pushes += 1;
            if self.pushes == R::EVERY {
                self.pushes = 0;
                self.producer.release();
            }
        } else if R::BEFORE {
            self.producer.release();
        }
        let pushed = push(&mut self.producer);
        if !R::BEFORE && R::EVERY == 1 {
            self.producer.release();
        }
        pushed
    }
}

impl<T: Copy + Send, R: Release> Producer<T> for StreamRingProducer<T, R> {
    fn capacity(&self) -> usize {
        self.producer.capacity()
    }

    #[inline]
    fn push(&mut self, value: T) -> bool {
        self.released(|producer| producer.push([value]))
    }

    #[inline]
    fn push_entire_slice(&mut self, slice: &[T]) -> bool {
        self.released(|producer| producer.push_entire_slice(&[slice]))
    }

    #[inline]
    fn write<const S: usize>(&mut self, parts: [&[T]; S]) -> bool {
        let len = parts.iter().map(|part| part.len()).sum();
        self.released(|producer| {
            producer.write(len, |w| {
                for part in parts {
                    w.append_map(part, |&value| [value]);
                }
            })
        })
    }

    fn flush(&mut self) {
        self.producer.flush();
    }
}

impl<T: Copy + Send> Consumer<T> for lockstep::Consumer<T, 1> {
    fn slots(&mut self) -> usize {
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

    // Each part written element by element into the chunk's two slices, split where the ring
    // wraps: rtrb's writer at its best, with no iterator between.
    #[inline]
    fn write<const S: usize>(&mut self, parts: [&[T]; S]) -> bool {
        let len = parts.iter().map(|part| part.len()).sum();
        let Ok(mut chunk) = self.write_chunk_uninit(len) else {
            return false;
        };
        let (first, second) = chunk.as_mut_slices();
        let first_len = first.len();
        let mut at = 0;
        for part in parts {
            let split = part.len().min(first_len.saturating_sub(at));
            let (head, tail) = part.split_at(split);
            for (slot, &value) in first[at.min(first_len)..][..split].iter_mut().zip(head) {
                slot.write(value);
            }
            let second_at = (at + split).saturating_sub(first_len);
            for (slot, &value) in second[second_at..][..tail.len()].iter_mut().zip(tail) {
                slot.write(value);
            }
            at += part.len();
        }
        // SAFETY: every slot of the chunk written above.
        unsafe { chunk.commit_all() };
        true
    }

    // Every push is published already.
    fn flush(&mut self) {}
}

impl<T: Copy + Send> Consumer<T> for rtrb::Consumer<T> {
    fn slots(&mut self) -> usize {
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
