// The rings of several channels the benchmarks compare, through the same calls: stream-ring's
// independent rings, and an rtrb ring for each channel. An rtrb ring is a channel of its own, so
// what `independent` shares between its channels, rtrb pays for once per channel.

use crate::ring;
use stream_ring::independent;

// Channels of every benchmark of these rings.
pub const CHANNELS: usize = 4;

// Rings of several channels, split into the ends the two threads take.
pub trait Ring {
    const NAME: &str;
    type Producer<T: Copy + Send>: Producer<T>;
    type Consumer<T: Copy + Send>: Consumer<T>;
    // `channels` channels of at least `capacity` elements each.
    fn new<T: Copy + Send>(
        channels: usize,
        capacity: usize,
    ) -> (Self::Producer<T>, Self::Consumer<T>);
    // `new` with every buffer written through, so timed pushes fault no page in. Empty, and the
    // next push to each channel goes to the start of its buffer.
    fn new_prefaulted<T: Copy + Send>(
        channels: usize,
        capacity: usize,
        fill: T,
    ) -> (Self::Producer<T>, Self::Consumer<T>);
}

pub trait Producer<T>: Send {
    // False when the value doesn't fit.
    fn push(&mut self, channel: usize, value: T) -> bool;
    // False when the whole slice doesn't fit.
    fn push_entire_slice(&mut self, channel: usize, slice: &[T]) -> bool;
    // Pushes `parts` back to back, written in place as one unit. False when they don't all fit.
    fn write<const S: usize>(&mut self, channel: usize, parts: [&[T]; S]) -> bool;
    // Makes what was pushed to every channel visible to the consumer.
    fn release(&mut self);
    fn flush(&mut self);
}

pub trait Consumer<T>: Send {
    // Elements `channel` can pop now.
    fn slots(&mut self, channel: usize) -> usize;
    fn pop(&mut self, channel: usize) -> Option<T>;
    // False, popping nothing, when `buffer` can't be filled.
    fn pop_entire_slice(&mut self, channel: usize, buffer: &mut [T]) -> bool;
    // Elements popped into the front of `buffer`.
    fn pop_partial_slice(&mut self, channel: usize, buffer: &mut [T]) -> usize;
    // Hands every element of `channel` to `read` where it lies, as two slices, then pops them.
    // Returns how many.
    fn read_chunk(&mut self, channel: usize, read: impl FnOnce(&[T], &[T])) -> usize;
    // Gives the producer back the room of what was popped from every channel.
    fn release(&mut self);
}

// Non-temporal stores, and pops that keep what they read out of the cache. Pushes are visible, and
// pops free room, at `release`.
pub struct Independent;

impl Ring for Independent {
    const NAME: &str = "stream-ring<independent>";
    type Producer<T: Copy + Send> = independent::Producer<T>;
    type Consumer<T: Copy + Send> = independent::Consumer<T>;

    fn new<T: Copy + Send>(
        channels: usize,
        capacity: usize,
    ) -> (Self::Producer<T>, Self::Consumer<T>) {
        independent::StreamRing::new(&vec![capacity; channels])
    }

    fn new_prefaulted<T: Copy + Send>(
        channels: usize,
        capacity: usize,
        fill: T,
    ) -> (Self::Producer<T>, Self::Consumer<T>) {
        independent::StreamRing::new_prefaulted(&vec![capacity; channels], fill)
    }
}

// `Type::method` paths name the inherent methods, which win over these of the same name.
impl<T: Copy + Send> Producer<T> for independent::Producer<T> {
    fn push(&mut self, channel: usize, value: T) -> bool {
        independent::Producer::push(self, channel, value)
    }

    fn push_entire_slice(&mut self, channel: usize, slice: &[T]) -> bool {
        independent::Producer::push_entire_slice(self, channel, slice)
    }

    fn write<const S: usize>(&mut self, channel: usize, parts: [&[T]; S]) -> bool {
        let len = parts.iter().map(|part| part.len()).sum();
        independent::Producer::write(self, channel, len, |w| {
            for part in parts {
                w.append_map(part, |&value| value);
            }
        })
    }

    fn release(&mut self) {
        independent::Producer::release(self);
    }

    fn flush(&mut self) {
        independent::Producer::flush(self);
    }
}

impl<T: Copy + Send> Consumer<T> for independent::Consumer<T> {
    fn slots(&mut self, channel: usize) -> usize {
        independent::Consumer::slots(self, channel)
    }

    fn pop(&mut self, channel: usize) -> Option<T> {
        independent::Consumer::pop(self, channel)
    }

    fn pop_entire_slice(&mut self, channel: usize, buffer: &mut [T]) -> bool {
        independent::Consumer::pop_entire_slice(self, channel, buffer)
    }

    fn pop_partial_slice(&mut self, channel: usize, buffer: &mut [T]) -> usize {
        independent::Consumer::pop_partial_slice(self, channel, buffer)
    }

    fn read_chunk(&mut self, channel: usize, read: impl FnOnce(&[T], &[T])) -> usize {
        let slots = self.slots(channel);
        let chunk = independent::Consumer::read_chunk(self, channel, slots).unwrap();
        let (first, second) = chunk.as_slices();
        read(first, second);
        chunk.commit_all();
        slots
    }

    fn release(&mut self) {
        independent::Consumer::release(self);
    }
}

// An rtrb ring for each channel, through the single-channel calls of `ring`: plain stores, and
// `copy_from_slice` into the buffer. Every push is visible, and every pop frees room, at once.
pub struct Rtrb;

pub struct RtrbProducers<T>(Vec<rtrb::Producer<T>>);

pub struct RtrbConsumers<T>(Vec<rtrb::Consumer<T>>);

impl Ring for Rtrb {
    const NAME: &str = "rtrb";
    type Producer<T: Copy + Send> = RtrbProducers<T>;
    type Consumer<T: Copy + Send> = RtrbConsumers<T>;

    fn new<T: Copy + Send>(
        channels: usize,
        capacity: usize,
    ) -> (Self::Producer<T>, Self::Consumer<T>) {
        let (producers, consumers) = (0..channels)
            .map(|_| <ring::Rtrb as ring::Ring>::new(capacity))
            .unzip();
        (RtrbProducers(producers), RtrbConsumers(consumers))
    }

    fn new_prefaulted<T: Copy + Send>(
        channels: usize,
        capacity: usize,
        fill: T,
    ) -> (Self::Producer<T>, Self::Consumer<T>) {
        let (producers, consumers) = (0..channels)
            .map(|_| <ring::Rtrb as ring::Ring>::new_prefaulted(capacity, fill))
            .unzip();
        (RtrbProducers(producers), RtrbConsumers(consumers))
    }
}

impl<T: Copy + Send> Producer<T> for RtrbProducers<T> {
    fn push(&mut self, channel: usize, value: T) -> bool {
        ring::Producer::push(&mut self.0[channel], value)
    }

    fn push_entire_slice(&mut self, channel: usize, slice: &[T]) -> bool {
        ring::Producer::push_entire_slice(&mut self.0[channel], slice)
    }

    fn write<const S: usize>(&mut self, channel: usize, parts: [&[T]; S]) -> bool {
        ring::Producer::write(&mut self.0[channel], parts)
    }

    // Every push is visible already.
    fn release(&mut self) {}

    fn flush(&mut self) {}
}

impl<T: Copy + Send> Consumer<T> for RtrbConsumers<T> {
    fn slots(&mut self, channel: usize) -> usize {
        ring::Consumer::slots(&mut self.0[channel])
    }

    fn pop(&mut self, channel: usize) -> Option<T> {
        ring::Consumer::pop(&mut self.0[channel])
    }

    fn pop_entire_slice(&mut self, channel: usize, buffer: &mut [T]) -> bool {
        ring::Consumer::pop_entire_slice(&mut self.0[channel], buffer)
    }

    fn pop_partial_slice(&mut self, channel: usize, buffer: &mut [T]) -> usize {
        ring::Consumer::pop_partial_slice(&mut self.0[channel], buffer)
    }

    fn read_chunk(&mut self, channel: usize, read: impl FnOnce(&[T], &[T])) -> usize {
        ring::Consumer::read_chunk(&mut self.0[channel], read)
    }

    // Every pop frees its room already.
    fn release(&mut self) {}
}
