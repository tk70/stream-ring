use stream_ring::independent::{ReadChunk, StreamRing};

const LINE: usize = 128;
const CHANNELS: usize = 3;

// One channel, in stream positions in bytes. A line reaches the ring when it fills, or on `flush`.
// After a `flush`, the rest of that line reaches the ring as soon as it is pushed. The consumer
// sees what reached the ring at the producer's `release`, and the producer sees what was popped
// at the consumer's `release`.
#[derive(Default)]
struct Channel {
    ring: usize, // bytes
    pushed: usize,
    written: usize,
    published: usize,
    popped: usize,
    released: usize,
}

impl Channel {
    fn new<const K: usize>(capacity: usize) -> Self {
        let bytes = capacity * size_of::<[u32; K]>();
        Self {
            ring: if bytes > LINE {
                bytes.next_power_of_two()
            } else {
                LINE
            },
            ..Self::default()
        }
    }
}

struct Model<const K: usize> {
    channels: [Channel; CHANNELS],
}

impl<const K: usize> Model<K> {
    const SIZE: usize = size_of::<[u32; K]>();

    fn free(&self, channel: usize) -> usize {
        let ch = &self.channels[channel];
        (ch.ring - (ch.pushed - ch.released)) / Self::SIZE
    }

    fn readable(&self, channel: usize) -> usize {
        let ch = &self.channels[channel];
        (ch.published - ch.popped) / Self::SIZE
    }

    fn to_push(&self, channel: usize, len: usize) -> Vec<[u32; K]> {
        stream(channel, self.channels[channel].pushed / Self::SIZE, len)
    }

    fn to_pop(&self, channel: usize, len: usize) -> Vec<[u32; K]> {
        stream(channel, self.channels[channel].popped / Self::SIZE, len)
    }

    fn push(&mut self, channel: usize, len: usize) -> bool {
        if len > self.free(channel) {
            return false;
        }
        let ch = &mut self.channels[channel];
        ch.pushed += len * Self::SIZE;
        if !ch.written.is_multiple_of(LINE) {
            ch.written = ch.pushed.min(ch.written.next_multiple_of(LINE));
        }
        if ch.written.is_multiple_of(LINE) {
            ch.written = ch.written.max(ch.pushed / LINE * LINE);
        }
        true
    }

    fn push_partial(&mut self, channel: usize, len: usize) -> usize {
        let count = len.min(self.free(channel));
        assert!(self.push(channel, count));
        count
    }

    fn release_producer(&mut self) {
        for ch in &mut self.channels {
            ch.published = ch.written;
        }
    }

    fn flush(&mut self) {
        for ch in &mut self.channels {
            ch.written = ch.pushed;
        }
        self.release_producer();
    }

    fn pop(&mut self, channel: usize, len: usize) {
        self.channels[channel].popped += len * Self::SIZE;
    }

    fn release_consumer(&mut self) {
        for ch in &mut self.channels {
            ch.released = ch.popped;
        }
    }
}

// xorshift64
struct Random(u64);

impl Random {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound as u64) as usize
    }
}

// Consecutive integers cut into elements. Channel `c` counts from `c << 30`.
fn stream<const K: usize>(channel: usize, start: usize, len: usize) -> Vec<[u32; K]> {
    let first = ((channel << 30) + start * K) as u32;
    let words: Vec<u32> = (first..first + (len * K) as u32).collect();
    words.as_chunks().0.to_vec()
}

fn check_slices<const K: usize>(chunk: &ReadChunk<'_, [u32; K]>, expected: &[[u32; K]]) {
    let (first, second) = chunk.as_slices();
    assert_eq!([first, second].concat(), expected);

    let raw = chunk.as_raw();
    let gathered: Vec<[u32; K]> = (0..raw.len)
        .map(|i| unsafe { *raw.ring.add((raw.start + i) & raw.mask) })
        .collect();
    assert_eq!(gathered, expected);
}

// `as_slices` and `as_raw` take only power-of-two elements.
fn skip_slices<const K: usize>(_: &ReadChunk<'_, [u32; K]>, _: &[[u32; K]]) {}

#[test]
fn model_4_bytes() {
    model::<1>([64, 33, 200], check_slices);
}

#[test]
fn model_8_bytes() {
    model::<2>([64, 17, 100], check_slices);
}

#[test]
fn model_12_bytes() {
    model::<3>([64, 11, 100], skip_slices);
}

#[test]
fn model_16_bytes() {
    model::<4>([64, 9, 33], check_slices);
}

#[test]
fn model_24_bytes() {
    model::<6>([64, 6, 70], skip_slices);
}

#[test]
fn model_32_bytes() {
    model::<8>([64, 5, 20], check_slices);
}

#[test]
fn model_56_bytes() {
    model::<14>([64, 3, 30], skip_slices);
}

#[test]
fn model_100_bytes() {
    model::<25>([64, 2, 3], skip_slices);
}

#[test]
fn model_124_bytes() {
    model::<31>([64, 2, 5], skip_slices);
}

#[test]
fn model_128_bytes() {
    model::<32>([64, 2, 3], check_slices);
}

fn model<const K: usize>(
    capacities: [usize; CHANNELS],
    check_chunk: impl Fn(&ReadChunk<'_, [u32; K]>, &[[u32; K]]),
) {
    let (mut producer, mut consumer) = StreamRing::<[u32; K]>::new(&capacities);
    let mut model = Model::<K> {
        channels: capacities.map(Channel::new::<K>),
    };
    let mut random = Random(0x9E37_79B9_7F4A_7C15);

    for _ in 0..100_000 {
        let channel = random.below(CHANNELS);
        match random.below(11) {
            // push one
            0 => {
                let input = model.to_push(channel, 1);
                assert_eq!(producer.push(channel, input[0]), model.push(channel, 1));
            }
            // push entire slice of random count
            1 => {
                let input = model.to_push(channel, random.below(80));
                let pushed = model.push(channel, input.len());
                assert_eq!(producer.push_entire_slice(channel, &input), pushed);
            }
            // push partial slice of random count
            2 => {
                let input = model.to_push(channel, random.below(80));
                let pushed = model.push_partial(channel, input.len());
                assert_eq!(producer.push_partial_slice(channel, &input), pushed);
            }
            // release, more often than flush
            3 | 4 => {
                producer.release();
                model.release_producer();
            }
            5 => {
                producer.flush();
                model.flush();
            }
            // pop one
            6 => match consumer.pop(channel) {
                Some(value) => {
                    assert_eq!(value, model.to_pop(channel, 1)[0]);
                    model.pop(channel, 1);
                }
                None => assert_eq!(model.readable(channel), 0),
            },
            // pop entire or partial slice of random count
            7 => {
                let len = random.below(48);
                let mut output = vec![[0; K]; len];
                if random.below(2) == 0 {
                    let popped = len <= model.readable(channel);
                    assert_eq!(consumer.pop_entire_slice(channel, &mut output), popped);
                    if popped {
                        assert_eq!(output, model.to_pop(channel, len));
                        model.pop(channel, len);
                    }
                } else {
                    let popped = consumer.pop_partial_slice(channel, &mut output);
                    assert_eq!(popped, len.min(model.readable(channel)));
                    assert_eq!(output[..popped], model.to_pop(channel, popped));
                    model.pop(channel, popped);
                }
            }
            // read chunk of random count, commit random part of it
            8 => {
                let len = random.below(model.readable(channel) + 2);
                match consumer.read_chunk(channel, len) {
                    Some(chunk) => {
                        check_chunk(&chunk, &model.to_pop(channel, len));
                        let committed = random.below(len + 1);
                        chunk.commit(committed);
                        model.pop(channel, committed);
                    }
                    None => assert!(len > model.readable(channel)),
                }
            }
            // consumer release
            9 => {
                consumer.release();
                model.release_consumer();
            }
            // Loads the head, so only now and then: the pops above should find it stale.
            _ => assert_eq!(consumer.slots(channel), model.readable(channel)),
        }
        // Loads the tail, but the producer's cached one stays stale.
        assert_eq!(producer.slots(channel), model.free(channel));
    }

    // Dropping the producer flushes the rest.
    drop(producer);
    model.flush();
    for channel in 0..CHANNELS {
        let len = model.readable(channel);
        let mut output = vec![[0; K]; len];
        assert!(consumer.pop_entire_slice(channel, &mut output));
        assert_eq!(output, model.to_pop(channel, len));
        assert!(consumer.is_empty(channel));
    }
}
