use std::array;

use stream_ring::lockstep::{Auto, ConsumerPolicy, ReadChunk, StreamRing, Visibility};

const LINE: usize = 128;

// Stream positions in bytes. A line becomes readable when it fills or on `flush`. After a
// `flush`, the rest of that line is readable as soon as it is pushed. A failed push, a partial
// push that fits nothing included, flushes when it wouldn't fit even once the consumer pops all
// it can read. (It also publishes the lines written, which `Visibility`, modelled here, has.)
#[derive(Default)]
struct Model<const K: usize, const CAPACITY: usize> {
    pushed: usize,
    published: usize,
    popped: usize,
}

impl<const K: usize, const CAPACITY: usize> Model<K, CAPACITY> {
    const SIZE: usize = size_of::<[u32; K]>();
    const RING: usize = if CAPACITY * Self::SIZE > LINE {
        (CAPACITY * Self::SIZE).next_power_of_two()
    } else {
        LINE
    };

    fn free(&self) -> usize {
        (Self::RING - (self.pushed - self.popped)) / Self::SIZE
    }

    fn readable(&self) -> usize {
        (self.published - self.popped) / Self::SIZE
    }

    // `free` once the consumer pops all it can read.
    fn free_once_drained(&self) -> usize {
        self.free() + self.readable()
    }

    fn to_push(&self, len: usize) -> [Vec<[u32; K]>; 2] {
        stream(self.pushed / Self::SIZE, len)
    }

    fn to_pop(&self, len: usize) -> [Vec<[u32; K]>; 2] {
        stream(self.popped / Self::SIZE, len)
    }

    fn push(&mut self, len: usize) -> bool {
        if len > self.free() {
            if len > self.free_once_drained() {
                self.flush();
            }
            return false;
        }
        self.pushed += len * Self::SIZE;
        if !self.published.is_multiple_of(LINE) {
            self.published = self.pushed.min(self.published.next_multiple_of(LINE));
        }
        if self.published.is_multiple_of(LINE) {
            self.published = self.published.max(self.pushed / LINE * LINE);
        }
        true
    }

    fn push_partial(&mut self, len: usize) -> usize {
        let count = len.min(self.free().max(1));
        if self.push(count) { count } else { 0 }
    }

    fn flush(&mut self) {
        self.published = self.pushed;
    }

    fn pop(&mut self, len: usize) {
        self.popped += len * Self::SIZE;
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

// Consecutive integers cut into elements. Channel 0 counts from 0, channel 1 from 1 << 31.
fn stream<const K: usize>(start: usize, len: usize) -> [Vec<[u32; K]>; 2] {
    array::from_fn(|channel| {
        let first = ((channel << 31) + start * K) as u32;
        let words: Vec<u32> = (first..first + (len * K) as u32).collect();
        words.as_chunks().0.to_vec()
    })
}

pub(crate) fn check_slices<const K: usize, C: ConsumerPolicy>(
    chunk: &ReadChunk<'_, [u32; K], 2, C>,
    expected: &[Vec<[u32; K]>; 2],
) {
    for (channel, expected) in expected.iter().enumerate() {
        let (first, second) = chunk.as_slices(channel);
        assert_eq!([first, second].concat(), *expected);

        let raw = chunk.as_raw(channel);
        let gathered: Vec<[u32; K]> = (0..raw.len)
            .map(|i| unsafe { *raw.ring.add((raw.start + i) & raw.mask) })
            .collect();
        assert_eq!(gathered, *expected);
    }
}

// `as_slices` and `as_raw` take only power-of-two elements.
pub(crate) fn skip_slices<const K: usize, C: ConsumerPolicy>(
    _: &ReadChunk<'_, [u32; K], 2, C>,
    _: &[Vec<[u32; K]>; 2],
) {
}

#[test]
fn model_4_bytes() {
    model::<1, 64>(check_slices);
}

#[test]
fn model_8_bytes() {
    model::<2, 64>(check_slices);
}

#[test]
fn model_16_bytes() {
    model::<4, 64>(check_slices);
}

#[test]
fn model_12_bytes() {
    model::<3, 64>(skip_slices);
}

#[test]
fn model_24_bytes() {
    model::<6, 64>(skip_slices);
}

#[test]
fn model_32_bytes() {
    model::<8, 64>(check_slices);
}

#[test]
fn model_56_bytes() {
    model::<14, 64>(skip_slices);
}

#[test]
fn model_64_bytes() {
    model::<16, 64>(check_slices);
}

#[test]
fn model_124_bytes() {
    model::<31, 64>(skip_slices);
}

#[test]
fn model_128_bytes() {
    model::<32, 64>(check_slices);
}

#[test]
fn model_4_bytes_one_line_ring() {
    model::<1, 1>(check_slices);
}

#[test]
fn model_12_bytes_one_line_ring() {
    model::<3, 10>(skip_slices);
}

#[test]
fn model_100_bytes_one_line_ring() {
    model::<25, 1>(skip_slices);
}

#[test]
fn model_124_bytes_two_line_ring() {
    model::<31, 2>(skip_slices);
}

#[test]
fn model_128_bytes_one_line_ring() {
    model::<32, 1>(check_slices);
}

fn model<const K: usize, const CAPACITY: usize>(
    check_chunk: impl Fn(&ReadChunk<'_, [u32; K], 2>, &[Vec<[u32; K]>; 2]),
) {
    model_with::<K, CAPACITY, Auto>(100_000, check_chunk);
}

// `steps` random calls on a ring whose consumer reads with `C`, each checked against the model.
pub(crate) fn model_with<const K: usize, const CAPACITY: usize, C: ConsumerPolicy>(
    steps: usize,
    check_chunk: impl Fn(&ReadChunk<'_, [u32; K], 2, C>, &[Vec<[u32; K]>; 2]),
) {
    let (mut producer, mut consumer) = StreamRing::<[u32; K], 2, Visibility, C>::new(CAPACITY);
    let mut model = Model::<K, CAPACITY>::default();
    let mut random = Random(0x9E37_79B9_7F4A_7C15);

    for _ in 0..steps {
        match random.below(7) {
            // push one
            0 => {
                let [a, b] = model.to_push(1);
                assert_eq!(producer.push([a[0], b[0]]), model.push(1));
            }
            // push entire slice of random count
            1 => {
                let [a, b] = model.to_push(random.below(80));
                let pushed = model.push(a.len());
                assert_eq!(producer.push_entire_slice(&[&a, &b]), pushed);
            }
            // push partial slice of random count
            2 => {
                let [a, b] = model.to_push(random.below(80));
                let pushed = model.push_partial(a.len());
                assert_eq!(producer.push_partial_slice(&[&a, &b]), pushed);
            }
            // flush
            3 => {
                producer.flush();
                model.flush();
            }
            // pop one
            4 => match consumer.pop() {
                Some(value) => {
                    let [a, b] = model.to_pop(1);
                    assert_eq!(value, [a[0], b[0]]);
                    model.pop(1);
                }
                None => assert_eq!(model.readable(), 0),
            },
            // pop partial slice of random count
            5 => {
                let len = random.below(48);
                let (mut a, mut b) = (vec![[0; K]; len], vec![[0; K]; len]);
                let popped = consumer.pop_partial_slice(&mut [&mut a, &mut b]);
                assert_eq!(popped, len.min(model.readable()));
                assert_eq!([&a[..popped], &b[..popped]], model.to_pop(popped));
                model.pop(popped);
            }
            // read chunk of random count, commit random part of it
            _ => {
                let len = random.below(model.readable() + 1);
                let chunk = consumer.read_chunk(len).unwrap();
                check_chunk(&chunk, &model.to_pop(len));
                let committed = random.below(len + 1);
                chunk.commit(committed);
                model.pop(committed);
            }
        }
        assert_eq!(consumer.slots(), model.readable());
        assert_eq!(producer.slots(), model.free());
    }
}
