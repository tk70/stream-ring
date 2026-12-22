use std::array;

use stream_ring::lockstep::{Auto, ConsumerPolicy, Producer, ReadChunk, StreamRing};

const LINE: usize = 128;

// Stream positions in bytes. `written` is what the rings hold: a line when it fills, and all of
// it on `flush`; after a `flush`, the rest of that line as soon as it is pushed. Every push and
// write ends on a boundary, and `release` publishes up to the last boundary at or below `written`.
// A failed push, a partial push that fits nothing included, releases, and flushes instead when it
// wouldn't fit even once the consumer pops all a release could give it.
#[derive(Default)]
struct Model<const K: usize, const CAPACITY: usize> {
    pushed: usize,
    written: usize,
    boundaries: Vec<usize>, // ends of pushes and writes, oldest first, from the published one on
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

    // The last boundary at or below `written`.
    fn publishable(&self) -> usize {
        let at = self.boundaries.partition_point(|&b| b <= self.written);
        at.checked_sub(1)
            .map_or(self.published, |at| self.boundaries[at])
    }

    // `free` once the consumer pops all a release could give it.
    fn free_once_drained(&self) -> usize {
        (Self::RING - (self.pushed - self.publishable())) / Self::SIZE
    }

    fn to_push(&self, len: usize) -> [Vec<[u32; K]>; 2] {
        stream(self.pushed / Self::SIZE, len)
    }

    fn to_pop(&self, len: usize) -> [Vec<[u32; K]>; 2] {
        stream(self.popped / Self::SIZE, len)
    }

    fn push(&mut self, len: usize) -> bool {
        self.write(len, len)
    }

    // A write that reserves `reserved` and appends `appended`: it fails, as a push of `reserved`
    // does, or goes on as a push of `appended`.
    fn write(&mut self, reserved: usize, appended: usize) -> bool {
        if reserved > self.free() {
            if reserved > self.free_once_drained() {
                self.flush();
            } else {
                self.release();
            }
            return false;
        }
        self.pushed += appended * Self::SIZE;
        if !self.written.is_multiple_of(LINE) {
            self.written = self.pushed.min(self.written.next_multiple_of(LINE));
        }
        if self.written.is_multiple_of(LINE) {
            self.written = self.written.max(self.pushed / LINE * LINE);
        }
        self.boundaries.push(self.pushed);
        true
    }

    fn push_partial(&mut self, len: usize) -> usize {
        let count = len.min(self.free().max(1));
        if self.push(count) { count } else { 0 }
    }

    fn release(&mut self) {
        self.published = self.publishable();
        self.boundaries.retain(|&b| b >= self.published);
    }

    fn flush(&mut self) {
        self.written = self.pushed;
        self.release();
    }

    fn pop(&mut self, len: usize) {
        self.popped += len * Self::SIZE;
    }
}

// xorshift64
pub(crate) struct Random(u64);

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
    model_with::<1, 64, Auto>(100_000, check_slices, Some(write_segments::<1>));
}

#[test]
fn model_8_bytes() {
    model_with::<2, 64, Auto>(100_000, check_slices, Some(write_segments::<2>));
}

#[test]
fn model_16_bytes() {
    model_with::<4, 64, Auto>(100_000, check_slices, Some(write_segments::<4>));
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
    model_with::<8, 64, Auto>(100_000, check_slices, Some(write_segments::<8>));
}

#[test]
fn model_56_bytes() {
    model::<14, 64>(skip_slices);
}

#[test]
fn model_64_bytes() {
    model_with::<16, 64, Auto>(100_000, check_slices, Some(write_segments::<16>));
}

#[test]
fn model_124_bytes() {
    model::<31, 64>(skip_slices);
}

#[test]
fn model_128_bytes() {
    model_with::<32, 64, Auto>(100_000, check_slices, Some(write_segments::<32>));
}

// Larger than a line. `write` doesn't take these.
#[test]
fn model_132_bytes() {
    model::<33, 64>(skip_slices);
}

#[test]
fn model_192_bytes() {
    model::<48, 64>(skip_slices);
}

#[test]
fn model_256_bytes() {
    model::<64, 64>(check_slices);
}

#[test]
fn model_300_bytes() {
    model::<75, 64>(skip_slices);
}

#[test]
fn model_512_bytes() {
    model::<128, 64>(check_slices);
}

#[test]
fn model_4_bytes_one_line_ring() {
    model_with::<1, 1, Auto>(100_000, check_slices, Some(write_segments::<1>));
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
    model_with::<32, 1, Auto>(100_000, check_slices, Some(write_segments::<32>));
}

#[test]
fn model_192_bytes_one_element_ring() {
    model::<48, 1>(skip_slices);
}

#[test]
fn model_256_bytes_one_element_ring() {
    model::<64, 1>(check_slices);
}

fn model<const K: usize, const CAPACITY: usize>(
    check_chunk: impl Fn(&ReadChunk<'_, [u32; K], 2>, &[Vec<[u32; K]>; 2]),
) {
    model_with::<K, CAPACITY, Auto>(100_000, check_chunk, None);
}

// `Producer::write`, for power-of-two elements: writes `data` in random segments, appended either
// way, sometimes fewer than reserved. Returns whether it fit, and how many it appended.
pub(crate) type WriteStep<const K: usize> =
    fn(&mut Producer<[u32; K], 2>, &[Vec<[u32; K]>; 2], &mut Random) -> (bool, usize);

pub(crate) fn write_segments<const K: usize>(
    producer: &mut Producer<[u32; K], 2>,
    data: &[Vec<[u32; K]>; 2],
    random: &mut Random,
) -> (bool, usize) {
    let reserved = data[0].len();
    let appended = if random.below(4) == 0 {
        random.below(reserved + 1)
    } else {
        reserved
    };
    let pairs: Vec<[[u32; K]; 2]> = (0..appended).map(|i| [data[0][i], data[1][i]]).collect();
    let mut cuts = Vec::new();
    let mut at = 0;
    while at < appended {
        let n = random.below(appended - at + 1);
        cuts.push((at, n, random.below(2) == 0));
        at += n;
    }
    let fit = producer.write(reserved, |w| {
        for &(at, n, map) in &cuts {
            if map {
                w.append_map(&pairs[at..at + n], |&pair| pair);
            } else {
                w.append_with(n, |i| pairs[at + i]);
            }
        }
        assert_eq!(w.left(), reserved - appended);
    });
    (fit, appended)
}

// `steps` random calls on a ring whose consumer reads with `C`, each checked against the model.
pub(crate) fn model_with<const K: usize, const CAPACITY: usize, C: ConsumerPolicy>(
    steps: usize,
    check_chunk: impl Fn(&ReadChunk<'_, [u32; K], 2, C>, &[Vec<[u32; K]>; 2]),
    write: Option<WriteStep<K>>,
) {
    let (mut producer, mut consumer) = StreamRing::<[u32; K], 2, C>::new(CAPACITY);
    let mut model = Model::<K, CAPACITY>::default();
    let mut random = Random(0x9E37_79B9_7F4A_7C15);

    for _ in 0..steps {
        match random.below(9) {
            // release
            8 => {
                producer.release();
                model.release();
            }
            // write in segments, if the elements are a power of two in size
            7 => {
                if let Some(write) = write {
                    let data = model.to_push(random.below(80));
                    let (fit, appended) = write(&mut producer, &data, &mut random);
                    assert_eq!(fit, model.write(data[0].len(), appended));
                }
            }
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
