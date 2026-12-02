use stream_ring::fixed::StreamRing;

const CAPACITY: usize = 64;
const LINE: usize = 32; // u32 elements per 128-byte line

// Stream positions in elements. A line becomes readable when it fills or on `flush`. After a
// `flush`, the rest of that line is readable as soon as it is pushed. A failed push flushes.
#[derive(Default)]
struct Model {
    pushed: usize,
    published: usize,
    popped: usize,
}

impl Model {
    fn free(&self) -> usize {
        CAPACITY - (self.pushed - self.popped)
    }

    fn readable(&self) -> usize {
        self.published - self.popped
    }

    fn push(&mut self, len: usize) -> bool {
        if len > self.free() {
            self.flush();
            return false;
        }
        self.pushed += len;
        if !self.published.is_multiple_of(LINE) {
            self.published = self.pushed.min(self.published.next_multiple_of(LINE));
        }
        if self.published.is_multiple_of(LINE) {
            self.published = self.published.max(self.pushed / LINE * LINE);
        }
        true
    }

    fn flush(&mut self) {
        self.published = self.pushed;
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

// Channel 0 carries the stream position, channel 1 its bitwise inverse.
fn stream(start: usize, len: usize) -> [Vec<u32>; 2] {
    let values: Vec<u32> = (start..start + len).map(|i| i as u32).collect();
    let inverted = values.iter().map(|x| !x).collect();
    [values, inverted]
}

#[test]
fn model() {
    let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(CAPACITY);
    let mut model = Model::default();
    let mut random = Random(0x9E37_79B9_7F4A_7C15);

    for _ in 0..100_000 {
        match random.below(7) {
            0 => {
                let [value, inverted] = stream(model.pushed, 1);
                assert_eq!(producer.push([value[0], inverted[0]]), model.push(1));
            }
            1 => {
                let [values, inverted] = stream(model.pushed, random.below(80));
                let pushed = model.push(values.len());
                assert_eq!(producer.push_entire_slice(&[&values, &inverted]), pushed);
            }
            2 => {
                let [values, inverted] = stream(model.pushed, random.below(80));
                let len = values.len().min(model.free());
                assert_eq!(producer.push_partial_slice(&[&values, &inverted]), len);
                model.push(len);
            }
            3 => {
                producer.flush();
                model.flush();
            }
            4 => match consumer.pop() {
                Some(value) => {
                    let [expected, inverted] = stream(model.popped, 1);
                    assert_eq!(value, [expected[0], inverted[0]]);
                    model.popped += 1;
                }
                None => assert_eq!(model.readable(), 0),
            },
            5 => {
                let len = random.below(48);
                let (mut values, mut inverted) = (vec![0; len], vec![0; len]);
                let popped = consumer.pop_partial_slice(&mut [&mut values, &mut inverted]);
                assert_eq!(popped, len.min(model.readable()));
                let expected = stream(model.popped, popped);
                assert_eq!([&values[..popped], &inverted[..popped]], expected);
                model.popped += popped;
            }
            _ => {
                let len = random.below(model.readable() + 1);
                let chunk = consumer.read_chunk(len).unwrap();
                for (channel, expected) in stream(model.popped, len).iter().enumerate() {
                    let (first, second) = chunk.as_slices(channel);
                    assert_eq!([first, second].concat(), *expected);
                }
                let committed = random.below(len + 1);
                chunk.commit(committed);
                model.popped += committed;
            }
        }
        assert_eq!(consumer.slots(), model.readable());
        assert_eq!(producer.slots(), model.free());
    }
}
