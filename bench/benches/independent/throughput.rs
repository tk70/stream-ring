// This is not a fair benchmark for rtrb, since it does not have a multichannel functionality:
// it will be punished for multiple separate atomic cursor updates per channel.
// Keeping it for symmetry, though.
//
// Throughput of a producer and a consumer thread streaming through rings of `CHANNELS` channels,
// for stream-ring's independent rings and for an rtrb ring for each channel, through the same
// calls. The lines are those of the lockstep benchmark: the same 128 MiB a round, cut into a
// stream for each channel. Each end takes turns over the channels, a push or a pop on each, then
// releases.

use std::array;
use std::hint;
use std::time::Instant;
use stream_ring_bench::affinity::{self, Cpu};
use stream_ring_bench::channels::{CHANNELS, Consumer, Independent, Producer, Ring, Rtrb};
use stream_ring_bench::harness;

const RING_BYTES: usize = 1 << 16; // of every channel together, as the lockstep benchmark's ring
const CHANNEL_BYTES: usize = RING_BYTES / CHANNELS;
const COUNT: usize = 1 << 25; // u32 words: 128 MiB a round
const ROUNDS: usize = 10;

fn main() {
    let [producer, consumer] = affinity::choose();
    println!("producer on {producer}, consumer on {consumer}");
    println!("{CHANNELS} channels of {CHANNEL_BYTES} B, rtrb a ring for each\n");

    let data = fixture();
    let words = channels(&data);
    let words_6 = channels(data.as_chunks::<6>().0);
    let words_14 = channels(data.as_chunks::<14>().0);

    let mut bench = Benchmarks::new([producer, consumer]);
    for _ in 0..ROUNDS {
        suite::<Independent>(&mut bench, words, words_6, words_14);
        suite::<Rtrb>(&mut bench, words, words_6, words_14);
    }
    bench.report();
}

// One round of every benchmark on `R`.
#[rustfmt::skip]
fn suite<R: Ring>(
    bench: &mut Benchmarks,
    words: Streams<u32>,
    words_6: Streams<[u32; 6]>,
    words_14: Streams<[u32; 14]>,
) {
    bench.run::<R, _>("push / pop", words, push_each, pop_each);
    bench.run::<R, _>("push / read_chunk", words, push_each, read_chunks);
    bench.run::<R, _>("push_slice 2048 B / pop", words, push_slices::<_, 512>, pop_each);

    bench.relative_start();
    bench.run::<R, _>("push_slice 56 B / read_chunk", words, push_slices::<_, 14>, read_chunks);
    bench.run::<R, _>("push_slice 72 B / read_chunk", words, push_slices::<_, 18>, read_chunks);
    bench.run::<R, _>("push_slice 64 B / read_chunk", words, push_slices::<_, 16>, read_chunks);
    bench.relative_end();

    bench.relative_start();
    bench.run::<R, _>("push_slice 128 B / read_chunk", words, push_slices::<_, 32>, read_chunks);
    bench.run::<R, _>("push_slice 512 B / read_chunk", words, push_slices::<_, 128>, read_chunks);
    bench.run::<R, _>("push_slice 2048 B / read_chunk", words, push_slices::<_, 512>, read_chunks);
    bench.run::<R, _>("push_slice 8192 B / read_chunk", words, push_slices::<_, 2048>, read_chunks);
    bench.relative_end();

    bench.relative_start();
    bench.run::<R, _>("push_slice 56 B / pop_slice 56 B", words, push_slices::<_, 14>, pop_slices::<_, 14>);
    bench.run::<R, _>("push_slice 64 B / pop_slice 64 B", words, push_slices::<_, 16>, pop_slices::<_, 16>);
    bench.run::<R, _>("push_slice 72 B / pop_slice 72 B", words, push_slices::<_, 18>, pop_slices::<_, 18>);
    bench.relative_end();

    bench.relative_start();
    bench.run::<R, _>("push_slice 128 B / pop_slice 128 B", words, push_slices::<_, 32>, pop_slices::<_, 32>);
    bench.run::<R, _>("push_slice 512 B / pop_slice 512 B", words, push_slices::<_, 128>, pop_slices::<_, 128>);
    bench.run::<R, _>("push_slice 2048 B / pop_slice 2048 B", words, push_slices::<_, 512>, pop_slices::<_, 512>);
    bench.run::<R, _>("push_slice 8192 B / pop_slice 8192 B", words, push_slices::<_, 2048>, pop_slices::<_, 2048>);
    bench.relative_end();

    // The writers, each block of a channel one unit: a part, or three of uneven lengths, as a
    // frame put together from several arrays.
    bench.relative_start();
    bench.run::<R, _>("write 64 B / read_chunk", words, write_parts::<_, 16, 1>, read_chunks);
    bench.run::<R, _>("write 128 B / read_chunk", words, write_parts::<_, 32, 1>, read_chunks);
    bench.run::<R, _>("write 512 B / read_chunk", words, write_parts::<_, 128, 1>, read_chunks);
    bench.run::<R, _>("write 2048 B / read_chunk", words, write_parts::<_, 512, 1>, read_chunks);
    bench.run::<R, _>("write 8192 B / read_chunk", words, write_parts::<_, 2048, 1>, read_chunks);
    bench.relative_end();

    bench.relative_start();
    bench.run::<R, _>("write 3 parts 512 B / read_chunk", words, write_parts::<_, 128, 3>, read_chunks);
    bench.run::<R, _>("write 3 parts 2048 B / read_chunk", words, write_parts::<_, 512, 3>, read_chunks);
    bench.run::<R, _>("write 3 parts 10240 B / read_chunk", words, write_parts::<_, 2560, 3>, read_chunks);
    bench.relative_end();

    bench.run::<R, _>("push 4 B / pop_slice", words, push_each, pop_slices::<_, 256>);
    bench.run::<R, _>("push 24 B / pop_slice", words_6, push_each, pop_slices::<_, 256>);
    bench.run::<R, _>("push 56 B / pop_slice", words_14, push_each, pop_slices::<_, 256>);
}

// xorshift32
fn fixture() -> Vec<u32> {
    let mut state = 0x9E37_79B9u32;
    (0..COUNT)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state
        })
        .collect()
}

trait Element: Copy + Default + Send + Sync {
    fn checksum(&self) -> u32;
}

impl Element for u32 {
    fn checksum(&self) -> u32 {
        *self
    }
}

impl<const K: usize> Element for [u32; K]
where
    Self: Default,
{
    fn checksum(&self) -> u32 {
        self.iter().fold(0, |sum, &w| sum.wrapping_add(w))
    }
}

#[derive(Clone, Copy)]
struct Stream<'a, T> {
    words: &'a [T],
    sum: u32,
}

impl<'a, T: Element> Stream<'a, T> {
    fn new(words: &'a [T]) -> Self {
        let sum = words
            .iter()
            .fold(0, |sum: u32, v| sum.wrapping_add(v.checksum()));
        Self { words, sum }
    }

    fn len(&self) -> usize {
        self.words.len()
    }

    fn bytes(&self) -> usize {
        size_of_val(self.words)
    }
}

// A stream for each channel, all of one length.
type Streams<'a, T> = [Stream<'a, T>; CHANNELS];

// `words` cut into a stream for each channel. Words past the last whole cut are left out.
fn channels<T: Element>(words: &[T]) -> Streams<'_, T> {
    let len = words.len() / CHANNELS;
    array::from_fn(|channel| Stream::new(&words[channel * len..][..len]))
}

// Elements of every channel together.
fn total<T: Element>(streams: &Streams<T>) -> usize {
    streams.iter().map(Stream::len).sum()
}

// The sum of what each channel received is its stream's.
fn check<T>(sums: [u32; CHANNELS], streams: &Streams<T>) {
    for (sum, stream) in sums.iter().zip(streams) {
        assert_eq!(*sum, stream.sum);
    }
}

// A round pushes the next element of every channel, then releases.
fn push_each<T: Element>(mut producer: impl Producer<T>, streams: Streams<T>) {
    for i in 0..streams[0].len() {
        for (channel, stream) in streams.iter().enumerate() {
            while !producer.push(channel, stream.words[i]) {
                hint::spin_loop();
            }
        }
        producer.release();
    }
    producer.flush();
}

// A round pushes the next slice of every channel, then releases.
fn push_slices<T: Element, const LEN: usize>(mut producer: impl Producer<T>, streams: Streams<T>) {
    let mut slices = streams.map(|stream| stream.words.chunks(LEN));
    for _ in 0..streams[0].len().div_ceil(LEN) {
        for (channel, slices) in slices.iter_mut().enumerate() {
            let slice = slices.next().unwrap();
            while !producer.push_entire_slice(channel, slice) {
                hint::spin_loop();
            }
        }
        producer.release();
    }
    producer.flush();
}

// A round writes the next block of every channel, cut into `PARTS` parts, then releases.
fn write_parts<T: Element, const LEN: usize, const PARTS: usize>(
    mut producer: impl Producer<T>,
    streams: Streams<T>,
) {
    let mut blocks = streams.map(|stream| stream.words.chunks(LEN));
    for _ in 0..streams[0].len().div_ceil(LEN) {
        for (channel, blocks) in blocks.iter_mut().enumerate() {
            let block = blocks.next().unwrap();
            // Cuts at a third and a bit, so the parts end inside lines.
            let cut = |part: usize| {
                if part == PARTS {
                    block.len()
                } else {
                    (block.len() * part / PARTS + part).min(block.len())
                }
            };
            let parts: [&[T]; PARTS] = array::from_fn(|part| &block[cut(part)..cut(part + 1)]);
            while !producer.write(channel, parts) {
                hint::spin_loop();
            }
        }
        producer.release();
    }
    producer.flush();
}

// A round pops an element from every channel that holds one, then releases.
fn pop_each<T: Element>(mut consumer: impl Consumer<T>, streams: Streams<T>) {
    let mut sums = [0u32; CHANNELS];
    let mut left = total(&streams);
    while left > 0 {
        let mut count = 0;
        for (channel, sum) in sums.iter_mut().enumerate() {
            if let Some(v) = consumer.pop(channel) {
                *sum = sum.wrapping_add(v.checksum());
                count += 1;
            }
        }
        consumer.release();
        if count == 0 {
            hint::spin_loop();
        }
        left -= count;
    }
    check(sums, &streams);
}

// A round pops up to `LEN` elements from every channel, then releases.
fn pop_slices<T: Element, const LEN: usize>(mut consumer: impl Consumer<T>, streams: Streams<T>) {
    let mut buffer = [T::default(); LEN];
    let mut sums = [0u32; CHANNELS];
    let mut left = total(&streams);
    while left > 0 {
        let mut count = 0;
        for (channel, sum) in sums.iter_mut().enumerate() {
            let popped = consumer.pop_partial_slice(channel, &mut buffer);
            for v in &buffer[..popped] {
                *sum = sum.wrapping_add(v.checksum());
            }
            count += popped;
        }
        consumer.release();
        if count == 0 {
            hint::spin_loop();
        }
        left -= count;
    }
    check(sums, &streams);
}

// A round reads every element of every channel in place, then releases.
fn read_chunks<T: Element>(mut consumer: impl Consumer<T>, streams: Streams<T>) {
    let mut sums = [0u32; CHANNELS];
    let mut left = total(&streams);
    while left > 0 {
        let mut count = 0;
        for (channel, sum) in sums.iter_mut().enumerate() {
            count += consumer.read_chunk(channel, |first, second| {
                for slice in [first, second] {
                    for v in slice {
                        *sum = sum.wrapping_add(v.checksum());
                    }
                }
            });
        }
        consumer.release();
        if count == 0 {
            hint::spin_loop();
        }
        left -= count;
    }
    check(sums, &streams);
}

enum Line {
    // GB/s of every round
    Bench {
        name: &'static str,
        ring: &'static str,
        rates: Vec<f64>,
    },
    RelativeStart,
    RelativeEnd,
}

// Lines in the order they first ran.
struct Benchmarks {
    // of the producer and the consumer
    cpus: [Cpu; 2],
    lines: Vec<Line>,
    // Markers wait for the next run and are kept only before a benchmark's first round, so later
    // rounds don't add them again.
    markers: Vec<Line>,
}

impl Benchmarks {
    fn new(cpus: [Cpu; 2]) -> Self {
        Self {
            cpus,
            lines: Vec::new(),
            markers: Vec::new(),
        }
    }

    fn relative_start(&mut self) {
        self.markers.push(Line::RelativeStart);
    }

    fn relative_end(&mut self) {
        self.markers.push(Line::RelativeEnd);
    }

    fn run<'a, R: Ring, T: Element>(
        &mut self,
        name: &'static str,
        streams: Streams<'a, T>,
        produce: impl FnOnce(R::Producer<T>, Streams<'a, T>) + Send,
        consume: impl FnOnce(R::Consumer<T>, Streams<'a, T>) + Send,
    ) {
        let bytes: usize = streams.iter().map(Stream::bytes).sum();
        let rate = bytes as f64 / 1e9 / round::<R, T>(self.cpus, streams, produce, consume);
        let rates = self.lines.iter_mut().find_map(|line| match line {
            Line::Bench {
                name: n,
                ring,
                rates,
            } if *n == name && *ring == R::NAME => Some(rates),
            _ => None,
        });
        match rates {
            Some(rates) => {
                rates.push(rate);
                self.markers.clear();
            }
            None => {
                self.lines.append(&mut self.markers);
                self.lines.push(Line::Bench {
                    name,
                    ring: R::NAME,
                    rates: vec![rate],
                });
            }
        }
    }

    // A section for each ring, then one of the second last's median and best over the last's,
    // without the relative columns: the block steps are the same as above, and a ratio of the
    // rings' steps is easier read off their sections.
    fn report(mut self) {
        self.lines.append(&mut self.markers);
        for line in &mut self.lines {
            if let Line::Bench { rates, .. } = line {
                rates.sort_by(f64::total_cmp);
            }
        }
        let sections = sections(&self.lines);
        for (i, &(ring, lines)) in sections.iter().enumerate() {
            if i > 0 {
                println!();
            }
            print_section(&format!("{ring} GB/s"), lines, true, |_, rates| {
                median_best(rates)
            });
        }
        if let &[.., (a, a_lines), (b, b_lines)] = sections.as_slice() {
            println!();
            print_section(&format!("{a}/{b}"), a_lines, false, |name, rates| {
                let (a_median, a_best) = median_best(rates);
                let (b_median, b_best) = median_best(rates_of(b_lines, name));
                (a_median / b_median, a_best / b_best)
            });
        }
    }
}

// The lines of each ring, in order. A marker goes with the line after it.
fn sections(lines: &[Line]) -> Vec<(&'static str, &[Line])> {
    let mut sections = Vec::new();
    let mut start = 0;
    let mut ring = None; // of the lines above
    let mut marker = None; // first since the last benchmark line
    for (i, line) in lines.iter().enumerate() {
        match line {
            Line::Bench { ring: r, .. } => {
                if let Some(ring) = ring
                    && ring != *r
                {
                    let end = marker.unwrap_or(i);
                    sections.push((ring, &lines[start..end]));
                    start = end;
                }
                (ring, marker) = (Some(*r), None);
            }
            _ => {
                marker.get_or_insert(i);
            }
        }
    }
    if let Some(ring) = ring {
        sections.push((ring, &lines[start..]));
    }
    sections
}

// A header, then a row of each benchmark line with the median and best `stats` give for its name
// and sorted rates. With `relative` columns, a relative line compares with the line above it.
fn print_section(
    title: &str,
    lines: &[Line],
    relative: bool,
    stats: impl Fn(&str, &[f64]) -> (f64, f64),
) {
    print!("{title:<38} {:>6} {:>6}", "median", "best");
    if relative {
        print!(" {:>7} {:>7}", "block", "tp");
    }
    println!();
    let mut in_group = false;
    let mut above = None; // block bytes and median of the line above
    for line in lines {
        match line {
            Line::RelativeStart => (in_group, above) = (true, None),
            Line::RelativeEnd => in_group = false,
            Line::Bench { name, rates, .. } => {
                let (median, best) = stats(name, rates);
                print!("{name:<38} {median:>6.2} {best:>6.2}");
                if relative && in_group {
                    let bytes = block_bytes(name);
                    if let Some((above_bytes, above_median)) = above {
                        let block = format!("×{:.2}", bytes / above_bytes);
                        let tp = format!("×{:.2}", median / above_median);
                        print!(" {block:>7} {tp:>7}");
                    }
                    above = Some((bytes, median));
                }
                println!();
            }
        }
    }
}

// Of sorted rates.
fn median_best(rates: &[f64]) -> (f64, f64) {
    (rates[ROUNDS / 2], rates[ROUNDS - 1])
}

// Rates of the benchmark line `name`.
fn rates_of<'a>(lines: &'a [Line], name: &str) -> &'a [f64] {
    lines
        .iter()
        .find_map(|line| match line {
            Line::Bench { name: n, rates, .. } if *n == name => Some(rates.as_slice()),
            _ => None,
        })
        .expect("both rings run every benchmark")
}

// Read from the name: 64 in "push_slice 64 B / read_chunk".
fn block_bytes(name: &str) -> f64 {
    let (before, _) = name
        .split_once(" B")
        .expect("relative lines name their block size");
    before.rsplit(' ').next().unwrap().parse().unwrap()
}

// Seconds from the producer's first push to the consumer's last read.
fn round<'a, R: Ring, T: Element>(
    cpus: [Cpu; 2],
    streams: Streams<'a, T>,
    produce: impl FnOnce(R::Producer<T>, Streams<'a, T>) + Send,
    consume: impl FnOnce(R::Consumer<T>, Streams<'a, T>) + Send,
) -> f64 {
    let (begin, end) = harness::run(
        cpus,
        R::new::<T>(CHANNELS, CHANNEL_BYTES / size_of::<T>()),
        |producer, start| {
            start.wait();
            let begin = Instant::now();
            produce(producer, streams);
            begin
        },
        |consumer, start| {
            start.wait();
            consume(consumer, streams);
            Instant::now()
        },
    );
    (end - begin).as_secs_f64()
}
