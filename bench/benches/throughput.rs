// Throughput of a producer and a consumer thread streaming through a single-channel ring, for
// stream-ring under each policy and for rtrb through the same calls.

use std::hint;
use std::marker::PhantomData;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;
use stream_ring::fixed;
use stream_ring_bench::affinity::{self, Cpu};

const RING_BYTES: usize = 1 << 16;
const COUNT: usize = 1 << 25; // u32 words: 128 MiB a round
const ROUNDS: usize = 10;

fn main() {
    let [producer, consumer] = affinity::choose();
    println!("producer on {producer}, consumer on {consumer}\n");

    let data = fixture();
    let words = Stream::new(&data);
    let words_6 = Stream::new(data.as_chunks::<6>().0);
    let words_14 = Stream::new(data.as_chunks::<14>().0);

    let mut bench = Benchmarks::new([producer, consumer]);
    for _ in 0..ROUNDS {
        suite::<StreamRing<fixed::Visibility>>(&mut bench, words, words_6, words_14);
        suite::<StreamRing<fixed::Performance>>(&mut bench, words, words_6, words_14);
        suite::<Rtrb>(&mut bench, words, words_6, words_14);
    }
    bench.report();
}

// One round of every benchmark on `R`.
#[rustfmt::skip]
fn suite<R: Ring>(
    bench: &mut Benchmarks,
    words: Stream<u32>,
    words_6: Stream<[u32; 6]>,
    words_14: Stream<[u32; 14]>,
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

fn push_each<T: Element>(mut producer: impl Producer<T>, stream: Stream<T>) {
    for &value in stream.words {
        while !producer.push(value) {
            hint::spin_loop();
        }
    }
    producer.flush();
}

fn push_slices<T: Element, const LEN: usize>(mut producer: impl Producer<T>, stream: Stream<T>) {
    for slice in stream.words.chunks(LEN) {
        while !producer.push_entire_slice(slice) {
            hint::spin_loop();
        }
    }
    producer.flush();
}

fn pop_each<T: Element>(mut consumer: impl Consumer<T>, stream: Stream<T>) {
    let mut sum = 0u32;
    let mut received = 0;
    while received < stream.len() {
        match consumer.pop() {
            Some(v) => {
                sum = sum.wrapping_add(v.checksum());
                received += 1;
            }
            None => hint::spin_loop(),
        }
    }
    assert_eq!(sum, stream.sum);
}

fn pop_slices<T: Element, const LEN: usize>(mut consumer: impl Consumer<T>, stream: Stream<T>) {
    let mut buffer = [T::default(); LEN];
    let mut sum = 0u32;
    let mut received = 0;
    while received < stream.len() {
        let count = consumer.pop_partial_slice(&mut buffer);
        if count == 0 {
            hint::spin_loop();
            continue;
        }
        for v in &buffer[..count] {
            sum = sum.wrapping_add(v.checksum());
        }
        received += count;
    }
    assert_eq!(sum, stream.sum);
}

fn read_chunks<T: Element>(mut consumer: impl Consumer<T>, stream: Stream<T>) {
    let mut sum = 0u32;
    let mut received = 0;
    while received < stream.len() {
        let count = consumer.read_chunk(|first, second| {
            for slice in [first, second] {
                for v in slice {
                    sum = sum.wrapping_add(v.checksum());
                }
            }
        });
        if count == 0 {
            hint::spin_loop();
            continue;
        }
        received += count;
    }
    assert_eq!(sum, stream.sum);
}

// A ring split into the ends the two threads take.
trait Ring {
    const NAME: &str;
    type Producer<T: Element>: Producer<T>;
    type Consumer<T: Element>: Consumer<T>;
    fn new<T: Element>(capacity: usize) -> (Self::Producer<T>, Self::Consumer<T>);
}

trait Producer<T>: Send {
    // False when the value doesn't fit.
    fn push(&mut self, value: T) -> bool;
    // False when the whole slice doesn't fit.
    fn push_entire_slice(&mut self, slice: &[T]) -> bool;
    fn flush(&mut self);
}

trait Consumer<T>: Send {
    fn pop(&mut self) -> Option<T>;
    // Elements popped into the front of `buffer`.
    fn pop_partial_slice(&mut self, buffer: &mut [T]) -> usize;
    // Hands every element in the ring to `read` where it lies, as two slices, then pops them.
    // Returns how many.
    fn read_chunk(&mut self, read: impl FnOnce(&[T], &[T])) -> usize;
}

// Non-temporal stores, and non-temporal loads into the buffer. One channel, as rtrb has.
struct StreamRing<P>(PhantomData<P>);

trait Policy: fixed::Policy + Send {
    const NAME: &str;
}

impl Policy for fixed::Visibility {
    const NAME: &str = "stream-ring<Visibility>";
}

impl Policy for fixed::Performance {
    const NAME: &str = "stream-ring<Performance>";
}

impl<P: Policy> Ring for StreamRing<P> {
    const NAME: &str = P::NAME;
    type Producer<T: Element> = fixed::Producer<T, 1, P>;
    type Consumer<T: Element> = fixed::Consumer<T, 1>;

    fn new<T: Element>(capacity: usize) -> (Self::Producer<T>, Self::Consumer<T>) {
        fixed::StreamRing::new(capacity)
    }
}

// `Type::method` paths name the inherent methods, which win over these of the same name.
impl<T: Element, P: Policy> Producer<T> for fixed::Producer<T, 1, P> {
    fn push(&mut self, value: T) -> bool {
        fixed::Producer::push(self, [value])
    }

    fn push_entire_slice(&mut self, slice: &[T]) -> bool {
        fixed::Producer::push_entire_slice(self, &[slice])
    }

    fn flush(&mut self) {
        fixed::Producer::flush(self);
    }
}

impl<T: Element> Consumer<T> for fixed::Consumer<T, 1> {
    fn pop(&mut self) -> Option<T> {
        fixed::Consumer::pop(self).map(|[v]| v)
    }

    fn pop_partial_slice(&mut self, buffer: &mut [T]) -> usize {
        fixed::Consumer::pop_partial_slice(self, &mut [buffer])
    }

    fn read_chunk(&mut self, read: impl FnOnce(&[T], &[T])) -> usize {
        let slots = self.slots();
        let chunk = fixed::Consumer::read_chunk(self, slots).unwrap();
        let (first, second) = chunk.as_slices(0);
        read(first, second);
        chunk.commit_all();
        slots
    }
}

// Plain stores, and `copy_from_slice` into the buffer.
struct Rtrb;

impl Ring for Rtrb {
    const NAME: &str = "rtrb";
    type Producer<T: Element> = rtrb::Producer<T>;
    type Consumer<T: Element> = rtrb::Consumer<T>;

    fn new<T: Element>(capacity: usize) -> (Self::Producer<T>, Self::Consumer<T>) {
        rtrb::RingBuffer::new(capacity)
    }
}

// `Type::method` paths name the inherent methods, which win over these of the same name.
impl<T: Element> Producer<T> for rtrb::Producer<T> {
    fn push(&mut self, value: T) -> bool {
        rtrb::Producer::push(self, value).is_ok()
    }

    fn push_entire_slice(&mut self, slice: &[T]) -> bool {
        rtrb::Producer::push_entire_slice(self, slice).is_ok()
    }

    // Every push is published already.
    fn flush(&mut self) {}
}

impl<T: Element> Consumer<T> for rtrb::Consumer<T> {
    fn pop(&mut self) -> Option<T> {
        rtrb::Consumer::pop(self).ok()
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
        stream: Stream<'a, T>,
        produce: impl FnOnce(R::Producer<T>, Stream<'a, T>) + Send,
        consume: impl FnOnce(R::Consumer<T>, Stream<'a, T>) + Send,
    ) {
        let rate = stream.bytes() as f64 / 1e9 / round::<R, T>(self.cpus, stream, produce, consume);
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
    [producer_cpu, consumer_cpu]: [Cpu; 2],
    stream: Stream<'a, T>,
    produce: impl FnOnce(R::Producer<T>, Stream<'a, T>) + Send,
    consume: impl FnOnce(R::Consumer<T>, Stream<'a, T>) + Send,
) -> f64 {
    let (producer, consumer) = R::new::<T>(RING_BYTES / size_of::<T>());
    let start = &Barrier::new(2);
    thread::scope(|s| {
        let producer = s.spawn(move || {
            producer_cpu.pin();
            start.wait();
            let begin = Instant::now();
            produce(producer, stream);
            begin
        });
        let consumer = s.spawn(move || {
            consumer_cpu.pin();
            start.wait();
            consume(consumer, stream);
            Instant::now()
        });
        let begin = producer.join().unwrap();
        let end = consumer.join().unwrap();
        (end - begin).as_secs_f64()
    })
}
