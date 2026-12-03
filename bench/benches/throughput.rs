use std::array;
use std::hint;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;
use stream_ring::fixed::{Consumer, Producer, StreamRing};

const RING_BYTES: usize = 1 << 16;
const COUNT: usize = 1 << 24;
const ROUNDS: usize = 10;

#[rustfmt::skip]
fn main() {
    let data = fixture();
    let words = Stream::new(data.each_ref().map(Vec::as_slice));
    let words_6 = Stream::new(data.each_ref().map(|c| c.as_chunks::<6>().0));
    let words_14 = Stream::new(data.each_ref().map(|c| c.as_chunks::<14>().0));

    let mut bench = Benchmarks::default();
    for _ in 0..ROUNDS {
        bench.run("push / pop", words, push_each, pop_each);
        bench.run("push / read_chunk", words, push_each, read_chunks);
        bench.run("push_slice 2048 B / pop", words, push_slices::<_, 512>, pop_each);

        bench.relative_start();
        bench.run("push_slice 56 B / read_chunk", words, push_slices::<_, 14>, read_chunks);
        bench.run("push_slice 72 B / read_chunk", words, push_slices::<_, 18>, read_chunks);
        bench.run("push_slice 64 B / read_chunk", words, push_slices::<_, 16>, read_chunks);
        bench.relative_end();
        
        bench.relative_start();
        bench.run("push_slice 128 B / read_chunk", words, push_slices::<_, 32>, read_chunks);
        bench.run("push_slice 512 B / read_chunk", words, push_slices::<_, 128>, read_chunks);
        bench.run("push_slice 2048 B / read_chunk", words, push_slices::<_, 512>, read_chunks);
        bench.run("push_slice 8192 B / read_chunk", words, push_slices::<_, 2048>, read_chunks);
        bench.relative_end();
        
        bench.relative_start();
        bench.run("push_slice 56 B / pop_slice 56 B", words, push_slices::<_, 14>, pop_slices::<_, 14>);
        bench.run("push_slice 64 B / pop_slice 64 B", words, push_slices::<_, 16>, pop_slices::<_, 16>);
        bench.run("push_slice 72 B / pop_slice 72 B", words, push_slices::<_, 18>, pop_slices::<_, 18>);
        bench.relative_end();

        bench.relative_start();
        bench.run("push_slice 128 B / pop_slice 128 B", words, push_slices::<_, 32>, pop_slices::<_, 32>);
        bench.run("push_slice 512 B / pop_slice 512 B", words, push_slices::<_, 128>, pop_slices::<_, 128>);
        //bench.run("push_slice 136 B / pop_slice 136 B", words, push_slices::<_, 34>, pop_slices::<_, 34>);
        bench.run("push_slice 2048 B / pop_slice 2048 B", words, push_slices::<_, 512>, pop_slices::<_, 512>);
        bench.run("push_slice 8192 B / pop_slice 8192 B", words, push_slices::<_, 2048>, pop_slices::<_, 2048>);
        bench.relative_end();

        bench.run("push 4 B / pop_slice", words, push_each, pop_slices::<_, 256>);
        bench.run("push 24 B / pop_slice", words_6, push_each, pop_slices::<_, 256>);
        bench.run("push 56 B / pop_slice", words_14, push_each, pop_slices::<_, 256>);
    }
    bench.report();
}

// xorshift32
fn fixture() -> [Vec<u32>; 2] {
    let mut state = 0x9E37_79B9u32;
    array::from_fn(|_| {
        (0..COUNT)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state
            })
            .collect()
    })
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
    channels: [&'a [T]; 2],
    sum: u32,
}

impl<'a, T: Element> Stream<'a, T> {
    fn new(channels: [&'a [T]; 2]) -> Self {
        let sum = channels
            .into_iter()
            .flatten()
            .fold(0, |sum: u32, v| sum.wrapping_add(v.checksum()));
        Self { channels, sum }
    }

    fn len(&self) -> usize {
        self.channels[0].len()
    }

    fn bytes(&self) -> usize {
        2 * size_of_val(self.channels[0])
    }
}

fn push_each<T: Element>(mut producer: Producer<T, 2>, stream: Stream<T>) {
    let [a, b] = stream.channels;
    for (&a, &b) in a.iter().zip(b) {
        while !producer.push([a, b]) {
            hint::spin_loop();
        }
    }
    producer.flush();
}

fn push_slices<T: Element, const LEN: usize>(mut producer: Producer<T, 2>, stream: Stream<T>) {
    let [a, b] = stream.channels;
    for (a, b) in a.chunks(LEN).zip(b.chunks(LEN)) {
        while !producer.push_entire_slice(&[a, b]) {
            hint::spin_loop();
        }
    }
    producer.flush();
}

fn pop_each<T: Element>(mut consumer: Consumer<T, 2>, stream: Stream<T>) {
    let mut sum = 0u32;
    let mut received = 0;
    while received < stream.len() {
        match consumer.pop() {
            Some([a, b]) => {
                sum = sum.wrapping_add(a.checksum()).wrapping_add(b.checksum());
                received += 1;
            }
            None => hint::spin_loop(),
        }
    }
    assert_eq!(sum, stream.sum);
}

fn pop_slices<T: Element, const LEN: usize>(mut consumer: Consumer<T, 2>, stream: Stream<T>) {
    let (mut a, mut b) = ([T::default(); LEN], [T::default(); LEN]);
    let mut sum = 0u32;
    let mut received = 0;
    while received < stream.len() {
        let count = consumer.pop_partial_slice(&mut [&mut a, &mut b]);
        if count == 0 {
            hint::spin_loop();
            continue;
        }
        for slice in [&a[..count], &b[..count]] {
            for v in slice {
                sum = sum.wrapping_add(v.checksum());
            }
        }
        received += count;
    }
    assert_eq!(sum, stream.sum);
}

fn read_chunks<T: Element>(mut consumer: Consumer<T, 2>, stream: Stream<T>) {
    let mut sum = 0u32;
    let mut received = 0;
    while received < stream.len() {
        let chunk = consumer.read_chunk(consumer.slots()).unwrap();
        if chunk.is_empty() {
            hint::spin_loop();
            continue;
        }
        for channel in 0..2 {
            let (first, second) = chunk.as_slices(channel);
            for slice in [first, second] {
                for v in slice {
                    sum = sum.wrapping_add(v.checksum());
                }
            }
        }
        received += chunk.len();
        chunk.commit_all();
    }
    assert_eq!(sum, stream.sum);
}

enum Line {
    // GB/s of every round
    Bench(&'static str, Vec<f64>),
    RelativeStart,
    RelativeEnd,
}

// Lines in the order they first ran.
#[derive(Default)]
struct Benchmarks {
    lines: Vec<Line>,
    // Markers wait for the next run and are kept only before a benchmark's first round, so later
    // rounds don't add them again.
    markers: Vec<Line>,
}

impl Benchmarks {
    fn relative_start(&mut self) {
        self.markers.push(Line::RelativeStart);
    }

    fn relative_end(&mut self) {
        self.markers.push(Line::RelativeEnd);
    }

    fn run<'a, T: Element>(
        &mut self,
        name: &'static str,
        stream: Stream<'a, T>,
        produce: impl FnOnce(Producer<T, 2>, Stream<'a, T>) + Send,
        consume: impl FnOnce(Consumer<T, 2>, Stream<'a, T>) + Send,
    ) {
        let rate = stream.bytes() as f64 / 1e9 / round(stream, produce, consume);
        let rates = self.lines.iter_mut().find_map(|line| match line {
            Line::Bench(n, rates) if *n == name => Some(rates),
            _ => None,
        });
        match rates {
            Some(rates) => {
                rates.push(rate);
                self.markers.clear();
            }
            None => {
                self.lines.append(&mut self.markers);
                self.lines.push(Line::Bench(name, vec![rate]));
            }
        }
    }

    fn report(mut self) {
        self.lines.append(&mut self.markers);
        println!(
            "{:<38} {:>6} {:>6} {:>7} {:>7}",
            "GB/s", "median", "best", "block", "tp"
        );
        let mut relative = false;
        let mut above = None; // block bytes and median of the line above
        for line in &mut self.lines {
            match line {
                Line::RelativeStart => (relative, above) = (true, None),
                Line::RelativeEnd => relative = false,
                Line::Bench(name, rates) => {
                    rates.sort_by(f64::total_cmp);
                    let (median, best) = (rates[ROUNDS / 2], rates[ROUNDS - 1]);
                    print!("{name:<38} {median:>6.2} {best:>6.2}");
                    if relative {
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
}

// Read from the name: 64 in "push_slice 64 B / read_chunk".
fn block_bytes(name: &str) -> f64 {
    let (before, _) = name
        .split_once(" B")
        .expect("relative lines name their block size");
    before.rsplit(' ').next().unwrap().parse().unwrap()
}

// Seconds from the producer's first push to the consumer's last read.
fn round<'a, T: Element>(
    stream: Stream<'a, T>,
    produce: impl FnOnce(Producer<T, 2>, Stream<'a, T>) + Send,
    consume: impl FnOnce(Consumer<T, 2>, Stream<'a, T>) + Send,
) -> f64 {
    let (producer, consumer) = StreamRing::new(RING_BYTES / size_of::<T>());
    let start = &Barrier::new(2);
    thread::scope(|s| {
        let producer = s.spawn(move || {
            performance_cores();
            start.wait();
            let begin = Instant::now();
            produce(producer, stream);
            begin
        });
        let consumer = s.spawn(move || {
            performance_cores();
            start.wait();
            consume(consumer, stream);
            Instant::now()
        });
        let begin = producer.join().unwrap();
        let end = consumer.join().unwrap();
        (end - begin).as_secs_f64()
    })
}

// No thread affinity on macOS. User-interactive QoS keeps the thread on the performance cores
// while they are free.
#[cfg(target_os = "macos")]
fn performance_cores() {
    unsafe extern "C" {
        fn pthread_set_qos_class_self_np(qos_class: u32, relative_priority: i32) -> i32;
    }
    const QOS_CLASS_USER_INTERACTIVE: u32 = 0x21;
    let result = unsafe { pthread_set_qos_class_self_np(QOS_CLASS_USER_INTERACTIVE, 0) };
    assert_eq!(result, 0);
}

#[cfg(not(target_os = "macos"))]
fn performance_cores() {}
