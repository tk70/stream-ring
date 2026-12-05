// Measuring whether StreamRing producer stores actually mitigate cache pollution.
// Stream-ring is compared with rtrb on that matter.

use std::array;
use std::time::{Duration, Instant};
use stream_ring::fixed;
use stream_ring_bench::working_set::{Word, WorkingSet, add_word};

const ROUNDS: usize = 10;
const SLICE_WORDS: usize = 64; // 2 KiB slices
const WARM_UP: Duration = Duration::from_millis(10);

#[rustfmt::skip]
fn main() {
    performance_cores();
    let mut bench = Benchmarks::default();
    for _ in 0..ROUNDS {
        bench.run::<StreamRing>(1.0, 0.0);
        bench.run::<Rtrb>(1.0, 0.0);
        bench.run::<StreamRing>(1.0, 0.5);
        bench.run::<Rtrb>(1.0, 0.5);
        bench.run::<StreamRing>(1.0, 1.0);
        bench.run::<Rtrb>(1.0, 1.0);

        bench.run::<StreamRing>(4.0, 0.0);
        bench.run::<Rtrb>(4.0, 0.0);
        bench.run::<StreamRing>(4.0, 0.5);
        bench.run::<Rtrb>(4.0, 0.5);
        bench.run::<StreamRing>(4.0, 1.0);
        bench.run::<Rtrb>(4.0, 1.0);

        bench.run::<StreamRing>(12.0, 0.0);
        bench.run::<Rtrb>(12.0, 0.0);
        bench.run::<StreamRing>(12.0, 0.5);
        bench.run::<Rtrb>(12.0, 0.5);
        bench.run::<StreamRing>(12.0, 1.0);
        bench.run::<Rtrb>(12.0, 1.0);
    }
    bench.report();
}

// Lines in the order they first ran.
#[derive(Default)]
struct Benchmarks {
    lines: Vec<Line>,
    working_sets: Vec<WorkingSet>, // every run's, freed only once all have run
}

// Every round's numbers.
struct Line {
    name: String,
    before_us: Vec<f64>,
    after_us: Vec<f64>,
    stream_us: Vec<f64>,
}

impl Benchmarks {
    fn run<R: Ring>(&mut self, mib: f64, r: f64) {
        let bytes = (mib * (1 << 20) as f64) as usize;
        let (before, after, streaming, set) = read_around_stream::<R>(bytes, r);
        let name = format!("{mib} MiB, {} blocks / {}", set.blocks, R::NAME);
        self.working_sets.push(set);
        let (before_us, after_us, stream_us) = (before * 1e6, after * 1e6, streaming * 1e6);
        match self.lines.iter_mut().find(|line| line.name == name) {
            Some(line) => {
                line.before_us.push(before_us);
                line.after_us.push(after_us);
                line.stream_us.push(stream_us);
            }
            None => self.lines.push(Line {
                name,
                before_us: vec![before_us],
                after_us: vec![after_us],
                stream_us: vec![stream_us],
            }),
        }
    }

    // Medians.
    fn report(mut self) {
        println!(
            "{:<40} {:>11} {:>11} {:>11}",
            "µs", "read before", "read after", "stream"
        );
        for line in &mut self.lines {
            line.before_us.sort_by(f64::total_cmp);
            line.after_us.sort_by(f64::total_cmp);
            line.stream_us.sort_by(f64::total_cmp);
            println!(
                "{:<40} {:>11.1} {:>11.1} {:>11.1}",
                line.name,
                line.before_us[ROUNDS / 2],
                line.after_us[ROUNDS / 2],
                line.stream_us[ROUNDS / 2]
            );
        }
    }
}

// Seconds to read a working set of `bytes` in its order, before and after pushing `bytes` into the
// ring in slices of the same data, and seconds the push takes, flush included. The ring holds
// `bytes`, so nothing pops during the reads and they see the stores alone. The ring is popped empty
// after, in slices. The working set is returned.
fn read_around_stream<R: Ring>(bytes: usize, r: f64) -> (f64, f64, f64, WorkingSet) {
    let n = bytes / size_of::<Word>();
    assert_eq!(n % SLICE_WORDS, 0);
    let slice: [Word; SLICE_WORDS] = array::from_fn(|i| Word([i as u64; 4]));
    let slice_sum = slice.iter().fold(0, add_word);
    let sum = |words: usize| slice_sum.wrapping_mul((words / SLICE_WORDS) as u64);

    // One untimed lap over the whole ring, which can be longer than `n` words, before the working
    // set is made. It prefaults the ring and brings it back to its start, so the timed push writes
    // the same first `n` words of either ring.
    let mut ring = R::new(n);
    let lap = ring.capacity();
    assert_eq!(lap % SLICE_WORDS, 0);
    stream(&mut ring, &slice, lap);
    assert_eq!(drain(&mut ring, lap), sum(lap));

    let set = WorkingSet::new(bytes, r);
    // Untimed reads in `order`, which also read `order` itself, for at least `WARM_UP` and at
    // least once. A linear read leaves the first read in `order` much slower than the next one.
    let warm_up = Instant::now();
    loop {
        read(&set);
        if warm_up.elapsed() >= WARM_UP {
            break;
        }
    }
    let before = read(&set);
    let start = Instant::now();
    stream(&mut ring, &slice, n);
    let streaming = start.elapsed().as_secs_f64();
    let after = read(&set);
    assert_eq!(drain(&mut ring, n), sum(n));
    (before, after, streaming, set)
}

// Seconds to read every word in `order`.
fn read(set: &WorkingSet) -> f64 {
    let before = Instant::now();
    let sum = set
        .order
        .iter()
        .fold(0, |sum, &i| add_word(sum, &set.words[i as usize]));
    let after = Instant::now();
    assert_eq!(sum, set.sum);
    (after - before).as_secs_f64()
}

// Pushes `slice` until `n` words went in. They all fit.
fn stream<R: Ring>(ring: &mut R, slice: &[Word; SLICE_WORDS], n: usize) {
    for _ in 0..n / SLICE_WORDS {
        assert!(ring.push(slice));
    }
    ring.flush();
}

// Pops `n` words in slices and sums them. They are all in.
fn drain<R: Ring>(ring: &mut R, n: usize) -> u64 {
    let mut buffer = [Word([0; 4]); SLICE_WORDS];
    let (mut sum, mut received) = (0, 0);
    while received < n {
        let count = ring.pop(&mut buffer);
        assert_ne!(count, 0);
        sum = buffer[..count].iter().fold(sum, add_word);
        received += count;
    }
    sum
}

// Both ends of a ring.
trait Ring {
    const NAME: &str;
    fn new(capacity: usize) -> Self;
    // Words it holds, at least the `capacity` asked for.
    fn capacity(&self) -> usize;
    // False when the whole slice doesn't fit.
    fn push(&mut self, slice: &[Word; SLICE_WORDS]) -> bool;
    fn flush(&mut self);
    // Words popped into the front of `buffer`.
    fn pop(&mut self, buffer: &mut [Word; SLICE_WORDS]) -> usize;
}

// Non-temporal stores, and non-temporal loads into the buffer.
struct StreamRing(fixed::Producer<Word, 1>, fixed::Consumer<Word, 1>);

impl Ring for StreamRing {
    const NAME: &str = "stream-ring";

    fn new(capacity: usize) -> Self {
        let (producer, consumer) = fixed::StreamRing::new(capacity);
        Self(producer, consumer)
    }

    fn capacity(&self) -> usize {
        self.0.capacity()
    }

    fn push(&mut self, slice: &[Word; SLICE_WORDS]) -> bool {
        self.0.push_entire_slice(&[slice])
    }

    fn flush(&mut self) {
        self.0.flush();
    }

    fn pop(&mut self, buffer: &mut [Word; SLICE_WORDS]) -> usize {
        self.1.pop_partial_slice(&mut [buffer])
    }
}

// Plain stores, and `copy_from_slice` into the buffer.
struct Rtrb(rtrb::Producer<Word>, rtrb::Consumer<Word>);

impl Ring for Rtrb {
    const NAME: &str = "rtrb";

    fn new(capacity: usize) -> Self {
        let (producer, consumer) = rtrb::RingBuffer::new(capacity);
        Self(producer, consumer)
    }

    fn capacity(&self) -> usize {
        self.0.buffer().capacity()
    }

    fn push(&mut self, slice: &[Word; SLICE_WORDS]) -> bool {
        self.0
            .write_chunk_uninit(SLICE_WORDS)
            .map(|chunk| chunk.fill_from_iter(slice.iter().copied()))
            .is_ok()
    }

    fn flush(&mut self) {}

    fn pop(&mut self, buffer: &mut [Word; SLICE_WORDS]) -> usize {
        let count = self.1.slots().min(SLICE_WORDS);
        let Ok(chunk) = self.1.read_chunk(count) else {
            return 0;
        };
        let (first, second) = chunk.as_slices();
        buffer[..first.len()].copy_from_slice(first);
        buffer[first.len()..count].copy_from_slice(second);
        chunk.commit_all();
        count
    }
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
