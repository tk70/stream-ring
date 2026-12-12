//! Measures whether stream-ring's non-temporal producer stores actually mitigate store-related
//! cache pollution, compared with rtrb's plain stores. On one thread, for each working set and
//! ring:
//!
//! 0. Warm-up: read the working set until it's cached.
//! 1. Read the entire working set, timed.
//! 2. Stream as many bytes as the working set into the ring, timed. Nothing pops: the ring holds
//!    them all, so the reads see the stores alone.
//! 3. Read the entire working set again, timed.

use std::array;
use std::time::{Duration, Instant};
use stream_ring::fixed;
use stream_ring_bench::affinity;
use stream_ring_bench::ring::{Consumer, Producer, Ring, Rtrb, StreamRing};
use stream_ring_bench::working_set::{Word, WorkingSet, add_word};

const ROUNDS: usize = 10;
const SLICE_WORDS: usize = 32; // 1 KiB slices
const WARM_UP: Duration = Duration::from_millis(10);

// Printed before the runs.
const LEGEND: &str = "\
Each run:
  0. warm-up: read the working set until it's cached
  1. read the entire working set
  2. stream as many bytes as the working set into the ring, nothing pops
  3. read the entire working set again
Columns, µs, median of the rounds:
  read before   1
  read after    3
  stream        2
  after+stream  3 + 2
Blocks: equal runs of words, read in a shuffled order. 1 reads the working set straight through,
one per word is a full shuffle.
";

#[rustfmt::skip]
fn main() {
    let [cpu] = affinity::choose();
    cpu.pin();
    println!("on {cpu}, {ROUNDS} rounds\n");
    println!("{LEGEND}");
    let mut bench = Benchmarks::default();
    for _ in 0..ROUNDS {
        bench.run::<StreamRing<fixed::Visibility>>(1.0, 0.0);
        bench.run::<Rtrb>(1.0, 0.0);
        bench.run::<StreamRing<fixed::Visibility>>(1.0, 0.5);
        bench.run::<Rtrb>(1.0, 0.5);
        bench.run::<StreamRing<fixed::Visibility>>(1.0, 1.0);
        bench.run::<Rtrb>(1.0, 1.0);

        bench.run::<StreamRing<fixed::Visibility>>(4.0, 0.0);
        bench.run::<Rtrb>(4.0, 0.0);
        bench.run::<StreamRing<fixed::Visibility>>(4.0, 0.5);
        bench.run::<Rtrb>(4.0, 0.5);
        bench.run::<StreamRing<fixed::Visibility>>(4.0, 1.0);
        bench.run::<Rtrb>(4.0, 1.0);

        bench.run::<StreamRing<fixed::Visibility>>(12.0, 0.0);
        bench.run::<Rtrb>(12.0, 0.0);
        bench.run::<StreamRing<fixed::Visibility>>(12.0, 0.5);
        bench.run::<Rtrb>(12.0, 0.5);
        bench.run::<StreamRing<fixed::Visibility>>(12.0, 1.0);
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
    after_stream_us: Vec<f64>, // read after plus stream, each round
}

impl Benchmarks {
    fn run<R: Ring>(&mut self, mib: f64, r: f64) {
        let bytes = (mib * (1 << 20) as f64) as usize;
        let (before, after, streaming, set) = benchmark::<R>(bytes, r);
        let name = format!("{mib} MiB, {} blocks / {}", set.starts.len(), R::NAME);
        self.working_sets.push(set);
        let (before_us, after_us, stream_us) = (before * 1e6, after * 1e6, streaming * 1e6);
        let after_stream_us = after_us + stream_us;
        match self.lines.iter_mut().find(|line| line.name == name) {
            Some(line) => {
                line.before_us.push(before_us);
                line.after_us.push(after_us);
                line.stream_us.push(stream_us);
                line.after_stream_us.push(after_stream_us);
            }
            None => self.lines.push(Line {
                name,
                before_us: vec![before_us],
                after_us: vec![after_us],
                stream_us: vec![stream_us],
                after_stream_us: vec![after_stream_us],
            }),
        }
    }

    // Medians.
    fn report(mut self) {
        println!(
            "{:<47} {:>11} {:>11} {:>11} {:>14}",
            "µs", "read before", "read after", "stream", "after+stream"
        );
        for line in &mut self.lines {
            line.before_us.sort_by(f64::total_cmp);
            line.after_us.sort_by(f64::total_cmp);
            line.stream_us.sort_by(f64::total_cmp);
            line.after_stream_us.sort_by(f64::total_cmp);
            println!(
                "{:<47} {:>11.1} {:>11.1} {:>11.1} {:>14.1}",
                line.name,
                line.before_us[ROUNDS / 2],
                line.after_us[ROUNDS / 2],
                line.stream_us[ROUNDS / 2],
                line.after_stream_us[ROUNDS / 2]
            );
        }
    }
}

// Seconds to read a working set of `bytes` block by block, before and after pushing `bytes` into
// the ring in slices of the same data, and seconds the push takes, flush included. The ring holds
// `bytes`, so nothing pops during the reads and they see the stores alone. The ring is popped empty
// after, in slices. The working set is returned.
fn benchmark<R: Ring>(bytes: usize, r: f64) -> (f64, f64, f64, WorkingSet) {
    let n = bytes / size_of::<Word>();
    assert_eq!(n % SLICE_WORDS, 0);
    let slice: [Word; SLICE_WORDS] = array::from_fn(|i| Word([i as u64; 4]));
    let slice_sum = slice.iter().fold(0, add_word);
    let sum = |words: usize| slice_sum.wrapping_mul((words / SLICE_WORDS) as u64);

    // One untimed lap over the whole ring, which can be longer than `n` words, before the working
    // set is made. It prefaults the ring and brings it back to its start, so the timed push writes
    // the same first `n` words of either ring.
    let (mut producer, mut consumer) = R::new(n);
    let lap = producer.capacity();
    assert_eq!(lap % SLICE_WORDS, 0);
    stream(&mut producer, &slice, lap);
    assert_eq!(drain(&mut consumer, lap), sum(lap));

    let set = WorkingSet::new(bytes, r);
    // Untimed reads, which also read `starts`, for at least `WARM_UP` and at least once. A linear
    // read leaves the first read in block order much slower than the next one.
    let warm_up = Instant::now();
    loop {
        read(&set);
        if warm_up.elapsed() >= WARM_UP {
            break;
        }
    }
    let start = Instant::now();
    read(&set);
    let read_before = Instant::now();
    stream(&mut producer, &slice, n);
    let streamed = Instant::now();
    read(&set);
    let read_after = Instant::now();
    assert_eq!(drain(&mut consumer, n), sum(n));
    let before = (read_before - start).as_secs_f64();
    let streaming = (streamed - read_before).as_secs_f64();
    let after = (read_after - streamed).as_secs_f64();
    (before, after, streaming, set)
}

// Reads every block, in the order of `starts`. The sum is checked inside, so the reads can't move
// past a timer read after the call.
fn read(set: &WorkingSet) {
    let sum = set.starts.iter().fold(0, |sum, &start| {
        let block = &set.words[start as usize..][..set.block_len];
        block.iter().fold(sum, add_word)
    });
    assert_eq!(sum, set.sum);
}

// Pushes `slice` until `n` words went in. They all fit.
fn stream(producer: &mut impl Producer<Word>, slice: &[Word; SLICE_WORDS], n: usize) {
    for _ in 0..n / SLICE_WORDS {
        assert!(producer.push_entire_slice(slice));
    }
    producer.flush();
}

// Pops `n` words in slices and sums them. They are all in.
fn drain(consumer: &mut impl Consumer<Word>, n: usize) -> u64 {
    let mut buffer = [Word([0; 4]); SLICE_WORDS];
    let (mut sum, mut received) = (0, 0);
    while received < n {
        let count = consumer.pop_partial_slice(&mut buffer);
        assert_ne!(count, 0);
        sum = buffer[..count].iter().fold(sum, add_word);
        received += count;
    }
    sum
}
