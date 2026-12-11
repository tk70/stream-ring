//! Measures whether stream-ring's non-temporal producer stores, under each policy, mitigate cache
//! pollution when the producer streams from its own working set, compared with rtrb's plain stores.
//! The producer and the consumer run on cores of their own. For each working set and ring:
//!
//! 0. Warm-up: an untimed lap over the ring prefaults it. Then read the working set until it's
//!    cached, then 1 untimed a few times.
//! 1. Producer: read half the working set in its order and push it into the ring, a word at a time.
//!    The two halves take turns.
//! 2. Repeat 1, timed as a whole, then flush once.
//!
//! Meanwhile the consumer pops whole halves and sums them: every two iterations add up to the
//! working set's sum. The ring holds every push of a run, so the producer never waits for the
//! consumer.

use std::hint;
use std::time::{Duration, Instant};
use stream_ring::fixed;
use stream_ring_bench::affinity::{self, Cpu};
use stream_ring_bench::harness;
use stream_ring_bench::ring::{Consumer, Producer, Ring, Rtrb, StreamRing};
use stream_ring_bench::working_set::{Word, WorkingSet, add_word};

const ROUNDS: usize = 10;
const ITERATIONS: usize = 32; // timed streams a run
const WARM_UP_ITERATIONS: usize = 4; // untimed ones before them
const WARM_UP: Duration = Duration::from_millis(10);
const SLICE_WORDS: usize = 32; // 1 KiB slices for the prefault lap
const COLUMNS: [&str; 1] = ["read+stream"];

// Printed before the runs.
const LEGEND: &str = "\
Each run:
  0. warm-up: prefault the ring, read the working set until it's cached, 1 untimed
  1. producer: read half the working set in its order and push it into the ring, a word at a
     time; the two halves take turns
  2. repeat 1, then flush once
Meanwhile the consumer pops whole halves and sums them. The ring holds every push of a run, so
the producer never waits for the consumer.
Columns, µs, mean of a run's iterations, median of the rounds:
  read+stream  1
Blocks: linear runs the read order is cut into. 1 reads in order, one per word is a full shuffle.
";

fn main() {
    let cpus: [Cpu; 2] = affinity::choose();
    let [producer, consumer] = cpus;
    println!("producer on {producer}, consumer on {consumer}");
    println!("{ROUNDS} rounds of {ITERATIONS} iterations after {WARM_UP_ITERATIONS} untimed\n");
    println!("{LEGEND}");
    let mut bench = Benchmarks::new(cpus);
    for _ in 0..ROUNDS {
        for mib in [1.0, 4.0, 12.0] {
            for r in [0.0, 0.5, 1.0] {
                bench.run::<StreamRing<fixed::Visibility>>(mib, r);
                bench.run::<StreamRing<fixed::Performance>>(mib, r);
                bench.run::<Rtrb>(mib, r);
            }
        }
    }
    bench.report();
}

// Lines in the order they first ran.
struct Benchmarks {
    cpus: [Cpu; 2], // of the producer and the consumer
    lines: Vec<Line>,
    working_sets: Vec<WorkingSet>, // every run's, freed only once all have run
}

// Every round's µs of each column.
struct Line {
    name: String,
    us: [Vec<f64>; COLUMNS.len()],
}

impl Benchmarks {
    fn new(cpus: [Cpu; 2]) -> Self {
        Self {
            cpus,
            lines: Vec::new(),
            working_sets: Vec::new(),
        }
    }

    fn run<R: Ring>(&mut self, mib: f64, r: f64) {
        let bytes = (mib * (1 << 20) as f64) as usize;
        let (stream, set) = benchmark::<R>(self.cpus, bytes, r);
        let name = format!("{mib} MiB, {} blocks / {}", set.blocks, R::NAME);
        self.working_sets.push(set);
        let us = [stream].map(|seconds| seconds * 1e6);
        match self.lines.iter_mut().find(|line| line.name == name) {
            Some(line) => {
                for (column, us) in line.us.iter_mut().zip(us) {
                    column.push(us);
                }
            }
            None => self.lines.push(Line {
                name,
                us: us.map(|us| vec![us]),
            }),
        }
    }

    // Medians, the rings of each working set together.
    fn report(mut self) {
        for line in &mut self.lines {
            for column in &mut line.us {
                column.sort_by(f64::total_cmp);
            }
        }
        let width = self.lines.iter().map(|line| line.name.chars().count());
        let width = width.max().unwrap_or(0);
        print!("{:<width$}", "µs");
        for column in COLUMNS {
            print!(" {column:>11}");
        }
        println!();
        let mut above = None; // working set of the line above
        for line in &self.lines {
            let (config, _) = line.name.split_once(" / ").unwrap();
            if above.is_some_and(|above| above != config) {
                println!();
            }
            above = Some(config);
            print!("{:<width$}", line.name);
            for column in &line.us {
                print!(" {:>11.1}", column[ROUNDS / 2]);
            }
            println!();
        }
    }
}

// Seconds a stream of half a working set of `bytes` takes, a mean over `ITERATIONS`: the words of
// one half of `order` read and pushed, the halves taking turns. The ring is flushed once, after
// them. It holds every push of the run and is prefaulted. The consumer pops halves whole, waiting
// until one is in, and sums them. The working set is made on the producer's CPU and returned.
fn benchmark<R: Ring>(cpus: [Cpu; 2], bytes: usize, r: f64) -> (f64, WorkingSet) {
    let half = bytes / size_of::<Word>() / 2;
    let iterations = WARM_UP_ITERATIONS + ITERATIONS;
    assert_eq!(iterations % 2, 0, "every half is streamed as often");
    // Every push of the run fits, so the producer never waits for the consumer.
    let (mut producer, mut consumer) = R::new::<Word>(iterations * half);
    prefault(&mut producer, &mut consumer);

    let ((streaming, set), sum) = harness::run(
        cpus,
        (producer, consumer),
        |mut producer| {
            let set = WorkingSet::new(bytes, r);
            let (first, second) = set.order.split_at(half);
            let halves = [first, second]; // the one iteration `k` streams is `halves[k % 2]`
            // Untimed reads in `order`, which also read `order` itself, for at least `WARM_UP` and
            // at least once. A linear read leaves the first read in `order` much slower than the
            // next one.
            let warm_up = Instant::now();
            loop {
                read(&set);
                if warm_up.elapsed() >= WARM_UP {
                    break;
                }
            }
            for k in 0..WARM_UP_ITERATIONS {
                stream(&mut producer, &set, halves[k % 2]);
            }
            let start = Instant::now();
            for k in WARM_UP_ITERATIONS..iterations {
                stream(&mut producer, &set, halves[k % 2]);
            }
            let streaming = start.elapsed();
            producer.flush();
            (streaming.as_secs_f64() / ITERATIONS as f64, set)
        },
        |mut consumer| {
            let mut buffer = vec![Word([0; 4]); half];
            let mut sum = 0;
            for _ in 0..iterations {
                while !consumer.pop_entire_slice(&mut buffer) {
                    hint::spin_loop();
                }
                sum = buffer.iter().fold(sum, add_word);
            }
            sum
        },
    );
    assert_eq!(sum, set.sum.wrapping_mul((iterations / 2) as u64));
    (streaming, set)
}

// Reads every word in `order`, checking the sum.
fn read(set: &WorkingSet) {
    let sum = set
        .order
        .iter()
        .fold(0, |sum, &i| add_word(sum, &set.words[i as usize]));
    assert_eq!(sum, set.sum);
}

// Pushes the words of `set` that `indices` name, in that order. They all fit.
fn stream(producer: &mut impl Producer<Word>, set: &WorkingSet, indices: &[u32]) {
    for &i in indices {
        assert!(producer.push(set.words[i as usize]));
    }
}

// Fills the ring, then pops it empty, in slices. This faults its pages in before the timed pushes
// and brings it back to its start.
fn prefault(producer: &mut impl Producer<Word>, consumer: &mut impl Consumer<Word>) {
    let lap = producer.capacity();
    assert_eq!(lap % SLICE_WORDS, 0);
    let mut slice = [Word([0; 4]); SLICE_WORDS];
    for _ in 0..lap / SLICE_WORDS {
        assert!(producer.push_entire_slice(&slice));
    }
    producer.flush();
    for _ in 0..lap / SLICE_WORDS {
        assert!(consumer.pop_entire_slice(&mut slice));
    }
}
