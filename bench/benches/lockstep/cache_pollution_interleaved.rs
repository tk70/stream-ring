//! Measures whether stream-ring, releasing before or after each push, mitigates cache pollution when the producer
//! streams from its own working set, compared with rtrb: its producer stores are non-temporal, and
//! its pops keep what they read out of the cache. The producer and the consumer run on cores of
//! their own, which share the last-level cache. For each working set and ring:
//!
//! 0. Warm-up: the ring is made prefaulted. Then read the working set until it's cached.
//! 1. Producer: read what 3 pushes, the same way, and sum it, without pushing: half the working
//!    set's blocks in their order, a block at a time (a half at most). The two halves take turns,
//!    as many as in 4, timed as a whole. Nothing streams, so only the reads themselves evict the
//!    working set.
//! 2. Warm-up: 3 untimed a few times, the consumer popping those halves as it does in 4. Then both
//!    threads wait on a spin barrier, which the main thread opens for the two at once.
//! 3. Producer: push half the working set's blocks into the ring in their order, a block at a time
//!    (a half at most): one slice each, a single push for one-word blocks. The two halves take
//!    turns.
//! 4. Repeat 3, timed as a whole from the barrier, then flush once.
//!
//! Meanwhile the consumer waits for each half to be in, then pops it in 8 KiB slices into a buffer
//! that stays in L1 and sums them: every two iterations add up to the working set's sum. It times
//! the pops of each half of 4, not the waits, which time the producer. The ring holds every push of
//! a run, so the producer never waits for the consumer.
//!
//! 4 less 1 is what streaming adds to the reads: the pushes, and the reads' misses on what the ring
//! evicted.

use std::hint;
use std::time::{Duration, Instant};
use stream_ring_bench::affinity::{self, Cpu};
use stream_ring_bench::harness;
use stream_ring_bench::ring::{
    Consumer, Producer, ReleaseAfter, ReleaseBefore, Ring, Rtrb, StreamRing,
};
use stream_ring_bench::working_set::{Word, WorkingSet, add_word};

const ROUNDS: usize = 10;
const ITERATIONS: usize = 32; // timed streams a run
const WARM_UP_ITERATIONS: usize = 4; // untimed ones before them
const WARM_UP: Duration = Duration::from_millis(10);
const POP_WORDS: usize = 256; // 8 KiB slices the consumer pops a half in, into a buffer in L1
const COLUMNS: [&str; 3] = ["read", "read+stream", "consumed"];

// Printed before the runs.
const LEGEND: &str = "\
Each run:
  0. warm-up: prefault the ring, read the working set until it's cached
  1. producer: read what 3 pushes, the same way, and sum it, without pushing; the two halves
     take turns, as many as in 4
  2. warm-up: 3 untimed, the consumer popping those halves; then both wait on a spin barrier
     and start 4 together
  3. producer: push half the working set's blocks into the ring in their order, a block at a
     time (a half at most): one slice each, a single push for one-word blocks; the two halves
     take turns
  4. repeat 3, then flush once
Meanwhile the consumer waits for each half, pops it in 8 KiB slices and sums them. The ring
holds every push of a run, so the producer never waits for the consumer.
Columns, µs, mean of a run's iterations, median of the rounds:
  read         1: nothing streams, so only the reads themselves evict the working set
  read+stream  4; less read, what streaming adds: the pushes, and the reads' misses on what
               the ring evicted
  consumed     the consumer popping and summing 4's half, not waiting for it: the waits time
               the producer
Blocks: equal runs of words, read in a shuffled order. 1 reads the working set straight through,
one per word is a full shuffle.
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
                bench.run::<StreamRing<ReleaseAfter>>(mib, r);
                bench.run::<StreamRing<ReleaseBefore>>(mib, r);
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
        let (read, stream, consume, set) = benchmark::<R>(self.cpus, bytes, r);
        let name = format!("{mib} MiB, {} blocks / {}", set.starts.len(), R::NAME);
        self.working_sets.push(set);
        let us = [read, stream, consume].map(|seconds| seconds * 1e6);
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

// Seconds a read of half a working set of `bytes` takes alone, then a stream of it, each a mean
// over `ITERATIONS`: the words of half its blocks read, or pushed, a block at a time (a half at
// most), the halves taking turns. The reads come first, once the working set is cached, before
// anything is pushed. The ring is flushed once, after the stream. It holds every push of the run
// and is prefaulted. The stream is timed from the barrier the two threads meet at once their
// warm-up halves are through. Then seconds the consumer takes for each of those halves, a mean
// too: it waits until a half is in, then pops it in `POP_WORDS` slices and sums them, and only
// that is timed. The working set is made on the producer's CPU and returned.
fn benchmark<R: Ring>(cpus: [Cpu; 2], bytes: usize, r: f64) -> (f64, f64, f64, WorkingSet) {
    let half = bytes / size_of::<Word>() / 2;
    let iterations = WARM_UP_ITERATIONS + ITERATIONS;
    assert_eq!(ITERATIONS % 2, 0, "every half is read as often");
    assert_eq!(iterations % 2, 0, "every half is streamed as often");
    assert_eq!(half % POP_WORDS, 0, "a half is whole slices");
    // Every push of the run fits, so the producer never waits for the consumer.
    let (producer, consumer) = R::new_prefaulted(iterations * half, Word([0; 4]));

    let ((reading, streaming, set), (sum, consuming)) = harness::run(
        cpus,
        (producer, consumer),
        |mut producer, start| {
            let set = WorkingSet::new(bytes, r);
            // Every push is `len` words: a block, or a half when the one block is longer.
            let len = set.block_len.min(half);
            let starts: Vec<u32> = set
                .starts
                .iter()
                .flat_map(|&start| (start..).step_by(len).take(set.block_len / len))
                .collect();
            // Iteration `k` streams half `k % 2` of them.
            assert_eq!(starts.len() % 2, 0, "the halves have as many pushes");
            let (first, second) = starts.split_at(starts.len() / 2);
            let halves = [first, second];
            let stream_half = |producer: &mut R::Producer<Word>, k: usize| {
                let starts = halves[k % 2];
                if len == 1 {
                    stream::<true>(producer, &set.words, starts, len);
                } else {
                    stream::<false>(producer, &set.words, starts, len);
                }
            };
            // Adds what `stream_half` pushes to `sum`, read the same way, without pushing.
            let read_half = |sum, k: usize| {
                let starts = halves[k % 2];
                if len == 1 {
                    read_words::<true>(sum, &set.words, starts, len)
                } else {
                    read_words::<false>(sum, &set.words, starts, len)
                }
            };
            // Untimed reads, which also read `starts`, for at least `WARM_UP` and at least once. A
            // linear read leaves the first read in block order much slower than the next one.
            let warm_up = Instant::now();
            loop {
                read(&set);
                if warm_up.elapsed() >= WARM_UP {
                    break;
                }
            }
            // The reads alone: nothing is pushed yet, so nothing the ring does evicts them.
            let begin = Instant::now();
            // Summed before the clock is read.
            let sum = hint::black_box((0..ITERATIONS).fold(0, read_half));
            let reading = begin.elapsed();
            assert_eq!(sum, set.sum.wrapping_mul((ITERATIONS / 2) as u64));
            for k in 0..WARM_UP_ITERATIONS {
                stream_half(&mut producer, k);
            }
            // The last warm-up half, all of it: a release may hold back the last push until the
            // next, and the consumer waits for the whole half before the barrier.
            producer.flush();
            start.wait();
            let begin = Instant::now();
            for k in WARM_UP_ITERATIONS..iterations {
                stream_half(&mut producer, k);
            }
            let streaming = begin.elapsed();
            producer.flush();
            let [reading, streaming] =
                [reading, streaming].map(|time| time.as_secs_f64() / ITERATIONS as f64);
            (reading, streaming, set)
        },
        |mut consumer, start| {
            let mut buffer = [Word([0; 4]); POP_WORDS];
            // Waits for a half, then pops it and adds it to `sum`. Returns the sum, and how long
            // the pops took.
            let mut consume_half = |sum| {
                while consumer.slots() < half {
                    hint::spin_loop();
                }
                let begin = Instant::now();
                let sum = (0..half / POP_WORDS).fold(sum, |sum, _| {
                    assert!(consumer.pop_entire_slice(&mut buffer));
                    buffer.iter().fold(sum, add_word)
                });
                // Summed before the clock is read.
                (hint::black_box(sum), begin.elapsed())
            };
            let mut sum = 0;
            for _ in 0..WARM_UP_ITERATIONS {
                sum = consume_half(sum).0;
            }
            start.wait();
            let mut consuming = Duration::ZERO;
            for _ in WARM_UP_ITERATIONS..iterations {
                let popping;
                (sum, popping) = consume_half(sum);
                consuming += popping;
            }
            (sum, consuming.as_secs_f64() / ITERATIONS as f64)
        },
    );
    assert_eq!(sum, set.sum.wrapping_mul((iterations / 2) as u64));
    (reading, streaming, consuming, set)
}

// Reads every block, in the order of `starts`, checking the sum.
fn read(set: &WorkingSet) {
    let sum = set.starts.iter().fold(0, |sum, &start| {
        let block = &set.words[start as usize..][..set.block_len];
        block.iter().fold(sum, add_word)
    });
    assert_eq!(sum, set.sum);
}

// Adds the `len` words of `words` from each of `starts` to `sum`, in that order: the reads `stream`
// makes, without the pushes. A single word with `SINGLE`, which needs `len` to be 1, a slice
// without.
fn read_words<const SINGLE: bool>(sum: u64, words: &[Word], starts: &[u32], len: usize) -> u64 {
    debug_assert!(!SINGLE || len == 1);
    starts.iter().fold(sum, |sum, &start| {
        let start = start as usize;
        if SINGLE {
            add_word(sum, &words[start])
        } else {
            words[start..start + len].iter().fold(sum, add_word)
        }
    })
}

// Pushes the `len` words of `words` from each of `starts`, in that order: as a single push with
// `SINGLE`, which needs `len` to be 1, as a slice without. They all fit.
fn stream<const SINGLE: bool>(
    producer: &mut impl Producer<Word>,
    words: &[Word],
    starts: &[u32],
    len: usize,
) {
    debug_assert!(!SINGLE || len == 1);
    for &start in starts {
        let start = start as usize;
        let pushed = if SINGLE {
            producer.push(words[start])
        } else {
            producer.push_entire_slice(&words[start..start + len])
        };
        assert!(pushed);
    }
}
