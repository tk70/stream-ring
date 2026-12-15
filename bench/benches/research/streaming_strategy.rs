//! Research: ways to stream bytes from one core to another through memory, without a ring's
//! bookkeeping. A producer and a consumer, each on a core of its own, go once through a ring of
//! `RING_BYTES` in slices of `SLICE`: no wrap, no partial lines. Each run pairs a way to write
//! (write.rs) with a way to read (read.rs), both chosen at compile time.
//!
//! The producer reads its working set, then writes as many bytes into the ring, in slices of one
//! source slice that stays in L1, lap after lap until the ring is full: the way cache_pollution.rs
//! streams. The consumer waits for each slice to be published, copies it into a buffer that stays
//! in L1 and sums it, timing only the copies and sums: the waits time the producer. The two start
//! together, on a spin barrier.

use std::alloc::{self, Layout};
use std::hint;
use std::ptr::NonNull;
use std::slice;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};
use stream_ring::nt;
use stream_ring_bench::affinity::{self, Cpu};
use stream_ring_bench::harness::Start;
use stream_ring_bench::working_set::{WorkingSet, add_word};

mod read;
mod report;
mod write;

use report::{METRICS, Run};

const RING_BYTES: usize = 1 << 32;
const SLICE: usize = 8 << 10;
const ALIGN: usize = nt::LINE_BYTES; // of the ring, and so of every slice in it
const ROUNDS: usize = 10;
const WARM_UP: Duration = Duration::from_millis(10);

// Printed above the tables.
const LEGEND: &str = "\
Each run, the producer and the consumer on cores of their own, started together:
  producer  reads the working set, then writes as many bytes into the ring in slices of one
            source slice in L1; lap after lap until the ring is full
  consumer  waits for each slice, copies it into a buffer in L1 and sums it, until the ring is read
What each run measures:
  WS reads  the producer reading its working set, every lap
  producer  the producer in all: working set reads and ring writes
  consumer  the consumer copying and summing, not waiting: its clock stops while it waits for a
            slice
r: the working set is read in blocks, equal runs of words, in a shuffled order. r = 0 is one block,
read straight through; r = 1 a block per word, a full shuffle.
";

/// A way to copy a published slice out of the ring.
trait Read {
    const NAME: &str;

    /// Copies `src` to `dst`, as long.
    ///
    /// # Safety
    /// `src` is aligned to `ALIGN` and a multiple of `ALIGN` long, and `nt::can_flush()` is true.
    unsafe fn read_slice(src: &[u8], dst: &mut [u8]);
}

/// A way to write a slice into the ring and publish it.
trait Write {
    const NAME: &str;

    /// Copies `src` to `dst`, as long, which starts `at` bytes into the ring, and moves `head`, the
    /// bytes the consumer may read, as this way does.
    ///
    /// # Safety
    /// `dst` is aligned to `ALIGN` and a multiple of `ALIGN` long.
    unsafe fn write_slice(src: &[u8], dst: &mut [u8], at: usize, head: &AtomicUsize);

    /// After the last slice: makes all `end` bytes readable.
    fn finish(_end: usize, _head: &AtomicUsize) {}
}

fn main() {
    assert!(nt::can_flush(), "the flushing reads need nt::flush_line");
    let cpus: [Cpu; 2] = affinity::choose();
    let [producer, consumer] = cpus;
    println!("producer on {producer}, consumer on {consumer}");
    let (ring_mib, slice_kib) = (RING_BYTES >> 20, SLICE >> 10);
    println!("{ring_mib} MiB ring, {slice_kib} KiB slices, {ROUNDS} rounds\n");
    let mut bench = Benchmarks::new(cpus);
    for _ in 0..ROUNDS {
        for mib in [1, 4, 12] {
            for r in [0.0, 0.5, 1.0] {
                reads::<write::Memcpy>(&mut bench, mib, r);
                reads::<write::NtCursorBefore>(&mut bench, mib, r);
                reads::<write::NtCursorAfter>(&mut bench, mib, r);
            }
        }
    }
    println!("{LEGEND}");
    report::print(&bench.runs);
}

// Every read with `W`.
fn reads<W: Write>(bench: &mut Benchmarks, mib: usize, r: f64) {
    bench.run::<W, read::Memcpy>(mib, r);
    bench.run::<W, read::PrefetchNt>(mib, r);
    bench.run::<W, read::NtLoad>(mib, r);
    bench.run::<W, read::FlushMixed>(mib, r);
    bench.run::<W, read::FlushLagged>(mib, r);
    bench.run::<W, read::FlushAfter>(mib, r);
}

// Runs in the order they first ran.
struct Benchmarks {
    cpus: [Cpu; 2], // of the producer and the consumer
    ring: Ring,
    runs: Vec<Run>,
}

impl Benchmarks {
    fn new(cpus: [Cpu; 2]) -> Self {
        Self {
            cpus,
            ring: Ring::new(RING_BYTES),
            runs: Vec::new(),
        }
    }

    fn run<W: Write, R: Read>(&mut self, mib: usize, r: f64) {
        let (seconds, blocks) = benchmark::<W, R>(self.cpus, &self.ring, mib << 20, r);
        let ms = seconds.map(|seconds| seconds * 1e3);
        let same = |run: &&mut Run| {
            run.mib == mib && run.r == r && run.store == W::NAME && run.load == R::NAME
        };
        match self.runs.iter_mut().find(same) {
            Some(run) => {
                for (rounds, ms) in run.ms.iter_mut().zip(ms) {
                    rounds.push(ms);
                }
            }
            None => self.runs.push(Run {
                mib,
                r,
                blocks,
                store: W::NAME,
                load: R::NAME,
                ms: ms.map(|ms| vec![ms]),
            }),
        }
    }
}

// Seconds the producer spends reading a working set of `bytes`, seconds it takes in all, and
// seconds the consumer spends copying and summing, its waits left out, for one pass over the ring
// with `W` and `R`; and the working set's blocks. The working set is made on the producer's CPU.
fn benchmark<W: Write, R: Read>(
    cpus: [Cpu; 2],
    ring: &Ring,
    bytes: usize,
    r: f64,
) -> ([f64; METRICS.len()], usize) {
    assert!(
        bytes.is_multiple_of(SLICE),
        "the working set is whole slices"
    );
    let laps = ring.len / bytes;
    let end = laps * bytes; // bytes streamed
    let source = Slice::random();
    let head = Head::default();
    let start = Start::default();

    let ((reading, producing, blocks), (sum, consuming)) = thread::scope(|scope| {
        let producer = scope.spawn(|| {
            cpus[0].pin();
            let set = WorkingSet::new(bytes, r);
            warm_up(&set);
            start.wait();
            let begin = Instant::now();
            let mut reading = Duration::ZERO;
            let mut at = 0;
            for _ in 0..laps {
                let read = Instant::now();
                read_working_set(&set);
                reading += read.elapsed();
                for _ in 0..bytes / SLICE {
                    // SAFETY: in the ring, and not published yet, so the consumer doesn't read it.
                    let dst = unsafe { ring.slice_mut(at) };
                    // SAFETY: slices are aligned to `ALIGN`, since the ring is.
                    unsafe { W::write_slice(source.bytes(), dst, at, &head.0) };
                    at += SLICE;
                }
            }
            W::finish(end, &head.0);
            (reading, begin.elapsed(), set.starts.len())
        });
        let consumer = scope.spawn(|| {
            cpus[1].pin();
            let mut buffer = Slice([0; SLICE / 8]);
            start.wait();
            // The clock is read only where a wait begins and ends: never, without waits.
            let mut consuming = Duration::ZERO;
            let mut busy = Instant::now(); // since the last wait
            let (mut sum, mut published) = (0, 0);
            for at in (0..end).step_by(SLICE) {
                if published < at + SLICE {
                    published = head.0.load(Ordering::Acquire);
                }
                if published < at + SLICE {
                    // Summed before the clock is read.
                    sum = hint::black_box(sum);
                    consuming += busy.elapsed();
                    while published < at + SLICE {
                        hint::spin_loop();
                        published = head.0.load(Ordering::Acquire);
                    }
                    busy = Instant::now();
                }
                // SAFETY: in the ring, and published, so the producer no longer writes it.
                let src = unsafe { ring.slice(at) };
                // SAFETY: aligned to `ALIGN`, and main checked `nt::can_flush`.
                unsafe { R::read_slice(src, buffer.bytes_mut()) };
                sum = buffer.sum(sum);
            }
            sum = hint::black_box(sum);
            (sum, consuming + busy.elapsed())
        });
        start.go();
        (producer.join().unwrap(), consumer.join().unwrap())
    });
    assert_eq!(sum, source.sum(0).wrapping_mul((end / SLICE) as u64));
    let seconds = [reading, producing, consuming].map(|time| time.as_secs_f64());
    (seconds, blocks)
}

// Reads the working set until it's cached: for at least `WARM_UP`, and at least once. A linear
// read leaves the first read in block order much slower than the next one.
fn warm_up(set: &WorkingSet) {
    let start = Instant::now();
    loop {
        read_working_set(set);
        if start.elapsed() >= WARM_UP {
            break;
        }
    }
}

// Reads every block, in the order of `starts`. The sum is checked inside, so the reads can't move
// past a timer read after the call.
fn read_working_set(set: &WorkingSet) {
    let sum = set.starts.iter().fold(0, |sum, &start| {
        let block = &set.words[start as usize..][..set.block_len];
        block.iter().fold(sum, add_word)
    });
    assert_eq!(sum, set.sum);
}

// `RING_BYTES`, aligned to `ALIGN` and prefaulted. The threads share it: the producer writes a
// slice before it publishes it, the consumer reads it after, and no slice is written twice a run.
struct Ring {
    start: NonNull<u8>,
    len: usize,
}

// SAFETY: the threads reach the bytes only through `slice` and `slice_mut`, whose callers keep
// their reads and writes apart.
unsafe impl Sync for Ring {}

impl Ring {
    fn new(len: usize) -> Self {
        let layout = Self::layout(len);
        let start = unsafe { alloc::alloc(layout) };
        let start = NonNull::new(start).unwrap_or_else(|| alloc::handle_alloc_error(layout));
        // Faults every page in now, not during the first run.
        unsafe { start.as_ptr().write_bytes(0, len) };
        Self { start, len }
    }

    fn layout(len: usize) -> Layout {
        Layout::from_size_align(len, ALIGN).expect("ring size")
    }

    /// The slice at `at`.
    ///
    /// # Safety
    /// It is in the ring, and nothing writes it while the reference lives.
    unsafe fn slice(&self, at: usize) -> &[u8] {
        debug_assert!(at + SLICE <= self.len);
        unsafe { slice::from_raw_parts(self.start.as_ptr().add(at), SLICE) }
    }

    /// The slice at `at`.
    ///
    /// # Safety
    /// It is in the ring, and nothing else reads or writes it while the reference lives.
    #[allow(clippy::mut_from_ref)]
    unsafe fn slice_mut(&self, at: usize) -> &mut [u8] {
        debug_assert!(at + SLICE <= self.len);
        unsafe { slice::from_raw_parts_mut(self.start.as_ptr().add(at), SLICE) }
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        unsafe { alloc::dealloc(self.start.as_ptr(), Self::layout(self.len)) };
    }
}

// A slice's bytes as words, so it sums fast, aligned as the ring is.
#[repr(C, align(128))]
struct Slice([u64; SLICE / 8]);

impl Slice {
    // xorshift64
    fn random() -> Self {
        let mut state = 0x9E37_79B9_7F4A_7C15u64;
        Self(std::array::from_fn(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        }))
    }

    fn bytes(&self) -> &[u8] {
        unsafe { slice::from_raw_parts(self.0.as_ptr().cast(), SLICE) }
    }

    fn bytes_mut(&mut self) -> &mut [u8] {
        unsafe { slice::from_raw_parts_mut(self.0.as_mut_ptr().cast(), SLICE) }
    }

    fn sum(&self, sum: u64) -> u64 {
        self.0.iter().fold(sum, |sum, &word| sum.wrapping_add(word))
    }
}

// Bytes the consumer may read, on lines of its own.
#[derive(Default)]
#[repr(align(128))]
struct Head(AtomicUsize);
