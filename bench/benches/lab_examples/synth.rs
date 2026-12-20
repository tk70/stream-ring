//! A lab example: stream-ring against rtrb, carrying a synth's oscillator signals from its audio
//! thread to its GUI, and the synth with no stream, to show what each stream costs.
//!
//! The real-life example is Fission, an additive synthesizer; this bench loosely mocks it. Every
//! 12 samples the AudioThread runs a program cycle: a constant-Q transform of its input, a peak
//! tracker on each channel, and a program, which set the controls of 2560 oscillators. Every
//! sample it runs the oscillators and pushes a frame of their signals into the stream, one f32
//! each, 10 KiB. The GuiThread wakes 60 times a second and pops every whole frame into a GPU
//! buffer. The data has the real thing's sizes and layout; the arithmetic is simpler.
//!
//! The harness runs both threads at user-interactive QoS on macOS. They spin until their
//! deadlines, as in the other benches: sleeping, macOS would move them to the efficiency cores.
//! Everything they touch while measuring is written before, so no page faults in, and nothing
//! allocates: the tables count both.

use comfy_table::presets::UTF8_FULL;
use comfy_table::{CellAlignment, Table};
use counters::Counters;
use std::alloc::{GlobalAlloc, Layout, System};
#[cfg(any(target_arch = "aarch64", target_arch = "x86_64"))]
use std::arch::asm;
use std::array;
use std::cell::Cell;
use std::env;
use std::f64::consts::{PI, TAU};
use std::fmt;
use std::hint;
use std::mem;
use std::ops::{Add, Div, Mul, Range, Sub};
use std::process;
use std::time::{Duration, Instant};
use stream_ring::lockstep;
use stream_ring_bench::affinity::{self, Cpu};
use stream_ring_bench::harness::{self, Start};

const USAGE: &str = "\
Args, after `--`:
  --warmup <s>    run before measuring, 5 by default
  --duration <s>  measured, 20 by default
  --rounds <n>    runs of each column, taking turns, their records pooled: 1 by default
";

// Printed before the tables.
const LEGEND: &str = "\
AudioThread: a block of 64 samples at 48 kHz every 1333.3 µs. A program cycle every 12 samples
  (QDFT catch-up, peak trackers, program, controls), then each sample 2560 oscillators and a
  10 KiB frame of their signals pushed into the stream.
GuiThread: wakes every 16.7 ms and pops every whole frame into a GPU buffer of 4800 frames.
Streams of 4800 frames (0.1 s), prefaulted. stream-ring<Auto>, released before each frame, each
  frame written from the banks with `write`, a segment per bank, with no buffer between, as
  Fission does. rtrb, each frame written in place, a memcpy per bank, and committed whole.
  No stream: the same threads, pushing nothing.
Cost: a stream's number minus no stream's; for a block, also as a % of no stream's.
Time per block or wake, the wait left out; for a block, also as a % of its 1333.3 µs. Compare
  cycles: the clock falls as the chip warms, and the runs go one after another. IPC: instructions
  per cycle. Percentiles: nearest rank.
Deadlines skipped: those a late block or wake left no time for. Allocator calls: the thread's, in
  its measured blocks or wakes. Page faults: the process's, in the measured time.
";

const NANOS: u64 = 1_000_000_000; // a second

// The audio thread.
const SAMPLE_RATE: u64 = 48_000;
const BLOCK: usize = 64; // samples
const BUDGET_US: f64 = BLOCK as f64 * 1e6 / SAMPLE_RATE as f64; // a block's time
const CYCLE: usize = 12; // samples of a program cycle, 4 kHz
const CHANNELS: usize = 2;
const LANES: usize = 8; // of a cluster

// QDFT: 456 bins, 48 to the octave, each a sliding DFT over a window of its period.
const BINS: usize = 456;
const BIN_CLUSTERS: usize = BINS / LANES;
const BINS_PER_OCTAVE: f64 = 48.0;
const KERNELS: usize = 3; // a bin's Hann window, as three kernels
const QUALITY: f64 = 25.0; // cycles of a bin's frequency in its window: 28 Hz to 20 kHz
const HISTORY: usize = 1 << 16; // samples of input
const MASK: usize = HISTORY - 1;
const SPAN: usize = 42_858; // newest samples the windows reach into
// The loopback hands the QDFT each block's output a block later, as an audio interface would, and a
// cycle's catch-up slides over samples before the cycle: so a slide's newest sample is this many
// behind the sample count, already in the history.
const LATENCY: usize = BLOCK + CYCLE;

// Peak trackers.
const PEAKS: usize = 128;
const GUARD: usize = 8; // bins either side of the amplitude and presence mask
const PADDED: usize = BINS + 2 * GUARD;
const FLOOR: f32 = 1e-10; // power a peak rises over
const BIN_STEP: f32 = 0.014_545_335; // 2^(1/48) - 1: a bin's frequency step

// The program.
const PARAMS: usize = 2816 / 4; // f32
const LINES: usize = 97;
const LINE: usize = 176 / 4; // f32
const VOICES: usize = 128;
const PARTIALS: usize = 1024; // a voice's 8 partials to a cluster
const VOICE_F32: usize = 14; // f32[PARTIALS] arrays of the voice allocation
const VOICE_F64: usize = 15; // f64[PARTIALS]
const VOICE_SMALL: usize = 40; // f32[VOICES]

// Oscillators: four banks of 128 the analyzer plays, two of 1024 the program plays.
const BANKS: [usize; 6] = [128, 128, 128, 128, PARTIALS, PARTIALS];
const BANK_CHANNELS: [usize; 6] = [0, 0, 1, 1, 0, 1];
const ANALYZED_BANKS: usize = 4; // the first, one per analyzer component
const ANALYZER_RATIOS: [f32; ANALYZED_BANKS] = [1.0, 0.5, 1.0, 2.0]; // to the peaks' frequency
const ANALYZER_GAIN: f32 = 16.0;
const OSCILLATORS: usize = 2560;
const MAX_OMEGA: f32 = 1.5; // rad/sample, 11.5 kHz
const FREQ_SCALE: f32 = 0.2;
const DETUNE: f32 = 1e-3;
const SMOOTH: f32 = 0.01; // of the glide to a control, each sample
const OUTPUT_GAIN: f32 = 1.0 / (OSCILLATORS / CHANNELS) as f32;

// The stream and the GUI.
const FRAME: usize = OSCILLATORS / LANES; // clusters, 10 KiB
const STREAM_FRAMES: usize = 4800; // 0.1 s
const GPU_FRAMES: usize = 4800;
const GUI_HZ: u64 = 60;

const _: () = {
    let (mut oscillators, mut bank) = (0, 0);
    while bank < BANKS.len() {
        assert!(BANKS[bank].is_multiple_of(LANES));
        oscillators += BANKS[bank];
        bank += 1;
    }
    assert!(oscillators == OSCILLATORS && FRAME == 320);
    assert!(BINS.is_multiple_of(LANES) && HISTORY.is_multiple_of(BLOCK));
    assert!(LATENCY + SPAN < HISTORY);
    assert!(LINE.is_multiple_of(4) && PARAMS.is_multiple_of(LANES));
    assert!(PARTIALS == VOICES * LANES);
};

fn main() {
    let Config { timing, rounds } = Config::parse();
    let cpus = affinity::choose();
    let [audio, gui] = cpus;
    println!("AudioThread on {audio}, GuiThread on {gui}");
    println!(
        "warm-up {} s, measured {} s, {rounds} round(s): about {:.0} s in all\n",
        timing.warmup,
        timing.duration,
        (Column::ALL.len() * rounds) as f64 * (timing.warmup + timing.duration)
    );
    println!("{LEGEND}");
    if Counters::open().is_none() {
        println!("No per-thread cycle counters here: time alone.\n");
    }

    let mut records: [Option<Records>; COLUMNS] = Default::default();
    for round in 1..=rounds {
        // Each round, the other way round.
        let mut order: [usize; COLUMNS] = array::from_fn(|index| index);
        if round % 2 == 0 {
            order.reverse();
        }
        for index in order {
            let column = Column::ALL[index];
            eprintln!("round {round}: {column}");
            let run = column.run(cpus, timing);
            match &mut records[index] {
                Some(pooled) => pooled.pool(run),
                none => *none = Some(run),
            }
        }
    }
    report(&records.map(Option::unwrap));
}

// What the args ask for.
struct Config {
    timing: Timing,
    rounds: usize,
}

// Seconds each run warms up, then is measured.
#[derive(Clone, Copy)]
struct Timing {
    warmup: f64,
    duration: f64,
}

impl Config {
    fn parse() -> Self {
        let mut config = Self {
            timing: Timing {
                warmup: 5.0,
                duration: 20.0,
            },
            rounds: 1,
        };
        // `cargo bench` hands a bench without libtest `--bench` too.
        let mut args = env::args().skip(1).filter(|arg| arg != "--bench");
        while let Some(flag) = args.next() {
            let mut value = || {
                args.next()
                    .unwrap_or_else(|| usage(&format!("{flag} needs a value")))
            };
            match flag.as_str() {
                "--warmup" => config.timing.warmup = seconds(&value(), 0.0),
                // Long enough for the GuiThread to wake in it.
                "--duration" => config.timing.duration = seconds(&value(), 0.1),
                "--rounds" => {
                    let rounds = value().parse().ok().filter(|&rounds| rounds > 0);
                    config.rounds =
                        rounds.unwrap_or_else(|| usage("--rounds takes a count over 0"));
                }
                "--help" | "-h" => {
                    print!("{USAGE}");
                    process::exit(0);
                }
                _ => usage(&format!("unknown argument {flag}")),
            }
        }
        config
    }
}

// Seconds in `text`, at least `min`.
fn seconds(text: &str, min: f64) -> f64 {
    let seconds = text
        .parse()
        .ok()
        .filter(|s: &f64| s.is_finite() && *s >= min);
    seconds.unwrap_or_else(|| usage(&format!("not a time of {min} s or more: {text}")))
}

fn usage(error: &str) -> ! {
    eprintln!("{error}\n\n{USAGE}");
    process::exit(2);
}

// A column of the tables: what the frames go through.
#[derive(Clone, Copy)]
enum Column {
    Off,
    StreamRing,
    Rtrb,
}

const COLUMNS: usize = Column::ALL.len();

impl Column {
    const ALL: [Self; 3] = [Self::Off, Self::StreamRing, Self::Rtrb];

    // Both threads, one run, on a stream made for it.
    fn run(self, cpus: [Cpu; 2], timing: Timing) -> Records {
        match self {
            Self::Off => run(cpus, (NoStream, NoStream), timing),
            Self::StreamRing => run(cpus, stream_ring(), timing),
            Self::Rtrb => run(cpus, rtrb_stream(), timing),
        }
    }
}

impl fmt::Display for Column {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Self::Off => write!(f, "no stream"),
            Self::StreamRing => write!(f, "stream-ring"),
            Self::Rtrb => write!(f, "rtrb"),
        }
    }
}

// The AudioThread on the first CPU and the GuiThread on the second, started together, each
// flushing denormals and building what it runs on its own thread first.
fn run<P: FrameSink, C: FrameSource>(cpus: [Cpu; 2], stream: (P, C), timing: Timing) -> Records {
    let (audio, gui) = harness::run(
        cpus,
        stream,
        |stream, start| {
            flush_denormals();
            AudioThread::new(stream).run(start, timing)
        },
        |stream, start| {
            flush_denormals();
            GuiThread::new(stream).run(start, timing)
        },
    );
    Records { audio, gui }
}

// Makes the calling thread's float arithmetic flush denormals to zero, as audio threads do: an
// amplitude gliding to 0 would otherwise end in denormals, and stay there, its steps rounding to
// nothing. x86 takes many times longer on them. Here none come up, but the real thing flushes them
// too. Rust assumes the default float environment, so this comes before the thread's float work,
// as in audio plugins. Elsewhere than aarch64 and x86_64 it does nothing.
fn flush_denormals() {
    #[cfg(target_arch = "aarch64")]
    // SAFETY: sets FPCR.FZ, bit 24, leaving the rest as it was.
    unsafe {
        let fpcr: u64;
        asm!("mrs {}, fpcr", out(reg) fpcr, options(nomem, nostack));
        asm!("msr fpcr, {}", in(reg) fpcr | 1 << 24, options(nomem, nostack));
    }
    #[cfg(target_arch = "x86_64")]
    // SAFETY: sets MXCSR's FTZ, bit 15, for results, and DAZ, bit 6, for inputs, leaving the rest
    // as it was.
    unsafe {
        let mut mxcsr = 0u32;
        asm!("stmxcsr [{}]", in(reg) &raw mut mxcsr, options(nostack));
        mxcsr |= 1 << 15 | 1 << 6;
        asm!("ldmxcsr [{}]", in(reg) &raw const mxcsr, options(nostack));
    }
}

// stream-ring with its default consumer policy, Auto, prefaulted, so writes fault no page in.
fn stream_ring() -> (StreamRingWriter, lockstep::Consumer<F32Cluster, 1>) {
    let (producer, consumer) = lockstep::StreamRing::<F32Cluster, 1>::new_prefaulted(
        FRAME * STREAM_FRAMES,
        F32Cluster::default(),
    );
    (StreamRingWriter { producer }, consumer)
}

// rtrb, written through once and drained, so pushes fault no page in.
fn rtrb_stream() -> (rtrb::Producer<F32Cluster>, rtrb::Consumer<F32Cluster>) {
    let capacity = FRAME * STREAM_FRAMES;
    let (mut producer, mut consumer) = rtrb::RingBuffer::new(capacity);
    let chunk = producer.write_chunk_uninit(capacity).unwrap();
    chunk.fill_from_iter(std::iter::repeat(F32Cluster::default()));
    consumer.read_chunk(capacity).unwrap().commit_all();
    (producer, consumer)
}

// Like `Simd<f32, 8>`, which needs nightly: the same size and alignment, with lane-wise
// arithmetic the compiler vectorizes. The stream's element.
#[derive(Clone, Copy, Default)]
#[repr(C, align(32))]
struct F32Cluster([f32; LANES]);

#[derive(Clone, Copy, Default)]
#[repr(C, align(64))]
struct F64Cluster([f64; LANES]);

// Positions in the history.
#[derive(Clone, Copy)]
#[repr(C, align(32))]
struct U32Cluster([u32; LANES]);

macro_rules! lane_wise {
    ($cluster:ident, $op:ident, $method:ident, $sign:tt) => {
        impl $op for $cluster {
            type Output = Self;

            #[inline(always)]
            fn $method(self, other: Self) -> Self {
                Self(array::from_fn(|lane| self.0[lane] $sign other.0[lane]))
            }
        }
    };
    ($cluster:ident, $lane:ty) => {
        impl $cluster {
            #[inline(always)]
            fn splat(value: $lane) -> Self {
                Self([value; LANES])
            }
        }

        lane_wise!($cluster, Add, add, +);
        lane_wise!($cluster, Sub, sub, -);
        lane_wise!($cluster, Mul, mul, *);
        lane_wise!($cluster, Div, div, /);
    };
}

lane_wise!(F32Cluster, f32);
lane_wise!(F64Cluster, f64);

impl F32Cluster {
    #[inline(always)]
    fn abs(self) -> Self {
        Self(self.0.map(f32::abs))
    }

    #[inline(always)]
    fn min(self, other: Self) -> Self {
        Self(array::from_fn(|lane| self.0[lane].min(other.0[lane])))
    }

    #[inline(always)]
    fn sum(self) -> f32 {
        self.0.iter().sum()
    }

    #[inline(always)]
    fn widen(self) -> F64Cluster {
        F64Cluster(self.0.map(f64::from))
    }
}

impl F64Cluster {
    #[inline(always)]
    fn narrow(self) -> F32Cluster {
        F32Cluster(self.0.map(|value| value as f32))
    }
}

impl U32Cluster {
    // A sample on.
    #[inline(always)]
    fn advanced(self) -> Self {
        Self(self.0.map(|position| (position + 1) & MASK as u32))
    }
}

// The producer: the synth on an audio callback's schedule, a block every 1333.3 µs, pushing its
// frames into the stream.
struct AudioThread<S> {
    synth: Synth,
    stream: S,
}

impl<S: FrameSink> AudioThread<S> {
    fn new(stream: S) -> Self {
        Self {
            synth: Synth::new(),
            stream,
        }
    }

    // Blocks from `start` until the measured time ends. Records those in it.
    fn run(mut self, start: &Start, timing: Timing) -> AudioRecord {
        let counters = Counters::open();
        let mut pacer = Pacer::new(BLOCK as u64 * NANOS, SAMPLE_RATE);
        let measured = pacer.measured(timing);
        let mut record = AudioRecord {
            blocks: Wakes::with_capacity(measured.len()),
            dropped: 0,
            late: 0,
            page_faults: None,
        };
        let mut faults = None; // the process's, as the measured time begins
        start.wait();
        pacer.start = Instant::now();
        loop {
            let block = pacer.wait();
            if block >= measured.end {
                break;
            }
            if block >= measured.start && faults.is_none() {
                faults = Some(page_faults());
            }
            let before = Mark::now(counters.as_ref());
            let dropped = self.synth.process_block(&mut self.stream);
            let after = Mark::now(counters.as_ref());
            hint::black_box(&self.synth.output);
            if measured.contains(&block) {
                record.blocks.add(&before, &after);
                record.dropped += dropped;
            }
        }
        record.late = measured.len() - record.blocks.micros.len();
        record.page_faults = faults
            .flatten()
            .zip(page_faults())
            .map(|(at, end)| end - at);
        record
    }
}

// The consumer: the GUI, waking every 1/60 s.
struct GuiThread<S> {
    stream: S,
    // The mapped GPU buffer the frames are drawn from, stood in for by heap memory: `GPU_FRAMES`
    // frame slots, frame `i` in slot `i % GPU_FRAMES`.
    gpu: Box<[F32Cluster]>,
    head: usize, // frames popped
}

// The stream holds no more frames than the GPU buffer: none are released unread.
const _: () = assert!(STREAM_FRAMES <= GPU_FRAMES);

impl<S: FrameSource> GuiThread<S> {
    fn new(stream: S) -> Self {
        Self {
            stream,
            // Written through, so the pops fault no page in.
            gpu: vec![F32Cluster::splat(-1.0); GPU_FRAMES * FRAME].into_boxed_slice(),
            head: 0,
        }
    }

    // Wakes from `start` until the measured time ends. Records those in it.
    fn run(mut self, start: &Start, timing: Timing) -> GuiRecord {
        let counters = Counters::open();
        let mut pacer = Pacer::new(NANOS, GUI_HZ);
        let measured = pacer.measured(timing);
        let mut record = GuiRecord {
            wakes: Wakes::with_capacity(measured.len()),
            frames: prefaulted(measured.len()),
            late: 0,
        };
        start.wait();
        pacer.start = Instant::now();
        loop {
            let wake = pacer.wait();
            if wake >= measured.end {
                break;
            }
            let before = Mark::now(counters.as_ref());
            let frames = self.wake();
            let after = Mark::now(counters.as_ref());
            if measured.contains(&wake) {
                record.wakes.add(&before, &after);
                record.frames.push(frames);
            }
        }
        record.late = measured.len() - record.wakes.micros.len();
        record
    }

    // Pops every whole frame the stream holds into the GPU buffer, oldest first, in two pops when
    // they wrap around its end. Returns how many.
    fn wake(&mut self) -> usize {
        let frames = self.stream.slots() / FRAME;
        let mut left = frames;
        while left > 0 {
            let slot = self.head % GPU_FRAMES;
            let count = left.min(GPU_FRAMES - slot);
            let slots = &mut self.gpu[slot * FRAME..(slot + count) * FRAME];
            self.stream.pop_entire_slice(slots);
            self.head += count;
            left -= count;
        }
        frames
    }
}

// Where the AudioThread pushes each sample's frame: the `im` slice of every bank, in bank order.
trait FrameSink: Send {
    // False, pushing nothing, when the frame doesn't fit.
    fn push(&mut self, banks: &[OscillatorBank; BANKS.len()]) -> bool;
}

// Where the GuiThread pops frames from.
trait FrameSource: Send {
    // Clusters it can pop now.
    fn slots(&mut self) -> usize;
    // Pops the next `dst.len()` clusters into `dst`. They're there.
    fn pop_entire_slice(&mut self, dst: &mut [F32Cluster]);
}

// No stream: the AudioThread pushes nothing, and the GuiThread finds nothing.
struct NoStream;

impl FrameSink for NoStream {
    fn push(&mut self, _: &[OscillatorBank; BANKS.len()]) -> bool {
        true
    }
}

impl FrameSource for NoStream {
    fn slots(&mut self) -> usize {
        0
    }

    fn pop_entire_slice(&mut self, dst: &mut [F32Cluster]) {
        assert!(dst.is_empty());
    }
}

// stream-ring: each frame written straight from the banks, a segment per bank, with `write`.
// Never flushed: each write releases the frames before it first, whose stores have had a sample
// to finish.
struct StreamRingWriter {
    producer: lockstep::Producer<F32Cluster, 1>,
}

impl FrameSink for StreamRingWriter {
    #[inline]
    fn push(&mut self, banks: &[OscillatorBank; BANKS.len()]) -> bool {
        self.producer.release();
        self.producer.write(FRAME, |w| {
            for bank in banks {
                w.append_map(&bank.im, |&cluster| [cluster]);
            }
        })
    }
}

// `Type::method` paths name the inherent methods, which win over these of the same name.
impl FrameSource for lockstep::Consumer<F32Cluster, 1> {
    fn slots(&mut self) -> usize {
        lockstep::Consumer::slots(self)
    }

    fn pop_entire_slice(&mut self, dst: &mut [F32Cluster]) {
        assert!(lockstep::Consumer::pop_entire_slice(self, &mut [dst]));
    }
}

// rtrb: each frame written straight into the ring, a bank at a time, and committed whole. Each bank
// is copied with one memcpy, split where the ring wraps, as rtrb's own `push_entire_slice` copies:
// `fill_from_iter` over the banks would take each element through an `Option` on the stack.
impl FrameSink for rtrb::Producer<F32Cluster> {
    #[inline]
    fn push(&mut self, banks: &[OscillatorBank; BANKS.len()]) -> bool {
        let Ok(mut chunk) = self.write_chunk_uninit(FRAME) else {
            return false;
        };
        let (first, second) = chunk.as_mut_slices();
        let first_len = first.len();
        let mut at = 0;
        for bank in banks {
            let src = &bank.im[..];
            let split = src.len().min(first_len.saturating_sub(at));
            let (head, tail) = src.split_at(split);
            let second_at = (at + split).saturating_sub(first_len);
            // SAFETY: inside the chunk, which these copies initialize, every slot once.
            unsafe {
                head.as_ptr().copy_to_nonoverlapping(
                    first[at.min(first_len)..].as_mut_ptr().cast(),
                    head.len(),
                );
                tail.as_ptr()
                    .copy_to_nonoverlapping(second[second_at..].as_mut_ptr().cast(), tail.len());
            }
            at += src.len();
        }
        debug_assert_eq!(at, FRAME);
        // SAFETY: every slot of the chunk was written above.
        unsafe { chunk.commit_all() };
        true
    }
}

impl FrameSource for rtrb::Consumer<F32Cluster> {
    fn slots(&mut self) -> usize {
        rtrb::Consumer::slots(self)
    }

    fn pop_entire_slice(&mut self, dst: &mut [F32Cluster]) {
        rtrb::Consumer::pop_entire_slice(self, dst).unwrap();
    }
}

// Everything the AudioThread runs: the analyzer, the program and the oscillators.
struct Synth {
    qdft: Qdft,
    frequencies: Box<[f32; BINS]>, // of the bins, rad/sample: the trackers share them
    trackers: [Box<PeakTracker>; CHANNELS],
    program: Program,
    banks: [OscillatorBank; BANKS.len()],
    output: [[f32; BLOCK]; CHANNELS], // of the block
    sample: u64,                      // samples run
}

impl Synth {
    fn new() -> Self {
        let mut random = Random(0x9E37_79B9_7F4A_7C15);
        Self {
            qdft: Qdft::new(),
            frequencies: boxed(|k| frequency(k) as f32),
            trackers: array::from_fn(|_| Box::new(PeakTracker::new())),
            program: Program::new(&mut random),
            banks: array::from_fn(|bank| OscillatorBank::new(BANKS[bank], &mut random)),
            output: [[0.0; BLOCK]; CHANNELS],
            sample: 0,
        }
    }

    // One block. A program cycle runs wherever the sample count reaches one, so cycles cross
    // blocks. Each sample's frame is pushed into `stream`. Returns the frames that didn't fit.
    fn process_block(&mut self, stream: &mut impl FrameSink) -> usize {
        let first = self.sample;
        let mut dropped = 0;
        for sample in 0..BLOCK {
            if self.sample.is_multiple_of(CYCLE as u64) {
                self.cycle();
            }
            let output = self.oscillate();
            for (channel, value) in self.output.iter_mut().zip(output) {
                channel[sample] = value;
            }
            dropped += usize::from(!stream.push(&self.banks));
            self.sample += 1;
        }
        self.qdft.write_history(&self.output, first);
        dropped
    }

    // A program cycle: what sets the oscillators' controls for its 12 samples.
    fn cycle(&mut self) {
        // 1. The QDFT catches up with the cycle's samples.
        self.qdft.catch_up();
        // 2. The peak trackers.
        for (tracker, spectrum) in self.trackers.iter_mut().zip(&self.qdft.spectrum) {
            tracker.track(spectrum, &self.frequencies);
        }
        // 3. The params and the program, read linearly.
        let registers = self.program.run_lines();
        let (analyzed, voiced) = self.banks.split_at_mut(ANALYZED_BANKS);
        self.program.sum_voices(voiced);
        // 4. The controls: the analyzer components', two per channel, then the program's.
        for (component, bank) in analyzed.iter_mut().enumerate() {
            bank.play_peaks(&self.trackers[component / 2], ANALYZER_RATIOS[component]);
        }
        Program::finish_controls(registers, voiced);
    }

    // A sample of every oscillator: the output of each channel.
    fn oscillate(&mut self) -> [f32; CHANNELS] {
        let mut output = [0.0; CHANNELS];
        for (bank, &channel) in self.banks.iter_mut().zip(&BANK_CHANNELS) {
            output[channel] += bank.step();
        }
        output.map(|value| value * OUTPUT_GAIN)
    }
}

// The analyzer's constant-Q transform of each channel's input: for each bin, a sliding DFT over a
// window of its period, 8 bins to a cluster.
struct Qdft {
    history: [Box<[f32; HISTORY]>; CHANNELS], // the input, a ring of samples
    bins: [Box<[BinCluster; BIN_CLUSTERS]>; CHANNELS],
    spectrum: [Spectrum; CHANNELS],
}

// 8 bins, all read and written every slide.
#[repr(C)]
struct BinCluster {
    right: U32Cluster, // where each bin's newest sample is in the history
    left: U32Cluster,  // and its oldest, a period before
    weight: F32Cluster,
    kernels: [Kernel; KERNELS],
}

#[repr(C)]
struct Kernel {
    fiddle: [F32Cluster; 2], // complex: re, im
    twiddle: [F64Cluster; 2],
    output: [F64Cluster; 2],
}

// 1088 B: the 96 B before the kernels pad to their 64 B alignment.
const _: () = assert!(size_of::<BinCluster>() == 1088);

// The spectrum of the last slide of a cycle, what the peak tracker reads.
struct Spectrum {
    re: [f32; BINS],
    im: [f32; BINS],
}

// Bin `k`'s window, in samples: `SPAN` for the lowest, an octave shorter every 48 bins.
fn period(k: usize) -> f64 {
    SPAN as f64 * (-(k as f64) / BINS_PER_OCTAVE).exp2()
}

// Bin `k`'s frequency, rad/sample: `QUALITY` cycles in its window.
fn frequency(k: usize) -> f64 {
    TAU * QUALITY / period(k)
}

impl Qdft {
    fn new() -> Self {
        Self {
            history: array::from_fn(|_| boxed(|_| 0.0)),
            bins: array::from_fn(|_| boxed(BinCluster::new)),
            spectrum: array::from_fn(|_| Spectrum {
                re: [0.0; BINS],
                im: [0.0; BINS],
            }),
        }
    }

    // The cycle's catch-up: for each channel, a slide of every bin for each of the cycle's
    // samples, and the spectrum from the last.
    fn catch_up(&mut self) {
        let channels = self
            .history
            .iter()
            .zip(&mut self.bins)
            .zip(&mut self.spectrum);
        for ((history, bins), spectrum) in channels {
            for _ in 1..CYCLE {
                for bin in bins.iter_mut() {
                    bin.slide(history);
                }
            }
            let (re, _) = spectrum.re.as_chunks_mut::<LANES>();
            let (im, _) = spectrum.im.as_chunks_mut::<LANES>();
            for (bin, (re, im)) in bins.iter_mut().zip(re.iter_mut().zip(im)) {
                bin.slide(history);
                [*re, *im] = bin.spectrum().map(|part| part.0);
            }
        }
    }

    // The block's output, looped back to the input: what the next cycles slide over. It goes where
    // the block's samples fall in the history.
    fn write_history(&mut self, output: &[[f32; BLOCK]; CHANNELS], first_sample: u64) {
        let at = first_sample as usize % HISTORY;
        for (history, output) in self.history.iter_mut().zip(output) {
            history[at..at + BLOCK].copy_from_slice(output);
        }
    }
}

impl BinCluster {
    // Bins `LANES * cluster` on.
    fn new(cluster: usize) -> Self {
        let period: [f64; LANES] = array::from_fn(|lane| period(cluster * LANES + lane));
        let whole = period.map(f64::round);
        // The windows share the middle of the longest, so they spread over its `SPAN` samples.
        let right: [usize; LANES] =
            whole.map(|whole| ((SPAN as f64 - whole) / 2.0).round() as usize);
        let left: [usize; LANES] = array::from_fn(|lane| right[lane] + whole[lane] as usize);
        // For the first slide, whose newest sample is `LATENCY` before sample 0.
        let position = |offset: usize| ((2 * HISTORY - LATENCY - offset) % HISTORY) as u32;
        // Kernels a bin below, at, and a bin above, in rad/sample, each a leaky rotation.
        let kernel = |kernel: usize| {
            let cycles = QUALITY + kernel as f64 - 1.0;
            let omega: [f64; LANES] = array::from_fn(|lane| TAU * cycles / period[lane]);
            let leak: [f64; LANES] = period.map(|period| 1.0 - 1.0 / period);
            // Corrects for the window's whole samples.
            let fiddle: [f64; LANES] =
                array::from_fn(|lane| omega[lane] * (period[lane] - whole[lane]));
            Kernel {
                fiddle: [
                    F32Cluster(fiddle.map(|angle| angle.cos() as f32)),
                    F32Cluster(fiddle.map(|angle| angle.sin() as f32)),
                ],
                twiddle: [
                    F64Cluster(array::from_fn(|lane| leak[lane] * omega[lane].cos())),
                    F64Cluster(array::from_fn(|lane| leak[lane] * omega[lane].sin())),
                ],
                output: [F64Cluster::default(); 2],
            }
        };
        Self {
            right: U32Cluster(right.map(position)),
            left: U32Cluster(left.map(position)),
            weight: F32Cluster(period.map(|period| (1.0 / period) as f32)),
            kernels: array::from_fn(kernel),
        }
    }

    // A sample on: each bin's newest sample in, its oldest out, two gathered loads.
    #[inline(always)]
    fn slide(&mut self, history: &[f32; HISTORY]) {
        let newest = F32Cluster(
            self.right
                .0
                .map(|position| history[position as usize & MASK]),
        );
        let oldest = F32Cluster(
            self.left
                .0
                .map(|position| history[position as usize & MASK]),
        );
        self.right = self.right.advanced();
        self.left = self.left.advanced();
        for kernel in &mut self.kernels {
            // output = twiddle * (output + weight * (fiddle * newest - oldest))
            let [fiddle_re, fiddle_im] = kernel.fiddle;
            let delta_re = ((fiddle_re * newest - oldest) * self.weight).widen();
            let delta_im = (fiddle_im * newest * self.weight).widen();
            let [re, im] = kernel.output;
            let (re, im) = (re + delta_re, im + delta_im);
            let [twiddle_re, twiddle_im] = kernel.twiddle;
            kernel.output = [
                twiddle_re * re - twiddle_im * im,
                twiddle_re * im + twiddle_im * re,
            ];
        }
    }

    // The Hann window's spectrum: its kernels by -1/4, 1/2, -1/4. Real and imaginary parts.
    #[inline(always)]
    fn spectrum(&self) -> [F32Cluster; 2] {
        let [below, at, above] = &self.kernels;
        let (half, quarter) = (F64Cluster::splat(0.5), F64Cluster::splat(0.25));
        array::from_fn(|part| {
            let sides = below.output[part] + above.output[part];
            (at.output[part] * half - sides * quarter).narrow()
        })
    }
}

// A channel's peaks, from its spectrum each cycle: about 8 KiB.
#[repr(C)]
struct PeakTracker {
    // The peaks, what the analyzer components read: frequency in rad/sample, level, phase.
    peak_f: [f32; PEAKS],
    peak_v: [f32; PEAKS],
    peak_phi: [f32; PEAKS],
    // Bins of this cycle's peaks and of the last's, -1 past the last peak.
    indices: [[i32; PEAKS]; 2],
    // Each bin's power and peak mask, with guard bins either side.
    amplitude: [f32; PADDED],
    presence: [i32; PADDED],
    phase_correction: [f32; BINS],
}

const _: () = assert!(size_of::<PeakTracker>() == 8160);

impl PeakTracker {
    fn new() -> Self {
        Self {
            peak_f: [0.0; PEAKS],
            peak_v: [0.0; PEAKS],
            peak_phi: [0.0; PEAKS],
            indices: [[-1; PEAKS]; 2],
            amplitude: [0.0; PADDED],
            presence: [0; PADDED],
            phase_correction: [0.0; BINS],
        }
    }

    // The first `PEAKS` peaks of `spectrum` from the bottom, at the top of a parabola through each
    // and its neighbours.
    fn track(&mut self, spectrum: &Spectrum, frequencies: &[f32; BINS]) {
        let Self {
            peak_f,
            peak_v,
            peak_phi,
            indices,
            amplitude,
            presence,
            phase_correction,
        } = self;
        let bins = GUARD..GUARD + BINS;
        let parts = spectrum.re.iter().zip(&spectrum.im);
        for (power, (re, im)) in amplitude[bins.clone()].iter_mut().zip(parts.clone()) {
            *power = re * re + im * im;
        }
        // -1 where a bin rises over the floor and its neighbours.
        let neighbours = amplitude[GUARD - 1..].windows(3);
        for (mask, power) in presence[bins].iter_mut().zip(neighbours) {
            let peak = power[1] > FLOOR && power[1] > power[0] && power[1] >= power[2];
            *mask = -i32::from(peak);
        }
        // Each bin's phase, smoothed: a ratio, cheaper than an angle.
        for (correction, (re, im)) in phase_correction.iter_mut().zip(parts) {
            let ratio = im / (re.abs() + im.abs() + f32::MIN_POSITIVE);
            *correction = 0.75 * *correction + 0.25 * ratio;
        }

        let [current, previous] = indices;
        mem::swap(current, previous);
        let mut found = (0..BINS).filter(|&k| presence[GUARD + k] != 0);
        let peaks = peak_f
            .iter_mut()
            .zip(peak_v.iter_mut())
            .zip(peak_phi.iter_mut());
        for (((f, v), phi), (index, previous)) in peaks.zip(current.iter_mut().zip(&*previous)) {
            let Some(k) = found.next() else {
                *index = -1;
                *v = 0.0;
                continue;
            };
            let power = &amplitude[GUARD + k - 1..][..3];
            let curvature = power[0] - 2.0 * power[1] + power[2];
            let shift = if curvature < 0.0 {
                0.5 * (power[0] - power[2]) / curvature // within half a bin
            } else {
                0.0
            };
            let level = power[1].sqrt();
            // A peak in the slot and bin it was in a cycle ago glides from where it was.
            let held = *previous == k as i32;
            *index = k as i32;
            *f = frequencies[k] * (1.0 + shift * BIN_STEP);
            *v = if held { 0.5 * (*v + level) } else { level };
            *phi = phase_correction[k];
        }
    }
}

// The program: the params, its lines and the voice allocation, each read linearly every cycle, to
// set the controls of the two banks of 1024 oscillators.
struct Program {
    params: Box<[f32; PARAMS]>,
    lines: Box<[[f32; LINE]; LINES]>,
    voices: Voices,
}

// The voice allocation: 196 KiB, a voice's 8 partials to a cluster.
struct Voices {
    partials_f32: Box<[[f32; PARTIALS]; VOICE_F32]>,
    partials_f64: Box<[[f64; PARTIALS]; VOICE_F64]>,
    per_voice: Box<[[f32; VOICES]; VOICE_SMALL]>,
}

const _: () = assert!(
    size_of::<[[f32; PARTIALS]; VOICE_F32]>()
        + size_of::<[[f64; PARTIALS]; VOICE_F64]>()
        + size_of::<[[f32; VOICES]; VOICE_SMALL]>()
        == 196 << 10
);

impl Program {
    fn new(random: &mut Random) -> Self {
        Self {
            params: boxed(|_| random.signed()),
            lines: boxed(|_| array::from_fn(|_| random.signed())),
            voices: Voices {
                partials_f32: boxed(|_| array::from_fn(|_| random.signed())),
                partials_f64: boxed(|_| array::from_fn(|_| f64::from(random.signed()))),
                per_voice: boxed(|_| array::from_fn(|_| random.signed())),
            },
        }
    }

    // The params, then the lines, each a dot product with a window of the params, into one of
    // three registers. Returns the registers, each in (-1, 1).
    fn run_lines(&self) -> [f32; 3] {
        let mut registers = [sum(&self.params[..]) / PARAMS as f32; 3];
        for (n, line) in self.lines.iter().enumerate() {
            let window = &self.params[n * 7 % (PARAMS - LINE)..][..LINE];
            let register = &mut registers[n % 3];
            *register = soft_clip(*register + dot(line, window));
        }
        registers
    }

    // The voice allocation, summed into the controls of the two banks it plays, straight from each
    // array as it's read: the f32 partials into the frequencies, the f64 ones into the amplitudes,
    // which each voice's mean level scales.
    fn sum_voices(&self, banks: &mut [OscillatorBank]) {
        let Voices {
            partials_f32,
            partials_f64,
            per_voice,
        } = &self.voices;
        let mut levels = [F32Cluster::default(); VOICES / LANES];
        for values in per_voice.iter() {
            for (level, values) in levels.iter_mut().zip(values.as_chunks::<LANES>().0) {
                *level = *level + F32Cluster(*values);
            }
        }
        let f32s = partials_f32.chunks(VOICE_F32 / 2);
        let f64s = partials_f64.chunks(VOICE_F64.div_ceil(2));
        for (bank, (f32s, f64s)) in banks.iter_mut().zip(f32s.zip(f64s)) {
            bank.freq_target.fill(F32Cluster::default());
            for partials in f32s {
                for (freq, values) in bank.freq_target.iter_mut().zip(partials.as_chunks().0) {
                    *freq = *freq + F32Cluster(*values);
                }
            }
            bank.amp_target.fill(F32Cluster::default());
            for partials in f64s {
                for (amp, values) in bank.amp_target.iter_mut().zip(partials.as_chunks().0) {
                    *amp = *amp + F64Cluster(*values).narrow();
                }
            }
            // A voice's level: the mean of its values, each of its partials at once.
            let mean = F32Cluster::splat(1.0 / VOICE_SMALL as f32);
            for (amp, level) in bank
                .amp_target
                .iter_mut()
                .zip(levels.iter().flat_map(|l| l.0))
            {
                *amp = *amp * (F32Cluster::splat(level) * mean);
            }
        }
    }

    // The program banks' controls, finished: scaled by the registers and kept in range.
    fn finish_controls(registers: [f32; 3], banks: &mut [OscillatorBank]) {
        let freq_scale = F32Cluster::splat(FREQ_SCALE * (1.0 + 0.5 * registers[0]));
        let amp_scale = F32Cluster::splat(1.0 + 0.5 * registers[1]);
        let spread = registers[2] * DETUNE;
        let detune = F32Cluster(array::from_fn(|lane| spread * (lane as f32 - 3.5) / 4.0));
        let (max_omega, one) = (F32Cluster::splat(MAX_OMEGA), F32Cluster::splat(1.0));
        for bank in banks {
            let controls = bank.freq_target.iter_mut().zip(bank.amp_target.iter_mut());
            for ((freq, amp), detuned) in controls.zip(bank.detune.iter_mut()) {
                *freq = (freq.abs() * freq_scale).min(max_omega);
                *amp = (amp.abs() * amp_scale).min(one);
                *detuned = detune;
            }
        }
    }
}

// The sum of `values`, a multiple of 8 long, 8 at once.
fn sum(values: &[f32]) -> f32 {
    let (clusters, rest) = values.as_chunks::<LANES>();
    debug_assert!(rest.is_empty());
    let sums = clusters.iter().map(|&values| F32Cluster(values));
    sums.fold(F32Cluster::default(), Add::add).sum()
}

// The dot product of `a` and `b`, as long, a multiple of 4, 4 at once.
fn dot(a: &[f32], b: &[f32]) -> f32 {
    let mut sums = [0.0f32; 4];
    for (a, b) in a.as_chunks::<4>().0.iter().zip(b.as_chunks::<4>().0) {
        for (sum, (a, b)) in sums.iter_mut().zip(a.iter().zip(b)) {
            *sum += a * b;
        }
    }
    sums.iter().sum()
}

// `x` squeezed into (-1, 1).
fn soft_clip(x: f32) -> f32 {
    x / (1.0 + x.abs())
}

// Oscillators, 8 to a cluster, in 7 slices: 4 read and written every sample, and 3 controls,
// written once a cycle and read every sample.
struct OscillatorBank {
    re: Box<[F32Cluster]>,
    im: Box<[F32Cluster]>,   // the signal, what the stream carries
    freq: Box<[F32Cluster]>, // rad/sample, gliding to the control
    amp: Box<[F32Cluster]>,
    freq_target: Box<[F32Cluster]>,
    amp_target: Box<[F32Cluster]>,
    detune: Box<[F32Cluster]>,
}

impl OscillatorBank {
    fn new(oscillators: usize, random: &mut Random) -> Self {
        let clusters = oscillators / LANES;
        let phases: Vec<F32Cluster> = (0..clusters)
            .map(|_| F32Cluster(array::from_fn(|_| random.signed() * PI as f32)))
            .collect();
        let slice = |cluster: F32Cluster| vec![cluster; clusters].into_boxed_slice();
        Self {
            re: phases
                .iter()
                .map(|phase| F32Cluster(phase.0.map(f32::cos)))
                .collect(),
            im: phases
                .iter()
                .map(|phase| F32Cluster(phase.0.map(f32::sin)))
                .collect(),
            freq: slice(F32Cluster::splat(0.1)),
            amp: slice(F32Cluster::default()),
            freq_target: slice(F32Cluster::splat(0.1)),
            amp_target: slice(F32Cluster::default()),
            detune: slice(F32Cluster::default()),
        }
    }

    // A sample of every oscillator. Returns the sum of their output.
    #[inline]
    fn step(&mut self) -> f32 {
        let (smooth, one, two) = (
            F32Cluster::splat(SMOOTH),
            F32Cluster::splat(1.0),
            F32Cluster::splat(2.0),
        );
        let phasors = self.re.iter_mut().zip(self.im.iter_mut());
        let glides = self.freq.iter_mut().zip(self.amp.iter_mut());
        let targets = self.freq_target.iter().zip(self.amp_target.iter());
        let controls = targets.zip(self.detune.iter());
        let mut output = F32Cluster::default();
        for (((re, im), (freq, amp)), ((freq_target, amp_target), detune)) in
            phasors.zip(glides).zip(controls)
        {
            *freq = *freq + (*freq_target - *freq) * smooth;
            *amp = *amp + (*amp_target - *amp) * smooth;
            let omega = *freq + *detune;
            // A magic circle, pulled back to the unit circle: 2 / (1 + r²) is 1 on it, and keeps
            // every radius within it.
            let x = *re - omega * *im;
            let y = *im + omega * x;
            let pull = two / (one + x * x + y * y);
            (*re, *im) = (x * pull, y * pull);
            output = output + *amp * *im;
        }
        output.sum()
    }

    // An analyzer component: plays a tracker's peaks, at `ratio` to their frequency.
    fn play_peaks(&mut self, tracker: &PeakTracker, ratio: f32) {
        let peaks = (tracker.peak_f.as_chunks::<LANES>().0.iter())
            .zip(tracker.peak_v.as_chunks::<LANES>().0)
            .zip(tracker.peak_phi.as_chunks::<LANES>().0);
        let controls = self.freq_target.iter_mut().zip(self.amp_target.iter_mut());
        for ((freq, amp), (detune, ((f, v), phi))) in
            controls.zip(self.detune.iter_mut().zip(peaks))
        {
            *freq = F32Cluster(f.map(|f| (f * ratio).min(MAX_OMEGA)));
            *amp = F32Cluster(v.map(|v| ANALYZER_GAIN * v / (ANALYZER_GAIN * v + 1.0)));
            *detune = F32Cluster(phi.map(|phi| phi * DETUNE));
        }
    }
}

// xorshift64: the starting values of what the synth reads.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    // In [-1, 1).
    fn signed(&mut self) -> f32 {
        (self.next() >> 40) as f32 / (1 << 23) as f32 - 1.0
    }
}

// `N` values of `f`, put together on the heap: on the stack, the larger arrays would overflow it.
fn boxed<T, const N: usize>(f: impl FnMut(usize) -> T) -> Box<[T; N]> {
    let values: Box<[T]> = (0..N).map(f).collect();
    values.try_into().unwrap_or_else(|_| unreachable!())
}

// Deadlines a period apart, `n * num / den` ns after the start for the `n`th. A wake that runs past
// the next deadline starts the one after at once, and skips any deadline that passed before: as an
// audio device skips the callbacks that couldn't run, it never catches up in a burst.
struct Pacer {
    start: Instant,
    num: u64,
    den: u64,
    next: usize, // deadline
}

impl Pacer {
    fn new(num: u64, den: u64) -> Self {
        Self {
            start: Instant::now(),
            num,
            den,
            next: 0,
        }
    }

    // Deadlines of the measured time: from the warm-up's end until the measured time's.
    fn measured(&self, timing: Timing) -> Range<usize> {
        self.at(timing.warmup)..self.at(timing.warmup + timing.duration)
    }

    // The first deadline at least `seconds` after the start.
    fn at(&self, seconds: f64) -> usize {
        let nanos = (seconds * NANOS as f64).round() as u128;
        (nanos * u128::from(self.den)).div_ceil(u128::from(self.num)) as usize
    }

    // Spins until the next deadline, and returns it.
    fn wait(&mut self) -> usize {
        let elapsed = self.start.elapsed().as_nanos();
        let passed = (elapsed * u128::from(self.den) / u128::from(self.num)) as usize;
        self.next = self.next.max(passed);
        let deadline = self.start + Duration::from_nanos(self.next as u64 * self.num / self.den);
        while Instant::now() < deadline {
            hint::spin_loop();
        }
        self.next += 1;
        self.next - 1
    }
}

// The calling thread's cycles and instructions retired so far.
#[derive(Clone, Copy, Default)]
struct Counts {
    cycles: u64,
    instructions: u64,
}

// The kernel's counters of the calling thread. A system call, about 90 ns on an M4.
#[cfg(target_os = "macos")]
mod counters {
    use super::Counts;

    pub struct Counters;

    unsafe extern "C" {
        // In libsystem_kernel, missing from the SDK headers. Kind 1 fills the calling thread's
        // instructions, then its cycles, and returns 0. Needs no privileges.
        fn thread_selfcounts(kind: i32, buf: *mut u64, size: usize) -> i32;
    }

    impl Counters {
        // None on Macs that don't count per thread.
        pub fn open() -> Option<Self> {
            read().map(|_| Self)
        }

        pub fn read(&self) -> Counts {
            read().unwrap()
        }
    }

    fn read() -> Option<Counts> {
        let mut counts = [0u64; 2];
        // SAFETY: `counts` has room for the two counters kind 1 writes.
        let status = unsafe { thread_selfcounts(1, counts.as_mut_ptr(), size_of_val(&counts)) };
        (status == 0).then_some(Counts {
            instructions: counts[0],
            cycles: counts[1],
        })
    }
}

// A perf event group on the calling thread: cycles, which leads it, and instructions. User space
// alone, which `perf_event_paranoid` 2, the usual default, lets a process count. A system call to
// read.
#[cfg(target_os = "linux")]
mod counters {
    use super::Counts;
    use std::io;

    pub struct Counters {
        cycles: i32,
        instructions: i32,
    }

    impl Counters {
        // None where the kernel has no such counters, as in many VMs, or won't open them.
        pub fn open() -> Option<Self> {
            let cycles = open(0, -1)?; // PERF_COUNT_HW_CPU_CYCLES, leading
            let Some(instructions) = open(1, cycles) else {
                // SAFETY: `cycles` is open, and nothing else closes it.
                unsafe { libc::close(cycles) };
                return None;
            };
            Some(Self {
                cycles,
                instructions,
            })
        }

        pub fn read(&self) -> Counts {
            // The group's events, 2, then their counts, in the order they joined.
            let mut values = [0u64; 3];
            let size = size_of_val(&values);
            // SAFETY: `values` has room for `size` bytes.
            let read = unsafe { libc::read(self.cycles, values.as_mut_ptr().cast(), size) };
            assert_eq!(read, size as isize, "{}", io::Error::last_os_error());
            Counts {
                cycles: values[1],
                instructions: values[2],
            }
        }
    }

    impl Drop for Counters {
        fn drop(&mut self) {
            // SAFETY: both are open, and nothing else closes them.
            unsafe {
                libc::close(self.instructions);
                libc::close(self.cycles);
            }
        }
    }

    // `struct perf_event_attr` up to its first size, 64 B, which every kernel since takes.
    #[repr(C)]
    #[derive(Default)]
    struct Attr {
        kind: u32,
        size: u32,
        config: u64,
        sample_period: u64,
        sample_type: u64,
        read_format: u64,
        flags: u64,
        wakeup_events: u32,
        bp_type: u32,
        config1: u64,
    }

    const _: () = assert!(size_of::<Attr>() == 64);

    // A hardware event counting `config` on the calling thread, wherever it runs, in the group
    // `leader` leads, or leading one of its own if -1. Its file descriptor.
    fn open(config: u64, leader: i32) -> Option<i32> {
        let attr = Attr {
            kind: 0, // PERF_TYPE_HARDWARE
            size: size_of::<Attr>() as u32,
            config,
            read_format: 1 << 3,    // PERF_FORMAT_GROUP
            flags: 1 << 5 | 1 << 6, // exclude_kernel, exclude_hv; enabled
            ..Attr::default()
        };
        let (pid, cpu, flags) = (0, -1, 0); // the calling thread, any CPU
        // SAFETY: `attr` is a `perf_event_attr` of the size it says. The syscall reads each
        // argument as a long.
        let fd = unsafe {
            libc::syscall(
                libc::SYS_perf_event_open,
                &raw const attr,
                pid as libc::c_long,
                cpu as libc::c_long,
                leader as libc::c_long,
                flags as libc::c_long,
            )
        };
        (fd >= 0).then_some(fd as i32)
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
mod counters {
    use super::Counts;

    pub enum Counters {}

    impl Counters {
        pub fn open() -> Option<Self> {
            None
        }

        pub fn read(&self) -> Counts {
            match *self {}
        }
    }
}

// The process's page faults so far, soft and hard. None where they can't be read.
#[cfg(all(
    any(target_os = "macos", target_os = "linux"),
    target_pointer_width = "64"
))]
fn page_faults() -> Option<u64> {
    unsafe extern "C" {
        fn getrusage(who: i32, usage: *mut [i64; 18]) -> i32;
    }
    // `struct rusage` here: two `timeval`s of 16 B, then 14 longs, `ru_minflt` and `ru_majflt`
    // the 5th and the 6th.
    let mut usage = [0; 18];
    // SAFETY: `usage` is the size of a `struct rusage`. 0 is `RUSAGE_SELF`.
    let status = unsafe { getrusage(0, &mut usage) };
    (status == 0).then(|| (usage[8] + usage[9]) as u64)
}

#[cfg(not(all(
    any(target_os = "macos", target_os = "linux"),
    target_pointer_width = "64"
)))]
fn page_faults() -> Option<u64> {
    None
}

// The system allocator, counting each thread's calls, so the tables can show there are none while
// measuring.
struct Counting;

thread_local! {
    // Const, with nothing to drop: it allocates nothing, and lives as long as its thread.
    static ALLOCATOR_CALLS: Cell<u64> = const { Cell::new(0) };
}

fn count_call() {
    ALLOCATOR_CALLS.set(ALLOCATOR_CALLS.get() + 1);
}

// SAFETY: each call goes to the system allocator as it came.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_call();
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count_call();
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count_call();
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count_call();
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

// Whether the calling thread runs on an efficiency core. macOS has no affinity, and moves even a
// user-interactive thread to one now and then. Apple silicon numbers its efficiency cores first.
#[cfg(target_os = "macos")]
fn on_efficiency_core() -> bool {
    use std::ffi::{CStr, c_char, c_void};
    use std::ptr;
    use std::sync::OnceLock;
    unsafe extern "C" {
        fn pthread_cpu_number_np(cpu: *mut usize) -> i32;
        fn sysctlbyname(
            name: *const c_char,
            old: *mut c_void,
            old_len: *mut usize,
            new: *mut c_void,
            new_len: usize,
        ) -> i32;
    }
    let read = |name: &CStr| {
        let (mut value, mut len) = (0u32, size_of::<u32>());
        let old = (&raw mut value).cast();
        // SAFETY: `old` has room for the `len` bytes of the int that `name` is.
        let status = unsafe { sysctlbyname(name.as_ptr(), old, &mut len, ptr::null_mut(), 0) };
        (status == 0).then_some(value as usize)
    };
    // The CPUs of the second performance level, if there are two.
    static EFFICIENCY_CPUS: OnceLock<usize> = OnceLock::new();
    let cpus = *EFFICIENCY_CPUS.get_or_init(|| match read(c"hw.nperflevels") {
        Some(2) => read(c"hw.perflevel1.logicalcpu").unwrap_or(0),
        _ => 0,
    });
    let mut cpu = 0;
    // SAFETY: writes the CPU number to `cpu`.
    let status = unsafe { pthread_cpu_number_np(&mut cpu) };
    status == 0 && cpu < cpus
}

// Elsewhere the harness pins each thread to a CPU.
#[cfg(not(target_os = "macos"))]
fn on_efficiency_core() -> bool {
    false
}

// What a thread reads as a block or wake starts, and as it ends.
struct Mark {
    time: Instant,
    counts: Option<Counts>,
    allocator_calls: u64,
    efficiency_core: bool,
}

impl Mark {
    fn now(counters: Option<&Counters>) -> Self {
        Self {
            time: Instant::now(),
            counts: counters.map(Counters::read),
            allocator_calls: ALLOCATOR_CALLS.get(),
            efficiency_core: on_efficiency_core(),
        }
    }
}

// An empty vector with room for `n`, written through, so filling it faults no page in.
fn prefaulted<T: Clone + Default>(n: usize) -> Vec<T> {
    let mut values = Vec::with_capacity(n);
    values.resize(n, T::default());
    hint::black_box(&mut values);
    values.clear();
    values
}

// A thread's measured wakes, in order: µs, and counts where they're read. Then the allocator calls
// in them, and how many started or ended on an efficiency core.
struct Wakes {
    micros: Vec<f64>,
    counts: Vec<Counts>,
    allocator_calls: u64,
    on_efficiency_cores: usize,
}

impl Wakes {
    fn with_capacity(wakes: usize) -> Self {
        Self {
            micros: prefaulted(wakes),
            counts: prefaulted(wakes),
            allocator_calls: 0,
            on_efficiency_cores: 0,
        }
    }

    fn add(&mut self, before: &Mark, after: &Mark) {
        self.micros
            .push((after.time - before.time).as_secs_f64() * 1e6);
        if let (Some(before), Some(after)) = (before.counts, after.counts) {
            self.counts.push(Counts {
                cycles: after.cycles - before.cycles,
                instructions: after.instructions - before.instructions,
            });
        }
        self.allocator_calls += after.allocator_calls - before.allocator_calls;
        self.on_efficiency_cores += usize::from(before.efficiency_core || after.efficiency_core);
    }

    fn pool(&mut self, other: Self) {
        self.micros.extend(other.micros);
        self.counts.extend(other.counts);
        self.allocator_calls += other.allocator_calls;
        self.on_efficiency_cores += other.on_efficiency_cores;
    }

    fn summary(&self) -> Summary {
        let of = |count: fn(&Counts) -> f64| {
            let values: Vec<f64> = self.counts.iter().map(count).collect();
            percentiles(&values)
        };
        let counted = !self.counts.is_empty();
        Summary {
            micros: percentiles(&self.micros),
            counted: counted.then(|| Counted {
                cycles: of(|counts| counts.cycles as f64),
                instructions: of(|counts| counts.instructions as f64)[0],
                ipc: of(|counts| counts.instructions as f64 / counts.cycles.max(1) as f64)[0],
            }),
        }
    }
}

struct AudioRecord {
    blocks: Wakes,
    dropped: usize,           // frames that didn't fit
    late: usize,              // deadlines skipped
    page_faults: Option<u64>, // the process's, in the measured time
}

struct GuiRecord {
    wakes: Wakes,
    frames: Vec<usize>, // popped each wake
    late: usize,        // deadlines skipped
}

// A column's records, every round's pooled.
struct Records {
    audio: AudioRecord,
    gui: GuiRecord,
}

impl Records {
    fn pool(&mut self, other: Self) {
        self.audio.blocks.pool(other.audio.blocks);
        self.audio.dropped += other.audio.dropped;
        self.audio.late += other.audio.late;
        self.audio.page_faults = (self.audio.page_faults)
            .zip(other.audio.page_faults)
            .map(|(a, b)| a + b);
        self.gui.wakes.pool(other.gui.wakes);
        self.gui.frames.extend(other.gui.frames);
        self.gui.late += other.gui.late;
    }
}

// What a table shows of each percentile, per mille: 1000 is the max.
const PERCENTILES: [(&str, usize); 4] = [("p50", 500), ("p99", 990), ("p99.9", 999), ("max", 1000)];

// The nearest-rank percentiles of `values`: the smallest value that many per mille of them are
// at or below.
fn percentiles<T: Copy + PartialOrd>(values: &[T]) -> [T; PERCENTILES.len()] {
    assert!(!values.is_empty(), "nothing measured");
    let mut sorted = values.to_vec();
    sorted.sort_by(|a, b| a.partial_cmp(b).unwrap());
    PERCENTILES.map(|(_, per_mille)| sorted[(sorted.len() * per_mille).div_ceil(1000) - 1])
}

// Percentiles of a thread's wakes.
struct Summary {
    micros: [f64; PERCENTILES.len()],
    counted: Option<Counted>,
}

// Where the counters are read.
struct Counted {
    cycles: [f64; PERCENTILES.len()],
    instructions: f64, // p50
    ipc: f64,          // p50, of the wakes' own
}

// A table for each thread, a column for each of `records`, in `Column::ALL`'s order.
fn report(records: &[Records; COLUMNS]) {
    let each = |count: fn(&Records) -> usize| records.each_ref().map(count);

    let mut table = Comparison::new("AudioThread, per block", true);
    table.summaries(
        records
            .each_ref()
            .map(|records| records.audio.blocks.summary()),
    );
    table.counts(
        "over budget",
        each(|records| {
            let blocks = &records.audio.blocks.micros;
            blocks.iter().filter(|&&micros| micros > BUDGET_US).count()
        }),
    );
    table.counts("deadlines skipped", each(|records| records.audio.late));
    table.counts("frames dropped", each(|records| records.audio.dropped));
    table.counts(
        "allocator calls",
        each(|records| records.audio.blocks.allocator_calls as usize),
    );
    let faults = records.each_ref().map(|records| records.audio.page_faults);
    if faults.iter().all(Option::is_some) {
        table.counts("page faults", faults.map(|n| n.unwrap() as usize));
    }
    println!("{}", table.table);

    let mut table = Comparison::new("GuiThread, per wake", false);
    table.summaries(
        records
            .each_ref()
            .map(|records| records.gui.wakes.summary()),
    );
    table.counts(
        "frames per wake p50",
        each(|records| percentiles(&records.gui.frames)[0]),
    );
    table.counts("deadlines skipped", each(|records| records.gui.late));
    table.counts(
        "allocator calls",
        each(|records| records.gui.wakes.allocator_calls as usize),
    );
    println!("{}", table.table);

    let flagged: Vec<String> = Column::ALL
        .iter()
        .zip(records)
        .filter_map(|(column, records)| {
            let blocks = records.audio.blocks.on_efficiency_cores;
            let wakes = records.gui.wakes.on_efficiency_cores;
            (blocks + wakes > 0).then(|| format!("{column}: {blocks} blocks, {wakes} wakes"))
        })
        .collect();
    if !flagged.is_empty() {
        println!(
            "EFFICIENCY CORES DETECTED DURING RUN ({})",
            flagged.join("; ")
        );
    }
}

// A table with a row for each number: a column for each stream, then what each stream costs.
struct Comparison {
    table: Table,
    block: bool, // the AudioThread's: times as a % of a block's too, and costs as a % of no stream's
}

impl Comparison {
    fn new(title: &str, block: bool) -> Self {
        let mut table = Table::new();
        table.load_style(UTF8_FULL.with_solid_inner_borders());
        let mut header = vec![title.to_string()];
        header.extend(Column::ALL.map(|column| column.to_string()));
        header.extend(
            Column::ALL[1..]
                .iter()
                .map(|column| format!("{column} cost")),
        );
        table.set_header(header);
        for column in table.column_iter_mut().skip(1) {
            column.set_cell_alignment(CellAlignment::Right);
        }
        Self { table, block }
    }

    // A row: `label`, each column's number as `cell` writes it, then each stream's cost, its
    // number minus no stream's as `difference` writes it.
    fn row(
        &mut self,
        label: String,
        numbers: [f64; COLUMNS],
        cell: impl Fn(f64) -> String,
        difference: impl Fn(f64) -> String,
    ) {
        let off = numbers[0];
        let cost = |number: f64| match self.block {
            true => format!(
                "{}  {:+.1} %",
                difference(number - off),
                100.0 * (number / off - 1.0)
            ),
            false => difference(number - off),
        };
        let mut row = vec![label];
        row.extend(numbers.map(&cell));
        row.extend(numbers[1..].iter().map(|&number| cost(number)));
        self.table.add_row(row);
    }

    // The percentiles of time, then of cycles, instructions and IPC, where they're counted.
    fn summaries(&mut self, summaries: [Summary; COLUMNS]) {
        let block = self.block;
        let time = |micros: f64| match block {
            true => format!("{micros:.1} µs  {:.1} %", 100.0 * micros / BUDGET_US),
            false => format!("{micros:.1} µs"),
        };
        let micros = |d: f64| format!("{d:+.1} µs");
        for (p, (name, _)) in PERCENTILES.iter().enumerate() {
            let numbers = summaries.each_ref().map(|summary| summary.micros[p]);
            self.row(format!("time {name}"), numbers, time, micros);
        }
        let counted = summaries.each_ref().map(|summary| summary.counted.as_ref());
        if counted.iter().any(Option::is_none) {
            return;
        }
        let counted = counted.map(Option::unwrap);
        let mega = |n: f64| format!("{:.3} M", n / 1e6);
        let kilo = |d: f64| format!("{:+.1} k", d / 1e3);
        for (p, (name, _)) in PERCENTILES.iter().enumerate() {
            let numbers = counted.map(|counted| counted.cycles[p]);
            self.row(format!("cycles {name}"), numbers, mega, kilo);
        }
        let instructions = counted.map(|counted| counted.instructions);
        self.row("instructions p50".into(), instructions, mega, kilo);
        let ipc = counted.map(|counted| counted.ipc);
        let (cell, difference) = (|n: f64| format!("{n:.2}"), |d: f64| format!("{d:+.2}"));
        self.row("IPC p50".into(), ipc, cell, difference);
    }

    // A row of counts, no costs.
    fn counts(&mut self, label: &str, counts: [usize; COLUMNS]) {
        let mut row = vec![label.to_string()];
        row.extend(counts.map(|count| count.to_string()));
        self.table.add_row(row);
    }
}
