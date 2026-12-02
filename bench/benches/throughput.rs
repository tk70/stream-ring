use std::array;
use std::hint;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;
use stream_ring::fixed::{Consumer, Producer, StreamRing};

const CAPACITY: usize = 1 << 14;
const COUNT: usize = 1 << 24;
const SLICE: usize = 1024;
const ROUNDS: usize = 10;

fn main() {
    let data = fixture();
    let sum = checksum(&data);
    let each = |p| push_each(p, &data);
    let slices = |p| push_slices(p, &data);
    let pop = |c| pop_each(c, sum);
    let chunks = |c| read_chunks(c, sum);

    let mut push_pop = Vec::new();
    let mut push_read_chunk = Vec::new();
    let mut slice_pop = Vec::new();
    let mut slice_read_chunk = Vec::new();
    for _ in 0..ROUNDS {
        push_pop.push(round(each, pop));
        push_read_chunk.push(round(each, chunks));
        slice_pop.push(round(slices, pop));
        slice_read_chunk.push(round(slices, chunks));
    }

    report("push / pop", push_pop);
    report("push / read_chunk", push_read_chunk);
    report("push_entire_slice / pop", slice_pop);
    report("push_entire_slice / read_chunk", slice_read_chunk);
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

fn checksum(data: &[Vec<u32>; 2]) -> u32 {
    data.iter().flatten().fold(0, |sum, &v| sum.wrapping_add(v))
}

fn push_each(mut producer: Producer<u32, 2>, data: &[Vec<u32>; 2]) {
    for (&a, &b) in data[0].iter().zip(&data[1]) {
        while !producer.push([a, b]) {
            hint::spin_loop();
        }
    }
    producer.flush();
}

fn push_slices(mut producer: Producer<u32, 2>, data: &[Vec<u32>; 2]) {
    for (a, b) in data[0].chunks(SLICE).zip(data[1].chunks(SLICE)) {
        while !producer.push_entire_slice(&[a, b]) {
            hint::spin_loop();
        }
    }
    producer.flush();
}

fn pop_each(mut consumer: Consumer<u32, 2>, expected: u32) {
    let mut sum = 0u32;
    let mut received = 0;
    while received < COUNT {
        match consumer.pop() {
            Some([a, b]) => {
                sum = sum.wrapping_add(a).wrapping_add(b);
                received += 1;
            }
            None => hint::spin_loop(),
        }
    }
    assert_eq!(sum, expected);
}

fn read_chunks(mut consumer: Consumer<u32, 2>, expected: u32) {
    let mut sum = 0u32;
    let mut received = 0;
    while received < COUNT {
        let chunk = consumer.read_chunk(consumer.slots()).unwrap();
        if chunk.is_empty() {
            hint::spin_loop();
            continue;
        }
        for channel in 0..2 {
            let (first, second) = chunk.as_slices(channel);
            for slice in [first, second] {
                for &v in slice {
                    sum = sum.wrapping_add(v);
                }
            }
        }
        received += chunk.len();
        chunk.commit_all();
    }
    assert_eq!(sum, expected);
}

fn report(name: &str, seconds: Vec<f64>) {
    let gb = (COUNT * 2 * size_of::<u32>()) as f64 / 1e9;
    let mut rates: Vec<f64> = seconds.iter().map(|s| gb / s).collect();
    rates.sort_by(f64::total_cmp);
    let (median, best) = (rates[ROUNDS / 2], rates[ROUNDS - 1]);
    println!("{name:<32} {median:>6.2} GB/s (best {best:.2})");
}

// Seconds from the producer's first push to the consumer's last read.
fn round(
    produce: impl FnOnce(Producer<u32, 2>) + Send,
    consume: impl FnOnce(Consumer<u32, 2>) + Send,
) -> f64 {
    let (producer, consumer) = StreamRing::new(CAPACITY);
    let start = &Barrier::new(2);
    thread::scope(|s| {
        let producer = s.spawn(move || {
            performance_cores();
            start.wait();
            let begin = Instant::now();
            produce(producer);
            begin
        });
        let consumer = s.spawn(move || {
            performance_cores();
            start.wait();
            consume(consumer);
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
