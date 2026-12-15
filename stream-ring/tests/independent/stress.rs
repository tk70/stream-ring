use std::{hint, thread};

use stream_ring::independent::StreamRing;

// Value `i` of channel `channel`.
fn nth(channel: usize, i: u32) -> u32 {
    (channel as u32) << 28 | i
}

// Channels at different rates, the producer publishing with `release` only, as an audio thread
// would. Room for a push never depends on a flush: rings are at least two lines, pushes small.
#[test]
fn thread_channels_released() {
    const ROUNDS: u32 = 200_000;
    const RATES: [u32; 3] = [1, 5, 3]; // elements per round
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64, 200, 40]);

    let writer = thread::spawn(move || {
        let mut sent = [0; 3];
        for _ in 0..ROUNDS {
            for (channel, rate) in RATES.into_iter().enumerate() {
                let input: Vec<u32> = (sent[channel]..sent[channel] + rate)
                    .map(|i| nth(channel, i))
                    .collect();
                loop {
                    let pushed = match input[..] {
                        [value] => producer.push(channel, value),
                        _ => producer.push_entire_slice(channel, &input),
                    };
                    if pushed {
                        break;
                    }
                    // The consumer frees only what it was given.
                    producer.release();
                    hint::spin_loop();
                }
                sent[channel] += rate;
            }
            producer.release();
        }
        // Dropping flushes the staged rest.
    });

    let mut received = [0; 3];
    let mut output = [0; 7];
    while received != RATES.map(|rate| rate * ROUNDS) {
        for (channel, received) in received.iter_mut().enumerate() {
            // Channel 1 is read in place, the others copied out.
            let n = if channel == 1 {
                let available = consumer.slots(channel).min(11);
                let chunk = consumer.read_chunk(channel, available).unwrap();
                let (first, second) = chunk.as_slices();
                for (i, value) in first.iter().chain(second).enumerate() {
                    assert_eq!(*value, nth(channel, *received + i as u32));
                }
                chunk.commit_all();
                available
            } else {
                let n = consumer.pop_partial_slice(channel, &mut output);
                for (i, value) in output[..n].iter().enumerate() {
                    assert_eq!(*value, nth(channel, *received + i as u32));
                }
                n
            };
            *received += n as u32;
        }
        consumer.release();
    }
    writer.join().unwrap();
}

// 12 bytes, so elements straddle lines and the ring end.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct OddSizedType(u32, u32, u32);

impl OddSizedType {
    fn nth(n: u32) -> Self {
        Self(3 * n, 3 * n + 1, 3 * n + 2)
    }
}

// Pushes of 1 to 40 elements, some spanning several lines, flushed when they don't fit, which
// leaves lines partly visible. Room for the largest push needs the staged bytes gone.
#[test]
fn thread_odd_sized_elements_flushed() {
    const COUNT: u32 = 300_000;
    let (mut producer, mut consumer) = StreamRing::<OddSizedType>::new(&[40, 11]);

    let writer = thread::spawn(move || {
        let data: Vec<OddSizedType> = (0..COUNT).map(OddSizedType::nth).collect();
        let (mut sent, mut pushes) = ([0; 2], 0);
        while sent != [data.len(); 2] {
            let channel = pushes % 2;
            let max = [40, 9][channel];
            let start = sent[channel];
            let end = (start + 1 + pushes % max).min(data.len());
            if producer.push_entire_slice(channel, &data[start..end]) {
                sent[channel] = end;
                pushes += 1;
                if pushes.is_multiple_of(5) {
                    producer.release();
                }
            } else {
                producer.flush();
                hint::spin_loop();
            }
        }
        producer.flush();
    });

    let mut output = [OddSizedType::default(); 9];
    let mut received = [0; 2];
    while received != [COUNT; 2] {
        for (channel, received) in received.iter_mut().enumerate() {
            let n = consumer.pop_partial_slice(channel, &mut output);
            for (i, value) in output[..n].iter().enumerate() {
                assert_eq!(*value, OddSizedType::nth(*received + i as u32));
            }
            *received += n as u32;
        }
        consumer.release();
    }
    writer.join().unwrap();
}
