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

// `thread_channels_released` with every channel's elements written in three segments, a write of
// 1 to 20, 30 or 31 elements by channel, the length changing every write.
#[test]
fn thread_writes_released() {
    const ROUNDS: u32 = 100_000;
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64, 200, 40]);
    // Of the write after `sent` elements of `channel`. At most 31, so a write never waits on the
    // staged rest of a line: channel 2's ring takes 64.
    let len = |channel: usize, sent: u32| {
        1 + (sent.wrapping_mul(2_654_435_761) >> 27) as usize % (20 + 10 * channel).min(31)
    };

    let writer = thread::spawn(move || {
        let mut sent = [0; 3];
        for _ in 0..ROUNDS {
            for (channel, sent) in sent.iter_mut().enumerate() {
                let n = len(channel, *sent);
                let start = *sent;
                // Cut at a third and two thirds, segments of `append_with` and `append_map`.
                let tail: Vec<u32> = (start + (2 * n / 3) as u32..start + n as u32)
                    .map(|i| nth(channel, i))
                    .collect();
                while !producer.write(channel, n, |w| {
                    w.append_with(n / 3, |i| nth(channel, start + i as u32));
                    w.append_with(2 * n / 3 - n / 3, |i| {
                        nth(channel, start + (n / 3 + i) as u32)
                    });
                    w.append_map(&tail, |&value| value);
                    assert_eq!(w.left(), 0);
                }) {
                    producer.release();
                    hint::spin_loop();
                }
                *sent += n as u32;
            }
            producer.release();
        }
        sent
    });

    // What the writer sends, from the same lengths.
    let mut total = [0u32; 3];
    for _ in 0..ROUNDS {
        for (channel, total) in total.iter_mut().enumerate() {
            *total += len(channel, *total) as u32;
        }
    }

    let mut received = [0; 3];
    let mut output = [0; 7];
    while received != total {
        for (channel, received) in received.iter_mut().enumerate() {
            let n = consumer.pop_partial_slice(channel, &mut output);
            for (i, value) in output[..n].iter().enumerate() {
                assert_eq!(*value, nth(channel, *received + i as u32));
            }
            *received += n as u32;
        }
        consumer.release();
    }
    assert_eq!(writer.join().unwrap(), total);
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

// 216 bytes with no padding: fields of several sizes, in elements that straddle lines and the ring
// end.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
struct Packet {
    id: u64,
    samples: [u16; 100],
    sum: u32,
    kind: u32,
}

const _: () = assert!(size_of::<Packet>() == 216);

impl Packet {
    fn nth(n: u32) -> Self {
        Self {
            id: u64::from(n) << 32 | u64::from(!n),
            samples: std::array::from_fn(|i| (n as usize * 31 + i) as u16),
            sum: n.wrapping_mul(2_654_435_761),
            kind: n % 7,
        }
    }
}

// A release can leave the head inside a packet. The consumer must not read it until the rest
// arrives.
#[test]
fn thread_packets_larger_than_a_line() {
    const COUNT: u32 = 100_000;
    let (mut producer, mut consumer) = StreamRing::<Packet>::new(&[4]);

    let writer = thread::spawn(move || {
        for n in 0..COUNT {
            while !producer.push(0, Packet::nth(n)) {
                hint::spin_loop();
            }
            if n % 3 == 0 {
                producer.release();
            }
        }
        // Dropping flushes the staged rest.
    });

    for n in 0..COUNT {
        let packet = loop {
            match consumer.pop(0) {
                Some(packet) => break packet,
                None => hint::spin_loop(),
            }
        };
        assert_eq!(packet, Packet::nth(n));
        consumer.release();
    }
    writer.join().unwrap();
}
