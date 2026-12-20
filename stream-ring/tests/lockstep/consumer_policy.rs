use std::any::TypeId;
use std::{hint, thread};

use stream_ring::lockstep::{
    Auto, Consumer, ConsumerPolicy, FlushAfter, FlushLagged, Memcpy, NtLoad, PrefetchNt, ReadChunk,
    StreamRing,
};
use stream_ring::nt;

use crate::model::{check_slices, model_with, skip_slices, write_segments};

// Code that names no consumer policy gets `Auto`, which reads as the consumer always has.
#[test]
fn default_consumer_policy_is_auto() {
    type Implicit = (
        StreamRing<f32, 1>,
        Consumer<f32, 1>,
        ReadChunk<'static, f32, 1>,
    );
    type Explicit = (
        StreamRing<f32, 1, Auto>,
        Consumer<f32, 1, Auto>,
        ReadChunk<'static, f32, 1, Auto>,
    );
    assert_eq!(TypeId::of::<Implicit>(), TypeId::of::<Explicit>());
    let (_, _): (_, Consumer<f32, 1, Auto>) = StreamRing::<f32, 1>::new(8);
}

// Each policy reads the same stream back through every read path.
#[test]
fn auto() {
    round_trip::<Auto>();
}

#[test]
fn memcpy() {
    round_trip::<Memcpy>();
}

#[test]
fn prefetch_nt() {
    round_trip::<PrefetchNt>();
}

#[test]
fn nt_load() {
    round_trip::<NtLoad>();
}

#[test]
fn flush_lagged() {
    round_trip::<FlushLagged>();
}

#[test]
fn flush_after() {
    round_trip::<FlushAfter>();
}

fn round_trip<C: ConsumerPolicy>() {
    copies_exactly::<C>();
    across_the_end::<C>();
    models::<C>();
    threads::<C>();
}

// A ring line, and four of them aligned as a ring's are.
const LINE: usize = nt::LINE_BYTES;
const _: () = assert!(LINE == 128);
#[repr(align(128))]
struct Lines([u8; 4 * LINE]);

// The policy's hooks on runs of a buffer laid out as a ring is, from every offset in a ring line,
// every length up to three lines: `copy` writes exactly the bytes asked for, and nothing around
// them, and `before_release` changes no byte.
fn copies_exactly<C: ConsumerPolicy>() {
    let mut src = Lines([0; 4 * LINE]);
    for (i, byte) in src.0.iter_mut().enumerate() {
        *byte = (i % 255 + 1) as u8; // never 0, the untouched value
    }
    let numbered = src.0;
    let base = src.0.as_ptr();
    for at in 0..LINE {
        for len in 0..=3 * LINE {
            for dst_at in [0, 3] {
                let mut dst = Lines([0; 4 * LINE]);
                // SAFETY: a run inside `src`, whose lines are aligned as a ring's, into `dst`.
                unsafe { C::copy(dst.0[dst_at..].as_mut_ptr(), base.add(at), len) };
                let case = format!("copy at {at}, len {len}, to {dst_at}");
                assert_eq!(dst.0[dst_at..][..len], src.0[at..][..len], "{case}");
                let (before, rest) = dst.0.split_at(dst_at);
                let around = before.iter().chain(&rest[len..]);
                assert!(around.into_iter().all(|&b| b == 0), "{case}");
            }
            // SAFETY: as above.
            unsafe { C::before_release(base.add(at), len) };
            assert_eq!(src.0, numbered, "release at {at}, len {len}");
        }
    }
}

// The model's random pushes, pops, slices and chunk commits, with elements that tile lines and
// elements that straddle them and the ring's end. 64-byte and 56-byte elements make slices of
// many lines, longer than `FlushLagged` trails by.
fn models<C: ConsumerPolicy>() {
    const STEPS: usize = 20_000;
    model_with::<1, 64, C>(STEPS, check_slices, Some(write_segments::<1>));
    model_with::<3, 64, C>(STEPS, skip_slices, None);
    model_with::<14, 64, C>(STEPS, skip_slices, None);
    model_with::<16, 64, C>(STEPS, check_slices, Some(write_segments::<16>));
    model_with::<31, 2, C>(STEPS, skip_slices, None);
    model_with::<32, 1, C>(STEPS, check_slices, Some(write_segments::<32>));
}

// Rounds of a push of 1 to 63 elements into a ring of 64, read back through one path each, in
// turn: every read starts where the last ended, inside a line, and many cross the ring's end.
fn across_the_end<C: ConsumerPolicy>() {
    let (mut producer, mut consumer) = StreamRing::<u32, 2, C>::new(64);
    assert_eq!(consumer.capacity(), 64);
    let mut next = 0;
    for round in 0..300 {
        let n = 1 + (round * 37) % 63;
        let a: Vec<u32> = (next..next + n as u32).collect();
        let b: Vec<u32> = a.iter().map(|x| !x).collect();
        assert!(producer.push_entire_slice(&[&a, &b]));
        producer.flush();
        next += n as u32;
        let case = format!("round {round}, {n} elements");
        match round % 4 {
            0 => {
                let (mut x, mut y) = (vec![0; n], vec![0; n]);
                assert!(consumer.pop_entire_slice(&mut [&mut x, &mut y]), "{case}");
                assert_eq!([&x, &y], [&a, &b], "{case}");
            }
            1 => {
                // Into a buffer longer than what's there.
                let (mut x, mut y) = (vec![0; n + 5], vec![0; n + 5]);
                assert_eq!(
                    consumer.pop_partial_slice(&mut [&mut x, &mut y]),
                    n,
                    "{case}"
                );
                assert_eq!([&x[..n], &y[..n]], [&a, &b], "{case}");
            }
            2 => {
                let chunk = consumer.read_chunk(n).unwrap();
                for (channel, expected) in [&a, &b].into_iter().enumerate() {
                    let (first, second) = chunk.as_slices(channel);
                    assert_eq!([first, second].concat(), *expected, "{case}");
                }
                // A commit that stops inside a line, then the rest.
                chunk.commit(n / 3);
                consumer.read_chunk(n - n / 3).unwrap().commit_all();
            }
            _ => {
                for (x, y) in a.iter().zip(&b) {
                    assert_eq!(consumer.pop(), Some([*x, *y]), "{case}");
                }
            }
        }
        assert!(consumer.is_empty(), "{case}");
    }
}

// A producer thread pushing slices of 1 to 23 elements, flushing every 8th push to leave a line
// partly visible, while the consumer reads through each path in turn: its reads and flushes end
// right at `head`, which the producer keeps moving.
fn threads<C: ConsumerPolicy>() {
    const COUNT: usize = 200_000;
    let (mut producer, mut consumer) = StreamRing::<u32, 2, C>::new(64);

    let writer = thread::spawn(move || {
        let data: Vec<u32> = (0..COUNT as u32).collect();
        let inverted: Vec<u32> = data.iter().map(|x| !x).collect();
        let (mut sent, mut pushes) = (0, 0);
        while sent < COUNT {
            let end = (sent + 1 + pushes % 23).min(COUNT);
            sent += producer.push_partial_slice(&[&data[sent..end], &inverted[sent..end]]);
            pushes += 1;
            if pushes % 8 == 0 {
                producer.flush();
            }
        }
        producer.flush();
    });

    let check = |at: usize, x: &[u32], y: &[u32]| {
        for (i, (x, y)) in x.iter().zip(y).enumerate() {
            assert_eq!([*x, *y], [(at + i) as u32, !((at + i) as u32)]);
        }
    };
    let (mut received, mut reads) = (0, 0);
    while received < COUNT {
        let popped = match reads % 3 {
            0 => {
                let (mut x, mut y) = ([0; 19], [0; 19]);
                let n = consumer.pop_partial_slice(&mut [&mut x, &mut y]);
                check(received, &x[..n], &y[..n]);
                n
            }
            1 => {
                let slots = consumer.slots();
                let chunk = consumer.read_chunk(slots).unwrap();
                let (x, y) = (chunk.as_slices(0), chunk.as_slices(1));
                check(received, &[x.0, x.1].concat(), &[y.0, y.1].concat());
                // Leaves a third for the next read.
                let n = chunk.len() - chunk.len() / 3;
                chunk.commit(n);
                n
            }
            _ => match consumer.pop() {
                Some([x, y]) => {
                    check(received, &[x], &[y]);
                    1
                }
                None => 0,
            },
        };
        if popped == 0 {
            hint::spin_loop();
        }
        received += popped;
        reads += 1;
    }
    writer.join().unwrap();
}
