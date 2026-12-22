use std::{array, hint, thread};

use stream_ring::lockstep::StreamRing;

#[test]
fn line_sized_elements() {
    let (mut producer, mut consumer) = StreamRing::<[u64; 16], 1>::new(4);
    assert_eq!(producer.capacity(), 4);

    // Every element fills a line, so nothing is ever staged: a release publishes every push.
    assert!(producer.push([[1; 16]]));
    assert_eq!(consumer.slots(), 0);
    producer.release();
    assert_eq!(consumer.slots(), 1);
    assert!(producer.push_entire_slice(&[&[[2; 16], [3; 16], [4; 16]]]));
    assert!(producer.is_full());
    producer.release();

    assert_eq!(consumer.pop(), Some([[1; 16]]));
    assert_eq!(consumer.pop(), Some([[2; 16]]));
    assert!(producer.push_entire_slice(&[&[[5; 16], [6; 16]]]));
    producer.release();

    let chunk = consumer.read_chunk(4).unwrap();
    let (first, second) = chunk.as_slices(0);
    assert_eq!(first, [[3; 16], [4; 16]]);
    assert_eq!(second, [[5; 16], [6; 16]]);
}

// Any power-of-two size sits at multiples of itself, so its chunks are read in place.
#[test]
fn elements_larger_than_a_line() {
    let (mut producer, mut consumer) = StreamRing::<[u64; 32], 2>::new(4);
    assert_eq!(producer.capacity(), 4);
    let pair = |i: u64| [[i; 32], [10 * i; 32]];

    // Whole lines each, so nothing is ever staged: a release publishes every push.
    assert!(producer.push(pair(1)));
    assert_eq!(consumer.slots(), 0);
    producer.release();
    assert_eq!(consumer.slots(), 1);
    for i in 2..=4 {
        assert!(producer.push(pair(i)));
    }
    assert!(!producer.push(pair(5)));
    assert_eq!(consumer.pop(), Some(pair(1)));
    assert_eq!(consumer.pop(), Some(pair(2)));
    assert!(producer.push(pair(5)));
    producer.release();

    let chunk = consumer.read_chunk(3).unwrap();
    let (first, second) = chunk.as_slices(1);
    assert_eq!(first, [[30; 32], [40; 32]]);
    assert_eq!(second, [[50; 32]]);
}

// A ring takes one element at least, however large.
#[test]
fn smallest_ring_holds_an_element() {
    assert_eq!(StreamRing::<[u8; 300], 1>::new(0).0.capacity(), 1);
    assert_eq!(StreamRing::<[u8; 512], 1>::new(0).0.capacity(), 1);
}

#[test]
fn byte_elements() {
    let (mut producer, mut consumer) = StreamRing::<u8, 1>::new(128);
    let input: Vec<u8> = (0..128).collect();

    assert!(producer.push_entire_slice(&[&input[..127]]));
    producer.release();
    assert_eq!(consumer.slots(), 0);
    assert!(producer.push([127]));
    producer.release();
    assert_eq!(consumer.slots(), 128);

    let mut output = [0; 128];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert_eq!(output, input[..]);
}

#[test]
fn odd_sized_elements() {
    #[derive(Clone, Copy, Default, PartialEq, Debug)]
    struct Sample {
        id: u64,
        time: f64,
        position: [f32; 3],
        velocity: [f32; 3],
        temperature: f32,
        count: u32,
        channel: u16,
        valid: bool,
    }
    assert_eq!(size_of::<Sample>(), 56);

    let samples: Vec<Sample> = (0..21u16)
        .map(|i| Sample {
            id: 1000 + u64::from(i),
            time: f64::from(i) / 48_000.0,
            position: [f32::from(i), -1.5, 0.25],
            velocity: [0.0, f32::from(i) * 2.0, 9.81],
            temperature: 21.5 + f32::from(i),
            count: u32::from(i) * 7,
            channel: i % 4,
            valid: i % 3 != 0,
        })
        .collect();

    // 10 samples need 560 bytes. The ring rounds that up to 1024 bytes, which hold 18 samples.
    let (mut producer, mut consumer) = StreamRing::<Sample, 1>::new(10);
    assert_eq!(producer.capacity(), 18);

    // 3 samples take 168 bytes. The first 128-byte line is in the ring: 2 whole samples, and the
    // front of the third, which waits for its staged rest.
    assert!(producer.push_entire_slice(&[&samples[..3]]));
    producer.release();
    assert_eq!(consumer.slots(), 2);
    producer.flush();
    assert_eq!(consumer.slots(), 3);
    for sample in &samples[..3] {
        assert_eq!(consumer.pop(), Some([*sample]));
    }

    // Sample 18 starts at ring byte 1008 and continues at the ring start.
    assert!(producer.push_entire_slice(&[&samples[3..]]));
    assert!(producer.is_full());
    producer.flush();
    let mut output = [Sample::default(); 18];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert_eq!(output, samples[3..]);
}

#[test]
fn partial_visibility() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(64);
    let input: Vec<u32> = (0..64).collect();

    assert!(producer.push_entire_slice(&[&input[0..5]]));
    assert_eq!(consumer.slots(), 0);
    producer.flush();
    assert_eq!(consumer.slots(), 5);

    // The flushed line is partly visible, so the rest of it goes to the ring as it is pushed, and
    // a release publishes it.
    assert!(producer.push_entire_slice(&[&input[5..7]]));
    producer.release();
    assert_eq!(consumer.slots(), 7);

    // Up to the line end goes to the ring, and a release publishes it. The rest is staged.
    assert!(producer.push_entire_slice(&[&input[7..40]]));
    producer.release();
    assert_eq!(consumer.slots(), 32);
    producer.flush();
    assert_eq!(consumer.slots(), 40);

    let mut output = [0; 40];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert_eq!(output, input[..40]);
}

// `push` of a power-of-two element takes its own path, so this repeats `partial_visibility` with it.
#[test]
fn partial_visibility_single_push_po2() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(64);

    for i in 0..5 {
        assert!(producer.push([i]));
    }
    assert_eq!(consumer.slots(), 0);
    producer.flush();
    assert_eq!(consumer.slots(), 5);

    // The flushed line is partly visible, so each element is published as it is pushed, up to
    // the line end.
    for i in 5..32 {
        assert!(producer.push([i]));
        producer.release();
        assert_eq!(consumer.slots(), i as usize + 1);
    }

    // Line aligned again, so the next elements are staged until they fill the line.
    for i in 32..63 {
        assert!(producer.push([i]));
        producer.release();
    }
    assert_eq!(consumer.slots(), 32);
    assert!(producer.push([63]));
    producer.release();
    assert_eq!(consumer.slots(), 64);
    assert!(producer.is_full());

    let mut output = [0; 64];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert!(output.iter().copied().eq(0..64));
}

#[test]
fn flush_without_staged_elements() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(64);
    producer.flush();
    assert_eq!(consumer.slots(), 0);

    assert!(producer.push_entire_slice(&[&[0; 32]]));
    producer.flush();
    producer.flush();
    assert_eq!(consumer.slots(), 32);

    // Line aligned again, so the next element is staged.
    assert!(producer.push([0]));
    assert_eq!(consumer.slots(), 32);
}

#[test]
fn staged_elements_take_room() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(32);
    assert!(producer.push_entire_slice(&[&[0; 20]]));
    assert_eq!((producer.slots(), consumer.slots()), (12, 0));

    // Too large to fit next to the staged elements: the push fails and publishes them.
    assert!(!producer.push_entire_slice(&[&[0; 32]]));
    assert_eq!((producer.slots(), consumer.slots()), (12, 20));

    // The push finishes the flushed line in the ring, which a release publishes, and stages the
    // rest.
    consumer.read_chunk(20).unwrap().commit_all();
    assert!(producer.push_entire_slice(&[&[0; 32]]));
    producer.release();
    assert_eq!((producer.slots(), consumer.slots()), (0, 12));
}

// A push that fails while the consumer can free the room by popping what it sees leaves the staged
// elements staged: flushing on every failure would publish a full ring element by element.
#[test]
fn single_push_into_full_ring_leaves_staged_elements_po2() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(64);

    for i in 0..32 {
        assert!(producer.push([i]));
    }
    producer.release();
    consumer.read_chunk(4).unwrap().commit_all();

    // 32..64 fill the second line, which is released. 64..68 are staged for the ring start.
    for i in 32..68 {
        assert!(producer.push([i]));
    }
    producer.release();
    assert_eq!((producer.slots(), consumer.slots()), (0, 60));

    // No room, but the consumer can make it.
    assert!(!producer.push([68]));
    assert_eq!((producer.slots(), consumer.slots()), (0, 60));

    consumer.read_chunk(1).unwrap().commit_all();
    assert!(producer.push([68]));
    producer.flush();
    let mut output = [0; 64];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert!(output.iter().copied().eq(5..69));
}

// `staged_elements_take_room` with `push`, whose power-of-two path checks the room on its own.
// Nothing is released, and the line the pushes wrote takes the whole ring.
#[test]
fn single_push_publishes_what_blocks_it_po2() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(32);
    for i in 0..32 {
        assert!(producer.push([i]));
    }
    assert_eq!((producer.slots(), consumer.slots()), (0, 0));

    // No room, and none the consumer could make: the push fails and publishes the line.
    assert!(!producer.push([32]));
    assert_eq!((producer.slots(), consumer.slots()), (0, 32));

    let mut output = [0; 32];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert!(output.iter().copied().eq(0..32));
    assert!(producer.push([32]));
}

// A failed push releases what is in the ring, and leaves the staged elements staged when the
// consumer doesn't need them to free the room.
#[test]
fn failed_push_releases_what_is_in_the_ring() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(64);
    assert!(producer.push_entire_slice(&[&(0..32).collect::<Vec<_>>()]));
    assert!(producer.push_entire_slice(&[&(32..52).collect::<Vec<_>>()]));
    assert_eq!((producer.slots(), consumer.slots()), (12, 0));

    assert!(!producer.push_entire_slice(&[&[52; 13]]));
    assert_eq!((producer.slots(), consumer.slots()), (12, 32));

    let mut output = [0; 32];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert!(output.iter().copied().eq(0..32));
    assert!(producer.push_entire_slice(&[&[52; 13]]));
}

// The same with one push partly in the ring: the consumer can free the room with its first line, so
// the rest of it stays staged.
#[test]
fn failed_push_releases_the_front_of_a_push() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(64);
    assert!(producer.push_entire_slice(&[&(0..52).collect::<Vec<_>>()]));
    assert_eq!((producer.slots(), consumer.slots()), (12, 0));

    assert!(!producer.push_entire_slice(&[&[52; 13]]));
    assert_eq!((producer.slots(), consumer.slots()), (12, 32));
}

// A failed push flushes when the consumer couldn't free the room with what a release gives it. The
// 12-byte element that crosses the line end counts with the staged ones: the consumer pops 10 of the
// 15, which leaves room for 16 of the ring's 21, not for 17.
#[test]
fn failed_push_flushes_when_a_split_element_takes_its_room() {
    for (wanted, seen) in [(16, 10), (17, 15)] {
        let (mut producer, mut consumer) = StreamRing::<[u32; 3], 1>::new(21);
        assert_eq!(producer.capacity(), 21);
        assert!(producer.push_entire_slice(&[&[[7; 3]; 15]]));
        producer.release();
        assert_eq!((producer.slots(), consumer.slots()), (6, 10));

        assert!(!producer.push_entire_slice(&[&vec![[8; 3]; wanted]]));
        assert_eq!((producer.slots(), consumer.slots()), (6, seen));

        consumer.read_chunk(seen).unwrap().commit_all();
        assert!(producer.push_entire_slice(&[&vec![[8; 3]; wanted]]));
    }
}

#[test]
fn partial_push_completes_staged_line() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(32);
    assert!(producer.push_entire_slice(&[&[0; 20]]));
    assert_eq!(producer.push_partial_slice(&[&[0; 32]]), 12);
    producer.release();
    assert_eq!((producer.slots(), consumer.slots()), (0, 32));
}

#[test]
fn partial_push_publishes_staged_elements_when_nothing_fits() {
    // 10 elements take 120 bytes of the 128-byte ring, all of them staged.
    let (mut producer, mut consumer) = StreamRing::<[u32; 3], 1>::new(10);
    assert_eq!(producer.push_partial_slice(&[&[[0; 3]; 10]]), 10);
    assert_eq!((producer.slots(), consumer.slots()), (0, 0));

    // Nothing fits, so it publishes them as a failed push does.
    assert_eq!(producer.push_partial_slice(&[&[[0; 3]]]), 0);
    assert_eq!((producer.slots(), consumer.slots()), (0, 10));
}

// The producer keeps the tail it last loaded, and loads it again when a push doesn't fit in the
// room that one leaves.
#[test]
fn producer_reloads_tail_when_needed() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(64);
    assert!(producer.push_entire_slice(&[&[0; 64]]));
    assert!(!producer.push([1]));
    consumer.read_chunk(64).unwrap().commit_all();

    // Nothing loaded the tail since: the pushes have to.
    assert!(producer.push([1]));
    assert!(producer.push_entire_slice(&[&[2; 63]]));
    assert!(producer.is_full());
    producer.release();
    consumer.read_chunk(1).unwrap().commit_all();
    assert!(producer.push([3]));
    producer.flush();

    let mut output = [0; 64];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert_eq!(output[..63], [2; 63]);
    assert_eq!(output[63], 3);
}

#[test]
fn push_larger_than_capacity() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(32);
    assert!(producer.push([7]));
    assert!(!producer.push_entire_slice(&[&[0; 33]]));
    assert_eq!(consumer.slots(), 1);
}

#[test]
fn drop_flushes() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(32);
    assert!(producer.push_entire_slice(&[&[1, 2, 3]]));
    drop(producer);
    assert!(consumer.is_abandoned());

    let mut output = [0; 3];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert_eq!(output, [1, 2, 3]);
}

#[test]
fn drain_after_abandoned() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(32);
    let writer = thread::spawn(move || {
        // Dropped with these still staged.
        assert!(producer.push_entire_slice(&[&[1, 2, 3]]));
    });

    let mut output = Vec::new();
    loop {
        // Checked before popping: once abandoned, everything the producer pushed is published.
        let abandoned = consumer.is_abandoned();
        match consumer.pop() {
            Some([value]) => output.push(value),
            None if abandoned => break,
            None => hint::spin_loop(),
        }
    }
    assert_eq!(output, [1, 2, 3]);
    writer.join().unwrap();
}

#[test]
fn empty_slices() {
    let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(32);
    assert!(producer.push_entire_slice(&[&[], &[]]));
    assert_eq!(producer.push_partial_slice(&[&[], &[]]), 0);
    assert!(consumer.pop_entire_slice(&mut [&mut [], &mut []]));
    assert_eq!(consumer.pop_partial_slice(&mut [&mut [], &mut []]), 0);
    assert_eq!((producer.slots(), consumer.slots()), (32, 0));
}

// Element `i` of a stream whose bytes depend on their place in it, so one lost, repeated or moved
// shows.
fn nth_bytes<const K: usize>(i: usize) -> [u8; K] {
    array::from_fn(|byte| ((i * K + byte) % 251) as u8)
}

// Odd sizes in bytes: elements start at any offset in a line, span several, and straddle the ring
// end anywhere. The second channel runs a few elements ahead of the first.
#[test]
fn irregular_elements_larger_than_a_line() {
    fn check<const K: usize>(capacity: usize) {
        let (mut producer, mut consumer) = StreamRing::<[u8; K], 2>::new(capacity);
        let capacity = producer.capacity();
        let mut output = [vec![[0; K]; capacity], vec![[0; K]; capacity]];
        let (mut sent, mut received) = (0, 0);
        for round in 0..1000 {
            let len = 1 + round % capacity;
            let input: [Vec<[u8; K]>; 2] =
                [0, 7].map(|ahead| (sent..sent + len).map(|i| nth_bytes(i + ahead)).collect());
            let mut push = || match len {
                1 => producer.push([input[0][0], input[1][0]]),
                _ => producer.push_entire_slice(&[&input[0], &input[1]]),
            };
            if !push() {
                let [a, b] = &mut output;
                let n = consumer.pop_partial_slice(&mut [a, b]);
                for (a, b) in a[..n].iter().zip(&b[..n]) {
                    assert_eq!([*a, *b], [nth_bytes(received), nth_bytes(received + 7)]);
                    received += 1;
                }
                assert!(push(), "{K} bytes, {len} after {sent}, {received} popped");
            }
            sent += len;
            match round % 11 {
                0 => producer.flush(),
                3 | 6 => producer.release(),
                _ => {}
            }
            if round % 4 == 0
                && let Some(value) = consumer.pop()
            {
                assert_eq!(value, [nth_bytes(received), nth_bytes(received + 7)]);
                received += 1;
            }
        }
        drop(producer);
        while let Some(value) = consumer.pop() {
            assert_eq!(value, [nth_bytes(received), nth_bytes(received + 7)]);
            received += 1;
        }
        assert_eq!(received, sent);
    }
    check::<129>(1);
    check::<131>(3);
    check::<257>(1);
    check::<333>(5);
    check::<1021>(2);
}
