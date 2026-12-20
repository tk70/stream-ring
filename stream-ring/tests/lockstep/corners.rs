use std::{hint, thread};

use stream_ring::lockstep::{Performance, StreamRing, Visibility};

#[test]
fn line_sized_elements() {
    let (mut producer, mut consumer) = StreamRing::<[u64; 16], 1, Visibility>::new(4);
    assert_eq!(producer.capacity(), 4);

    // Every element fills a line, so nothing is ever staged.
    assert!(producer.push([[1; 16]]));
    assert_eq!(consumer.slots(), 1);
    assert!(producer.push_entire_slice(&[&[[2; 16], [3; 16], [4; 16]]]));
    assert!(producer.is_full());

    assert_eq!(consumer.pop(), Some([[1; 16]]));
    assert_eq!(consumer.pop(), Some([[2; 16]]));
    assert!(producer.push_entire_slice(&[&[[5; 16], [6; 16]]]));

    let chunk = consumer.read_chunk(4).unwrap();
    let (first, second) = chunk.as_slices(0);
    assert_eq!(first, [[3; 16], [4; 16]]);
    assert_eq!(second, [[5; 16], [6; 16]]);
}

#[test]
fn byte_elements() {
    let (mut producer, mut consumer) = StreamRing::<u8, 1, Visibility>::new(128);
    let input: Vec<u8> = (0..128).collect();

    assert!(producer.push_entire_slice(&[&input[..127]]));
    assert_eq!(consumer.slots(), 0);
    assert!(producer.push([127]));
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
    let (mut producer, mut consumer) = StreamRing::<Sample, 1, Visibility>::new(10);
    assert_eq!(producer.capacity(), 18);

    // 3 samples take 168 bytes. The first 128-byte line is published, holding 2 whole samples.
    assert!(producer.push_entire_slice(&[&samples[..3]]));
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
    let (mut producer, mut consumer) = StreamRing::<u32, 1, Visibility>::new(64);
    let input: Vec<u32> = (0..64).collect();

    assert!(producer.push_entire_slice(&[&input[0..5]]));
    assert_eq!(consumer.slots(), 0);
    producer.flush();
    assert_eq!(consumer.slots(), 5);

    // The flushed line is partly visible, so the rest of it is published as it is pushed.
    assert!(producer.push_entire_slice(&[&input[5..7]]));
    assert_eq!(consumer.slots(), 7);

    // Up to the line end is published, the rest is staged.
    assert!(producer.push_entire_slice(&[&input[7..40]]));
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
    let (mut producer, mut consumer) = StreamRing::<u32, 1, Visibility>::new(64);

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
        assert_eq!(consumer.slots(), i as usize + 1);
    }

    // Line aligned again, so the next elements are staged until they fill the line.
    for i in 32..63 {
        assert!(producer.push([i]));
    }
    assert_eq!(consumer.slots(), 32);
    assert!(producer.push([63]));
    assert_eq!(consumer.slots(), 64);
    assert!(producer.is_full());

    let mut output = [0; 64];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert!(output.iter().copied().eq(0..64));
}

#[test]
fn flush_without_staged_elements() {
    let (mut producer, consumer) = StreamRing::<u32, 1, Visibility>::new(64);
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
    let (mut producer, mut consumer) = StreamRing::<u32, 1, Visibility>::new(32);
    assert!(producer.push_entire_slice(&[&[0; 20]]));
    assert_eq!((producer.slots(), consumer.slots()), (12, 0));

    // Too large to fit next to the staged elements: the push fails and publishes them.
    assert!(!producer.push_entire_slice(&[&[0; 32]]));
    assert_eq!((producer.slots(), consumer.slots()), (12, 20));

    consumer.read_chunk(20).unwrap().commit_all();
    assert!(producer.push_entire_slice(&[&[0; 32]]));
    assert_eq!((producer.slots(), consumer.slots()), (0, 12));
}

// A push that fails while the consumer can free the room by popping what it sees leaves the staged
// elements staged: flushing on every failure would publish a full ring element by element.
#[test]
fn single_push_into_full_ring_leaves_staged_elements_po2() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1, Visibility>::new(64);

    for i in 0..32 {
        assert!(producer.push([i]));
    }
    consumer.read_chunk(4).unwrap().commit_all();

    // 32..64 fill the second line, which is published. 64..68 are staged for the ring start.
    for i in 32..68 {
        assert!(producer.push([i]));
    }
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
// `Performance` holds back the last line it emitted, which takes the whole ring.
#[test]
fn single_push_publishes_what_blocks_it_po2() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1, Performance>::new(32);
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

// A failed push publishes the line `Performance` holds back, but leaves the staged elements, which
// the consumer doesn't need to free the room.
#[test]
fn failed_push_publishes_written_lines() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1, Performance>::new(64);
    assert!(producer.push_entire_slice(&[&(0..52).collect::<Vec<_>>()]));
    assert_eq!((producer.slots(), consumer.slots()), (12, 0));

    assert!(!producer.push_entire_slice(&[&[52; 13]]));
    assert_eq!((producer.slots(), consumer.slots()), (12, 32));

    let mut output = [0; 32];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert!(output.iter().copied().eq(0..32));
    assert!(producer.push_entire_slice(&[&[52; 13]]));
}

#[test]
fn partial_push_completes_staged_line() {
    let (mut producer, consumer) = StreamRing::<u32, 1, Visibility>::new(32);
    assert!(producer.push_entire_slice(&[&[0; 20]]));
    assert_eq!(producer.push_partial_slice(&[&[0; 32]]), 12);
    assert_eq!((producer.slots(), consumer.slots()), (0, 32));
}

#[test]
fn partial_push_publishes_staged_elements_when_nothing_fits() {
    // 10 elements take 120 bytes of the 128-byte ring, all of them staged.
    let (mut producer, consumer) = StreamRing::<[u32; 3], 1, Visibility>::new(10);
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
    let (mut producer, mut consumer) = StreamRing::<u32, 1, Visibility>::new(64);
    assert!(producer.push_entire_slice(&[&[0; 64]]));
    assert!(!producer.push([1]));
    consumer.read_chunk(64).unwrap().commit_all();

    // Nothing loaded the tail since: the pushes have to.
    assert!(producer.push([1]));
    assert!(producer.push_entire_slice(&[&[2; 63]]));
    assert!(producer.is_full());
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
    let (mut producer, consumer) = StreamRing::<u32, 1, Visibility>::new(32);
    assert!(producer.push([7]));
    assert!(!producer.push_entire_slice(&[&[0; 33]]));
    assert_eq!(consumer.slots(), 1);
}

#[test]
fn drop_flushes() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1, Visibility>::new(32);
    assert!(producer.push_entire_slice(&[&[1, 2, 3]]));
    drop(producer);
    assert!(consumer.is_abandoned());

    let mut output = [0; 3];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert_eq!(output, [1, 2, 3]);
}

#[test]
fn drain_after_abandoned() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1, Visibility>::new(32);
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
    let (mut producer, mut consumer) = StreamRing::<u32, 2, Visibility>::new(32);
    assert!(producer.push_entire_slice(&[&[], &[]]));
    assert_eq!(producer.push_partial_slice(&[&[], &[]]), 0);
    assert!(consumer.pop_entire_slice(&mut [&mut [], &mut []]));
    assert_eq!(consumer.pop_partial_slice(&mut [&mut [], &mut []]), 0);
    assert_eq!((producer.slots(), consumer.slots()), (32, 0));
}
