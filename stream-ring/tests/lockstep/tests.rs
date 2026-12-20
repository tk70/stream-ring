use stream_ring::lockstep::{StreamRing, Visibility};

#[test]
fn push_pop() {
    let (mut producer, mut consumer) = StreamRing::<f32, 1, Visibility>::new(8);
    assert!(producer.push([1.0]));
    assert!(producer.push([2.0]));

    assert_eq!(consumer.pop(), None);
    producer.flush();

    assert_eq!(consumer.pop(), Some([1.0]));
    assert_eq!(consumer.pop(), Some([2.0]));
    assert_eq!(consumer.pop(), None);
}

#[test]
fn push_partial_slice() {
    let (mut producer, mut consumer) = StreamRing::<f32, 1, Visibility>::new(8);
    assert_eq!(producer.push_partial_slice(&[&[1.0, 2.0, 3.0, 4.0]]), 4);

    assert_eq!(consumer.pop(), None);
    producer.flush();

    let mut output = [0.0; 6];
    assert_eq!(consumer.pop_partial_slice(&mut [&mut output]), 4);
    assert_eq!(output, [1.0, 2.0, 3.0, 4.0, 0.0, 0.0]);
    assert_eq!(consumer.pop_partial_slice(&mut [&mut output]), 0);
}

#[test]
fn push_entire_slice() {
    let (mut producer, mut consumer) = StreamRing::<f32, 1, Visibility>::new(8);
    assert!(producer.push_entire_slice(&[&[1.0, 2.0, 3.0, 4.0]]));

    assert_eq!(consumer.pop(), None);
    producer.flush();

    let mut output = [0.0; 5];
    assert!(!consumer.pop_entire_slice(&mut [&mut output]));
    assert_eq!(output, [0.0; 5]);

    let mut output = [0.0; 4];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert_eq!(output, [1.0, 2.0, 3.0, 4.0]);
    assert!(consumer.is_empty());
}

#[test]
fn capacity() {
    for (requested, capacity) in [(0, 32), (1, 32), (32, 32), (33, 64), (1000, 1024)] {
        let (producer, consumer) = StreamRing::<f32, 1, Visibility>::new(requested);
        assert_eq!(producer.capacity(), capacity);
        assert_eq!(consumer.capacity(), capacity);
    }
    assert_eq!(StreamRing::<u8, 1, Visibility>::new(1).0.capacity(), 128);
    assert_eq!(
        StreamRing::<[u64; 16], 1, Visibility>::new(1).0.capacity(),
        1
    );

    // Odd sizes: the ring rounds bytes up, and holds the whole elements that fit.
    assert_eq!(
        StreamRing::<[u8; 3], 1, Visibility>::new(43).0.capacity(),
        85
    );
    assert_eq!(
        StreamRing::<[u8; 100], 1, Visibility>::new(1).0.capacity(),
        1
    );
    assert_eq!(
        StreamRing::<[u8; 100], 1, Visibility>::new(2).0.capacity(),
        2
    );
}

#[test]
#[should_panic(expected = "capacity overflow")]
fn capacity_overflows_bytes() {
    StreamRing::<u64, 1, Visibility>::new(usize::MAX);
}

#[test]
#[should_panic(expected = "capacity overflow")]
fn capacity_overflows_power_of_two() {
    StreamRing::<u8, 1, Visibility>::new(usize::MAX);
}

#[test]
fn slots() {
    let (mut producer, mut consumer) = StreamRing::<f32, 1, Visibility>::new(32);
    assert_eq!((producer.slots(), consumer.slots()), (32, 0));

    assert!(producer.push_entire_slice(&[&[0.0; 5]]));
    assert_eq!((producer.slots(), consumer.slots()), (27, 0));

    producer.flush();
    assert_eq!((producer.slots(), consumer.slots()), (27, 5));

    assert!(consumer.pop().is_some());
    assert_eq!((producer.slots(), consumer.slots()), (28, 4));
}

#[test]
fn is_full_and_is_empty() {
    let (mut producer, mut consumer) = StreamRing::<f32, 1, Visibility>::new(32);
    assert!(!producer.is_full());
    assert!(consumer.is_empty());

    assert!(producer.push_entire_slice(&[&[1.0; 32]]));
    assert!(producer.is_full());
    assert!(!consumer.is_empty());
    assert!(!producer.push([2.0]));

    assert!(consumer.pop().is_some());
    assert!(!producer.is_full());
    assert!(producer.push([2.0]));
}

#[test]
fn push_entire_slice_too_large() {
    let (mut producer, consumer) = StreamRing::<f32, 1, Visibility>::new(32);
    assert!(producer.push_entire_slice(&[&[1.0; 30]]));
    assert!(!producer.push_entire_slice(&[&[2.0; 3]]));
    assert_eq!(producer.slots(), 2);

    producer.flush();
    assert_eq!(consumer.slots(), 30);
}

#[test]
fn push_partial_slice_fills_ring() {
    let (mut producer, mut consumer) = StreamRing::<f32, 1, Visibility>::new(32);
    let input: Vec<f32> = (0..40).map(|i| i as f32).collect();
    assert_eq!(producer.push_partial_slice(&[&input]), 32);
    assert_eq!(producer.push_partial_slice(&[&input]), 0);

    let mut output = [0.0; 32];
    assert!(consumer.pop_entire_slice(&mut [&mut output]));
    assert_eq!(output, input[..32]);
}

#[test]
fn peek() {
    let (mut producer, mut consumer) = StreamRing::<f32, 1, Visibility>::new(32);
    assert_eq!(consumer.peek(), None);

    assert!(producer.push([1.0]));
    producer.flush();

    assert_eq!(consumer.peek(), Some([1.0]));
    assert_eq!(consumer.peek(), Some([1.0]));
    assert_eq!(consumer.pop(), Some([1.0]));
    assert_eq!(consumer.peek(), None);
}

#[test]
fn read_chunk() {
    let (mut producer, mut consumer) = StreamRing::<f32, 1, Visibility>::new(32);
    assert!(producer.push_entire_slice(&[&[1.0, 2.0, 3.0, 4.0]]));
    producer.flush();

    assert!(consumer.read_chunk(5).is_none());

    let chunk = consumer.read_chunk(3).unwrap();
    assert_eq!(chunk.len(), 3);
    assert!(!chunk.is_empty());
    let (first, second) = chunk.as_slices(0);
    assert_eq!(first, [1.0, 2.0, 3.0]);
    assert!(second.is_empty());
    chunk.commit(2);

    let chunk = consumer.read_chunk(2).unwrap();
    assert_eq!(chunk.as_slices(0).0, [3.0, 4.0]);
    chunk.commit_all();

    assert!(consumer.is_empty());
    assert!(consumer.read_chunk(0).unwrap().is_empty());
}

#[test]
fn read_chunk_across_the_wrap() {
    let (mut producer, mut consumer) = StreamRing::<f32, 1, Visibility>::new(32);
    assert!(producer.push_entire_slice(&[&[0.0; 30]]));
    producer.flush();
    consumer.read_chunk(30).unwrap().commit_all();

    assert!(producer.push_entire_slice(&[&[1.0, 2.0, 3.0, 4.0, 5.0]]));
    producer.flush();

    let chunk = consumer.read_chunk(5).unwrap();
    let (first, second) = chunk.as_slices(0);
    assert_eq!(first, [1.0, 2.0]);
    assert_eq!(second, [3.0, 4.0, 5.0]);

    let raw = chunk.as_raw(0);
    assert_eq!((raw.start, raw.mask, raw.len), (30, 31, 5));
    let gathered: Vec<f32> = (0..raw.len)
        .map(|i| unsafe { *raw.ring.add((raw.start + i) & raw.mask) })
        .collect();
    assert_eq!(gathered, [1.0, 2.0, 3.0, 4.0, 5.0]);
}

#[test]
#[should_panic(expected = "cannot commit more than the chunk holds")]
fn commit_past_chunk() {
    let (mut producer, mut consumer) = StreamRing::<f32, 1, Visibility>::new(32);
    assert!(producer.push([1.0]));
    producer.flush();
    consumer.read_chunk(1).unwrap().commit(2);
}

#[test]
fn channels() {
    let (mut producer, mut consumer) = StreamRing::<f32, 3, Visibility>::new(32);
    assert!(producer.push([1.0, 2.0, 3.0]));
    assert!(producer.push_entire_slice(&[&[4.0, 5.0], &[6.0, 7.0], &[8.0, 9.0]]));
    producer.flush();

    let chunk = consumer.read_chunk(3).unwrap();
    assert_eq!(chunk.as_slices(0).0, [1.0, 4.0, 5.0]);
    assert_eq!(chunk.as_slices(1).0, [2.0, 6.0, 7.0]);
    assert_eq!(chunk.as_slices(2).0, [3.0, 8.0, 9.0]);

    assert_eq!(consumer.pop(), Some([1.0, 2.0, 3.0]));
    let (mut a, mut b, mut c) = ([0.0; 2], [0.0; 2], [0.0; 2]);
    assert!(consumer.pop_entire_slice(&mut [&mut a, &mut b, &mut c]));
    assert_eq!((a, b, c), ([4.0, 5.0], [6.0, 7.0], [8.0, 9.0]));
}

#[test]
#[should_panic(expected = "channels must have equal lengths")]
fn push_unequal_channels() {
    let (mut producer, _consumer) = StreamRing::<f32, 2, Visibility>::new(32);
    producer.push_entire_slice(&[&[1.0, 2.0], &[3.0]]);
}

#[test]
#[should_panic(expected = "channels must have equal lengths")]
fn pop_unequal_channels() {
    let (_producer, mut consumer) = StreamRing::<f32, 2, Visibility>::new(32);
    consumer.pop_partial_slice(&mut [&mut [0.0; 2], &mut [0.0; 1]]);
}

#[test]
fn is_abandoned() {
    let (producer, consumer) = StreamRing::<f32, 1, Visibility>::new(32);
    assert!(!producer.is_abandoned());
    assert!(!consumer.is_abandoned());
    drop(producer);
    assert!(consumer.is_abandoned());

    let (producer, consumer) = StreamRing::<f32, 1, Visibility>::new(32);
    drop(consumer);
    assert!(producer.is_abandoned());
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Pair(u32, u32);

#[test]
fn struct_elements() {
    let (mut producer, mut consumer) = StreamRing::<Pair, 2, Visibility>::new(16);
    assert_eq!(producer.capacity(), 16);
    assert!(producer.push([Pair(1, 2), Pair(3, 4)]));
    producer.flush();
    assert_eq!(consumer.pop(), Some([Pair(1, 2), Pair(3, 4)]));
}
