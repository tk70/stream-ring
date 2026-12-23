use std::fmt::Debug;
use std::{array, slice};

use stream_ring::independent::{Consumer, StreamRing};

// The whole ring of `channel`, slot 0 first, as `RawChannel` points at it.
fn whole_ring<T: Copy>(consumer: &mut Consumer<T>, channel: usize) -> Vec<T> {
    let chunk = consumer.read_chunk(channel, 0).unwrap();
    let raw = chunk.as_raw();
    // SAFETY: a prefaulted ring is initialized throughout, and this thread is the producer too.
    unsafe { slice::from_raw_parts(raw.ring, raw.mask + 1) }.to_vec()
}

fn holds_fill<T: Copy + PartialEq + Debug>(capacities: &[usize], fill: T) {
    let (_producer, mut consumer) = StreamRing::<T>::new_prefaulted(capacities, fill);
    for channel in 0..capacities.len() {
        let ring = whole_ring(&mut consumer, channel);
        assert_eq!(ring.len(), consumer.capacity(channel));
        assert!(
            ring.iter().all(|&v| v == fill),
            "channel {channel}: {ring:?}"
        );
    }
}

#[test]
fn every_slot_holds_fill() {
    holds_fill::<u8>(&[129], 0xab);
    holds_fill::<u16>(&[100, 65, 300], 0xbeef);
    holds_fill::<f32>(&[1000, 33], -1.5);
    holds_fill::<u64>(&[17], u64::MAX - 1);
    holds_fill::<[u64; 4]>(&[10, 100], [1, 2, 3, 4]);
    holds_fill::<[u64; 16]>(&[3, 2], [9; 16]); // a line each
    holds_fill::<[u64; 32]>(&[1, 3], array::from_fn(|i| i as u64)); // two lines each
    holds_fill::<[u8; 1024]>(&[5], array::from_fn(|i| (i / 7) as u8));
    holds_fill::<f32>(&[], 0.0);
}

#[test]
fn starts_empty() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new_prefaulted(&[100, 40], 7.0);
    let capacity = producer.capacity(0);
    assert_eq!(capacity, 128);
    assert!(consumer.is_empty(0));
    assert_eq!(producer.slots(0), capacity);
    assert_eq!(consumer.read_chunk(0, 0).unwrap().as_raw().start, 0);

    // The whole capacity is free, from slot 0.
    let input: Vec<f32> = (0..capacity).map(|i| i as f32).collect();
    assert!(producer.push_entire_slice(0, &input));
    producer.release();
    let chunk = consumer.read_chunk(0, capacity).unwrap();
    assert_eq!(chunk.as_slices(), (input.as_slice(), &[][..]));
}

// What a GUI reading history behind the tail sees: the pushed samples where they went, the fill
// elsewhere, popped samples included.
#[test]
fn pushes_overwrite_fill_in_place() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new_prefaulted(&[64, 64], 0.0);
    assert!(producer.push_entire_slice(0, &[1.0, 2.0, 3.0, 4.0, 5.0]));
    assert!(producer.push_entire_slice(1, &[-1.0, -2.0]));
    producer.flush();
    assert_eq!(consumer.pop(0), Some(1.0));
    assert_eq!(consumer.pop(1), Some(-1.0));

    let ring = whole_ring(&mut consumer, 0);
    assert_eq!(ring[..5], [1.0, 2.0, 3.0, 4.0, 5.0]);
    assert!(ring[5..].iter().all(|&v| v == 0.0));
    let ring = whole_ring(&mut consumer, 1);
    assert_eq!(ring[..2], [-1.0, -2.0]);
    assert!(ring[2..].iter().all(|&v| v == 0.0));
}
