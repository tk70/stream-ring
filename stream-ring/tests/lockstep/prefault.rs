use std::fmt::Debug;
use std::slice;

use stream_ring::lockstep::{Consumer, Performance, ProducerPolicy, StreamRing, Visibility};

// The whole ring of `channel`, slot 0 first, as `RawChannel` points at it.
fn whole_ring<T: Copy, const N: usize>(consumer: &mut Consumer<T, N>, channel: usize) -> Vec<T> {
    let chunk = consumer.read_chunk(0).unwrap();
    let raw = chunk.as_raw(channel);
    // SAFETY: a prefaulted ring is initialized throughout, and this thread is the producer too.
    unsafe { slice::from_raw_parts(raw.ring, raw.mask + 1) }.to_vec()
}

fn holds_fill<T: Copy + PartialEq + Debug, const N: usize>(capacity: usize, fill: T) {
    let (_producer, mut consumer) = StreamRing::<T, N>::new_prefaulted(capacity, fill);
    for channel in 0..N {
        let ring = whole_ring(&mut consumer, channel);
        assert_eq!(ring.len(), consumer.capacity());
        assert!(
            ring.iter().all(|&v| v == fill),
            "channel {channel}: {ring:?}"
        );
    }
}

#[test]
fn every_slot_holds_fill() {
    holds_fill::<u8, 1>(1, 0xab);
    holds_fill::<u16, 3>(100, 0xbeef);
    holds_fill::<f32, 2>(1000, -1.5);
    holds_fill::<u64, 1>(5, u64::MAX - 1);
    holds_fill::<[u64; 4], 2>(10, [1, 2, 3, 4]);
    holds_fill::<[u64; 16], 1>(3, [9; 16]); // a line each
}

fn starts_empty<P: ProducerPolicy>() {
    let (mut producer, mut consumer) = StreamRing::<f32, 2, P>::new_prefaulted(100, 7.0);
    let capacity = producer.capacity();
    assert_eq!(capacity, 128);
    assert!(consumer.is_empty());
    assert_eq!(producer.slots(), capacity);
    assert_eq!(consumer.read_chunk(0).unwrap().as_raw(0).start, 0);

    // The whole capacity is free, from slot 0.
    let input: Vec<f32> = (0..capacity).map(|i| i as f32).collect();
    assert!(producer.push_entire_slice(&[&input, &input]));
    producer.flush();
    let chunk = consumer.read_chunk(capacity).unwrap();
    assert_eq!(chunk.as_slices(1), (input.as_slice(), &[][..]));
}

#[test]
fn starts_empty_visibility() {
    starts_empty::<Visibility>();
}

#[test]
fn starts_empty_performance() {
    starts_empty::<Performance>();
}

// What a GUI reading history behind `tail` sees: the pushed samples where they went, the fill
// elsewhere, popped samples included.
#[test]
fn pushes_overwrite_fill_in_place() {
    let (mut producer, mut consumer) = StreamRing::<f32, 2, Visibility>::new_prefaulted(32, 0.0);
    assert!(
        producer.push_entire_slice(&[&[1.0, 2.0, 3.0, 4.0, 5.0], &[-1.0, -2.0, -3.0, -4.0, -5.0]])
    );
    producer.flush();
    assert_eq!(consumer.pop(), Some([1.0, -1.0]));
    assert_eq!(consumer.pop(), Some([2.0, -2.0]));

    for (channel, sign) in [(0, 1.0), (1, -1.0)] {
        let ring = whole_ring(&mut consumer, channel);
        assert_eq!(ring[..5], [1.0, 2.0, 3.0, 4.0, 5.0].map(|v| sign * v));
        assert!(ring[5..].iter().all(|&v| v == 0.0));
    }
}
