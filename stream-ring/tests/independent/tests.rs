use std::{array, hint, thread};

use stream_ring::independent::StreamRing;

#[test]
fn push_release_pop() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64]);
    assert!(producer.push(0, 1.0));
    assert!(producer.push_entire_slice(0, &[2.0, 3.0]));

    assert_eq!(consumer.pop(0), None);
    producer.flush();

    assert_eq!(consumer.pop(0), Some(1.0));
    assert_eq!(consumer.pop(0), Some(2.0));
    assert_eq!(consumer.pop(0), Some(3.0));
    assert_eq!(consumer.pop(0), None);
}

#[test]
fn no_channels() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[]);
    assert_eq!((producer.channel_count(), consumer.channel_count()), (0, 0));
    producer.release();
    producer.flush();
    consumer.release();
}

#[test]
fn capacities() {
    let (producer, consumer) = StreamRing::<f32>::new(&[33, 64, 65, 1000]);
    assert_eq!(producer.channel_count(), 4);
    let expected = [64, 64, 128, 1024];
    for (channel, capacity) in expected.into_iter().enumerate() {
        assert_eq!(producer.capacity(channel), capacity);
        assert_eq!(consumer.capacity(channel), capacity);
    }

    // Odd sizes: the ring rounds bytes up, and holds the whole elements that fit.
    let (producer, _) = StreamRing::<[u8; 3]>::new(&[43, 86]);
    assert_eq!((producer.capacity(0), producer.capacity(1)), (85, 170));
}

// A ring of one line could hold nothing but staged bytes, which only a flush publishes.
#[test]
#[should_panic(expected = "a channel must take more than one line (128 bytes)")]
fn one_line_channel() {
    StreamRing::<f32>::new(&[64, 32]);
}

#[test]
#[should_panic(expected = "a channel must take more than one line (128 bytes)")]
fn empty_channel() {
    StreamRing::<f32>::new(&[0]);
}

#[test]
#[should_panic(expected = "capacity overflow")]
fn capacity_overflows() {
    StreamRing::<u64>::new(&[64, usize::MAX]);
}

// Release publishes whole lines only. The partial line at the end stays staged.
#[test]
fn release_leaves_partial_line_staged() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64]);
    let input: Vec<f32> = (0..40).map(|i| i as f32).collect();
    assert!(producer.push_entire_slice(0, &input[..20]));
    producer.release();
    assert_eq!(consumer.slots(0), 0);

    // 32 floats fill the first line.
    assert!(producer.push_entire_slice(0, &input[20..]));
    assert_eq!(consumer.slots(0), 0);
    producer.release();
    assert_eq!(consumer.slots(0), 32);

    producer.flush();
    let mut output = [0.0; 40];
    assert!(consumer.pop_entire_slice(0, &mut output));
    assert_eq!(output[..], input[..]);
}

// After a flush leaves a line partly visible, pushes into the rest of it are published by release.
#[test]
fn release_publishes_into_flushed_line() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[0, 1, 2]));
    producer.flush();
    assert!(producer.push(0, 3));
    assert!(producer.push_entire_slice(0, &[4]));
    producer.release();

    let mut output = [0; 5];
    assert!(consumer.pop_entire_slice(0, &mut output));
    assert_eq!(output, [0, 1, 2, 3, 4]);
}

// After a flush leaves a line partly visible, later pushes complete it, and release publishes them.
#[test]
fn push_after_flush_completes_the_line() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[0, 1, 2]));
    producer.flush();
    assert_eq!(consumer.slots(0), 3);

    for value in 3..10 {
        assert!(producer.push(0, value));
    }
    assert!(producer.push_entire_slice(0, &(10..50).collect::<Vec<_>>()));
    assert_eq!(consumer.slots(0), 3);
    producer.release();
    // The partly visible line completes with plain stores; the rest is staged.
    assert_eq!(consumer.slots(0), 32);
    producer.flush();
    assert_eq!(consumer.slots(0), 50);

    let mut output = [0; 50];
    assert!(consumer.pop_entire_slice(0, &mut output));
    assert_eq!(output.to_vec(), (0..50).collect::<Vec<_>>());
}

// In the smallest ring, pushes of up to a line, published by release alone, never wait on a flush.
#[test]
fn release_alone_never_stalls_pushes_of_a_line() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[33]);
    assert_eq!(producer.capacity(0), 64);
    let (mut sent, mut received) = (0, 0);
    let mut output = [0.0; 64];
    for round in 0..2000 {
        let len = 1 + round % 32;
        let input: Vec<f32> = (sent..sent + len).map(|i| i as f32).collect();
        assert!(producer.push_entire_slice(0, &input), "round {round}");
        sent += len;
        producer.release();

        let n = consumer.pop_partial_slice(0, &mut output);
        for (i, value) in output[..n].iter().enumerate() {
            assert_eq!(*value, (received + i) as f32);
        }
        received += n;
        consumer.release();
    }
    assert!(sent - received < 32);
}

// Popping frees room only once the consumer releases.
#[test]
fn consumer_release_frees_room() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[1.0; 64]));
    assert!(producer.is_full(0));
    assert!(!producer.push(0, 2.0));
    producer.release();

    let mut output = [0.0; 64];
    assert!(consumer.pop_entire_slice(0, &mut output));
    assert!(producer.is_full(0));
    assert!(!producer.push(0, 2.0));

    consumer.release();
    assert_eq!(producer.slots(0), 64);
    assert!(producer.push(0, 2.0));
}

// The producer's cached tail is reloaded when a push doesn't fit in the room it leaves.
#[test]
fn producer_reloads_tail_when_needed() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[0; 64]));
    producer.release();
    consumer.read_chunk(0, 64).unwrap().commit_all();
    consumer.release();

    // Nothing loaded the tail since: the push has to.
    assert!(producer.push_entire_slice(0, &[1; 64]));
    assert!(producer.is_full(0));
}

// The consumer's cached head is reloaded when it is asked for more than it holds.
#[test]
fn consumer_reloads_head_when_needed() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[1; 32]));
    producer.release();
    assert_eq!(consumer.slots(0), 32);

    assert!(producer.push_entire_slice(0, &[2; 32]));
    producer.release();
    // The cached head still says 32: popping 33 reloads it.
    let mut output = [0; 33];
    assert!(consumer.pop_entire_slice(0, &mut output));
    assert_eq!(output[32], 2);
    assert_eq!(consumer.pop(0), Some(2));
    assert!(consumer.read_chunk(0, 30).is_some());
    assert!(consumer.read_chunk(0, 31).is_none());
}

#[test]
fn channels_are_independent() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64, 128]);
    assert!(producer.push_entire_slice(0, &[1; 64]));
    assert!(producer.push_entire_slice(1, &[2; 80]));
    producer.flush();
    assert!(producer.is_full(0));
    assert_eq!(producer.slots(1), 48);

    let mut output = [0; 80];
    assert!(consumer.pop_entire_slice(1, &mut output));
    assert_eq!(output, [2; 80]);
    consumer.release();
    assert!(producer.is_full(0));
    assert_eq!(producer.slots(1), 128);
    assert_eq!(consumer.slots(0), 64);
    assert_eq!(consumer.slots(1), 0);
}

// 16 cursors share a line, and 1024 dirty bits: these channels span three lines of cursors.
#[test]
fn many_channels() {
    const CHANNELS: usize = 40;
    let capacities: Vec<usize> = (0..CHANNELS).map(|channel| 33 + channel).collect();
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&capacities);
    for channel in 0..CHANNELS {
        let input: Vec<u32> = (0..channel as u32 + 1)
            .map(|i| (channel as u32) << 16 | i)
            .collect();
        assert!(producer.push_entire_slice(channel, &input));
    }
    producer.flush();

    for channel in (0..CHANNELS).rev() {
        assert_eq!(consumer.slots(channel), channel + 1);
        for i in 0..channel as u32 + 1 {
            assert_eq!(consumer.pop(channel), Some((channel as u32) << 16 | i));
        }
    }
    consumer.release();
    for channel in 0..CHANNELS {
        assert_eq!(producer.slots(channel), producer.capacity(channel));
    }
}

// data_stream kept single pushes and cluster slices apart on a channel. Any mix works here.
#[test]
fn single_pushes_and_slices_mix() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[256]);
    let mut next = 0;
    for len in [1, 7, 1, 1, 40, 3, 1, 64, 5] {
        if len == 1 {
            assert!(producer.push(0, next));
        } else {
            assert!(producer.push_entire_slice(0, &(next..next + len).collect::<Vec<_>>()));
        }
        next += len;
    }
    producer.flush();

    let mut output = vec![0; next as usize];
    assert!(consumer.pop_entire_slice(0, &mut output));
    assert_eq!(output, (0..next).collect::<Vec<_>>());
}

#[test]
fn push_entire_slice_too_large() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[1.0; 62]));
    assert!(!producer.push_entire_slice(0, &[2.0; 3]));
    assert_eq!(producer.slots(0), 2);
    assert!(!producer.push_entire_slice(0, &[2.0; 65]));

    producer.flush();
    assert_eq!(consumer.slots(0), 62);
}

#[test]
fn write_appends_segments_in_order() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64, 64]);
    let (re, im) = ([1.0f64, 2.0, 3.0], [4.0f64, 5.0, 6.0]);
    assert!(producer.write(1, 7, |w| {
        w.append_map(&re, |&v| v as f32);
        w.append_with(1, |_| 0.5);
        w.append_map(&im, |&v| v as f32);
        assert_eq!(w.left(), 0);
    }));
    producer.flush();

    assert_eq!(consumer.slots(0), 0);
    let mut output = [0.0; 7];
    assert!(consumer.pop_entire_slice(1, &mut output));
    assert_eq!(output, [1.0, 2.0, 3.0, 0.5, 4.0, 5.0, 6.0]);
}

#[test]
fn write_too_large_calls_nothing() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[1.0; 62]));
    assert!(!producer.write(0, 3, |_| panic!("called for a write that doesn't fit")));
    assert_eq!(producer.slots(0), 2);

    // Reserving more than it appends: the room left over stays free.
    assert!(producer.write(0, 2, |w| w.append_with(1, |_| 2.0)));
    assert_eq!(producer.slots(0), 1);
    producer.flush();
    assert_eq!(consumer.slots(0), 63);
}

// Whole lines of a write reach the ring as they fill, so a release publishes them, and the staged
// rest waits for a flush.
#[test]
fn release_publishes_whole_lines_of_a_write() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[256]);
    assert!(producer.write(0, 70, |w| w.append_with(70, |i| i as u32)));
    producer.release();
    assert_eq!(consumer.slots(0), 64);
    producer.flush();
    let mut output = [0; 70];
    assert!(consumer.pop_entire_slice(0, &mut output));
    assert!(output.iter().enumerate().all(|(i, &v)| v == i as u32));
}

#[test]
#[should_panic = "appending more than the write reserved"]
fn write_appending_more_than_reserved_panics() {
    let (mut producer, _consumer) = StreamRing::<f32>::new(&[64]);
    producer.write(0, 2, |w| w.append_map(&[1.0, 2.0, 3.0], |&v| v));
}

#[test]
fn push_partial_slice_fills_channel() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64]);
    let input: Vec<f32> = (0..80).map(|i| i as f32).collect();
    assert_eq!(producer.push_partial_slice(0, &input), 64);
    assert_eq!(producer.push_partial_slice(0, &input), 0);
    producer.release();

    let mut output = [0.0; 64];
    assert!(consumer.pop_entire_slice(0, &mut output));
    assert_eq!(output, input[..64]);
}

#[test]
fn pop_partial_slice() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[1.0, 2.0, 3.0, 4.0]));
    producer.flush();

    let mut output = [0.0; 6];
    assert_eq!(consumer.pop_partial_slice(0, &mut output), 4);
    assert_eq!(output, [1.0, 2.0, 3.0, 4.0, 0.0, 0.0]);
    assert_eq!(consumer.pop_partial_slice(0, &mut output), 0);
}

#[test]
fn peek() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64]);
    assert_eq!(consumer.peek(0), None);

    assert!(producer.push(0, 1.0));
    producer.flush();

    assert_eq!(consumer.peek(0), Some(1.0));
    assert_eq!(consumer.peek(0), Some(1.0));
    assert_eq!(consumer.pop(0), Some(1.0));
    assert_eq!(consumer.peek(0), None);
}

#[test]
fn read_chunk() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[1.0, 2.0, 3.0, 4.0]));
    producer.flush();

    assert!(consumer.read_chunk(0, 5).is_none());
    assert!(consumer.read_chunk(0, usize::MAX).is_none());

    let chunk = consumer.read_chunk(0, 3).unwrap();
    assert_eq!(chunk.len(), 3);
    assert!(!chunk.is_empty());
    let (first, second) = chunk.as_slices();
    assert_eq!(first, [1.0, 2.0, 3.0]);
    assert!(second.is_empty());
    chunk.commit(2);

    let chunk = consumer.read_chunk(0, 2).unwrap();
    assert_eq!(chunk.as_slices().0, [3.0, 4.0]);
    chunk.commit_all();

    assert!(consumer.is_empty(0));
    assert!(consumer.read_chunk(0, 0).unwrap().is_empty());
}

#[test]
fn read_chunk_across_the_wrap() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[0.0; 62]));
    producer.flush();
    consumer.read_chunk(0, 62).unwrap().commit_all();
    consumer.release();

    assert!(producer.push_entire_slice(0, &[1.0, 2.0, 3.0, 4.0, 5.0]));
    producer.flush();

    let chunk = consumer.read_chunk(0, 5).unwrap();
    let (first, second) = chunk.as_slices();
    assert_eq!(first, [1.0, 2.0]);
    assert_eq!(second, [3.0, 4.0, 5.0]);

    let raw = chunk.as_raw();
    assert_eq!((raw.start, raw.mask, raw.len), (62, 63, 5));
    let gathered: Vec<f32> = (0..raw.len)
        .map(|i| unsafe { *raw.ring.add((raw.start + i) & raw.mask) })
        .collect();
    assert_eq!(gathered, [1.0, 2.0, 3.0, 4.0, 5.0]);
}

#[test]
#[should_panic(expected = "cannot commit more than the chunk holds")]
fn commit_past_chunk() {
    let (mut producer, mut consumer) = StreamRing::<f32>::new(&[64]);
    assert!(producer.push(0, 1.0));
    producer.flush();
    consumer.read_chunk(0, 1).unwrap().commit(2);
}

#[test]
fn empty_slices() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[]));
    assert_eq!(producer.push_partial_slice(0, &[]), 0);
    assert!(consumer.pop_entire_slice(0, &mut []));
    assert_eq!(consumer.pop_partial_slice(0, &mut []), 0);
    assert_eq!((producer.slots(0), consumer.slots(0)), (64, 0));
}

#[test]
#[should_panic]
fn channel_out_of_range() {
    let (mut producer, _) = StreamRing::<u32>::new(&[64, 64]);
    producer.push(2, 0);
}

#[test]
fn drop_flushes() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64, 64]);
    assert!(producer.push_entire_slice(0, &[1, 2, 3]));
    assert!(producer.push(1, 4));
    assert!(!consumer.is_abandoned());
    drop(producer);
    assert!(consumer.is_abandoned());

    let mut output = [0; 3];
    assert!(consumer.pop_entire_slice(0, &mut output));
    assert_eq!(output, [1, 2, 3]);
    assert_eq!(consumer.pop(1), Some(4));
}

#[test]
fn producer_sees_consumer_dropped() {
    let (producer, consumer) = StreamRing::<u32>::new(&[64]);
    assert!(!producer.is_abandoned());
    drop(consumer);
    assert!(producer.is_abandoned());
}

#[test]
fn drain_after_abandoned() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    let writer = thread::spawn(move || {
        // Dropped with these still staged.
        assert!(producer.push_entire_slice(0, &[1, 2, 3]));
    });

    let mut output = Vec::new();
    loop {
        // Checked before popping: once abandoned, everything the producer pushed is published.
        let abandoned = consumer.is_abandoned();
        match consumer.pop(0) {
            Some(value) => output.push(value),
            None if abandoned => break,
            None => hint::spin_loop(),
        }
    }
    assert_eq!(output, [1, 2, 3]);
    writer.join().unwrap();
}

// A push that doesn't fit releases, so the consumer can free room: it sees the whole lines.
#[test]
fn failed_push_releases() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64, 64]);
    assert!(producer.push_entire_slice(1, &[1; 40]));
    assert_eq!(consumer.slots(1), 0);
    assert!(!producer.push_entire_slice(1, &[2; 30]));
    assert_eq!(consumer.slots(1), 32);
    // Its partial and single pushes fail the same way.
    assert!(producer.push_entire_slice(0, &[3; 64]));
    assert_eq!(producer.push_partial_slice(0, &[4; 5]), 0);
    assert_eq!(consumer.slots(0), 64);
}

// A push that couldn't fit even in a drained channel, beside the staged bytes, flushes them too:
// with `release` alone it would fail however much the consumer pops.
#[test]
fn failed_push_flushes_when_staged_bytes_take_its_room() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[1; 40]));
    producer.release();
    let mut output = [0; 32];
    assert!(consumer.pop_entire_slice(0, &mut output));
    consumer.release();

    // 8 staged, so a drained ring takes 56 more: 60 flushes them.
    assert!(!producer.push_entire_slice(0, &[2; 60]));
    assert_eq!(consumer.slots(0), 8);
    let mut output = [0; 8];
    assert!(consumer.pop_entire_slice(0, &mut output));
    consumer.release();
    assert!(producer.push_entire_slice(0, &[2; 60]));

    // 56 fits beside them once drained: it only releases, and leaves them staged.
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    assert!(producer.push_entire_slice(0, &[1; 40]));
    assert!(!producer.push_entire_slice(0, &[2; 56]));
    assert_eq!(consumer.slots(0), 32);
}

// Whatever fits the channel fits once the consumer pops all a failed push gave it, however the
// elements fall on the lines. The head can end inside one, which the consumer can't pop.
#[test]
fn failed_push_fits_once_drained() {
    fn check<const K: usize>(capacity: usize) {
        let (mut producer, mut consumer) = StreamRing::<[u32; K]>::new(&[capacity]);
        let (mut sent, mut received) = (0, 0);
        for round in 0..1000 {
            let len = 1 + round % producer.capacity(0) as u32;
            let input: Vec<[u32; K]> = (sent..sent + len).map(|i| [i; K]).collect();
            if !producer.push_entire_slice(0, &input) {
                while let Some(value) = consumer.pop(0) {
                    assert_eq!(value, [received; K]);
                    received += 1;
                }
                consumer.release();
                assert!(
                    producer.push_entire_slice(0, &input),
                    "{K} words, {len} after {sent}, {received} popped"
                );
            }
            sent += len;
        }
    }
    check::<1>(33);
    check::<3>(11);
    check::<14>(3);
    check::<25>(2);
    check::<27>(2);
    check::<29>(2);
    check::<31>(5);
    check::<32>(2);
    // Larger than a line.
    check::<33>(1);
    check::<48>(1);
    check::<64>(1);
    check::<75>(3);
    check::<250>(1);
}

// Any power-of-two size sits at multiples of itself, so its chunks are read in place.
#[test]
fn elements_larger_than_a_line() {
    let (mut producer, mut consumer) = StreamRing::<[u64; 32]>::new(&[4]);
    assert_eq!(producer.capacity(0), 4);
    // Whole lines each, so nothing is ever staged: a release publishes every push.
    assert!(producer.push(0, [1; 32]));
    assert!(producer.push_entire_slice(0, &[[2; 32], [3; 32], [4; 32]]));
    assert!(!producer.push(0, [5; 32]));
    assert_eq!(consumer.pop(0), Some([1; 32]));
    assert_eq!(consumer.pop(0), Some([2; 32]));
    consumer.release();
    assert!(producer.push(0, [5; 32]));
    producer.release();

    let chunk = consumer.read_chunk(0, 3).unwrap();
    let (first, second) = chunk.as_slices();
    assert_eq!(first, [[3; 32], [4; 32]]);
    assert_eq!(second, [[5; 32]]);
}

// Element `i` of a stream whose bytes depend on their place in it, so one lost, repeated or moved
// shows.
fn nth_bytes<const K: usize>(i: usize) -> [u8; K] {
    array::from_fn(|byte| ((i * K + byte) % 251) as u8)
}

// Odd sizes in bytes: elements start at any offset in a line, span several, and straddle the ring
// end anywhere.
#[test]
fn irregular_elements_larger_than_a_line() {
    fn check<const K: usize>(capacity: usize) {
        let (mut producer, mut consumer) = StreamRing::<[u8; K]>::new(&[capacity]);
        let capacity = producer.capacity(0);
        let mut output = vec![[0; K]; capacity];
        let (mut sent, mut received) = (0, 0);
        for round in 0..1000 {
            let len = 1 + round % capacity;
            let input: Vec<[u8; K]> = (sent..sent + len).map(nth_bytes).collect();
            let mut push = || match input[..] {
                [value] => producer.push(0, value),
                _ => producer.push_entire_slice(0, &input),
            };
            if !push() {
                let n = consumer.pop_partial_slice(0, &mut output);
                for value in &output[..n] {
                    assert_eq!(*value, nth_bytes(received));
                    received += 1;
                }
                consumer.release();
                assert!(push(), "{K} bytes, {len} after {sent}, {received} popped");
            }
            sent += len;
            match round % 11 {
                0 => producer.flush(),
                3 | 6 => producer.release(),
                _ => {}
            }
            if round % 4 == 0
                && let Some(value) = consumer.pop(0)
            {
                assert_eq!(value, nth_bytes(received));
                received += 1;
                consumer.release();
            }
        }
        drop(producer);
        while let Some(value) = consumer.pop(0) {
            assert_eq!(value, nth_bytes(received));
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
