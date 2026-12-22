// `write` on its own: what it reserves, what it calls, and what a panic in `fill` leaves.

use std::panic::{self, AssertUnwindSafe};
use std::sync::Once;

use stream_ring::lockstep::{Consumer, Producer, StreamRing};

#[test]
fn write_appends_segments_in_order() {
    let (mut producer, mut consumer) = StreamRing::<f32, 2>::new(64);
    let (re, im) = ([1.0f64, 2.0, 3.0], [4.0f64, 5.0, 6.0]);
    assert!(producer.write(4, |w| {
        w.append_map(&re, |&v| [v as f32, -v as f32]);
        assert_eq!(w.left(), 1);
        w.append_with(1, |_| [0.5, -0.5]);
        assert_eq!(w.left(), 0);
    }));
    assert!(producer.write(3, |w| w.append_map(&im, |&v| [v as f32, -v as f32])));
    producer.flush();

    let (mut a, mut b) = ([0.0; 7], [0.0; 7]);
    assert!(consumer.pop_entire_slice(&mut [&mut a, &mut b]));
    assert_eq!(a, [1.0, 2.0, 3.0, 0.5, 4.0, 5.0, 6.0]);
    assert_eq!(b, a.map(|v| -v));
}

#[test]
fn write_too_large_calls_nothing() {
    let (mut producer, mut consumer) = StreamRing::<f32, 1>::new(64);
    assert!(producer.push_entire_slice(&[&[1.0; 62]]));
    assert!(!producer.write(3, |_| panic!("called for a write that doesn't fit")));
    assert_eq!(producer.slots(), 2);

    // Reserving more than it appends: the room left over stays free.
    assert!(producer.write(2, |w| w.append_with(1, |_| [2.0])));
    assert_eq!(producer.slots(), 1);
    producer.flush();
    assert_eq!(consumer.slots(), 63);
}

#[test]
fn write_of_nothing() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(64);
    assert!(producer.write(0, |w| assert_eq!(w.left(), 0)));
    assert!(producer.write(5, |_| {}));
    producer.flush();
    assert_eq!(consumer.slots(), 0);
    assert_eq!(producer.slots(), 64);
}

// A `len` whose bytes overflow fails, rather than wrapping to a size that fits.
#[test]
fn write_too_long_to_count_fails() {
    let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(64);
    let len = usize::MAX / 4 + 1; // times 4 bytes wraps to 0
    assert!(!producer.write(len, |_| panic!("called for a write that doesn't fit")));
    assert!(!producer.write(usize::MAX, |_| panic!(
        "called for a write that doesn't fit"
    )));
    assert!(producer.push([1]));
    producer.flush();
    assert_eq!(consumer.pop(), Some([1]));
    assert_eq!(consumer.pop(), None);
}

#[test]
#[should_panic = "appending more than the write reserved"]
fn write_appending_more_than_reserved_panics() {
    let (mut producer, _consumer) = StreamRing::<f32, 1>::new(64);
    producer.write(2, |w| w.append_map(&[1.0, 2.0, 3.0], |&v| [v]));
}

// The payload of the panics these tests make, kept out of the output.
struct Boom;

fn quiet_booms() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let report = panic::take_hook();
        panic::set_hook(Box::new(move |info| {
            if !info.payload().is::<Boom>() {
                report(info);
            }
        }));
    });
}

// A write of 100 in three segments, `append_with`, `append_map` and `append_with`, that panics as
// it makes element `at`.
fn write_panicking(producer: &mut Producer<u32, 1>, at: usize) {
    let values: Vec<u32> = (0..100).map(|i| 1000 + i).collect();
    let value = |i: usize| {
        if i == at {
            panic::panic_any(Boom);
        }
        [values[i]]
    };
    producer.write(100, |w| {
        w.append_with(13, &value);
        w.append_map(&(13..50).collect::<Vec<_>>(), |&i| value(i));
        w.append_with(50, |i| value(50 + i));
    });
}

fn pop_all(consumer: &mut Consumer<u32, 1>) -> Vec<u32> {
    let mut out = vec![0; consumer.slots()];
    assert!(consumer.pop_entire_slice(&mut [&mut out]));
    out
}

// After pushes of `before` elements, flushed or not, a write that panics at each element in turn
// is undone: the consumer sees the pushes before it and after it, and none of it. Covers a panic
// while staging, after the staged line went to the ring, among whole lines, and while finishing a
// line `flush` left partly visible.
#[test]
fn write_that_panics_is_undone() {
    quiet_booms();
    for before in [0, 2, 31, 32, 33, 45] {
        for flushed in [false, true] {
            for at in [0, 1, 12, 13, 29, 30, 31, 40, 49, 50, 62, 63, 64, 90, 99] {
                let (mut producer, mut consumer) = StreamRing::<u32, 1>::new(256);
                let pushed: Vec<u32> = (0..before).collect();
                assert!(producer.push_entire_slice(&[&pushed]));
                if flushed {
                    producer.flush();
                }
                let unwound =
                    panic::catch_unwind(AssertUnwindSafe(|| write_panicking(&mut producer, at)));
                assert!(unwound.is_err());

                // Released, only elements pushed before the write.
                producer.release();
                let seen = pop_all(&mut consumer);
                assert!(
                    pushed.starts_with(&seen),
                    "{before} {flushed} {at}: {seen:?}"
                );

                let after: Vec<u32> = (500..520).collect();
                assert!(producer.push_entire_slice(&[&after]));
                producer.flush();
                let mut all = seen;
                all.extend(pop_all(&mut consumer));
                assert_eq!(
                    all,
                    [pushed.clone(), after].concat(),
                    "{before} {flushed} {at}"
                );
                assert_eq!(producer.slots(), 256);
            }
        }
    }
}

// A panic that unwinds through the producer's owner: its drop flushes the pushes before the write,
// and none of the write.
#[test]
fn producer_dropped_by_a_panicking_write_flushes_none_of_it() {
    quiet_booms();
    for at in [5, 40, 70] {
        let (producer, mut consumer) = StreamRing::<u32, 1>::new(256);
        let unwound = panic::catch_unwind(AssertUnwindSafe(move || {
            let mut producer = producer;
            assert!(producer.push_entire_slice(&[&[1, 2, 3]]));
            write_panicking(&mut producer, at);
        }));
        assert!(unwound.is_err());
        assert_eq!(pop_all(&mut consumer), [1, 2, 3]);
    }
}

// The lines a write fills are in the ring, so a release publishes them, and the staged rest waits.
#[test]
fn release_publishes_the_front_of_a_write() {
    let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(128);
    assert!(producer.write(40, |w| {
        w.append_with(20, |i| [i as u32, !(i as u32)]);
        w.append_with(20, |i| [20 + i as u32, !(20 + i as u32)]);
    }));
    producer.release();
    assert_eq!(consumer.slots(), 32);
    producer.flush();
    assert_eq!(consumer.slots(), 40);
    for i in 0..40 {
        assert_eq!(consumer.pop(), Some([i, !i]));
    }
}
