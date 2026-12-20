// What `write` does with a `len` too long to count, and what a panic in `fill` leaves.

use std::panic::{self, AssertUnwindSafe};
use std::sync::Once;

use stream_ring::independent::{Consumer, Producer, StreamRing};

// A `len` whose bytes overflow fails, rather than wrapping to a size that fits.
#[test]
fn write_too_long_to_count_fails() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    let len = usize::MAX / 4 + 1; // times 4 bytes wraps to 0
    assert!(!producer.write(0, len, |_| panic!("called for a write that doesn't fit")));
    assert!(!producer.write(0, usize::MAX, |_| panic!(
        "called for a write that doesn't fit"
    )));
    assert!(producer.push(0, 1));
    producer.flush();
    assert_eq!(consumer.pop(0), Some(1));
    assert_eq!(consumer.pop(0), None);
}

#[test]
fn write_of_nothing() {
    let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64]);
    assert!(producer.write(0, 0, |w| assert_eq!(w.left(), 0)));
    assert!(producer.write(0, 5, |_| {}));
    producer.flush();
    assert_eq!(consumer.slots(0), 0);
    assert_eq!(producer.slots(0), 64);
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

// A write of 100 to channel 1 in three segments, `append_with`, `append_map` and `append_with`,
// that panics as it makes element `at`.
fn write_panicking(producer: &mut Producer<u32>, at: usize) {
    let values: Vec<u32> = (0..100).map(|i| 1000 + i).collect();
    let value = |i: usize| {
        if i == at {
            panic::panic_any(Boom);
        }
        values[i]
    };
    producer.write(1, 100, |w| {
        w.append_with(13, &value);
        w.append_map(&(13..50).collect::<Vec<_>>(), |&i| value(i));
        w.append_with(50, |i| value(50 + i));
    });
}

fn pop_all(consumer: &mut Consumer<u32>, channel: usize) -> Vec<u32> {
    let mut out = vec![0; consumer.slots(channel)];
    assert!(consumer.pop_entire_slice(channel, &mut out));
    out
}

// After pushes of `before` elements, flushed or not, a write that panics at each element in turn
// is undone: the consumer sees the pushes before it and after it, and none of it. Covers a panic
// while staging, after the staged line went to the ring, among whole lines, and while finishing a
// line `flush` left partly visible. A release after the panic publishes what of the pushes before
// is in the ring, even what the undone write put there.
#[test]
fn write_that_panics_is_undone() {
    quiet_booms();
    for before in [0, 2, 31, 32, 33, 45] {
        for flushed in [false, true] {
            for at in [0, 1, 12, 13, 29, 30, 31, 40, 49, 50, 62, 63, 64, 90, 99] {
                let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64, 256]);
                let pushed: Vec<u32> = (0..before).collect();
                assert!(producer.push_entire_slice(1, &pushed));
                if flushed {
                    producer.flush();
                }
                let unwound =
                    panic::catch_unwind(AssertUnwindSafe(|| write_panicking(&mut producer, at)));
                assert!(unwound.is_err());

                producer.release();
                let seen = pop_all(&mut consumer, 1);
                assert!(
                    pushed.starts_with(&seen),
                    "{before} {flushed} {at}: {seen:?}"
                );
                // What the ring held before the write is published: only the staged rest can wait.
                let in_ring = if flushed { before } else { before / 32 * 32 } as usize;
                assert!(seen.len() >= in_ring, "{before} {flushed} {at}: {seen:?}");

                let after: Vec<u32> = (500..520).collect();
                assert!(producer.push_entire_slice(1, &after));
                producer.flush();
                let mut all = seen;
                all.extend(pop_all(&mut consumer, 1));
                assert_eq!(
                    all,
                    [pushed.clone(), after].concat(),
                    "{before} {flushed} {at}"
                );
                consumer.release();
                assert_eq!(producer.slots(1), 256);
                assert_eq!(consumer.slots(0), 0);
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
        let (producer, mut consumer) = StreamRing::<u32>::new(&[64, 256]);
        let unwound = panic::catch_unwind(AssertUnwindSafe(move || {
            let mut producer = producer;
            assert!(producer.push_entire_slice(1, &[1, 2, 3]));
            write_panicking(&mut producer, at);
        }));
        assert!(unwound.is_err());
        assert_eq!(pop_all(&mut consumer, 1), [1, 2, 3]);
    }
}
