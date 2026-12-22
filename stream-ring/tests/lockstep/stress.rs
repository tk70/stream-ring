use std::{hint, thread};

use stream_ring::lockstep::{Producer, StreamRing};

// Each releasing after every push, and before: then the newest push waits, which a full ring has
// to publish.
#[test]
fn thread_elements_release_after() {
    thread_elements::<false>();
}

#[test]
fn thread_elements_release_before() {
    thread_elements::<true>();
}

#[test]
fn thread_slices_release_after() {
    thread_slices::<false>();
}

#[test]
fn thread_slices_release_before() {
    thread_slices::<true>();
}

#[test]
fn thread_odd_sized_elements_release_after() {
    thread_odd_sized_elements::<false>();
}

#[test]
fn thread_odd_sized_elements_release_before() {
    thread_odd_sized_elements::<true>();
}

#[test]
fn thread_writes_release_after() {
    thread_writes::<false>();
}

#[test]
fn thread_writes_release_before() {
    thread_writes::<true>();
}

// `push`, with a release before it or after it, as `BEFORE` says.
fn released<T: Copy, const N: usize, const BEFORE: bool, R>(
    producer: &mut Producer<T, N>,
    push: impl FnOnce(&mut Producer<T, N>) -> R,
) -> R {
    if BEFORE {
        producer.release();
    }
    let result = push(producer);
    if !BEFORE {
        producer.release();
    }
    result
}

fn thread_elements<const BEFORE: bool>() {
    const COUNT: u32 = 1_000_000;
    let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(64);

    let writer = thread::spawn(move || {
        let mut sent = 0;
        while sent < COUNT {
            if released::<_, 2, BEFORE, _>(&mut producer, |p| p.push([sent, !sent])) {
                sent += 1;
            } else {
                hint::spin_loop();
            }
        }
        producer.flush();
    });

    let mut received = 0;
    while received < COUNT {
        match consumer.pop() {
            Some(value) => {
                assert_eq!(value, [received, !received]);
                received += 1;
            }
            None => hint::spin_loop(),
        }
    }
    writer.join().unwrap();
}

fn thread_slices<const BEFORE: bool>() {
    const COUNT: usize = 1_000_000;
    let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(64);

    let writer = thread::spawn(move || {
        let data: Vec<u32> = (0..COUNT as u32).collect();
        let inverted: Vec<u32> = data.iter().map(|x| !x).collect();
        let mut sent = 0;
        while sent < COUNT {
            let end = (sent + 7).min(COUNT);
            sent += released::<_, 2, BEFORE, _>(&mut producer, |p| {
                p.push_partial_slice(&[&data[sent..end], &inverted[sent..end]])
            });
        }
        producer.flush();
    });

    let (mut a, mut b) = ([0; 5], [0; 5]);
    let mut received = 0;
    while received < COUNT {
        let n = consumer.pop_partial_slice(&mut [&mut a, &mut b]);
        for (i, (x, y)) in a[..n].iter().zip(&b[..n]).enumerate() {
            assert_eq!(*x, (received + i) as u32);
            assert_eq!(*y, !x);
        }
        received += n;
    }
    writer.join().unwrap();
}

// 12 bytes, so elements straddle lines and the ring end.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct OddSizedType(u32, u32, u32);

impl OddSizedType {
    fn nth(n: u32) -> Self {
        Self(3 * n, 3 * n + 1, 3 * n + 2)
    }
}

// Pushes of 1 to 40 elements, some spanning several lines, and a flush after every 8th push,
// which leaves a line partly visible.
fn thread_odd_sized_elements<const BEFORE: bool>() {
    const COUNT: u32 = 300_000;
    let (mut producer, mut consumer) = StreamRing::<OddSizedType, 1>::new(40);

    let writer = thread::spawn(move || {
        let data: Vec<OddSizedType> = (0..COUNT).map(OddSizedType::nth).collect();
        let (mut sent, mut pushes) = (0, 0);
        while sent < data.len() {
            let end = (sent + 1 + pushes % 40).min(data.len());
            if released::<_, 1, BEFORE, _>(&mut producer, |p| {
                p.push_entire_slice(&[&data[sent..end]])
            }) {
                sent = end;
                pushes += 1;
                if pushes.is_multiple_of(8) {
                    producer.flush();
                }
            } else {
                hint::spin_loop();
            }
        }
        producer.flush();
    });

    let mut output = [OddSizedType::default(); 9];
    let mut received = 0;
    while received < COUNT {
        let n = consumer.pop_partial_slice(&mut [&mut output]);
        for (i, value) in output[..n].iter().enumerate() {
            assert_eq!(*value, OddSizedType::nth(received + i as u32));
        }
        received += n as u32;
    }
    writer.join().unwrap();
}

// Writes of 1 to 61 elements of 8 bytes, each in three segments, appended either way, so they end
// inside lines and wrap the ring. The consumer reads whole writes only: a write that is visible
// at all is visible whole.
fn thread_writes<const BEFORE: bool>() {
    const COUNT: u64 = 1_000_000;
    let (mut producer, mut consumer) = StreamRing::<u64, 2>::new(96);

    let writer = thread::spawn(move || {
        let (mut sent, mut writes) = (0u64, 0u64);
        while sent < COUNT {
            let len = (1 + writes % 61).min(COUNT - sent) as usize;
            let (a, b) = (len / 3, 2 * len / 3);
            let base = sent;
            let wrote = released::<_, 2, BEFORE, _>(&mut producer, |p| {
                p.write(len, |w| {
                    w.append_with(a, |i| [base + i as u64, !(base + i as u64)]);
                    let middle: Vec<u64> = (base + a as u64..base + b as u64).collect();
                    w.append_map(&middle, |&v| [v, !v]);
                    w.append_with(len - b, |i| {
                        let v = base + (b + i) as u64;
                        [v, !v]
                    });
                })
            });
            if wrote {
                sent += len as u64;
                writes += 1;
            } else {
                hint::spin_loop();
            }
        }
        producer.flush();
    });

    let mut received = 0u64;
    let mut writes = 0u64;
    while received < COUNT {
        let len = (1 + writes % 61).min(COUNT - received) as usize;
        let (mut a, mut b) = (vec![0; len], vec![0; len]);
        let slots = consumer.slots();
        // Whole writes only: what is visible ends on a write's end.
        assert!(
            slots == 0 || slots >= len,
            "a write seen in part: {slots} of {len}"
        );
        if consumer.pop_entire_slice(&mut [&mut a, &mut b]) {
            for i in 0..len {
                assert_eq!(a[i], received + i as u64);
                assert_eq!(b[i], !a[i]);
            }
            received += len as u64;
            writes += 1;
        } else {
            hint::spin_loop();
        }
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

#[test]
fn thread_packets_larger_than_a_line() {
    const COUNT: u32 = 100_000;
    let (mut producer, mut consumer) = StreamRing::<Packet, 2>::new(4);

    let writer = thread::spawn(move || {
        for n in 0..COUNT {
            while !producer.push([Packet::nth(n), Packet::nth(!n)]) {
                hint::spin_loop();
            }
            if n % 3 == 0 {
                producer.release();
            }
        }
        // Dropping flushes the staged rest.
    });

    for n in 0..COUNT {
        let packets = loop {
            match consumer.pop() {
                Some(packets) => break packets,
                None => hint::spin_loop(),
            }
        };
        assert_eq!(packets, [Packet::nth(n), Packet::nth(!n)]);
    }
    writer.join().unwrap();
}
