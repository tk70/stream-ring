use std::{hint, thread};

use stream_ring::lockstep::{Performance, ProducerPolicy, StreamRing, Visibility};

// Each under both policies: `Performance` holds back a line, which a full ring has to publish.
#[test]
fn thread_elements_visibility() {
    thread_elements::<Visibility>();
}

#[test]
fn thread_elements_performance() {
    thread_elements::<Performance>();
}

#[test]
fn thread_slices_visibility() {
    thread_slices::<Visibility>();
}

#[test]
fn thread_slices_performance() {
    thread_slices::<Performance>();
}

#[test]
fn thread_odd_sized_elements_visibility() {
    thread_odd_sized_elements::<Visibility>();
}

#[test]
fn thread_odd_sized_elements_performance() {
    thread_odd_sized_elements::<Performance>();
}

fn thread_elements<P: ProducerPolicy + Send + 'static>() {
    const COUNT: u32 = 1000_000;
    let (mut producer, mut consumer) = StreamRing::<u32, 2, P>::new(64);

    let writer = thread::spawn(move || {
        let mut sent = 0;
        while sent < COUNT {
            if producer.push([sent, !sent]) {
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

fn thread_slices<P: ProducerPolicy + Send + 'static>() {
    const COUNT: usize = 1000_000;
    let (mut producer, mut consumer) = StreamRing::<u32, 2, P>::new(64);

    let writer = thread::spawn(move || {
        let data: Vec<u32> = (0..COUNT as u32).collect();
        let inverted: Vec<u32> = data.iter().map(|x| !x).collect();
        let mut sent = 0;
        while sent < COUNT {
            let end = (sent + 7).min(COUNT);
            sent += producer.push_partial_slice(&[&data[sent..end], &inverted[sent..end]]);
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
fn thread_odd_sized_elements<P: ProducerPolicy + Send + 'static>() {
    const COUNT: u32 = 300_000;
    let (mut producer, mut consumer) = StreamRing::<OddSizedType, 1, P>::new(40);

    let writer = thread::spawn(move || {
        let data: Vec<OddSizedType> = (0..COUNT).map(OddSizedType::nth).collect();
        let (mut sent, mut pushes) = (0, 0);
        while sent < data.len() {
            let end = (sent + 1 + pushes % 40).min(data.len());
            if producer.push_entire_slice(&[&data[sent..end]]) {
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
