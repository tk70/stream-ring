#![allow(missing_docs)]

use std::{hint, thread};

use stream_ring::fixed::StreamRing;

#[test]
fn thread_elements() {
    const COUNT: u32 = 1000_000;
    let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(64);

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

#[test]
fn thread_slices() {
    const COUNT: usize = 1000_000;
    let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(64);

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
