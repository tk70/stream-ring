// A producer and a consumer thread, each pinned to a CPU of its own, running what the benchmark
// hands them, and the barrier that starts their timed parts together.

use crate::affinity::Cpu;
use std::hint;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

// Runs `produce` on the producer end on the first CPU and `consume` on the consumer end on the
// second, each on its own thread once it's pinned. Each calls `wait` on the `Start` it's handed,
// once, where its timed part begins: anything before, such as a warm-up, is the thread's own, and
// from there the two go on together. Returns what they return.
pub fn run<P: Send, C: Send, A: Send, B: Send>(
    [producer_cpu, consumer_cpu]: [Cpu; 2],
    (producer, consumer): (P, C),
    produce: impl FnOnce(P, &Start) -> A + Send,
    consume: impl FnOnce(C, &Start) -> B + Send,
) -> (A, B) {
    let start = &Start::default();
    thread::scope(|s| {
        let produced = s.spawn(move || {
            producer_cpu.pin();
            produce(producer, start)
        });
        let consumed = s.spawn(move || {
            consumer_cpu.pin();
            consume(consumer, start)
        });
        start.go();
        (produced.join().unwrap(), consumed.join().unwrap())
    })
}

// Starts two threads together without the OS: each says it's ready, then spins until the main
// thread, which spins until both are, says go. Both see the one store that says it, so neither
// starts ahead of the other. `std::sync::Barrier` would put the first one to sleep in the OS, and
// it would start late, waiting for the OS to wake it.
#[derive(Default)]
pub struct Start {
    ready: AtomicUsize,
    go: AtomicBool,
}

impl Start {
    // On each of the two threads, once: returns when the main thread says go.
    pub fn wait(&self) {
        self.ready.fetch_add(1, Ordering::Release);
        while !self.go.load(Ordering::Acquire) {
            hint::spin_loop();
        }
    }

    // On the main thread, once: says go once both threads wait.
    pub fn go(&self) {
        while self.ready.load(Ordering::Acquire) < 2 {
            hint::spin_loop();
        }
        self.go.store(true, Ordering::Release);
    }
}
