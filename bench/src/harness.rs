// A producer and a consumer thread, each pinned to a CPU of its own, running what the benchmark
// hands them.

use crate::affinity::Cpu;
use std::hint;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

// Runs `produce` on the producer end on the first CPU and `consume` on the consumer end on the
// second, each on its own thread, started together once both are pinned. Returns what they return.
pub fn run<P: Send, C: Send, A: Send, B: Send>(
    [producer_cpu, consumer_cpu]: [Cpu; 2],
    (producer, consumer): (P, C),
    produce: impl FnOnce(P) -> A + Send,
    consume: impl FnOnce(C) -> B + Send,
) -> (A, B) {
    let arrived = &AtomicUsize::new(0);
    thread::scope(|s| {
        let produced = s.spawn(move || {
            producer_cpu.pin();
            start(arrived);
            produce(producer)
        });
        let consumed = s.spawn(move || {
            consumer_cpu.pin();
            start(arrived);
            consume(consumer)
        });
        (produced.join().unwrap(), consumed.join().unwrap())
    })
}

// Spins until both threads have arrived. `std::sync::Barrier` would put the first one to sleep in
// the OS, and it would start late, waiting for the OS to wake it.
fn start(arrived: &AtomicUsize) {
    arrived.fetch_add(1, Ordering::AcqRel);
    while arrived.load(Ordering::Acquire) < 2 {
        hint::spin_loop();
    }
}
