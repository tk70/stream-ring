## stream-ring

Work in progress.

A portable single-producer single-consumer (SPSC) ring buffer for passing data between threads, built for ultra-low latency and high throughput use cases.

```rust
use stream_ring::lockstep::StreamRing;

let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(1024);
assert!(producer.push_entire_slice(&[&[1, 2], &[10, 20]]));
producer.flush();
assert_eq!(consumer.pop(), Some([1, 10]));
assert_eq!(consumer.pop(), Some([2, 20]));
```

### Why another SPSC ring?

There are many SPSC ring libraries. What sets stream-ring apart is how it reads and writes the ring: with non-temporal loads and stores.

The aim is to keep the streaming itself from evicting the application's hot working set from the cache.

### Two kinds of ring

The crate offers two, one per module. Both carry several channels, owned by one producer and one consumer.

- **`lockstep`**: the channels advance together, with one head and one tail for all of them. Each element holds one value per channel. The channel count is fixed at compile time, and all channels share one capacity. Nothing is published automatically: the producer publishes with `release` or `flush`. The consumer sees each element whole across all channels, but can see a prefix of a push or `write`. The consumer policy, chosen at compile time, decides how the consumer reads the ring and what it leaves of it in the cache.
- **`independent`**: each channel is a ring of its own, with its own capacity, head and tail, and advances on its own. The channel count and the capacities are chosen at run time. Nothing is published automatically: the producer publishes with `release` or `flush`, and the consumer frees room with `release`.

In both, elements must have no padding: every byte initialized, as in `f32`, `[f32; 8]` or a `#[repr(C)]` struct with no gaps between fields. Lines go to the ring through vector registers, and an uninitialized padding byte there is undefined behaviour. The compiler can't check it.

More on both to come.
