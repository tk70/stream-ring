## stream-ring

Work in progress.

A portable single-producer single-consumer (SPSC) ring buffer for passing data between threads, built for ultra-low latency and high throughput use cases.

### Why another SPSC ring?

There are many SPSC ring libraries. What sets stream-ring apart is how it reads and writes the ring: with non-temporal loads and stores.

The aim is to keep the streaming itself from evicting the application's hot working set from the cache.

### Two kinds of ring

The crate offers two, one per module. Both carry several channels, owned by one producer and one consumer.

- **`lockstep`**: the channels advance together, with one head and one tail for all of them. Each element holds one value per channel. The channel count is fixed at compile time, and all channels share one capacity. Two policies, also chosen at compile time: the producer policy decides when pushes become visible to the consumer, and the consumer policy how the consumer reads the ring and what it leaves of it in the cache.
- **`independent`**: each channel is a ring of its own, with its own capacity, head and tail, and advances on its own. The channel count and the capacities are chosen at run time. Nothing is published automatically: the producer publishes with `release` or `flush`, and the consumer frees room with `release`.

More on both to come.
