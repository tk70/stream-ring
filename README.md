# stream-ring

Bounded, multichannel ring buffers for a single producer and a single consumer (SPSC),
using *non-temporal* (streaming) memory operations.

`stream-ring` targets real-time, low-latency, and high-throughput workloads where cache eviction matters.
It prioritizes producer throughput and latency over consumer and end-to-end latency.
Neither endpoint allocates during streaming or waits for the other.

## Why another SPSC ring?

Consider a real-time audio thread that streams thousands of oscillator signals to a GUI for visualization.
The GUI reads the stream in bursts at its refresh rate. The audio thread relies on keeping its working set
in cache, but both writing the stream and reading it can evict data the audio thread needs.

To reduce cache pollution, `stream-ring` groups writes into 128-byte lines per channel and uses
non-temporal stores where supported. The trade-off is that the consumer may have to fetch data from DRAM.

| Target | Producer stores | Consumer reads |
|---|---|---|
| x86-64 | `MOVNTDQ` or `VMOVNTDQ` | Copy, then evict source lines with `CLFLUSHOPT` if available |
| AArch64 | `STNP` | Streaming prefetch (`PRFM PLDL1STRM`) before ordinary loads |
| Other | Ordinary stores | Ordinary loads |

`lockstep` also lets you choose a consumer policy at compile time. For example, `lockstep::NtLoad`
uses `MOVNTDQA` on x86-64 builds with SSE4.1 or `LDNP` on AArch64.

## Choosing a ring

**`lockstep`** — Use for one channel or for channels that advance together, such as stereo audio.
The channel count is set at compile time. All channels share a capacity and read/write positions.
Push one slice per channel and pop one value from each channel together:

```rust
use stream_ring::lockstep::StreamRing;

let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(1024);
assert!(producer.push_entire_slice(&[&[1, 2], &[10, 20]]));
producer.flush();
assert_eq!(consumer.pop(), Some([1, 10]));
assert_eq!(consumer.pop(), Some([2, 20]));
```

**`independent`** — Use when channels have different rates or capacities. Choose the channel count
and capacities at run time. Each channel has its own cursors, but one producer `release` publishes
all changed cursors with a single store fence.

```rust
use stream_ring::independent::StreamRing;

let (mut producer, mut consumer) = StreamRing::<u32>::new(&[256, 64]);
for tick in 1..=8 {
    assert!(producer.push(0, tick));
    if tick % 4 == 0 {
        assert!(producer.push(1, tick));
    }
}
producer.flush();
assert_eq!(consumer.pop(0), Some(1));
assert_eq!(consumer.pop(1), Some(4));
assert_eq!(consumer.pop(1), Some(8));
consumer.release(); // Return space in both channels.
```

## In practice: 4,096 oscillators in [Fission](https://www.youtube.com/@FissionSynth)

On an Apple M3 Max running macOS, Fission played a sustained note at 96 kHz in 64-sample blocks.
For each sample, the real-time audio thread streamed a snapshot of all 4,096 oscillator signals.
The GUI copied the snapshots into mapped GPU memory to draw the oscillator plot.

**Wall time per audio block** (666.7 µs deadline). The increase is relative to each build with the plot off.

| Ring | Percentile | Plot off | Plot on | Increase |
|---|---|---:|---:|---:|
| `stream-ring` | p50 | 381.3 µs | 409.8 µs | +28.5 µs (+7.5%) |
| `rtrb` | p50 | 382.6 µs | 434.2 µs | +51.5 µs (+13.5%) |
| `stream-ring` | p99.9 | 483.9 µs | 534.5 µs | +50.6 µs (+10.5%) |
| `rtrb` | p99.9 | 485.1 µs | 606.6 µs | +121.5 µs (+25.0%) |

Both builds used prefaulted rings and the same signal conversion. `stream-ring` (`lockstep`, `fb480a0`)
published once at the start of each audio block; `rtrb` 0.4.1 published after each sample's snapshot.

Each configuration ran five times for 20 seconds after warm-up. The p50 is the median of the five run medians;
p99.9 is the nearest-rank percentile across all 150,000 blocks per configuration. Neither build missed a deadline.

