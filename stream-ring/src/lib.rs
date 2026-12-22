//! Bounded, multichannel ring buffers for a single producer and a single consumer (SPSC),
//! using *non-temporal* (streaming) memory operations.
//!
//! `stream-ring` targets real-time, low-latency, and high-throughput workloads where cache eviction matters.
//! It prioritizes producer throughput and latency over consumer and end-to-end latency.
//! Bypassing the cache can slow down the consumer if it has to fetch the data from DRAM.
//!
//! An example use case: a synthesizer's real-time audio thread streams a snapshot of thousands of individual
//! oscillator signals for each audio sample. A less latency-sensitive GUI thread reads the buffered snapshots
//! in bursts at its refresh rate (e.g., 60 Hz) to plot the signals.
//!
//! The audio thread relies heavily on keeping its working set in cache. With ordinary loads and stores, both
//! the audio thread's writes and the GUI's burst reads can evict that working set.
//!
//! To reduce cache pollution, `stream-ring` uses non-temporal stores and a target-specific
//! [default strategy for slice reads](lockstep::Auto):
//!
//! | Target | Producer stores | Consumer (slice) reads |
//! |---|---|---|
//! | x86-64 | `MOVNTDQ` or `VMOVNTDQ` | Copy, then evict source lines with `CLFLUSHOPT` if available |
//! | AArch64 | `STNP` | Issue a streaming prefetch (`PRFM PLDL1STRM`) before ordinary loads |
//! | Other | Ordinary stores | Ordinary loads |
//!
//! [`lockstep::NtLoad`] selects non-temporal loads instead: `MOVNTDQA` on x86-64 builds with SSE4.1 or `LDNP` on AArch64.
//!
//! The producer groups writes into 128-byte lines per channel. Each spans two 64-byte cache lines on most CPUs
//! or one 128-byte cache line on Apple silicon.
//!
//! Neither endpoint allocates during streaming or waits for the other.
//!
//! # Choosing a ring
//!
//! - [`lockstep`]: use for a single channel or for channels that advance together,
//!   such as the left and right channels of a stereo audio stream.
//! - [`independent`]: use when channels have different rates or capacities.
//!   Push and pop by index as if each channel were a separate ring. The rings share cursor storage,
//!   and `release` publishes changes across all channels with a single store fence.
//!
//! **Lockstep:** push one value per channel on every tick.
//!
//! ```
//! use stream_ring::lockstep::StreamRing;
//!
//! let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(1024);
//! assert!(producer.push([1, 10]));
//! producer.flush();
//! assert_eq!(consumer.pop(), Some([1, 10]));
//! ```
//!
//! **Independent:** push to channel 0 on every tick and to channel 1 on every fourth tick.
//!
//! ```
//! use stream_ring::independent::StreamRing;
//!
//! let (mut producer, mut consumer) = StreamRing::<u32>::new(&[256, 64]);
//! for tick in 1..=8 {
//!     assert!(producer.push(0, tick));
//!     if tick % 4 == 0 {
//!         assert!(producer.push(1, tick));
//!     }
//! }
//! producer.flush();
//! assert_eq!(consumer.pop(0), Some(1));
//! assert_eq!(consumer.pop(1), Some(4));
//! assert_eq!(consumer.pop(1), Some(8));
//! consumer.release();
//! ```
//!
//! A successful push reserves space immediately. Call `release` periodically to publish data already in the ring,
//! or `flush` to include the partial line the producer keeps locally. Dropping the producer flushes it.
//! For examples of how to hide store latency, see [`lockstep::Producer::release`] or [`independent::Producer::release`].
//!
//! # Element types
//!
//! `T` must implement `Copy`, have a nonzero size, and require at most 128-byte alignment.
//! Power-of-two sizes up to 128 bytes enable an optimized `push` and the `write` method.
//! For other sizes, `push` uses the same path as a slice push.
//! In-place reads require a power-of-two size so elements cannot straddle the end of the ring.

/// The channel count is set at run time. Each channel has its own capacity and read/write positions.
///
/// One producer and one consumer share all channels.
/// Methods taking a channel index panic if it is outside `0..channel_count()`.
///
/// Why not multiple single-channel rings? [`Producer::release`](independent::Producer::release) uses one
/// store fence for all changed channels, then publishes all write cursors. With nothing to publish,
/// it skips the fence. [`Consumer::release`](independent::Consumer::release) likewise batches read cursor updates.
///
/// Separate, cache-aligned arrays keep the producer's write cursors and the consumer's read cursors
/// from sharing cache lines, avoiding false sharing.
/// Within each array, adjacent channels' cursors are packed together so batched updates touch fewer cache lines.
///
/// ```
/// use stream_ring::independent::StreamRing;
///
/// let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64, 256]);
///
/// // Channel 0 gets 1..=34. Channel 1 gets just one value.
/// assert!(producer.push(0, 1));
/// assert!(producer.push(1, 100));
/// assert!(producer.write(0, 33, |w| {
///     w.append_with(33, |i| i as u32 + 2);
/// }));
///
/// producer.release(); // Only channel 0 has a full 128-byte line (32 u32s).
/// for n in 1..=32 {
///     assert_eq!(consumer.pop(0), Some(n));
/// }
/// assert_eq!(consumer.pop(0), None); // 33 and 34 are still staged.
/// assert_eq!(consumer.pop(1), None); // So is 100.
///
/// producer.flush(); // Publish both partial lines.
/// let mut rest = [0; 2];
/// assert!(consumer.pop_entire_slice(0, &mut rest));
/// assert_eq!(rest, [33, 34]);
/// assert_eq!(consumer.pop(1), Some(100));
/// consumer.release(); // Return space in both channels.
/// ```
pub mod independent;
/// The channel count is set at compile time. All channels share a capacity and read/write positions.
///
/// One element is `[T; N]`. Slice operations take one equally long slice per channel, matching the layout in memory.
/// Counts are per channel.
///
/// All `N` values of an element become visible together. A [`release`](lockstep::Producer::release)
/// may expose only a prefix of a push or write. The consumer can read any number of available elements.
/// Pops and chunk commits return space to the producer immediately.
///
/// Why not two separate rings? A lockstep ring shares a single pair of cursors and one publication fence across all channels.
///
/// Why not a single channel of tuples? A structure-of-arrays (SoA) layout often offers better cache locality
/// and SIMD performance than an array of structures (AoS) when processing channels individually.
///
/// ```
/// use stream_ring::lockstep::StreamRing;
///
/// let (mut producer, mut consumer) = StreamRing::<u32, 2>::new(64);
///
/// // Each element pairs a number with its square.
/// assert!(producer.push([1, 1]));
/// assert!(producer.write(33, |w| {
///     w.append_with(33, |i| {
///         let n = i as u32 + 2;
///         [n, n * n]
///     });
/// }));
///
/// producer.release(); // 32 elements fill one 128-byte line per channel.
/// for n in 1..=32 {
///     assert_eq!(consumer.pop(), Some([n, n * n]));
/// }
/// assert_eq!(consumer.pop(), None); // The last two pairs are still staged.
///
/// producer.flush(); // Publish both partial lines.
/// let mut numbers = [0; 2];
/// let mut squares = [0; 2];
/// assert!(consumer.pop_entire_slice(&mut [&mut numbers, &mut squares]));
/// assert_eq!(numbers, [33, 34]);
/// assert_eq!(squares, [33 * 33, 34 * 34]);
/// ```
pub mod lockstep;
pub mod nt;

mod abandoned;
mod dirty;
mod line;
mod ring;
mod writer;
