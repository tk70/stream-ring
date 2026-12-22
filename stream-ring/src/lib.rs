//! Bounded, multichannel ring buffers for a single producer and a single consumer (SPSC),
//! utilizing *non-temporal* (streaming) memory operations.
//!
//! A typical use case is a real-time producer that reuses the same working set
//! on every iteration and streams results to a less latency-sensitive consumer.
//! With ordinary loads and stores, both writing and reading the ring can evict
//! data the producer needs for its next iteration.
//!
//! To reduce cache pollution, the `stream-ring` producer uses non-temporal stores on x86-64
//! and AArch64. For slice reads, the [default strategy](lockstep::Auto) uses
//! streaming prefetch on AArch64 and post-copy eviction on x86-64 with
//! `CLFLUSHOPT`. [`lockstep::NtLoad`] selects non-temporal loads where supported.
//!
//! The producer writes full lines of 128 bytes per channel. This lets one
//! write path cover two cache lines on most CPUs or one on Apple silicon.
//!
//! Neither endpoint allocates during streaming or waits for the other.
//!
//! # Choosing a ring
//!
//! - [`lockstep`]: use for a single channel or for channels that advance
//!   together, like the left and right channels of a stereo audio stream.
//! - [`independent`]: use when channels have different rates or capacities.
//!   Push and pop by index as if each channel were a separate ring. The rings
//!   share cursor storage, and one producer `release` uses a single store
//!   fence to publish changes across all channels.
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
//! A successful push reserves space immediately. Call `release` periodically
//! to publish data already in the ring, or `flush` to include the partial line
//! the producer keeps locally. Dropping the producer flushes it.
//!
//! # Element types
//!
//! Use `Copy` types without padding, such as `u32` or `[f32; 8]`. Any nonzero size
//! works, with an alignment of at most 128 bytes. Choose a power-of-two size for
//! in-place reads: other sizes can straddle the end of the ring. The `write` methods,
//! which build lines from whole elements, take power-of-two sizes of at most 128 bytes.

/// Independently sized channels selected by index at run time.
///
/// One producer and one consumer share all channels. Each channel has its own
/// read and write positions. Methods taking a channel index panic if it is
/// outside `0..channel_count()`.
///
/// ```
/// use stream_ring::independent::StreamRing;
///
/// let (mut producer, mut consumer) = StreamRing::<u32>::new(&[64, 256]);
/// assert!(producer.push(0, 7));
/// assert!(producer.push_entire_slice(1, &[10, 20]));
/// producer.flush();
///
/// assert_eq!(consumer.pop(1), Some(10));
/// assert_eq!(consumer.pop(0), Some(7));
/// consumer.release(); // Return space in both channels.
/// ```
pub mod independent;
/// A fixed number of channels with a shared capacity and shared read and write positions.
///
/// One element is `[T; N]`. Slice operations take one equally long slice per
/// channel, matching the layout in memory. Counts are per channel.
///
/// Elements become visible one by one across all channels, not one push at a
/// time: the consumer can see a prefix of a push or write, and read any number
/// of elements. Pops and chunk commits return space to the producer immediately.
///
/// For example, push separate left and right audio buffers and pop one
/// stereo frame at a time:
///
/// ```
/// use stream_ring::lockstep::StreamRing;
///
/// let (mut producer, mut consumer) = StreamRing::<f32, 2>::new(1024);
/// let left = [0.25, 0.5];
/// let right = [-0.5, 0.0];
/// assert!(producer.push_entire_slice(&[&left, &right]));
/// producer.flush();
///
/// assert_eq!(consumer.pop(), Some([0.25, -0.5]));
/// assert_eq!(consumer.pop(), Some([0.5, 0.0]));
/// ```
pub mod lockstep;
pub mod nt;

mod abandoned;
mod dirty;
mod line;
mod ring;
mod writer;
