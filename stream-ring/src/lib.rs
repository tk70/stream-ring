/// Rings whose channels advance independently: each channel is a ring of its own, with its own
/// capacity, head and tail. One producer and one consumer own all of them.
pub mod independent;
/// Rings whose channels advance in lockstep: one head and one tail for all of them, and each
/// element holds one value per channel.
pub mod lockstep;
pub mod nt;

mod abandoned;
mod dirty;
mod line;
mod ring;
mod writer;
