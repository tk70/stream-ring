use super::raw_producer::Producer;

/// When pushed elements become visible to the consumer. Chosen at compile time.
pub trait Policy: Sized {
    /// Before a push's non-temporal stores.
    fn before_emit<const N: usize>(_producer: &Producer<N, Self>) {}

    /// After a push has written to the ring.
    fn after_push<const N: usize>(_producer: &Producer<N, Self>) {}
}

/// Every push is visible once it returns, apart from bytes staged until `flush`.
/// This enables better (more up-to-date) visibility on consumer side at the cost of some push latency.
/// Why: the `head` cursor `Release` store issued after non-temporal data stores needs to block until
/// data stores become visible.
pub struct Visibility;

impl Policy for Visibility {
    fn after_push<const N: usize>(producer: &Producer<N, Self>) {
        producer.publish();
    }
}

/// A push makes the earlier pushes visible, the result of last push will not be visible.
/// This enables for better throughput and less store latency.
/// Why: the `head` cursor store has to block until previous non-temporal stores become visible.
/// Commiting the cursor after previous non-temporal stores and before current ones, enables
/// some of the latency to hide between pushes.
pub struct Performance;

impl Policy for Performance {
    fn before_emit<const N: usize>(producer: &Producer<N, Self>) {
        producer.publish();
    }
}
