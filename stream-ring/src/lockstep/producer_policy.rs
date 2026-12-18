use super::shared::Shared;

/// When pushed elements become visible to the consumer. Chosen at compile time, like
/// [`ConsumerPolicy`](super::ConsumerPolicy) for the other end.
pub trait ProducerPolicy {
    /// Before a push's non-temporal stores. `written` is the end of the bytes already in the
    /// rings.
    fn before_emit<const N: usize>(_shared: &Shared<N>, _written: u64) {}

    /// After a push has written to the rings. `written` is the end of the bytes in them now.
    fn after_push<const N: usize>(_shared: &Shared<N>, _written: u64) {}
}

/// Every push is visible once it returns, apart from bytes staged until `flush`.
/// This enables better (more up-to-date) visibility on consumer side at the cost of some push latency.
/// Why: the `head` cursor `Release` store issued after non-temporal data stores needs to block until
/// data stores become visible.
pub struct Visibility;

impl ProducerPolicy for Visibility {
    fn after_push<const N: usize>(shared: &Shared<N>, written: u64) {
        shared.publish(written);
    }
}

/// A push makes the earlier pushes visible, the result of last push will not be visible.
/// This enables for better throughput and less store latency.
/// Why: the `head` cursor store has to block until previous non-temporal stores become visible.
/// Commiting the cursor after previous non-temporal stores and before current ones, enables
/// some of the latency to hide between pushes.
pub struct Performance;

impl ProducerPolicy for Performance {
    fn before_emit<const N: usize>(shared: &Shared<N>, written: u64) {
        shared.publish(written);
    }
}
