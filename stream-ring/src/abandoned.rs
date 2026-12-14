use core::sync::atomic::{Ordering, fence};
use std::sync::Arc;

/// Whether the consumer sharing `shared` was dropped.
pub(crate) fn by_consumer<S>(shared: &Arc<S>) -> bool {
    Arc::strong_count(shared) < 2
}

/// Whether the producer sharing `shared` was dropped. If so, everything it flushed is visible.
pub(crate) fn by_producer<S>(shared: &Arc<S>) -> bool {
    let abandoned = Arc::strong_count(shared) < 2;
    if abandoned {
        // `strong_count` is a Relaxed load. The fence pairs it with the Release decrement in
        // the producer's drop, so the flush in that drop is visible to the reads that follow.
        fence(Ordering::Acquire);
    }
    abandoned
}
