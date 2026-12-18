// Through the hooks, on a buffer laid out as a ring is: from every offset in a ring line, every
// length up to three lines. Each policy copies exactly the bytes asked for, and its hints and
// flushes land only on what a run allows.

use core::any::type_name;
use std::cell::RefCell;

use super::*;

thread_local! {
    // What `prefetch` and `flush` were called with on this thread, in order.
    static ISSUED: RefCell<Vec<(Op, usize)>> = const { RefCell::new(Vec::new()) };
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Op {
    Prefetch,
    Flush,
}

pub(super) fn issued(op: Op, p: *const u8) {
    ISSUED.with_borrow_mut(|issued| issued.push((op, p.addr())));
}

// What was issued since the last call, at offsets from `base`.
fn take_issued(base: *const u8) -> Vec<(Op, usize)> {
    let issued = ISSUED.take();
    issued
        .into_iter()
        .map(|(op, at)| (op, at - base.addr()))
        .collect()
}

// Four ring lines, aligned as a ring's are.
#[repr(align(128))]
struct Lines([u8; 4 * LINE]);

impl Lines {
    // Never 0, the untouched value.
    fn numbered() -> Self {
        let mut lines = Self([0; 4 * LINE]);
        for (i, byte) in lines.0.iter_mut().enumerate() {
            *byte = (i % 255 + 1) as u8;
        }
        lines
    }

    // Whether the bytes outside `at..at + len` are all untouched.
    fn untouched_around(&self, at: usize, len: usize) -> bool {
        let (before, rest) = self.0.split_at(at);
        before.iter().chain(&rest[len..]).all(|&b| b == 0)
    }
}

// Where a hinting policy prefetches for a run: before each piece, at the run's start and at each
// cache line boundary inside it.
fn prefetches(at: usize, len: usize) -> Vec<(Op, usize)> {
    let boundaries = (at + 1..at + len).filter(|a| a.is_multiple_of(CACHE_LINE));
    let starts = (len > 0).then_some(at).into_iter().chain(boundaries);
    starts.map(|a| (Op::Prefetch, a)).collect()
}

// What a flushing policy flushes for a run: both cache lines of each ring line the run reaches
// the end of, the line it starts inside included, in order. Nothing where the CPU can't flush.
fn flushes(at: usize, len: usize) -> Vec<(Op, usize)> {
    if !nt::can_flush() {
        return Vec::new();
    }
    let lines = (at / LINE * LINE..).step_by(LINE);
    let lines = lines.take_while(|line| line + LINE <= at + len);
    let halves = lines.flat_map(|line| [line, line + CACHE_LINE]);
    halves.map(|a| (Op::Flush, a)).collect()
}

fn nothing(_: usize, _: usize) -> Vec<(Op, usize)> {
    Vec::new()
}

// `C` against what its copies and releases should issue.
fn check<C: ConsumerPolicy>(
    copy_issues: fn(usize, usize) -> Vec<(Op, usize)>,
    release_issues: fn(usize, usize) -> Vec<(Op, usize)>,
) {
    let policy = type_name::<C>();
    let src = Lines::numbered();
    let base = src.0.as_ptr();
    take_issued(base);
    for at in 0..LINE {
        for len in 0..=3 * LINE {
            for dst_at in [0, 3] {
                let mut dst = Lines([0; 4 * LINE]);
                let to = dst.0[dst_at..][..len].as_mut_ptr();
                // SAFETY: inside `src`, whose ring lines are aligned as a ring's, and inside `dst`.
                unsafe { C::copy(to, base.add(at), len) };
                let case = format!("{policy}: copy at {at}, len {len}, to {dst_at}");
                assert_eq!(dst.0[dst_at..][..len], src.0[at..][..len], "{case}");
                assert!(dst.untouched_around(dst_at, len), "{case}");
                assert_eq!(take_issued(base), copy_issues(at, len), "{case}");
            }
            // SAFETY: as above.
            unsafe { C::before_release(base.add(at), len) };
            let case = format!("{policy}: release at {at}, len {len}");
            assert_eq!(take_issued(base), release_issues(at, len), "{case}");
        }
    }
}

#[test]
fn auto() {
    // `nt::load_bytes` issues its own hints and flushes, not through `prefetch` and `flush`.
    check::<Auto>(nothing, nothing);
}

#[test]
fn memcpy() {
    check::<Memcpy>(nothing, nothing);
}

#[test]
fn prefetch_nt() {
    check::<PrefetchNt>(prefetches, nothing);
}

#[test]
fn nt_load() {
    check::<NtLoad>(nothing, nothing);
}

#[test]
fn flush_lagged() {
    check::<FlushLagged>(flushes, flushes);
}

#[test]
fn flush_after() {
    check::<FlushAfter>(flushes, flushes);
}
