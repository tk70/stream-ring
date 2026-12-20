use core::hint::cold_path;
use core::ptr;

use crate::line::{LINE_BYTES, Line};
use crate::nt;
use crate::ring::RingPtr;

/// The producer side of `N` rings that advance together: the bytes written to them, and the bytes
/// staged, one line for each ring, until the line is full. Full lines go to the rings with
/// non-temporal stores.
///
/// The caller keeps the staging lines and the rings where its cache lines want them, and passes
/// them in. It checks room, and decides what of `written` the consumer gets to see, and when.
pub(crate) struct Writer {
    staged: u64,  // nonzero only while `written` is a multiple of LINE_BYTES
    written: u64, // end of the bytes in the rings
}

/// A position of a [`Writer`]'s stream, from [`Writer::mark`].
#[derive(Clone, Copy)]
pub(crate) struct Mark {
    written: u64,
    staged: u64,
}

impl Writer {
    pub(crate) const fn new() -> Self {
        Self {
            staged: 0,
            written: 0,
        }
    }

    /// Bytes staged, after `written`.
    #[inline]
    pub(crate) fn staged(&self) -> u64 {
        self.staged
    }

    /// End of the bytes in the rings: what the consumer may be given.
    #[inline]
    pub(crate) fn written(&self) -> u64 {
        self.written
    }

    /// Where the stream is, for [`roll_back`](Self::roll_back) to return to.
    #[inline]
    pub(crate) fn mark(&self) -> Mark {
        Mark {
            written: self.written,
            staged: self.staged,
        }
    }

    /// Returns to `mark`, dropping what was appended since: for a write whose `fill` panicked.
    /// What lies past the end in the rings or the staging line is garbage nobody reads.
    ///
    /// The bytes staged at `mark` may be gone from the staging line: once their line went to the
    /// rings, staging took later elements. Then the rings hold them, so they stay written, and
    /// the line is left partly visible, as after `flush_staged`. `append` records the state as
    /// soon as it sends a staged line, so `written` tells whether it did.
    #[inline]
    pub(crate) fn roll_back(&mut self, mark: Mark) {
        if mark.staged != 0 && self.written != mark.written {
            self.written = mark.written + mark.staged;
            self.staged = 0;
        } else {
            self.written = mark.written;
            self.staged = mark.staged;
        }
    }

    /// Bytes that can be written while the consumer is at `tail`, in rings of `capacity` bytes.
    /// Staged bytes count as used, so `flush_staged` never needs room of its own.
    #[inline]
    pub(crate) fn room(&self, capacity: u64, tail: u64) -> u64 {
        debug_assert!(self.written >= tail);
        let ring_room = capacity - (self.written - tail);

        // Must subtract staged capacity, in case the user fills entire ring and then issues `flush()` with stage non-empty.
        debug_assert!(ring_room >= self.staged);
        ring_room - self.staged
    }

    /// Writes `len` elements from each of `input`, and returns whether `written` moved. Never
    /// publishes.
    ///
    /// # Safety
    /// Each of `input` points at `len` elements, which take at most [`room`](Self::room) bytes.
    /// `rings` are alive, and are the rings `staging` stages for.
    #[inline]
    pub(crate) unsafe fn write<T, const N: usize>(
        &mut self,
        staging: &mut [Line; N],
        rings: &[RingPtr; N],
        input: [*const T; N],
        len: usize,
    ) -> bool {
        let byte_len = (len * size_of::<T>()) as u64;

        if self.staged + byte_len < LINE_BYTES && self.written.is_multiple_of(LINE_BYTES) {
            // Only add to the staged line. Nothing reaches the rings.
            self.stage(staging, input, 0, len as u64);
            return false;
        }

        let written = self.written;
        self.write_slow(staging, rings, input.map(|p| p.cast()), byte_len);
        self.written != written
    }

    // Out of line, so `write` stays small enough to inline into the typed push.
    #[inline(never)]
    fn write_slow<const N: usize>(
        &mut self,
        staging: &mut [Line; N],
        rings: &[RingPtr; N],
        input: [*const u8; N],
        byte_len: u64,
    ) {
        debug_assert!(self.staged == 0 || self.staged + byte_len >= LINE_BYTES);

        let mut head = self.written;

        let start = head + self.staged; // stream position of input[0]
        let end = start + byte_len;

        // The user might have used `flush` leaving the line partially visible. Finish it with plain stores.
        let partially_visible = head % LINE_BYTES;
        if partially_visible != 0 {
            cold_path();
            let count = (LINE_BYTES - partially_visible).min(byte_len);
            copy_to_rings(rings, input, head, count);
            head += count;
        }

        // If staging has started, keep staging until the line is full.
        if self.staged != 0 {
            self.stage(staging, input, 0, LINE_BYTES - self.staged);
            emit_line(rings, staged_lines(staging), 0, head);
            self.staged = 0;
            head += LINE_BYTES;
        }

        // Emit full lines with non-temporal stores directly.
        while end - head >= LINE_BYTES {
            emit_line(rings, input, head - start, head);
            head += LINE_BYTES;
        }

        // Stage what is left
        let left = end - head;
        if left != 0 {
            self.stage(staging, input, byte_len - left, left);
        }

        self.written = head;
    }

    /// `write` for one element of a power-of-two size, which never crosses a line boundary.
    /// Returns whether `written` moved.
    ///
    /// # Safety
    /// `size_of::<T>()` is a power of two, at most `LINE_BYTES`, and at most [`room`](Self::room).
    /// `rings` are alive, and are the rings `staging` stages for.
    #[inline]
    pub(crate) unsafe fn write_single<T: Copy, const N: usize>(
        &mut self,
        staging: &mut [Line; N],
        rings: &[RingPtr; N],
        value: [T; N],
    ) -> bool {
        let size = size_of::<T>() as u64;
        debug_assert!(size.is_power_of_two() && size <= LINE_BYTES);

        let head = self.written;
        debug_assert!((head + self.staged).is_multiple_of(size));

        // The user might have used `flush` leaving the line partially visible. Finish it with plain stores.
        let partially_visible = head % LINE_BYTES;
        if partially_visible != 0 {
            cold_path();
            debug_assert!(self.staged == 0);
            for channel in 0..N {
                unsafe { rings[channel].at(head).cast::<T>().write(value[channel]) };
            }
            self.written = head + size;
            return true;
        }

        // Stage. Read `staged` once: the compiler can't tell the writes leave it unchanged.
        let staged = self.staged;
        stage_element(
            staged_lines_mut::<T, N>(staging),
            (staged / size) as usize,
            value,
        );

        if staged + size < LINE_BYTES {
            // Nothing reaches the rings.
            self.staged = staged + size;
            return false;
        }

        self.emit_staged(staging, rings);
        true
    }

    // The staging line, full, to the rings with non-temporal stores. Out of line: once a line of
    // pushes, and its stores for `N` rings would keep `write_single` from inlining.
    #[inline(never)]
    fn emit_staged<const N: usize>(&mut self, staging: &[Line; N], rings: &[RingPtr; N]) {
        emit_line(rings, staged_lines(staging), 0, self.written);
        self.staged = 0;
        self.written += LINE_BYTES;
    }

    /// Appends `n` elements, element `i` from `f(i)`, after what is written and staged. Elements
    /// go to the staging line, whole lines straight to the rings with non-temporal stores. Never
    /// publishes.
    ///
    /// State is read once and written back once, so `f`'s stores can't make the compiler reload
    /// it, and once more when a staged line goes to the rings. So if `f` panics, the state holds
    /// what was there before this call, or more, and the staging line agrees with it: the
    /// elements of this call are lost, the bytes past the end are garbage, and
    /// [`roll_back`](Self::roll_back) can return to a mark taken before.
    ///
    /// # Safety
    /// `size_of::<T>()` is a power of two, at most `LINE_BYTES`, and the stream position is a
    /// multiple of it. `n` elements take at most [`room`](Self::room) bytes. `rings` are alive, and
    /// are the rings `staging` stages for.
    #[inline(always)]
    pub(crate) unsafe fn append<T: Copy, const N: usize>(
        &mut self,
        staging: &mut [Line; N],
        rings: &[RingPtr; N],
        n: usize,
        mut f: impl FnMut(usize) -> [T; N],
    ) {
        let size = size_of::<T>() as u64;
        let per_line = (LINE_BYTES / size) as usize;
        debug_assert!(size.is_power_of_two() && size <= LINE_BYTES);

        let mut written = self.written;
        let mut staged = self.staged;
        debug_assert!((written + staged).is_multiple_of(size));
        let lines = staged_lines_mut::<T, N>(staging);
        let src = lines.map(|line| line.cast_const().cast::<u8>());
        let mut i = 0;

        // The user might have used `flush` leaving the line partially visible. Finish it with plain stores.
        if !written.is_multiple_of(LINE_BYTES) {
            cold_path();
            debug_assert!(staged == 0);
            while i < n && !written.is_multiple_of(LINE_BYTES) {
                let value = f(i);
                for channel in 0..N {
                    unsafe { rings[channel].at(written).cast::<T>().write(value[channel]) };
                }
                written += size;
                i += 1;
            }
        }

        // If staging has started, keep staging until the line is full, or the elements run out.
        if staged != 0 {
            let mut at = (staged / size) as usize;
            while i < n && at < per_line {
                stage_element(lines, at, f(i));
                at += 1;
                i += 1;
            }
            if at < per_line {
                self.written = written;
                self.staged = (at as u64) * size;
                return;
            }
            emit_line(rings, src, 0, written);
            written += LINE_BYTES;
            staged = 0;
            // Staging takes later elements now, over the bytes staged before: recorded, for
            // `roll_back` after a panic in `f`.
            self.written = written;
            self.staged = 0;
        }

        // Whole lines: put together in a local, which the compiler can keep in registers, then
        // stored straight from it with non-temporal stores.
        while n - i >= per_line {
            let mut line = [const { Line::UNINIT }; N];
            let local = staged_lines_mut::<T, N>(&mut line);
            for k in 0..per_line {
                stage_element(local, k, f(i + k));
            }
            for channel in 0..N {
                // SAFETY: a whole line, written above; the ring's line at `written` is aligned.
                unsafe { nt::store_line_value(rings[channel].at(written), local[channel].cast()) };
            }
            written += LINE_BYTES;
            i += per_line;
        }

        // Stage what is left.
        let mut at = 0;
        while i < n {
            stage_element(lines, at, f(i));
            at += 1;
            i += 1;
        }
        staged += (at as u64) * size;

        self.written = written;
        self.staged = staged;
    }

    /// Writes the staged bytes to the rings with plain stores, after `written`, and returns
    /// whether there were any. The write that staged them made room for them.
    ///
    /// # Safety
    /// `rings` are alive, and are the rings `staging` stages for.
    pub(crate) unsafe fn flush_staged<const N: usize>(
        &mut self,
        staging: &[Line; N],
        rings: &[RingPtr; N],
    ) -> bool {
        if self.staged == 0 {
            return false;
        }
        copy_to_rings(rings, staged_lines(staging), self.written, self.staged);
        self.written += self.staged;
        self.staged = 0;
        true
    }

    // `src_offset` and `len` are in `T`.
    fn stage<T, const N: usize>(
        &mut self,
        staging: &mut [Line; N],
        src: [*const T; N],
        src_offset: u64,
        len: u64,
    ) {
        let bytes = len * size_of::<T>() as u64;
        debug_assert!(self.staged + bytes <= LINE_BYTES);
        let at = self.staged as usize;
        for (line, src) in staging.iter_mut().zip(src) {
            let src = src.wrapping_add(src_offset as usize);
            let dst = line.0.as_mut_ptr().wrapping_add(at).cast::<T>();
            unsafe { ptr::copy_nonoverlapping(src, dst, len as usize) };
        }
        self.staged += bytes;
    }
}

fn staged_lines<const N: usize>(staging: &[Line; N]) -> [*const u8; N] {
    core::array::from_fn(|channel| staging[channel].0.as_ptr().cast())
}

// The staging lines as slots of `T`, for `append`.
#[inline(always)]
fn staged_lines_mut<T, const N: usize>(staging: &mut [Line; N]) -> [*mut T; N] {
    core::array::from_fn(|channel| staging[channel].0.as_mut_ptr().cast())
}

// Writes `value` to slot `at` of each channel's staging line.
#[inline(always)]
fn stage_element<T: Copy, const N: usize>(lines: [*mut T; N], at: usize, value: [T; N]) {
    debug_assert!((at + 1) * size_of::<T>() <= LINE_BYTES as usize);
    // Indexed, not zipped: `array::IntoIter` keeps `value` in memory, and reads it back with
    // loads that the stores before them can't forward to.
    for channel in 0..N {
        // SAFETY: inside the line, and aligned: the line is, and `T` is a power of two in size.
        unsafe { lines[channel].add(at).write(value[channel]) };
    }
}

fn emit_line<const N: usize>(
    rings: &[RingPtr; N],
    src: [*const u8; N],
    src_offset: u64,
    position: u64,
) {
    debug_assert!(position.is_multiple_of(LINE_BYTES));
    for (ring, src) in rings.iter().zip(src) {
        unsafe {
            nt::store_line(
                ring.at(position),
                src.wrapping_byte_add(src_offset as usize),
            )
        };
    }
}

fn copy_to_rings<const N: usize>(
    rings: &[RingPtr; N],
    src: [*const u8; N],
    position: u64,
    len: u64,
) {
    // Whole lines never cross the end of the ring, so a copy inside one line can't wrap.
    debug_assert!(position % LINE_BYTES + len <= LINE_BYTES);
    for (ring, src) in rings.iter().zip(src) {
        unsafe { ptr::copy_nonoverlapping(src, ring.at(position), len as usize) };
    }
}
