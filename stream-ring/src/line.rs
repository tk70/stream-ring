use core::mem::MaybeUninit;

/// Bytes the producer streams at once, and the alignment of every ring and staging line.
pub(crate) const LINE_BYTES: u64 = crate::nt::LINE_BYTES as u64;

#[repr(C, align(128))]
pub(crate) struct Line(pub(crate) [MaybeUninit<u8>; LINE_BYTES as usize]);

impl Line {
    pub(crate) const UNINIT: Self = Self([MaybeUninit::uninit(); LINE_BYTES as usize]);
}

#[repr(align(128))]
pub(crate) struct CachePadded<T>(pub(crate) T);

/// The size of one element. Checks at compile time that it isn't zero, and that rings and staging
/// lines, aligned to `LINE_BYTES`, are aligned for `T`.
pub(crate) const fn elem_bytes<T>() -> u64 {
    assert!(size_of::<T>() > 0, "elements must take space");
    assert!(
        align_of::<T>() as u64 <= LINE_BYTES,
        "elements must be aligned to 128 bytes or less"
    );
    size_of::<T>() as u64
}

/// Whether whole elements of `T` tile a line, so none crosses into the next: a power-of-two size,
/// at most `LINE_BYTES`. Evaluate in a `const` block to pick a path at compile time.
pub(crate) const fn tiles_line<T>() -> bool {
    size_of::<T>().is_power_of_two() && size_of::<T>() as u64 <= LINE_BYTES
}

/// Repeats `fill` to initialize one line. The caller checks that `T` tiles the line.
pub(crate) fn line_of<T: Copy>(fill: T) -> Line {
    let mut line = Line::UNINIT;
    let slots = line.0.as_mut_ptr().cast::<T>();
    for i in 0..LINE_BYTES as usize / size_of::<T>() {
        // SAFETY: inside the line, and aligned: the line is, and `i * size_of::<T>()` is a
        // multiple of `T`'s alignment.
        unsafe { slots.add(i).write(fill) };
    }
    line
}
