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

/// Bytes of an element of `T`, checked at compile time: more than none, at most a line.
pub(crate) const fn elem_bytes<T>() -> u64 {
    let size = size_of::<T>() as u64;
    assert!(size > 0 && size <= LINE_BYTES);
    size
}

/// A line of `fill`s, back to back. Only for power-of-two `T` at most a line, which tile it.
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
