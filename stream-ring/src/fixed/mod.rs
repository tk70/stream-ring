mod raw;

use core::marker::PhantomData;

pub struct Producer<T: Copy, const N: usize> {
    raw: raw::Producer<N>,
    _t: PhantomData<T>,
}

impl<T: Copy, const N: usize> Producer<T, N> {
    const ELEM_BYTES: u64 = {
        assert!(N > 0);
        let size = size_of::<T>() as u64;
        assert!(size.is_power_of_two() && size <= raw::LINE_BYTES);
        size
    };

    pub fn push(&mut self, input: &[&[T]; N]) -> bool {
        let len = input[0].len();
        assert!(
            input.iter().all(|s| s.len() == len),
            "channels must have equal lengths"
        );
        unsafe {
            self.raw.push(
                input.map(|s| s.as_ptr().cast()),
                len as u64 * Self::ELEM_BYTES,
            )
        }
    }

    pub fn flush(&mut self) {
        self.raw.flush()
    }
}
