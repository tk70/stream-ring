use crate::line::LINE_BYTES;

const WORDS_PER_LINE: usize = LINE_BYTES as usize / size_of::<u64>();
const BITS_PER_LINE: usize = WORDS_PER_LINE * u64::BITS as usize;

// Whole lines, so the end that owns the set shares them with nothing else.
#[repr(C, align(128))]
struct BitLine([u64; WORDS_PER_LINE]);

/// The channels with something to publish: one bit each, set as they change, cleared as they are
/// published, so publishing visits only those.
pub(crate) struct Dirty {
    lines: Box<[BitLine]>,
    words: usize, // that hold a channel's bit, from the start of `lines`
}

impl Dirty {
    pub(crate) fn new(channels: usize) -> Self {
        let words = channels.div_ceil(u64::BITS as usize);
        let lines = words.div_ceil(WORDS_PER_LINE);
        Self {
            lines: (0..lines).map(|_| BitLine([0; WORDS_PER_LINE])).collect(),
            words,
        }
    }

    #[inline]
    pub(crate) fn set(&mut self, channel: usize) {
        let word = channel / u64::BITS as usize;
        self.lines[word / WORDS_PER_LINE].0[word % WORDS_PER_LINE] |=
            1 << (channel % u64::BITS as usize);
    }

    /// Whether no channel is in the set. Reads only the words that hold channels.
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        let mut any = 0;
        for (l, line) in self.lines.iter().enumerate() {
            let words = (self.words - l * WORDS_PER_LINE).min(WORDS_PER_LINE);
            for word in &line.0[..words] {
                any |= word;
            }
        }
        any == 0
    }

    /// Calls `f` with every channel in the set, in order, and empties it. Reads only the words that
    /// hold channels, and writes only those with a bit set.
    #[inline]
    pub(crate) fn drain(&mut self, mut f: impl FnMut(usize)) {
        for (l, line) in self.lines.iter_mut().enumerate() {
            let words = (self.words - l * WORDS_PER_LINE).min(WORDS_PER_LINE);
            for (w, word) in line.0[..words].iter_mut().enumerate() {
                if *word == 0 {
                    continue;
                }
                let mut bits = core::mem::take(word);
                while bits != 0 {
                    let bit = bits.trailing_zeros() as usize;
                    bits &= bits - 1;
                    f(l * BITS_PER_LINE + w * u64::BITS as usize + bit);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drains_what_was_set_once_in_order() {
        let mut dirty = Dirty::new(2000);
        for channel in [1999, 0, 63, 64, 1023, 1024, 63] {
            dirty.set(channel);
        }
        let mut drained = Vec::new();
        dirty.drain(|channel| drained.push(channel));
        assert_eq!(drained, [0, 63, 64, 1023, 1024, 1999]);

        dirty.drain(|channel| panic!("{channel} drained twice"));
        Dirty::new(0).drain(|channel| panic!("{channel} in an empty set"));
    }

    #[test]
    fn is_empty_until_a_channel_is_set_and_after_it_drains() {
        assert!(Dirty::new(0).is_empty());
        let mut dirty = Dirty::new(2000);
        assert!(dirty.is_empty());
        // The last channel's bit is in the second line.
        dirty.set(1999);
        assert!(!dirty.is_empty());
        dirty.drain(|_| {});
        assert!(dirty.is_empty());
    }
}
