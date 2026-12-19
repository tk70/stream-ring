// A working set of 32-byte words, cut into blocks of one length that are walked in a shuffled
// order.

// One AVX2 word: four pseudo-random 64-bit values.
#[derive(Clone, Copy)]
#[repr(C, align(32))]
pub struct Word(pub [u64; 4]);

// Inline, so a sum over a slice is one vectorized loop. Called across crates, it was a call per
// word: a loop whose speed hung on where it landed, which moved with any change to stream-ring's
// code size, by as much as the policies the benches compare.
#[inline]
pub fn add_word(sum: u64, word: &Word) -> u64 {
    word.0.iter().fold(sum, |sum, &v| sum.wrapping_add(v))
}

pub struct WorkingSet {
    pub words: Vec<Word>,
    pub starts: Vec<u32>, // first word of each block, in the order to walk them
    pub block_len: usize, // words in every block
    pub sum: u64,         // of every value in `words`
}

impl WorkingSet {
    /// `bytes` of words. Writing them here also prefaults them. `r` in [0, 1] sets how long the
    /// blocks are, see `block_len`.
    pub fn new(bytes: usize, r: f64) -> Self {
        let n = bytes / size_of::<Word>();
        assert!(
            n > 0 && u32::try_from(n).is_ok(),
            "working set size out of range"
        );
        let mut random = Random(0x9E37_79B9_7F4A_7C15);
        let words: Vec<Word> = (0..n)
            .map(|_| Word(std::array::from_fn(|_| random.next())))
            .collect();
        let sum = words.iter().fold(0, add_word);
        let block_len = block_len(n, r);
        assert!(
            n.is_multiple_of(block_len),
            "blocks of {block_len} words don't divide {n} words"
        );
        let starts = shuffled_starts(n / block_len, block_len, &mut random);
        Self {
            words,
            starts,
            block_len,
            sum,
        }
    }
}

/// n^(1 - r) words, rounded to a power of two, at most n. r = 0 is one block, a linear walk. r = 1
/// is blocks of one word: a full shuffle.
fn block_len(n: usize, r: f64) -> usize {
    assert!((0.0..=1.0).contains(&r), "r must be in [0, 1]");
    let exponent = ((1.0 - r) * (n as f64).log2()).round() as u32;
    1usize.checked_shl(exponent).unwrap_or(usize::MAX).min(n)
}

/// The first word of each of `blocks` blocks of `block_len` words, shuffled.
fn shuffled_starts(blocks: usize, block_len: usize, random: &mut Random) -> Vec<u32> {
    let mut starts: Vec<u32> = (0..blocks).map(|b| (b * block_len) as u32).collect();
    for i in (1..starts.len()).rev() {
        starts.swap(i, random.below(i + 1));
    }
    starts
}

// xorshift64
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WORDS: usize = 1 << 16;

    // r and the block length it gives: WORDS^(1 - r).
    const CASES: [(f64, usize); 5] = [
        (0.0, WORDS),
        (0.25, 1 << 12),
        (0.5, 1 << 8),
        (0.75, 1 << 4),
        (1.0, 1),
    ];

    fn working_set(r: f64) -> WorkingSet {
        WorkingSet::new(WORDS * size_of::<Word>(), r)
    }

    #[test]
    fn blocks_have_the_expected_length() {
        for (r, block_len) in CASES {
            assert_eq!(working_set(r).block_len, block_len, "r = {r}");
        }
    }

    #[test]
    fn starts_cover_every_block_once_shuffled() {
        for (r, block_len) in CASES {
            let starts = working_set(r).starts;
            // A few blocks can come out in order by chance; thousands can't.
            if starts.len() > 1000 {
                assert!(!starts.is_sorted(), "r = {r}: not shuffled");
            }
            let mut sorted = starts;
            sorted.sort_unstable();
            let blocks = (0..WORDS as u32).step_by(block_len);
            assert!(sorted.into_iter().eq(blocks), "r = {r}");
        }
    }
}
