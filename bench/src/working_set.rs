// A working set of 32-byte words and a shuffled order to walk it in.

// One AVX2 word: four pseudo-random 64-bit values.
#[derive(Clone, Copy)]
#[repr(C, align(32))]
pub struct Word(pub [u64; 4]);

pub fn add_word(sum: u64, word: &Word) -> u64 {
    word.0.iter().fold(sum, |sum, &v| sum.wrapping_add(v))
}

pub struct WorkingSet {
    pub words: Vec<Word>,
    pub order: Vec<u32>, // indices into `words`, each once
    pub sum: u64,        // of every value in `words`
    pub blocks: usize,   // linear runs `order` is cut into
}

impl WorkingSet {
    /// `bytes` of words. Writing them here also prefaults them. `r` in [0, 1] sets how shuffled
    /// `order` is, see `block_len`.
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
        let block = block_len(n, r);
        let order = shuffled_order(n, block, &mut random);
        let blocks = n.div_ceil(block);
        Self {
            words,
            order,
            sum,
            blocks,
        }
    }
}

/// n^(1 - r) indices, rounded to a power of two. r = 0 is one block: 0, 1, 2, ... r = 1 is blocks
/// of one: a full shuffle.
fn block_len(n: usize, r: f64) -> usize {
    assert!((0.0..=1.0).contains(&r), "r must be in [0, 1]");
    let exponent = ((1.0 - r) * (n as f64).log2()).round() as u32;
    1usize.checked_shl(exponent).unwrap_or(usize::MAX).min(n)
}

/// 0..n cut into blocks of `block` indices, linear inside a block, with the blocks shuffled.
fn shuffled_order(n: usize, block: usize, random: &mut Random) -> Vec<u32> {
    let mut blocks: Vec<usize> = (0..n.div_ceil(block)).collect();
    for i in (1..blocks.len()).rev() {
        blocks.swap(i, random.below(i + 1));
    }
    blocks
        .iter()
        .flat_map(|&b| b * block..((b + 1) * block).min(n))
        .map(|i| i as u32)
        .collect()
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

    fn order(r: f64) -> Vec<u32> {
        WorkingSet::new(WORDS * size_of::<Word>(), r).order
    }

    #[test]
    fn order_visits_each_word_once() {
        for (r, _) in CASES {
            let mut sorted = order(r);
            sorted.sort_unstable();
            assert!(sorted.into_iter().eq(0..WORDS as u32), "r = {r}");
        }
    }

    #[test]
    fn order_is_blocks_of_the_expected_size_and_count() {
        for (r, block) in CASES {
            let order = order(r);
            // Runs of consecutive indices: 7, 8, 9, then 2, 3, 4 is two runs of 3.
            let runs: Vec<usize> = order
                .chunk_by(|&a, &b| b == a + 1)
                .map(<[u32]>::len)
                .collect();

            let size = *runs.iter().min().unwrap();
            assert_eq!(size, block, "r = {r}: block size");

            // When the shuffle puts block k right before block k + 1, the two read as one run, so
            // there can be a few runs fewer than blocks. A random order does that about once.
            let count = runs.len();
            let blocks = WORDS / block;
            assert!(
                (blocks.saturating_sub(3)..=blocks).contains(&count),
                "r = {r}: {count} runs, {blocks} blocks"
            );
        }
    }
}
