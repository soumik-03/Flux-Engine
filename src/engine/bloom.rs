use xxhash_rust::xxh3::{xxh3_64, xxh3_64_with_seed};

use crate::error::AppError;

const LN2: f64 = std::f64::consts::LN_2;
const LN2_SQ: f64 = LN2 * LN2;
const SEED_B: u64 = 0x9E37_79B9_7F4A_7C15;

/// Fixed-memory Bloom filter using Kirsch–Mitzenmacher double hashing over `xxh3_64`.
///
/// Memory usage is strictly **O(1)** after construction — never grows with row count.
/// Trade-off: probabilistic duplicates (bounded false-positive rate `fpr`, zero false negatives).
pub struct BloomFilter {
    bits: Vec<u64>,
    num_bits: u64,
    num_hashes: u32,
}

impl BloomFilter {
    /// Allocates a Bloom filter sized for `expected_items` at false-positive rate `fpr`.
    pub fn with_capacity(expected_items: usize, fpr: f64) -> Result<Self, AppError> {
        if expected_items == 0 {
            return Err(AppError::InvalidSpec(
                "bloom_expected_items must be > 0".to_string(),
            ));
        }
        if !fpr.is_finite() || fpr <= 0.0 || fpr >= 1.0 {
            return Err(AppError::InvalidSpec(
                "bloom_fpr must be strictly between 0.0 and 1.0".to_string(),
            ));
        }

        let n = expected_items as f64;
        let m_f64 = (-(n * fpr.ln()) / LN2_SQ).ceil().max(64.0);
        let num_bits = m_f64 as u64;
        let words = num_bits.div_ceil(64) as usize;
        let k_f64 = ((m_f64 / n) * LN2).round().max(1.0);
        let num_hashes = (k_f64 as u32).clamp(1, 32);

        Ok(Self {
            bits: vec![0u64; words],
            num_bits,
            num_hashes,
        })
    }

    /// Inserts `key`. Returns `true` if the key was probably NOT present before,
    /// or `false` if all `k` bits were already set (duplicate or false positive).
    #[inline]
    pub fn check_and_insert(&mut self, key: &[u8]) -> bool {
        let h1 = xxh3_64(key);
        // Ensure non-zero step via odd mix so repeated probes walk the bitset well.
        let h2 = xxh3_64_with_seed(key, SEED_B) | 1;

        let mut is_new = false;
        for i in 0..self.num_hashes {
            let idx = h1.wrapping_add((i as u64).wrapping_mul(h2)) % self.num_bits;
            let word = (idx / 64) as usize;
            let mask = 1u64 << (idx % 64);
            let slot = &mut self.bits[word];
            if (*slot & mask) == 0 {
                *slot |= mask;
                is_new = true;
            }
        }
        is_new
    }

    /// Allocated bitset memory in bytes (constant after creation).
    pub fn memory_bytes(&self) -> usize {
        self.bits.len() * std::mem::size_of::<u64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bloom_filter_tracks_duplicates_within_fpr_bound() {
        let n = 10_000usize;
        let mut bf = BloomFilter::with_capacity(n, 0.01).unwrap();

        let mut insert_false_positives = 0usize;
        for i in 0..n {
            let key = format!("row-{i}");
            if !bf.check_and_insert(key.as_bytes()) {
                insert_false_positives += 1;
            }
            // Exact re-insert must always report duplicate (zero false negatives).
            assert!(!bf.check_and_insert(key.as_bytes()));
        }
        assert!(
            (insert_false_positives as f64) / (n as f64) < 0.02,
            "unexpectedly high insert FP rate: {insert_false_positives}/{n}"
        );

        let mut false_positives = 0usize;
        for i in n..(n + 5_000) {
            let key = format!("row-{i}");
            if !bf.check_and_insert(key.as_bytes()) {
                false_positives += 1;
            }
        }
        let fp_rate = (false_positives as f64) / 5_000.0;
        assert!(
            fp_rate < 0.03,
            "unexpectedly high bloom FPR: {fp_rate:.4} ({false_positives}/5000)"
        );
        // 10k items at 1% FPR should use ~12 KB.
        assert!(bf.memory_bytes() < 20_000);
    }

    #[test]
    fn bloom_filter_rejects_invalid_params() {
        assert!(BloomFilter::with_capacity(0, 0.01).is_err());
        assert!(BloomFilter::with_capacity(100, 0.0).is_err());
        assert!(BloomFilter::with_capacity(100, 1.0).is_err());
    }
}
