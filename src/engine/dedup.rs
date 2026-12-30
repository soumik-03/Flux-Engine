use std::collections::HashSet;
use std::hash::{BuildHasherDefault, Hasher};

use xxhash_rust::xxh3::xxh3_64;

/// Identity hasher for pre-hashed `u64` keys produced by `xxh3_64`.
/// Avoids double-hashing `u64` through SipHash while staying zero-dependency.
#[derive(Default)]
pub struct IdentityHasher(u64);

impl Hasher for IdentityHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        // Fallback path if a non-u64 write is ever invoked.
        self.0 = xxh3_64(bytes);
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.0 = i;
    }
}

type U64HashSet = HashSet<u64, BuildHasherDefault<IdentityHasher>>;

/// Exact deduplicator backed by 64-bit `xxh3` hashes.
///
/// Memory complexity is **O(unique rows)** (8-byte hash payload plus hash-table
/// overhead per unique record), not O(1). For strictly bounded RAM at 10M+ rows,
/// switch to a fixed-size Bloom filter mode (Week 2).
pub struct Xxh3Deduper {
    seen: U64HashSet,
    key_buf: Vec<u8>,
}

impl Default for Xxh3Deduper {
    fn default() -> Self {
        Self::new()
    }
}

impl Xxh3Deduper {
    pub fn new() -> Self {
        Self {
            seen: U64HashSet::default(),
            key_buf: Vec::with_capacity(128),
        }
    }

    /// Returns `true` if this key has not been seen before (and records it).
    /// Reuses an internal byte buffer to avoid per-row heap allocations.
    #[inline]
    pub fn insert_key(
        &mut self,
        email_lower: &str,
        created_at: &str,
        amount_cents: i64,
        currency_upper: &str,
    ) -> bool {
        use std::io::Write;
        self.key_buf.clear();
        self.key_buf.extend_from_slice(email_lower.as_bytes());
        self.key_buf.push(b'|');
        self.key_buf.extend_from_slice(created_at.as_bytes());
        self.key_buf.push(b'|');
        // Writing an integer into a Vec<u8> is infallible in std.
        let _ = write!(self.key_buf, "{amount_cents}");
        self.key_buf.push(b'|');
        self.key_buf.extend_from_slice(currency_upper.as_bytes());

        let hash = xxh3_64(&self.key_buf);
        self.seen.insert(hash)
    }

    #[cfg(test)]
    pub fn unique_count(&self) -> usize {
        self.seen.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_exact_duplicates() {
        let mut dedup = Xxh3Deduper::new();
        assert!(dedup.insert_key("a@example.com", "2025-01-10", 1250, "USD"));
        assert!(!dedup.insert_key("a@example.com", "2025-01-10", 1250, "USD"));
        assert!(dedup.insert_key("a@example.com", "2025-01-10", 1251, "USD"));
        assert!(dedup.insert_key("a@example.com", "2025-01-10", 1250, "EUR"));
        assert_eq!(dedup.unique_count(), 3);
    }
}
