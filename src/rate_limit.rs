use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

#[derive(Debug, Clone, Copy)]
pub struct RateLimitDecision {
    pub allowed: bool,
    pub remaining: u32,
    pub retry_after_secs: u64,
}

/// Sliding-window per-API-key rate limiter.
/// When constructed with an empty key set, authentication/limiting is disabled (open local mode).
#[derive(Clone)]
pub struct RateLimiter {
    valid_keys: Arc<std::collections::HashSet<String>>,
    limit_per_min: u32,
    window: Duration,
    hits: Arc<Mutex<HashMap<String, VecDeque<Instant>>>>,
}

impl RateLimiter {
    pub fn disabled() -> Self {
        Self {
            valid_keys: Arc::new(std::collections::HashSet::new()),
            limit_per_min: 0,
            window: Duration::from_secs(60),
            hits: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_keys(keys: Vec<String>, limit_per_min: u32) -> Self {
        let valid_keys = keys
            .into_iter()
            .map(|k| k.trim().to_string())
            .filter(|k| !k.is_empty())
            .collect();
        Self {
            valid_keys: Arc::new(valid_keys),
            limit_per_min: limit_per_min.max(1),
            window: Duration::from_secs(60),
            hits: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn is_enabled(&self) -> bool {
        !self.valid_keys.is_empty()
    }

    pub fn is_valid_key(&self, key: &str) -> bool {
        !self.is_enabled() || self.valid_keys.contains(key)
    }

    pub async fn check(&self, key: &str) -> RateLimitDecision {
        if !self.is_enabled() {
            return RateLimitDecision {
                allowed: true,
                remaining: u32::MAX,
                retry_after_secs: 0,
            };
        }

        let now = Instant::now();
        let cutoff = now.checked_sub(self.window).unwrap_or(now);
        let mut map = self.hits.lock().await;
        let bucket = map.entry(key.to_string()).or_default();

        while let Some(&front) = bucket.front() {
            if front <= cutoff {
                bucket.pop_front();
            } else {
                break;
            }
        }

        if bucket.len() >= self.limit_per_min as usize {
            let retry_after_secs = bucket
                .front()
                .map(|oldest| {
                    self.window
                        .saturating_sub(now.saturating_duration_since(*oldest))
                        .as_secs()
                        .max(1)
                })
                .unwrap_or(1);
            return RateLimitDecision {
                allowed: false,
                remaining: 0,
                retry_after_secs,
            };
        }

        bucket.push_back(now);
        let remaining = self.limit_per_min.saturating_sub(bucket.len() as u32);
        RateLimitDecision {
            allowed: true,
            remaining,
            retry_after_secs: 0,
        }
    }
}
