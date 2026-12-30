use std::time::Duration;

use hmac::{Hmac, Mac};
use reqwest::Client;
use serde::Serialize;
use sha2::Sha256;
use uuid::Uuid;

use crate::engine::dynamic::PipelineStats;

type HmacSha256 = Hmac<Sha256>;

const MAX_RETRIES: u32 = 3;

#[derive(Debug, Clone, Serialize)]
pub struct WebhookPayload {
    pub event: &'static str,
    pub job_id: Uuid,
    pub pipeline: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<PipelineStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Computes `sha256=<lowercase-hex>` HMAC-SHA256 signature for `X-Flux-Signature`.
pub fn sign_payload(secret: &str, body: &[u8]) -> Option<String> {
    let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).ok()?;
    mac.update(body);
    let digest = mac.finalize().into_bytes();
    Some(format!("sha256={}", hex::encode(digest)))
}

#[derive(Clone)]
pub struct WebhookSender {
    client: Client,
    secret: String,
}

impl WebhookSender {
    pub fn new(secret: impl Into<String>) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap_or_default();
        Self {
            client,
            secret: secret.into(),
        }
    }

    /// Sends signed JSON webhook with 3 exponential-backoff retries (100ms, 400ms, 1600ms).
    /// Logs warnings on failure without crashing the worker.
    pub async fn send_with_retry(&self, url: &str, payload: &WebhookPayload) {
        let Ok(body) = serde_json::to_vec(payload) else {
            return;
        };
        let Some(signature) = sign_payload(&self.secret, &body) else {
            return;
        };

        for attempt in 0..=MAX_RETRIES {
            let res = self
                .client
                .post(url)
                .header("content-type", "application/json")
                .header("x-flux-signature", &signature)
                .body(body.clone())
                .send()
                .await;

            match res {
                Ok(resp) if resp.status().is_success() => return,
                Ok(resp) => {
                    eprintln!(
                        "flux-engine warning: webhook attempt {} returned HTTP {}",
                        attempt + 1,
                        resp.status()
                    );
                }
                Err(err) => {
                    eprintln!(
                        "flux-engine warning: webhook attempt {} failed: {err}",
                        attempt + 1
                    );
                }
            }

            if attempt < MAX_RETRIES {
                let backoff_ms = 100u64 * 4u64.pow(attempt);
                tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signs_payload_deterministically() {
        let sig1 = sign_payload("top-secret", br#"{"event":"job.completed"}"#).unwrap();
        let sig2 = sign_payload("top-secret", br#"{"event":"job.completed"}"#).unwrap();
        let sig3 = sign_payload("other-secret", br#"{"event":"job.completed"}"#).unwrap();
        assert!(sig1.starts_with("sha256="));
        assert_eq!(sig1.len(), 7 + 64);
        assert_eq!(sig1, sig2);
        assert_ne!(sig1, sig3);
    }
}
