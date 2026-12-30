use async_trait::async_trait;
use redis::aio::MultiplexedConnection;
use redis::streams::{StreamAutoClaimReply, StreamReadOptions, StreamReadReply};
use redis::{AsyncCommands, Client, Value};
use uuid::Uuid;

use crate::error::AppError;

pub const DEFAULT_STREAM_KEY: &str = "flux:jobs";
pub const DEFAULT_GROUP_NAME: &str = "flux-workers";

#[derive(Debug, Clone)]
pub struct QueueMessage {
    pub entry_id: String,
    pub job_id: Uuid,
}

#[async_trait]
pub trait JobQueue: Send + Sync {
    async fn enqueue(&self, job_id: Uuid) -> Result<String, AppError>;
    async fn read_batch(
        &self,
        consumer: &str,
        count: usize,
        block_ms: usize,
    ) -> Result<Vec<QueueMessage>, AppError>;
    async fn ack(&self, entry_id: &str) -> Result<(), AppError>;
    async fn reclaim_stale(
        &self,
        consumer: &str,
        min_idle_ms: usize,
        count: usize,
    ) -> Result<Vec<QueueMessage>, AppError>;
}

/// Redis Streams queue backed by `XADD`, `XREADGROUP`, `XACK`, and `XAUTOCLAIM`
/// for crash-resilient job delivery across restarts.
#[derive(Clone)]
pub struct RedisStreamQueue {
    client: Client,
    stream_key: String,
    group_name: String,
}

impl RedisStreamQueue {
    pub async fn connect(
        redis_url: &str,
        stream_key: impl Into<String>,
        group_name: impl Into<String>,
    ) -> Result<Self, AppError> {
        let client = Client::open(redis_url)
            .map_err(|e| AppError::Internal(format!("invalid redis url: {e}")))?;
        let queue = Self {
            client,
            stream_key: stream_key.into(),
            group_name: group_name.into(),
        };
        queue.ensure_group().await?;
        Ok(queue)
    }

    async fn conn(&self) -> Result<MultiplexedConnection, AppError> {
        self.client
            .get_multiplexed_async_connection()
            .await
            .map_err(|e| AppError::Internal(format!("redis connection error: {e}")))
    }

    async fn ensure_group(&self) -> Result<(), AppError> {
        let mut conn = self.conn().await?;
        let res: redis::RedisResult<String> = conn
            .xgroup_create_mkstream(&self.stream_key, &self.group_name, "0")
            .await;
        match res {
            Ok(_) => Ok(()),
            Err(err) if err.to_string().contains("BUSYGROUP") => Ok(()),
            Err(err) => Err(AppError::Internal(format!(
                "failed to create redis consumer group: {err}"
            ))),
        }
    }
}

fn extract_job_id(map: &std::collections::HashMap<String, Value>) -> Option<Uuid> {
    let val = map.get("job_id")?;
    let s = match val {
        Value::BulkString(bytes) => std::str::from_utf8(bytes).ok()?.to_string(),
        Value::SimpleString(s) => s.clone(),
        _ => return None,
    };
    Uuid::parse_str(&s).ok()
}

#[async_trait]
impl JobQueue for RedisStreamQueue {
    async fn enqueue(&self, job_id: Uuid) -> Result<String, AppError> {
        let mut conn = self.conn().await?;
        let id: String = conn
            .xadd(&self.stream_key, "*", &[("job_id", job_id.to_string())])
            .await
            .map_err(|e| AppError::Internal(format!("redis XADD failed: {e}")))?;
        Ok(id)
    }

    async fn read_batch(
        &self,
        consumer: &str,
        count: usize,
        block_ms: usize,
    ) -> Result<Vec<QueueMessage>, AppError> {
        let mut conn = self.conn().await?;
        let opts = StreamReadOptions::default()
            .group(&self.group_name, consumer)
            .count(count)
            .block(block_ms);

        let reply: StreamReadReply = conn
            .xread_options(&[&self.stream_key], &[">"], &opts)
            .await
            .map_err(|e| AppError::Internal(format!("redis XREADGROUP failed: {e}")))?;

        let mut msgs = Vec::new();
        for key in reply.keys {
            for entry in key.ids {
                if let Some(job_id) = extract_job_id(&entry.map) {
                    msgs.push(QueueMessage {
                        entry_id: entry.id,
                        job_id,
                    });
                }
            }
        }
        Ok(msgs)
    }

    async fn ack(&self, entry_id: &str) -> Result<(), AppError> {
        let mut conn = self.conn().await?;
        let _: usize = conn
            .xack(&self.stream_key, &self.group_name, &[entry_id])
            .await
            .map_err(|e| AppError::Internal(format!("redis XACK failed: {e}")))?;
        Ok(())
    }

    async fn reclaim_stale(
        &self,
        consumer: &str,
        min_idle_ms: usize,
        count: usize,
    ) -> Result<Vec<QueueMessage>, AppError> {
        let mut conn = self.conn().await?;
        let opts = redis::streams::StreamAutoClaimOptions::default().count(count);
        let reply: StreamAutoClaimReply = conn
            .xautoclaim_options(
                &self.stream_key,
                &self.group_name,
                consumer,
                min_idle_ms,
                "0-0",
                opts,
            )
            .await
            .map_err(|e| AppError::Internal(format!("redis XAUTOCLAIM failed: {e}")))?;

        let mut msgs = Vec::new();
        for entry in reply.claimed {
            if let Some(job_id) = extract_job_id(&entry.map) {
                msgs.push(QueueMessage {
                    entry_id: entry.id,
                    job_id,
                });
            }
        }
        Ok(msgs)
    }
}
