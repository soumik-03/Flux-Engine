use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::engine::dynamic::PipelineStats;
use crate::engine::spec::OutputFormat;
use crate::error::AppError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Queued,
    Running,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Serialize)]
pub struct JobRecord {
    pub id: Uuid,
    pub status: JobStatus,
    pub pipeline: String,
    pub output_format: OutputFormat,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    pub input_path: PathBuf,
    pub clean_path: PathBuf,
    pub errors_path: PathBuf,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<PipelineStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
}

/// Public HTTP representation omitting server-side filesystem paths.
#[derive(Debug, Clone, Serialize)]
pub struct JobResponse {
    pub id: Uuid,
    pub status: JobStatus,
    pub pipeline: String,
    pub output_format: OutputFormat,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<PipelineStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
}

impl From<JobRecord> for JobResponse {
    fn from(r: JobRecord) -> Self {
        Self {
            id: r.id,
            status: r.status,
            pipeline: r.pipeline,
            output_format: r.output_format,
            created_at: r.created_at,
            updated_at: r.updated_at,
            stats: r.stats,
            error_message: r.error_message,
        }
    }
}

#[async_trait]
pub trait JobStore: Send + Sync {
    async fn create_job(&self, job: JobRecord) -> Result<JobRecord, AppError>;
    async fn get_job(&self, id: Uuid) -> Result<Option<JobRecord>, AppError>;
    async fn get_by_idempotency_key(&self, key: &str) -> Result<Option<JobRecord>, AppError>;
    async fn list_jobs(&self, limit: usize) -> Result<Vec<JobRecord>, AppError>;
    async fn mark_running(&self, id: Uuid) -> Result<(), AppError>;
    async fn mark_completed(&self, id: Uuid, stats: PipelineStats) -> Result<(), AppError>;
    async fn mark_failed(&self, id: Uuid, message: String) -> Result<(), AppError>;
}

#[derive(Default)]
struct Inner {
    jobs: HashMap<Uuid, JobRecord>,
    idempotency_index: HashMap<String, Uuid>,
}

/// Thread-safe in-memory `JobStore` for local single-node runs and fast offline tests.
#[derive(Clone, Default)]
pub struct InMemoryJobStore {
    inner: Arc<RwLock<Inner>>,
}

impl InMemoryJobStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl JobStore for InMemoryJobStore {
    async fn create_job(&self, job: JobRecord) -> Result<JobRecord, AppError> {
        let mut guard = self.inner.write().await;
        if let Some(key) = &job.idempotency_key {
            if let Some(&existing_id) = guard.idempotency_index.get(key) {
                if let Some(existing) = guard.jobs.get(&existing_id) {
                    return Ok(existing.clone());
                }
            }
            guard.idempotency_index.insert(key.clone(), job.id);
        }
        guard.jobs.insert(job.id, job.clone());
        Ok(job)
    }

    async fn get_job(&self, id: Uuid) -> Result<Option<JobRecord>, AppError> {
        let guard = self.inner.read().await;
        Ok(guard.jobs.get(&id).cloned())
    }

    async fn get_by_idempotency_key(&self, key: &str) -> Result<Option<JobRecord>, AppError> {
        let guard = self.inner.read().await;
        let id = match guard.idempotency_index.get(key) {
            Some(&id) => id,
            None => return Ok(None),
        };
        Ok(guard.jobs.get(&id).cloned())
    }

    async fn list_jobs(&self, limit: usize) -> Result<Vec<JobRecord>, AppError> {
        let guard = self.inner.read().await;
        let mut items: Vec<JobRecord> = guard.jobs.values().cloned().collect();
        items.sort_by_key(|a| std::cmp::Reverse(a.created_at));
        items.truncate(limit.clamp(1, 200));
        Ok(items)
    }

    async fn mark_running(&self, id: Uuid) -> Result<(), AppError> {
        let mut guard = self.inner.write().await;
        if let Some(job) = guard.jobs.get_mut(&id) {
            job.status = JobStatus::Running;
            job.updated_at = Utc::now();
        }
        Ok(())
    }

    async fn mark_completed(&self, id: Uuid, stats: PipelineStats) -> Result<(), AppError> {
        let mut guard = self.inner.write().await;
        if let Some(job) = guard.jobs.get_mut(&id) {
            job.status = JobStatus::Completed;
            job.stats = Some(stats);
            job.updated_at = Utc::now();
        }
        Ok(())
    }

    async fn mark_failed(&self, id: Uuid, message: String) -> Result<(), AppError> {
        let mut guard = self.inner.write().await;
        if let Some(job) = guard.jobs.get_mut(&id) {
            job.status = JobStatus::Failed;
            job.error_message = Some(message);
            job.updated_at = Utc::now();
        }
        Ok(())
    }
}
