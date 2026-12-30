use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::engine::dynamic::PipelineStats;
use crate::engine::spec::{DedupMode, OutputFormat};
use crate::error::AppError;
use crate::store::{JobRecord, JobStatus, JobStore};

const INIT_SQL: &str = include_str!("../migrations/001_init.sql");

/// Durable PostgreSQL `JobStore` using runtime `sqlx` queries (no compile-time DB required).
#[derive(Clone)]
pub struct PostgresJobStore {
    pool: PgPool,
}

impl PostgresJobStore {
    /// Connects to PostgreSQL with brief startup retries (helpful for Docker Compose boot ordering)
    /// and applies the idempotent schema in `migrations/001_init.sql`.
    pub async fn connect_and_migrate(database_url: &str) -> Result<Self, AppError> {
        let mut last_err = String::new();
        let mut pool_opt = None;

        for attempt in 0..5u32 {
            match PgPoolOptions::new()
                .max_connections(8)
                .acquire_timeout(Duration::from_secs(5))
                .connect(database_url)
                .await
            {
                Ok(p) => {
                    pool_opt = Some(p);
                    break;
                }
                Err(err) => {
                    last_err = err.to_string();
                    if attempt < 4 {
                        tokio::time::sleep(Duration::from_millis(500 * (attempt as u64 + 1))).await;
                    }
                }
            }
        }

        let pool = pool_opt.ok_or_else(|| {
            AppError::Internal(format!("failed to connect to PostgreSQL: {last_err}"))
        })?;

        sqlx::raw_sql(INIT_SQL)
            .execute(&pool)
            .await
            .map_err(|e| AppError::Internal(format!("failed to run migrations: {e}")))?;

        Ok(Self { pool })
    }
}

fn status_to_str(s: JobStatus) -> &'static str {
    match s {
        JobStatus::Queued => "queued",
        JobStatus::Running => "running",
        JobStatus::Completed => "completed",
        JobStatus::Failed => "failed",
    }
}

fn str_to_status(s: &str) -> JobStatus {
    match s {
        "running" => JobStatus::Running,
        "completed" => JobStatus::Completed,
        "failed" => JobStatus::Failed,
        _ => JobStatus::Queued,
    }
}

fn format_to_str(f: OutputFormat) -> &'static str {
    match f {
        OutputFormat::Jsonl => "jsonl",
        OutputFormat::Csv => "csv",
    }
}

fn str_to_format(s: &str) -> OutputFormat {
    match s {
        "csv" => OutputFormat::Csv,
        _ => OutputFormat::Jsonl,
    }
}

fn row_to_job(row: sqlx::postgres::PgRow) -> Result<JobRecord, AppError> {
    let id: Uuid = row
        .try_get("id")
        .map_err(|e| AppError::Internal(e.to_string()))?;
    let status_s: String = row
        .try_get("status")
        .map_err(|e| AppError::Internal(e.to_string()))?;
    let pipeline: String = row
        .try_get("pipeline")
        .map_err(|e| AppError::Internal(e.to_string()))?;
    let fmt_s: String = row
        .try_get("output_format")
        .map_err(|e| AppError::Internal(e.to_string()))?;
    let idempotency_key: Option<String> = row
        .try_get("idempotency_key")
        .map_err(|e| AppError::Internal(e.to_string()))?;
    let input_path: String = row
        .try_get("input_path")
        .map_err(|e| AppError::Internal(e.to_string()))?;
    let clean_path: String = row
        .try_get("clean_path")
        .map_err(|e| AppError::Internal(e.to_string()))?;
    let errors_path: String = row
        .try_get("errors_path")
        .map_err(|e| AppError::Internal(e.to_string()))?;
    let created_at: DateTime<Utc> = row
        .try_get("created_at")
        .map_err(|e| AppError::Internal(e.to_string()))?;
    let updated_at: DateTime<Utc> = row
        .try_get("updated_at")
        .map_err(|e| AppError::Internal(e.to_string()))?;
    let error_message: Option<String> = row
        .try_get("error_message")
        .map_err(|e| AppError::Internal(e.to_string()))?;

    let total_opt: Option<i64> = row
        .try_get("total_rows")
        .map_err(|e| AppError::Internal(e.to_string()))?;
    let stats = total_opt.map(|total| {
        let clean: i64 = row.try_get("clean_rows").unwrap_or(0);
        let chunks: i64 = row.try_get("chunks_emitted").unwrap_or(0);
        let dups: i64 = row.try_get("duplicate_rows").unwrap_or(0);
        let inv: i64 = row.try_get("invalid_rows").unwrap_or(0);
        let wall_ms: f64 = row.try_get("wall_ms").unwrap_or(0.0);
        let rows_per_sec: f64 = row.try_get("rows_per_sec").unwrap_or(0.0);
        PipelineStats {
            engine: "rust-pipeline",
            pipeline: pipeline.clone(),
            dedup_mode: DedupMode::Exact,
            bloom_memory_bytes: None,
            total: total.max(0) as u64,
            clean: clean.max(0) as u64,
            chunks_emitted: chunks.max(0) as u64,
            duplicates: dups.max(0) as u64,
            invalid: inv.max(0) as u64,
            wall_ms,
            rows_per_sec,
        }
    });

    Ok(JobRecord {
        id,
        status: str_to_status(&status_s),
        pipeline,
        output_format: str_to_format(&fmt_s),
        idempotency_key,
        input_path: input_path.into(),
        clean_path: clean_path.into(),
        errors_path: errors_path.into(),
        created_at,
        updated_at,
        stats,
        error_message,
    })
}

#[async_trait]
impl JobStore for PostgresJobStore {
    async fn create_job(&self, job: JobRecord) -> Result<JobRecord, AppError> {
        let input_s = job.input_path.to_string_lossy().into_owned();
        let clean_s = job.clean_path.to_string_lossy().into_owned();
        let errors_s = job.errors_path.to_string_lossy().into_owned();

        let inserted = sqlx::query(
            "INSERT INTO jobs (id, status, pipeline, output_format, idempotency_key, input_path, clean_path, errors_path, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
             ON CONFLICT (idempotency_key) DO NOTHING
             RETURNING *",
        )
        .bind(job.id)
        .bind(status_to_str(job.status))
        .bind(&job.pipeline)
        .bind(format_to_str(job.output_format))
        .bind(&job.idempotency_key)
        .bind(input_s)
        .bind(clean_s)
        .bind(errors_s)
        .bind(job.created_at)
        .bind(job.updated_at)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| AppError::Internal(format!("postgres insert job failed: {e}")))?;

        if let Some(row) = inserted {
            return row_to_job(row);
        }

        if let Some(key) = &job.idempotency_key {
            if let Some(existing) = self.get_by_idempotency_key(key).await? {
                return Ok(existing);
            }
        }
        Err(AppError::Internal(
            "job insert conflicted without an existing idempotency record".to_string(),
        ))
    }

    async fn get_job(&self, id: Uuid) -> Result<Option<JobRecord>, AppError> {
        let row = sqlx::query("SELECT * FROM jobs WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| AppError::Internal(format!("postgres get job failed: {e}")))?;
        row.map(row_to_job).transpose()
    }

    async fn get_by_idempotency_key(&self, key: &str) -> Result<Option<JobRecord>, AppError> {
        let row = sqlx::query("SELECT * FROM jobs WHERE idempotency_key = $1")
            .bind(key)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| AppError::Internal(format!("postgres idempotency lookup failed: {e}")))?;
        row.map(row_to_job).transpose()
    }

    async fn list_jobs(&self, limit: usize) -> Result<Vec<JobRecord>, AppError> {
        let capped = (limit.clamp(1, 200)) as i64;
        let rows = sqlx::query("SELECT * FROM jobs ORDER BY created_at DESC LIMIT $1")
            .bind(capped)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| AppError::Internal(format!("postgres list jobs failed: {e}")))?;
        rows.into_iter().map(row_to_job).collect()
    }

    async fn mark_running(&self, id: Uuid) -> Result<(), AppError> {
        sqlx::query("UPDATE jobs SET status = 'running', updated_at = NOW() WHERE id = $1")
            .bind(id)
            .execute(&self.pool)
            .await
            .map_err(|e| AppError::Internal(format!("postgres mark_running failed: {e}")))?;
        Ok(())
    }

    async fn mark_completed(&self, id: Uuid, stats: PipelineStats) -> Result<(), AppError> {
        sqlx::query(
            "UPDATE jobs
             SET status = 'completed',
                 total_rows = $2,
                 clean_rows = $3,
                 chunks_emitted = $4,
                 duplicate_rows = $5,
                 invalid_rows = $6,
                 wall_ms = $7,
                 rows_per_sec = $8,
                 updated_at = NOW()
             WHERE id = $1",
        )
        .bind(id)
        .bind(stats.total as i64)
        .bind(stats.clean as i64)
        .bind(stats.chunks_emitted as i64)
        .bind(stats.duplicates as i64)
        .bind(stats.invalid as i64)
        .bind(stats.wall_ms)
        .bind(stats.rows_per_sec)
        .execute(&self.pool)
        .await
        .map_err(|e| AppError::Internal(format!("postgres mark_completed failed: {e}")))?;
        Ok(())
    }

    async fn mark_failed(&self, id: Uuid, message: String) -> Result<(), AppError> {
        sqlx::query(
            "UPDATE jobs SET status = 'failed', error_message = $2, updated_at = NOW() WHERE id = $1",
        )
        .bind(id)
        .bind(message)
        .execute(&self.pool)
        .await
        .map_err(|e| AppError::Internal(format!("postgres mark_failed failed: {e}")))?;
        Ok(())
    }
}
