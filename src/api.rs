use std::collections::HashMap;
use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Multipart, Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use futures_util::stream::{self, Stream};
use futures_util::StreamExt as _;
use serde::Serialize;
use serde_json::json;
use tokio::io::AsyncWriteExt;
use tokio::sync::{broadcast, RwLock, Semaphore};
use tokio_stream::wrappers::BroadcastStream;
use tokio_util::io::ReaderStream;
use tower_http::cors::CorsLayer;
use uuid::Uuid;

use crate::engine::dynamic::{preview_csv, JobProgress, PipelineStats};
use crate::engine::spec::{OutputFormat, PipelineSpec};
use crate::error::AppError;
use crate::queue::JobQueue;
use crate::rate_limit::RateLimiter;
use crate::report::{compute_job_analytics, generate_job_pdf};
use crate::store::{JobRecord, JobResponse, JobStatus, JobStore};
use crate::telemetry::Metrics;
use crate::webhook::WebhookSender;
use crate::worker::{execute_job, write_job_spec, PersistedJobSpec};

const PREVIEW_MAX_ROWS: u64 = 100;
const DASHBOARD_HTML: &str = include_str!("static/index.html");

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum JobEvent {
    Progress(JobProgress),
    Completed { stats: PipelineStats },
    Failed { error: String },
}

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<dyn JobStore>,
    pub data_dir: PathBuf,
    pub worker_permits: Arc<Semaphore>,
    pub metrics: Metrics,
    pub rate_limiter: RateLimiter,
    pub queue: Option<Arc<dyn JobQueue>>,
    pub webhook: Option<WebhookSender>,
    pub progress_channels: Arc<RwLock<HashMap<Uuid, broadcast::Sender<JobEvent>>>>,
}

impl AppState {
    pub fn new(store: Arc<dyn JobStore>, data_dir: PathBuf, max_concurrent_jobs: usize) -> Self {
        Self {
            store,
            data_dir,
            worker_permits: Arc::new(Semaphore::new(max_concurrent_jobs.max(1))),
            metrics: Metrics::new(),
            rate_limiter: RateLimiter::disabled(),
            queue: None,
            webhook: None,
            progress_channels: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub fn with_rate_limiter(mut self, rate_limiter: RateLimiter) -> Self {
        self.rate_limiter = rate_limiter;
        self
    }

    pub fn with_queue(mut self, queue: Option<Arc<dyn JobQueue>>) -> Self {
        self.queue = queue;
        self
    }

    pub fn with_webhook(mut self, webhook: Option<WebhookSender>) -> Self {
        self.webhook = webhook;
        self
    }
}

pub fn build_router(state: AppState) -> Router {
    let jobs_upload = Router::new()
        .route("/v1/jobs", post(create_job))
        .layer(DefaultBodyLimit::disable());

    Router::new()
        .route("/", get(dashboard))
        .route("/healthz", get(healthz))
        .route("/metrics", get(prometheus_metrics))
        .route("/v1/jobs", get(list_jobs))
        .route("/v1/jobs/preview", post(preview_job))
        .route("/v1/jobs/{id}", get(get_job))
        .route("/v1/jobs/{id}/stream", get(stream_job_events))
        .route("/v1/jobs/{id}/clean", get(download_clean))
        .route("/v1/jobs/{id}/errors", get(download_errors))
        .route("/v1/jobs/{id}/analytics", get(get_job_analytics))
        .route("/v1/jobs/{id}/report.pdf", get(download_report_pdf))
        .merge(jobs_upload)
        .layer(CorsLayer::permissive())
        .with_state(state)
}

async fn list_jobs(State(state): State<AppState>) -> Result<impl IntoResponse, AppError> {
    let jobs: Vec<JobResponse> = state
        .store
        .list_jobs(50)
        .await?
        .into_iter()
        .map(JobResponse::from)
        .collect();
    Ok((StatusCode::OK, Json(jobs)))
}

async fn dashboard() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

async fn prometheus_metrics(State(state): State<AppState>) -> impl IntoResponse {
    let body = state.metrics.render_prometheus();
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}

async fn enforce_rate_limit(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Option<u32>, AppError> {
    if !state.rate_limiter.is_enabled() {
        return Ok(None);
    }
    let key = headers
        .get("x-api-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .unwrap_or_default();
    if key.is_empty() || !state.rate_limiter.is_valid_key(key) {
        return Err(AppError::Unauthorized);
    }
    let decision = state.rate_limiter.check(key).await;
    if !decision.allowed {
        state.metrics.inc_rate_limit_reject();
        return Err(AppError::RateLimited {
            retry_after_secs: decision.retry_after_secs,
        });
    }
    Ok(Some(decision.remaining))
}

fn attach_remaining_header(resp: &mut Response, remaining: Option<u32>) {
    if let Some(rem) = remaining {
        if let Ok(val) = HeaderValue::from_str(&rem.to_string()) {
            resp.headers_mut().insert("x-ratelimit-remaining", val);
        }
    }
}

struct ParsedUpload {
    file_path: PathBuf,
    spec: PipelineSpec,
    webhook_url: Option<String>,
}

async fn parse_multipart_to_disk(
    mut multipart: Multipart,
    dest_path: PathBuf,
) -> Result<ParsedUpload, AppError> {
    if let Some(parent) = dest_path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .map_err(|e| AppError::io(parent, e))?;
    }

    let mut preset_name: Option<String> = None;
    let mut spec_json: Option<String> = None;
    let mut webhook_url: Option<String> = None;
    let mut saw_file = false;

    while let Some(mut field) = multipart
        .next_field()
        .await
        .map_err(|e| AppError::BadRequest(format!("invalid multipart body: {e}")))?
    {
        let name = field.name().unwrap_or_default().to_string();
        match name.as_str() {
            "preset" => {
                let text = field
                    .text()
                    .await
                    .map_err(|e| AppError::BadRequest(format!("invalid preset field: {e}")))?;
                if !text.trim().is_empty() {
                    preset_name = Some(text.trim().to_string());
                }
            }
            "spec" => {
                let text = field
                    .text()
                    .await
                    .map_err(|e| AppError::BadRequest(format!("invalid spec field: {e}")))?;
                if !text.trim().is_empty() {
                    spec_json = Some(text);
                }
            }
            "webhook_url" => {
                let text = field
                    .text()
                    .await
                    .map_err(|e| AppError::BadRequest(format!("invalid webhook_url field: {e}")))?;
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    webhook_url = Some(trimmed.to_string());
                }
            }
            "file" => {
                let mut out_file = tokio::fs::File::create(&dest_path)
                    .await
                    .map_err(|e| AppError::io(&dest_path, e))?;
                while let Some(chunk) = field
                    .chunk()
                    .await
                    .map_err(|e| AppError::BadRequest(format!("error reading file chunk: {e}")))?
                {
                    out_file
                        .write_all(&chunk)
                        .await
                        .map_err(|e| AppError::io(&dest_path, e))?;
                }
                out_file
                    .flush()
                    .await
                    .map_err(|e| AppError::io(&dest_path, e))?;
                saw_file = true;
            }
            _ => {}
        }
    }

    if !saw_file {
        return Err(AppError::BadRequest(
            "multipart form must include a 'file' field".to_string(),
        ));
    }

    let spec = if let Some(raw_spec) = spec_json {
        let parsed: PipelineSpec = serde_json::from_str(&raw_spec)?;
        parsed.validate()?;
        parsed
    } else if let Some(preset) = preset_name {
        PipelineSpec::from_preset(&preset)?
    } else {
        return Err(AppError::BadRequest(
            "multipart form must include either 'preset' or 'spec'".to_string(),
        ));
    };

    Ok(ParsedUpload {
        file_path: dest_path,
        spec,
        webhook_url,
    })
}

async fn preview_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    multipart: Multipart,
) -> Result<Response, AppError> {
    let remaining = enforce_rate_limit(&state, &headers).await?;
    let tmp_dir = state.data_dir.join(format!("preview-{}", Uuid::new_v4()));
    let tmp_file = tmp_dir.join("input.csv");

    let parsed = match parse_multipart_to_disk(multipart, tmp_file).await {
        Ok(p) => p,
        Err(err) => {
            let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
            return Err(err);
        }
    };

    let spec = parsed.spec;
    let file_path = parsed.file_path;
    let result =
        tokio::task::spawn_blocking(move || preview_csv(&file_path, &spec, PREVIEW_MAX_ROWS))
            .await
            .map_err(|e| AppError::Internal(format!("preview task panicked: {e}")))?;

    let _ = tokio::fs::remove_dir_all(&tmp_dir).await;
    let mut resp = (StatusCode::OK, Json(result?)).into_response();
    attach_remaining_header(&mut resp, remaining);
    Ok(resp)
}

async fn create_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    multipart: Multipart,
) -> Result<Response, AppError> {
    let remaining = enforce_rate_limit(&state, &headers).await?;
    let idempotency_key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    if let Some(key) = &idempotency_key {
        if let Some(existing) = state.store.get_by_idempotency_key(key).await? {
            let mut resp = (StatusCode::OK, Json(JobResponse::from(existing))).into_response();
            attach_remaining_header(&mut resp, remaining);
            return Ok(resp);
        }
    }

    let job_id = Uuid::new_v4();
    let job_dir = state.data_dir.join(job_id.to_string());
    let input_path = job_dir.join("input.csv");

    let parsed = match parse_multipart_to_disk(multipart, input_path).await {
        Ok(p) => p,
        Err(err) => {
            let _ = tokio::fs::remove_dir_all(&job_dir).await;
            return Err(err);
        }
    };

    let clean_ext = match parsed.spec.output_format {
        OutputFormat::Jsonl => "jsonl",
        OutputFormat::Csv => "csv",
    };
    let clean_path = job_dir.join(format!("clean.{clean_ext}"));
    let errors_path = job_dir.join("errors.csv");
    let now = Utc::now();

    let record = JobRecord {
        id: job_id,
        status: JobStatus::Queued,
        pipeline: parsed.spec.name.clone(),
        output_format: parsed.spec.output_format,
        idempotency_key,
        input_path: parsed.file_path.clone(),
        clean_path: clean_path.clone(),
        errors_path: errors_path.clone(),
        created_at: now,
        updated_at: now,
        stats: None,
        error_message: None,
    };

    let stored = state.store.create_job(record).await?;
    if stored.id != job_id {
        let _ = tokio::fs::remove_dir_all(&job_dir).await;
        let mut resp = (StatusCode::OK, Json(JobResponse::from(stored))).into_response();
        attach_remaining_header(&mut resp, remaining);
        return Ok(resp);
    }

    state.metrics.inc_queued();

    let persisted = PersistedJobSpec {
        spec: parsed.spec,
        webhook_url: parsed.webhook_url,
    };
    write_job_spec(&job_dir, &persisted).await?;

    let (tx, _rx) = broadcast::channel(64);
    state
        .progress_channels
        .write()
        .await
        .insert(job_id, tx.clone());

    // When Redis Streams is configured, durable background workers consume via XREADGROUP
    // and reclaim crashed jobs via XAUTOCLAIM. Fall back to local spawn if enqueue fails.
    let mut dispatched_to_redis = false;
    if let Some(q) = &state.queue {
        match q.enqueue(job_id).await {
            Ok(_) => dispatched_to_redis = true,
            Err(err) => {
                eprintln!(
                    "flux-engine warning: redis stream enqueue failed for {job_id} ({err}); running locally"
                );
            }
        }
    }

    if !dispatched_to_redis {
        let worker_state = state.clone();
        tokio::spawn(execute_job(worker_state, job_id, persisted, tx));
    }

    let mut resp = (StatusCode::ACCEPTED, Json(JobResponse::from(stored))).into_response();
    attach_remaining_header(&mut resp, remaining);
    Ok(resp)
}

async fn get_job(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    let job = state
        .store
        .get_job(id)
        .await?
        .ok_or_else(|| AppError::NotFound { id: id.to_string() })?;
    Ok((StatusCode::OK, Json(JobResponse::from(job))))
}

fn event_to_sse(ev: JobEvent) -> Result<Event, Infallible> {
    let event_name = match &ev {
        JobEvent::Progress(_) => "progress",
        JobEvent::Completed { .. } => "completed",
        JobEvent::Failed { .. } => "failed",
    };
    let data = serde_json::to_string(&ev).unwrap_or_else(|_| "{}".to_string());
    Ok(Event::default().event(event_name).data(data))
}

async fn stream_job_events(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, AppError> {
    let job = state
        .store
        .get_job(id)
        .await?
        .ok_or_else(|| AppError::NotFound { id: id.to_string() })?;

    // If job already reached a terminal state, send it immediately and close stream cleanly.
    if job.status == JobStatus::Completed {
        let terminal = job.stats.map(|stats| JobEvent::Completed { stats });
        let events: Vec<Result<Event, Infallible>> =
            terminal.into_iter().map(event_to_sse).collect();
        let s = stream::iter(events).boxed();
        return Ok(Sse::new(s).keep_alive(KeepAlive::default()));
    }
    if job.status == JobStatus::Failed {
        let terminal = JobEvent::Failed {
            error: job
                .error_message
                .unwrap_or_else(|| "job failed".to_string()),
        };
        let s = stream::iter(vec![event_to_sse(terminal)]).boxed();
        return Ok(Sse::new(s).keep_alive(KeepAlive::default()));
    }

    let maybe_rx = state
        .progress_channels
        .read()
        .await
        .get(&id)
        .map(broadcast::Sender::subscribe);

    let s = match maybe_rx {
        Some(rx) => BroadcastStream::new(rx)
            .filter_map(|msg| std::future::ready(msg.ok().map(event_to_sse)))
            .boxed(),
        None => stream::empty().boxed(),
    };

    Ok(Sse::new(s).keep_alive(KeepAlive::default()))
}

async fn stream_artifact(
    path: &std::path::Path,
    content_type: &'static str,
    download_name: String,
) -> Result<Response, AppError> {
    let file = tokio::fs::File::open(path)
        .await
        .map_err(|e| AppError::io(path, e))?;
    let stream = ReaderStream::new(file);
    let body = Body::from_stream(stream);
    let disposition = format!("attachment; filename=\"{download_name}\"");

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CONTENT_DISPOSITION, disposition)
        .body(body)
        .map_err(|e| AppError::Internal(format!("failed to build stream response: {e}")))
}

async fn download_clean(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Response, AppError> {
    let job = state
        .store
        .get_job(id)
        .await?
        .ok_or_else(|| AppError::NotFound { id: id.to_string() })?;
    if job.status != JobStatus::Completed {
        return Err(AppError::ArtifactNotReady {
            id: id.to_string(),
            kind: "clean",
        });
    }
    let (content_type, ext) = match job.output_format {
        OutputFormat::Jsonl => ("application/x-ndjson", "jsonl"),
        OutputFormat::Csv => ("text/csv; charset=utf-8", "csv"),
    };
    stream_artifact(&job.clean_path, content_type, format!("clean-{id}.{ext}")).await
}

async fn download_errors(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Response, AppError> {
    let job = state
        .store
        .get_job(id)
        .await?
        .ok_or_else(|| AppError::NotFound { id: id.to_string() })?;
    if job.status != JobStatus::Completed {
        return Err(AppError::ArtifactNotReady {
            id: id.to_string(),
            kind: "errors",
        });
    }
    stream_artifact(
        &job.errors_path,
        "text/csv; charset=utf-8",
        format!("errors-{id}.csv"),
    )
    .await
}

async fn get_job_analytics(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<impl IntoResponse, AppError> {
    let job = state
        .store
        .get_job(id)
        .await?
        .ok_or_else(|| AppError::NotFound { id: id.to_string() })?;
    if job.status != JobStatus::Completed {
        return Err(AppError::ArtifactNotReady {
            id: id.to_string(),
            kind: "analytics",
        });
    }
    let analytics = tokio::task::spawn_blocking(move || compute_job_analytics(&job))
        .await
        .map_err(|e| AppError::Internal(format!("analytics task panicked: {e}")))??;
    Ok((StatusCode::OK, Json(analytics)))
}

async fn download_report_pdf(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> Result<Response, AppError> {
    let job = state
        .store
        .get_job(id)
        .await?
        .ok_or_else(|| AppError::NotFound { id: id.to_string() })?;
    if job.status != JobStatus::Completed {
        return Err(AppError::ArtifactNotReady {
            id: id.to_string(),
            kind: "report.pdf",
        });
    }

    let pdf_bytes = tokio::task::spawn_blocking(move || generate_job_pdf(&job))
        .await
        .map_err(|e| AppError::Internal(format!("pdf task panicked: {e}")))??;

    let disposition = format!("inline; filename=\"flux-report-{id}.pdf\"");
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/pdf")
        .header(header::CONTENT_DISPOSITION, disposition)
        .body(Body::from(pdf_bytes))
        .map_err(|e| AppError::Internal(format!("failed to build pdf response: {e}")))
}
