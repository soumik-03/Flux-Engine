use std::path::PathBuf;
use std::sync::Arc;

use axum::body::Body;
use axum::extract::{DefaultBodyLimit, Multipart, Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde_json::json;
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;
use tokio_util::io::ReaderStream;
use tower_http::cors::CorsLayer;
use uuid::Uuid;

use crate::engine::dynamic::{preview_csv, process_with_spec, PipelineRunConfig};
use crate::engine::spec::{OutputFormat, PipelineSpec};
use crate::error::AppError;
use crate::store::{JobRecord, JobResponse, JobStatus, JobStore};

const PREVIEW_MAX_ROWS: u64 = 100;

#[derive(Clone)]
pub struct AppState {
    pub store: Arc<dyn JobStore>,
    pub data_dir: PathBuf,
    pub worker_permits: Arc<Semaphore>,
}

impl AppState {
    pub fn new(store: Arc<dyn JobStore>, data_dir: PathBuf, max_concurrent_jobs: usize) -> Self {
        Self {
            store,
            data_dir,
            worker_permits: Arc::new(Semaphore::new(max_concurrent_jobs.max(1))),
        }
    }
}

pub fn build_router(state: AppState) -> Router {
    let jobs_upload = Router::new()
        .route("/v1/jobs", post(create_job))
        .layer(DefaultBodyLimit::disable());

    Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/jobs/preview", post(preview_job))
        .route("/v1/jobs/{id}", get(get_job))
        .route("/v1/jobs/{id}/clean", get(download_clean))
        .route("/v1/jobs/{id}/errors", get(download_errors))
        .merge(jobs_upload)
        .layer(CorsLayer::permissive())
        .with_state(state)
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

struct ParsedUpload {
    file_path: PathBuf,
    spec: PipelineSpec,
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
    })
}

async fn preview_job(
    State(state): State<AppState>,
    multipart: Multipart,
) -> Result<impl IntoResponse, AppError> {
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
    Ok((StatusCode::OK, Json(result?)))
}

async fn create_job(
    State(state): State<AppState>,
    headers: HeaderMap,
    multipart: Multipart,
) -> Result<Response, AppError> {
    let idempotency_key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from);

    if let Some(key) = &idempotency_key {
        if let Some(existing) = state.store.get_by_idempotency_key(key).await? {
            return Ok((StatusCode::OK, Json(JobResponse::from(existing))).into_response());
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
        // Concurrent request with the same Idempotency-Key won the race; clean up our upload.
        let _ = tokio::fs::remove_dir_all(&job_dir).await;
        return Ok((StatusCode::OK, Json(JobResponse::from(stored))).into_response());
    }

    let store = Arc::clone(&state.store);
    let permits = Arc::clone(&state.worker_permits);
    let spec = parsed.spec;
    let input_for_worker = parsed.file_path;

    tokio::spawn(async move {
        let Ok(_permit) = permits.acquire().await else {
            let _ = store
                .mark_failed(job_id, "worker semaphore closed".to_string())
                .await;
            return;
        };

        let _ = store.mark_running(job_id).await;
        let run_cfg = PipelineRunConfig {
            input: input_for_worker,
            clean_out: clean_path,
            errors_out: errors_path,
            spec,
        };

        let join_res = tokio::task::spawn_blocking(move || process_with_spec(&run_cfg)).await;
        match join_res {
            Ok(Ok(stats)) => {
                let _ = store.mark_completed(job_id, stats).await;
            }
            Ok(Err(err)) => {
                let _ = store.mark_failed(job_id, err.to_string()).await;
            }
            Err(join_err) => {
                let _ = store
                    .mark_failed(job_id, format!("worker task panicked: {join_err}"))
                    .await;
            }
        }
    });

    Ok((StatusCode::ACCEPTED, Json(JobResponse::from(stored))).into_response())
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
