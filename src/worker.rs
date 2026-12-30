use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::api::{AppState, JobEvent};
use crate::engine::dynamic::{process_with_spec_with_progress, PipelineRunConfig};
use crate::engine::spec::PipelineSpec;
use crate::error::AppError;
use crate::queue::JobQueue;
use crate::store::JobStatus;
use crate::webhook::WebhookPayload;

const PROGRESS_EMIT_INTERVAL: u64 = 10_000;
const STALE_RECLAIM_IDLE_MS: usize = 60_000;

/// Serialized job execution spec written to `<data_dir>/<job_id>/spec.json`
/// so any worker process (including after a restart / `XAUTOCLAIM`) can resume the job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedJobSpec {
    pub spec: PipelineSpec,
    #[serde(default)]
    pub webhook_url: Option<String>,
}

pub async fn write_job_spec(job_dir: &Path, persisted: &PersistedJobSpec) -> Result<(), AppError> {
    let path = job_dir.join("spec.json");
    let json = serde_json::to_vec(persisted)?;
    tokio::fs::write(&path, json)
        .await
        .map_err(|e| AppError::io(&path, e))
}

pub async fn read_job_spec(job_dir: &Path) -> Result<PersistedJobSpec, AppError> {
    let path = job_dir.join("spec.json");
    let bytes = tokio::fs::read(&path)
        .await
        .map_err(|e| AppError::io(&path, e))?;
    Ok(serde_json::from_slice(&bytes)?)
}

/// Executes a single job using the bounded semaphore, emitting SSE progress events,
/// persisting completion/failure state to `JobStore`, and firing signed webhooks.
pub async fn execute_job(
    state: AppState,
    job_id: Uuid,
    persisted: PersistedJobSpec,
    tx: broadcast::Sender<JobEvent>,
) {
    let Ok(_permit) = state.worker_permits.acquire().await else {
        state.metrics.inc_failed();
        let msg = "worker semaphore closed".to_string();
        let _ = state.store.mark_failed(job_id, msg.clone()).await;
        let _ = tx.send(JobEvent::Failed { error: msg });
        state.progress_channels.write().await.remove(&job_id);
        return;
    };

    let Ok(Some(record)) = state.store.get_job(job_id).await else {
        state.progress_channels.write().await.remove(&job_id);
        return;
    };

    if matches!(record.status, JobStatus::Completed | JobStatus::Failed) {
        state.progress_channels.write().await.remove(&job_id);
        return;
    }

    state.metrics.inc_in_flight();
    let _ = state.store.mark_running(job_id).await;
    let pipeline_name = persisted.spec.name.clone();

    let run_cfg = PipelineRunConfig {
        input: record.input_path,
        clean_out: record.clean_path,
        errors_out: record.errors_path,
        spec: persisted.spec,
    };

    let tx_progress = tx.clone();
    let join_res = tokio::task::spawn_blocking(move || {
        process_with_spec_with_progress(&run_cfg, PROGRESS_EMIT_INTERVAL, |prog| {
            let _ = tx_progress.send(JobEvent::Progress(prog));
        })
    })
    .await;

    state.metrics.dec_in_flight();
    match join_res {
        Ok(Ok(stats)) => {
            state.metrics.record_completed(&stats);
            let _ = state.store.mark_completed(job_id, stats.clone()).await;
            let _ = tx.send(JobEvent::Completed {
                stats: stats.clone(),
            });
            if let (Some(sender), Some(url)) =
                (state.webhook.as_ref(), persisted.webhook_url.as_deref())
            {
                sender
                    .send_with_retry(
                        url,
                        &WebhookPayload {
                            event: "job.completed",
                            job_id,
                            pipeline: pipeline_name,
                            stats: Some(stats),
                            error: None,
                        },
                    )
                    .await;
            }
        }
        Ok(Err(err)) => {
            state.metrics.inc_failed();
            let msg = err.to_string();
            let _ = state.store.mark_failed(job_id, msg.clone()).await;
            let _ = tx.send(JobEvent::Failed { error: msg.clone() });
            if let (Some(sender), Some(url)) =
                (state.webhook.as_ref(), persisted.webhook_url.as_deref())
            {
                sender
                    .send_with_retry(
                        url,
                        &WebhookPayload {
                            event: "job.failed",
                            job_id,
                            pipeline: pipeline_name,
                            stats: None,
                            error: Some(msg),
                        },
                    )
                    .await;
            }
        }
        Err(join_err) => {
            state.metrics.inc_failed();
            let msg = format!("worker task panicked: {join_err}");
            let _ = state.store.mark_failed(job_id, msg.clone()).await;
            let _ = tx.send(JobEvent::Failed { error: msg });
        }
    }

    // Retain broadcast channel briefly in a detached task so workers immediately XACK
    // and pick up the next queued job without stalling for 5 seconds.
    let channels = Arc::clone(&state.progress_channels);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(5)).await;
        channels.write().await.remove(&job_id);
    });
}

/// Spawns `concurrency` durable Redis Streams worker loops (`XREADGROUP` + `XAUTOCLAIM` + `XACK`).
pub fn spawn_redis_workers(state: AppState, queue: Arc<dyn JobQueue>, concurrency: usize) {
    let worker_count = concurrency.max(1);
    for idx in 0..worker_count {
        let w_state = state.clone();
        let w_queue = Arc::clone(&queue);
        let consumer = format!("flux-worker-{}-{idx}", Uuid::new_v4().simple());

        tokio::spawn(async move {
            // On startup, try reclaiming stalled entries left behind by crashed workers.
            if let Ok(reclaimed) = w_queue
                .reclaim_stale(&consumer, STALE_RECLAIM_IDLE_MS, 10)
                .await
            {
                for msg in reclaimed {
                    process_queue_message(&w_state, &w_queue, msg.entry_id, msg.job_id).await;
                }
            }

            let mut loop_tick: u64 = 0;
            loop {
                loop_tick = loop_tick.wrapping_add(1);
                // Periodically sweep stale un-ACKed messages every ~15 polls.
                if loop_tick.is_multiple_of(15) {
                    if let Ok(reclaimed) = w_queue
                        .reclaim_stale(&consumer, STALE_RECLAIM_IDLE_MS, 5)
                        .await
                    {
                        for msg in reclaimed {
                            process_queue_message(&w_state, &w_queue, msg.entry_id, msg.job_id)
                                .await;
                        }
                    }
                }

                match w_queue.read_batch(&consumer, 1, 2000).await {
                    Ok(batch) => {
                        for msg in batch {
                            process_queue_message(&w_state, &w_queue, msg.entry_id, msg.job_id)
                                .await;
                        }
                    }
                    Err(err) => {
                        eprintln!("flux-engine warning: redis worker read error: {err}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });
    }
}

async fn process_queue_message(
    state: &AppState,
    queue: &Arc<dyn JobQueue>,
    entry_id: String,
    job_id: Uuid,
) {
    let job_dir = state.data_dir.join(job_id.to_string());
    let persisted = match read_job_spec(&job_dir).await {
        Ok(s) => s,
        Err(err) => {
            eprintln!("flux-engine warning: missing spec.json for queued job {job_id}: {err}");
            let _ = state
                .store
                .mark_failed(job_id, format!("missing job spec: {err}"))
                .await;
            let _ = queue.ack(&entry_id).await;
            return;
        }
    };

    let tx = {
        let mut map = state.progress_channels.write().await;
        map.entry(job_id)
            .or_insert_with(|| broadcast::channel(64).0)
            .clone()
    };

    execute_job(state.clone(), job_id, persisted, tx).await;
    if let Err(err) = queue.ack(&entry_id).await {
        eprintln!("flux-engine warning: redis XACK failed for {job_id}/{entry_id}: {err}");
    }
}
