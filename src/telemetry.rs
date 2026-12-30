use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::engine::dynamic::PipelineStats;

/// Lock-free atomic metrics registry rendered directly in Prometheus text format.
/// Avoids global recorder conflicts so parallel tests stay completely isolated.
#[derive(Clone, Default)]
pub struct Metrics {
    inner: Arc<MetricsInner>,
}

#[derive(Default)]
struct MetricsInner {
    jobs_queued: AtomicU64,
    jobs_completed: AtomicU64,
    jobs_failed: AtomicU64,
    jobs_in_flight: AtomicU64,
    rows_processed: AtomicU64,
    rows_clean: AtomicU64,
    rows_duplicates: AtomicU64,
    rows_invalid: AtomicU64,
    job_duration_micros_sum: AtomicU64,
    job_duration_count: AtomicU64,
    rate_limit_rejects: AtomicU64,
}

impl Metrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn inc_queued(&self) {
        self.inner.jobs_queued.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_in_flight(&self) {
        self.inner.jobs_in_flight.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_in_flight(&self) {
        self.inner.jobs_in_flight.fetch_sub(1, Ordering::Relaxed);
    }

    pub fn record_completed(&self, stats: &PipelineStats) {
        self.inner.jobs_completed.fetch_add(1, Ordering::Relaxed);
        self.inner
            .rows_processed
            .fetch_add(stats.total, Ordering::Relaxed);
        self.inner
            .rows_clean
            .fetch_add(stats.clean, Ordering::Relaxed);
        self.inner
            .rows_duplicates
            .fetch_add(stats.duplicates, Ordering::Relaxed);
        self.inner
            .rows_invalid
            .fetch_add(stats.invalid, Ordering::Relaxed);
        let micros = (stats.wall_ms * 1000.0).max(0.0) as u64;
        self.inner
            .job_duration_micros_sum
            .fetch_add(micros, Ordering::Relaxed);
        self.inner
            .job_duration_count
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_failed(&self) {
        self.inner.jobs_failed.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_rate_limit_reject(&self) {
        self.inner
            .rate_limit_rejects
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn render_prometheus(&self) -> String {
        let queued = self.inner.jobs_queued.load(Ordering::Relaxed);
        let completed = self.inner.jobs_completed.load(Ordering::Relaxed);
        let failed = self.inner.jobs_failed.load(Ordering::Relaxed);
        let in_flight = self.inner.jobs_in_flight.load(Ordering::Relaxed);
        let total_rows = self.inner.rows_processed.load(Ordering::Relaxed);
        let clean_rows = self.inner.rows_clean.load(Ordering::Relaxed);
        let dup_rows = self.inner.rows_duplicates.load(Ordering::Relaxed);
        let inv_rows = self.inner.rows_invalid.load(Ordering::Relaxed);
        let dur_secs =
            (self.inner.job_duration_micros_sum.load(Ordering::Relaxed) as f64) / 1_000_000.0;
        let dur_count = self.inner.job_duration_count.load(Ordering::Relaxed);
        let rl_rejects = self.inner.rate_limit_rejects.load(Ordering::Relaxed);

        format!(
            "# HELP flux_jobs_total Total jobs by lifecycle state.\n\
             # TYPE flux_jobs_total counter\n\
             flux_jobs_total{{status=\"queued\"}} {queued}\n\
             flux_jobs_total{{status=\"completed\"}} {completed}\n\
             flux_jobs_total{{status=\"failed\"}} {failed}\n\
             # HELP flux_jobs_in_flight Jobs currently executing in worker pool.\n\
             # TYPE flux_jobs_in_flight gauge\n\
             flux_jobs_in_flight {in_flight}\n\
             # HELP flux_rows_processed_total Total CSV rows processed across completed jobs.\n\
             # TYPE flux_rows_processed_total counter\n\
             flux_rows_processed_total {total_rows}\n\
             # HELP flux_rows_by_outcome_total Rows processed broken down by outcome.\n\
             # TYPE flux_rows_by_outcome_total counter\n\
             flux_rows_by_outcome_total{{outcome=\"clean\"}} {clean_rows}\n\
             flux_rows_by_outcome_total{{outcome=\"duplicate\"}} {dup_rows}\n\
             flux_rows_by_outcome_total{{outcome=\"invalid\"}} {inv_rows}\n\
             # HELP flux_job_duration_seconds Total processing duration of completed jobs.\n\
             # TYPE flux_job_duration_seconds summary\n\
             flux_job_duration_seconds_sum {dur_secs:.6}\n\
             flux_job_duration_seconds_count {dur_count}\n\
             # HELP flux_rate_limit_rejects_total Requests rejected with HTTP 429.\n\
             # TYPE flux_rate_limit_rejects_total counter\n\
             flux_rate_limit_rejects_total {rl_rejects}\n"
        )
    }
}
