use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{Parser, Subcommand, ValueEnum};

use flux_engine::api::{build_router, AppState};
use flux_engine::engine::dynamic::{process_with_spec, PipelineRunConfig};
use flux_engine::engine::spec::{DedupMode, OutputFormat, PipelineSpec, AVAILABLE_PRESETS};
use flux_engine::engine::{process_csv, RunConfig};
use flux_engine::error::AppError;
use flux_engine::queue::{JobQueue, RedisStreamQueue, DEFAULT_GROUP_NAME, DEFAULT_STREAM_KEY};
use flux_engine::rate_limit::RateLimiter;
use flux_engine::store::{InMemoryJobStore, JobStore};
use flux_engine::store_postgres::PostgresJobStore;
use flux_engine::webhook::WebhookSender;
use flux_engine::worker::spawn_redis_workers;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliDedupMode {
    Exact,
    Bloom,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliOutputFormat {
    Jsonl,
    Csv,
}

#[derive(Parser)]
#[command(
    name = "flux-engine",
    version,
    about = "High-throughput streaming CSV cleaning, PII redaction, RAG chunking & dead-letter quarantine engine"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Stream, validate, deduplicate (xxh3 or bloom), and split a CSV into clean + errors outputs.
    Run {
        #[arg(short, long)]
        input: PathBuf,

        #[arg(long)]
        clean_out: PathBuf,

        #[arg(long)]
        errors_out: PathBuf,

        /// Use a built-in vertical preset (ecommerce_catalog, fintech_ledger, hr_candidates, ai_rag_prep).
        #[arg(long, conflicts_with = "spec")]
        preset: Option<String>,

        /// Path to a JSON PipelineSpec file.
        #[arg(long, conflicts_with = "preset")]
        spec: Option<PathBuf>,

        /// Override deduplication mode (exact xxh3 HashSet or fixed-memory O(1) Bloom filter).
        #[arg(long, value_enum)]
        dedup_mode: Option<CliDedupMode>,

        /// Expected unique items when using --dedup-mode bloom.
        #[arg(long)]
        bloom_items: Option<usize>,

        /// Target false-positive rate (0 < fpr < 1) when using --dedup-mode bloom.
        #[arg(long)]
        bloom_fpr: Option<f64>,

        /// Override output format (jsonl or csv) when using --preset or --spec.
        #[arg(long, value_enum)]
        output_format: Option<CliOutputFormat>,
    },

    /// Start the Axum HTTP API server with streaming uploads, SSE progress, and Prometheus /metrics.
    Serve {
        #[arg(long, default_value = "0.0.0.0:8080")]
        bind: SocketAddr,

        #[arg(long, default_value = "./flux_data")]
        data_dir: PathBuf,

        #[arg(long, default_value_t = 4)]
        max_concurrent_jobs: usize,

        /// Optional PostgreSQL connection URL enabling durable JobStore & auto-migrations.
        #[arg(long, env = "DATABASE_URL")]
        database_url: Option<String>,

        /// Optional Redis URL for Redis Streams queue durability (e.g. redis://127.0.0.1:6379).
        #[arg(long, env = "REDIS_URL")]
        redis_url: Option<String>,

        /// Optional comma-separated API keys enabling X-API-Key auth & sliding-window rate limiting.
        #[arg(long, env = "API_KEYS")]
        api_keys: Option<String>,

        /// Per-API-key requests per minute limit when --api-keys is configured.
        #[arg(long, default_value_t = 60)]
        rate_limit_per_min: u32,

        /// Optional HMAC-SHA256 secret enabling X-Flux-Signature completion webhooks.
        #[arg(long, env = "WEBHOOK_SECRET")]
        webhook_secret: Option<String>,
    },

    /// List built-in vertical pipeline presets.
    ListPresets,
}

struct PipelineOverrides {
    dedup_mode: Option<CliDedupMode>,
    bloom_items: Option<usize>,
    bloom_fpr: Option<f64>,
    output_format: Option<CliOutputFormat>,
}

fn run_pipeline(
    input: PathBuf,
    clean_out: PathBuf,
    errors_out: PathBuf,
    mut spec: PipelineSpec,
    overrides: PipelineOverrides,
) -> Result<(), AppError> {
    if let Some(m) = overrides.dedup_mode {
        spec.dedup.mode = match m {
            CliDedupMode::Exact => DedupMode::Exact,
            CliDedupMode::Bloom => DedupMode::Bloom,
        };
    }
    if let Some(n) = overrides.bloom_items {
        spec.dedup.bloom_expected_items = n;
    }
    if let Some(p) = overrides.bloom_fpr {
        spec.dedup.bloom_fpr = p;
    }
    if let Some(fmt) = overrides.output_format {
        spec.output_format = match fmt {
            CliOutputFormat::Jsonl => OutputFormat::Jsonl,
            CliOutputFormat::Csv => OutputFormat::Csv,
        };
    }

    let stats = process_with_spec(&PipelineRunConfig {
        input,
        clean_out,
        errors_out,
        spec,
    })?;
    let json = serde_json::to_string(&stats)?;
    println!("{json}");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    eprintln!("flux-engine shutting down gracefully...");
}

struct ServerConfig {
    bind: SocketAddr,
    data_dir: PathBuf,
    max_concurrent_jobs: usize,
    database_url: Option<String>,
    redis_url: Option<String>,
    api_keys: Option<String>,
    rate_limit_per_min: u32,
    webhook_secret: Option<String>,
}

async fn run_server(cfg: ServerConfig) -> Result<(), AppError> {
    tokio::fs::create_dir_all(&cfg.data_dir)
        .await
        .map_err(|e| AppError::io(&cfg.data_dir, e))?;

    let store: Arc<dyn JobStore> = match cfg.database_url {
        Some(url) if !url.trim().is_empty() => {
            let pg = PostgresJobStore::connect_and_migrate(&url).await?;
            eprintln!("flux-engine connected to PostgreSQL and applied migrations");
            Arc::new(pg)
        }
        _ => Arc::new(InMemoryJobStore::new()),
    };

    let queue: Option<Arc<dyn JobQueue>> = match cfg.redis_url {
        Some(url) if !url.trim().is_empty() => {
            match RedisStreamQueue::connect(&url, DEFAULT_STREAM_KEY, DEFAULT_GROUP_NAME).await {
                Ok(q) => {
                    eprintln!("flux-engine connected to Redis Streams at {url}");
                    Some(Arc::new(q))
                }
                Err(err) => {
                    eprintln!(
                        "flux-engine warning: Redis unavailable ({err}); continuing fail-open with local worker pool"
                    );
                    None
                }
            }
        }
        _ => None,
    };

    let rate_limiter = match cfg.api_keys {
        Some(raw) if !raw.trim().is_empty() => {
            let keys: Vec<String> = raw.split(',').map(|s| s.trim().to_string()).collect();
            RateLimiter::with_keys(keys, cfg.rate_limit_per_min)
        }
        _ => RateLimiter::disabled(),
    };

    let webhook = cfg
        .webhook_secret
        .filter(|s| !s.trim().is_empty())
        .map(WebhookSender::new);

    let state = AppState::new(store, cfg.data_dir, cfg.max_concurrent_jobs)
        .with_rate_limiter(rate_limiter)
        .with_queue(queue.clone())
        .with_webhook(webhook);

    if let Some(q) = queue {
        spawn_redis_workers(state.clone(), q, cfg.max_concurrent_jobs);
        eprintln!(
            "flux-engine started {} Redis Streams consumer workers",
            cfg.max_concurrent_jobs
        );
    }

    let app = build_router(state);

    let listener = tokio::net::TcpListener::bind(cfg.bind)
        .await
        .map_err(|e| AppError::Internal(format!("failed to bind {}: {e}", cfg.bind)))?;
    eprintln!("flux-engine listening on http://{}", cfg.bind);

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|e| AppError::Internal(format!("server error: {e}")))
}

fn main() -> ExitCode {
    let cli = Cli::parse();

    let result: Result<(), AppError> = match cli.command {
        Commands::ListPresets => {
            for p in AVAILABLE_PRESETS.split(", ") {
                println!("{p}");
            }
            Ok(())
        }
        Commands::Serve {
            bind,
            data_dir,
            max_concurrent_jobs,
            database_url,
            redis_url,
            api_keys,
            rate_limit_per_min,
            webhook_secret,
        } => {
            let rt = tokio::runtime::Runtime::new();
            match rt {
                Ok(runtime) => runtime.block_on(run_server(ServerConfig {
                    bind,
                    data_dir,
                    max_concurrent_jobs,
                    database_url,
                    redis_url,
                    api_keys,
                    rate_limit_per_min,
                    webhook_secret,
                })),
                Err(e) => Err(AppError::Internal(format!("failed to start runtime: {e}"))),
            }
        }
        Commands::Run {
            input,
            clean_out,
            errors_out,
            preset,
            spec,
            dedup_mode,
            bloom_items,
            bloom_fpr,
            output_format,
        } => {
            let overrides = PipelineOverrides {
                dedup_mode,
                bloom_items,
                bloom_fpr,
                output_format,
            };
            if let Some(preset_name) = preset {
                PipelineSpec::from_preset(&preset_name)
                    .and_then(|s| run_pipeline(input, clean_out, errors_out, s, overrides))
            } else if let Some(spec_path) = spec {
                PipelineSpec::from_file(&spec_path)
                    .and_then(|s| run_pipeline(input, clean_out, errors_out, s, overrides))
            } else {
                process_csv(&RunConfig {
                    input,
                    clean_out,
                    errors_out,
                })
                .and_then(|stats| {
                    let json = serde_json::to_string(&stats)?;
                    println!("{json}");
                    Ok(())
                })
            }
        }
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("flux-engine error: {err}");
            ExitCode::FAILURE
        }
    }
}
