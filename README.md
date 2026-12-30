# FluxEngine

[![CI](https://github.com/soumik-03/Flux-Engine/actions/workflows/ci.yml/badge.svg)](https://github.com/soumik-03/Flux-Engine/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-2021-orange.svg)](https://www.rust-lang.org)
[![Docker](https://img.shields.io/badge/Image-49.1%20MB%20distroless-2496ED.svg)](Dockerfile)

High-throughput, low-memory streaming CSV cleaning, PII redaction, RAG chunking & dead-letter quarantine engine in Rust — built to replace slow, RAM-heavy Python/Node.js background workers for messy partner/customer data onboarding.

## Architecture

```text
Client (Live UI / curl / Python / Node)
  │  POST /v1/jobs/preview  (synchronous dry-run, first 100 rows)
  │  POST /v1/jobs          (streaming multipart -> disk, Idempotency-Key)
  │  GET  /v1/jobs          (recent persisted job history)
  ▼
┌──────────────────────────────────────────────────────────────────────┐
│ FluxEngine (Axum + Tokio, 49.1 MB distroless non-root container)    │
│  • Optional X-API-Key auth & sliding-window rate limiter (401/429)  │
│  • Durable PostgreSQL JobStore (sqlx auto-migrations on startup)    │
│  • Redis Streams queue (XADD / XREADGROUP / XAUTOCLAIM / XACK)      │
│  • Bounded Semaphore worker pool + spawn_blocking CPU isolation     │
│  • Streaming CSV core (BufReader + reusable ByteRecord + BufWriter) │
│  • Dedup: exact xxh3 HashSet<u64> | O(1) Bloom | blocked fuzzy      │
│  • PipelineSpec JSON rules + 4 vertical presets + PII/RAG transforms│
│  • Dead-letter quarantine: clean.jsonl/csv + errors.csv             │
│  • Live SSE (/v1/jobs/{id}/stream) + Prometheus (/metrics)          │
│  • HMAC-SHA256 signed completion webhooks (3 exponential retries)   │
└──────────────────────────────────────────────────────────────────────┘
```

## Key Features

- **Constant-memory file streaming (`src/engine/`)**: `BufReader` + reusable `csv::ByteRecord` + `BufWriter` — never buffers full uploads or CSV files in RAM.
- **Three deduplication modes**:
  - `exact` (default): 64-bit `xxh3` hashes (`O(unique rows)` — ~14 bytes/unique row including `HashSet` overhead)
  - `bloom`: fixed-memory Bloom filter with Kirsch–Mitzenmacher double hashing (true `O(1)` RAM after allocation, zero false negatives, reports `bloom_memory_bytes`)
  - `fuzzy_blocked`: prefix-bucket Jaro-Winkler similarity via `strsim` (bounded per-bucket size, never O(N²) full-dataset scan)
- **Declarative `PipelineSpec` JSON rules** (`--spec <path.json>`) + **4 built-in presets**: `ecommerce_catalog`, `fintech_ledger`, `hr_candidates`, `ai_rag_prep`
- **Built-in transforms**: `trim`, `lowercase`, `uppercase`, `strip_html`, `iso_date`, `pii_redact` (email, **Luhn-checked** credit cards, phone, Indian PAN/Aadhaar), sliding-window `chunk_text`
- **Durable persistence & crash recovery**:
  - PostgreSQL `JobStore` (`--database-url` / `DATABASE_URL`) applying [migrations/001_init.sql](migrations/001_init.sql) automatically on startup — jobs survive restarts (`InMemoryJobStore` fallback for offline tests/CLI)
  - Redis Streams consumer workers (`--redis-url` / `REDIS_URL`) persisting `spec.json` per job, consuming via `XREADGROUP`, reclaiming stalled jobs via `XAUTOCLAIM`, and immediately `XACK`ing on completion
- **Embedded Live Monitor UI (`GET /`)**: offline-capable drag-and-drop CSV uploader, dry-run preview, live SSE rows/sec counters, persisted Recent Jobs table, and clean/error downloads
- **Production hardening**: distroless non-root `Dockerfile` (**49.1 MB**, UID `65532` writable `/data`), graceful `SIGTERM` / `Ctrl-C` shutdown, `.github/workflows/ci.yml`, [SECURITY.md](SECURITY.md), [LICENSE](LICENSE)
- **Engineering standards**: zero `.unwrap()` / `.expect()` in `src/`; `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` (**21/21 passing**)

## Verified Benchmarks

Measured inside Linux Docker containers (`flux-bench:dev` and `python:3.11-slim`). All single-file runs verify **exact row-count parity** (`total`, `clean`, `duplicates`, `invalid`) with external OS peak RSS via `/usr/bin/time -f '%M'`.

### Single-File: 100,000 rows (12 MB CSV)
`clean=85,038 | duplicates=10,054 | invalid=4,908`

| Engine | Wall Time | Throughput | Peak RSS | vs. Rust |
| :--- | ---: | ---: | ---: | :--- |
| **Rust (`flux-engine`)** | **132.3 ms** | **756,105 rows/s** | **5.96 MB** | baseline |
| Python (`polars`, eager DF)* | 313.8 ms | 318,630 rows/s | 217.8 MB | 2.4× slower · 36.5× RAM |
| Python (`csv` stdlib) | 923.3 ms | 108,309 rows/s | 25.97 MB | 7.0× slower · 4.4× RAM |
| Node.js (streams) | 1,271.5 ms | 78,646 rows/s | 124.91 MB | 9.6× slower · 21.0× RAM |

### Single-File: 1,000,000 rows (121 MB CSV)
`clean=850,465 | duplicates=99,690 | invalid=49,845`

| Engine | Wall Time | Throughput | Peak RSS | vs. Rust |
| :--- | ---: | ---: | ---: | :--- |
| **Rust (`flux-engine`)** | **1.40 s** | **715,629 rows/s** | **17.68 MB** | baseline |
| Python (`polars`, eager DF)* | 4.38 s | 228,104 rows/s | 1,071.8 MB | 3.1× slower · 60.6× RAM |
| Python (`csv` stdlib) | 8.91 s | 112,218 rows/s | 132.88 MB | 6.4× slower · 7.5× RAM |
| Node.js (streams) | 12.90 s | 77,539 rows/s | 415.03 MB | 9.2× slower · 23.5× RAM |

\* *Honest note: `benchmarks/bench_polars.py` uses eager `pl.read_csv()`, which mirrors how teams typically implement CSV validation in Python. Polars excels at columnar OLAP/analytics queries; FluxEngine targets low-RAM multi-tenant dirty-import onboarding with row-level dead-letter quarantine.*

### Concurrency Stress Test: 20 × 100k-row Jobs Inside `512 MB RAM / 1 vCPU`

Each engine ran in its own isolated `--memory=512m --memory-swap=512m --cpus=1` container via `benchmarks/run_stress_inner.py`:

| Engine | Completed | Wall Time | Container Peak RAM | Outcome |
| :--- | :---: | ---: | ---: | :--- |
| **Rust (`flux-engine`)** | **20 / 20** | **6.72 s** | **370.5 MB** | Clean finish, 141.5 MB headroom |
| Python (`csv` stdlib) | 20 / 20 | 49.15 s | 512.0 MB | **7.3× slower**, pinned at ceiling |
| Node.js (streams) | — | > 4 min (killed) | 496.8 / 512 MiB (97%) | Wedged thrashing GC at 107% CPU |

## Quickstart

### Full Production Stack (Postgres + Redis Streams + FluxEngine)

```bash
docker compose up --build -d
# Open http://localhost:8080
```

Verify the full live stack end-to-end:

```bash
python benchmarks/e2e_compose.py
```

### API Examples

```bash
# Dry-run validate first 100 rows synchronously
curl -F "preset=ecommerce_catalog" -F "file=@catalog.csv" \
  http://localhost:8080/v1/jobs/preview

# Submit background job with idempotency key
curl -H "Idempotency-Key: batch-2025-01-15" \
  -F "preset=fintech_ledger" -F "file=@ledger.csv" \
  http://localhost:8080/v1/jobs

# List recent persisted jobs
curl http://localhost:8080/v1/jobs

# Stream live SSE progress
curl -N http://localhost:8080/v1/jobs/<JOB_ID>/stream

# Download artifacts
curl -OJ http://localhost:8080/v1/jobs/<JOB_ID>/clean
curl -OJ http://localhost:8080/v1/jobs/<JOB_ID>/errors
```

See [examples/flux_client.py](examples/flux_client.py) and [examples/flux_client.mjs](examples/flux_client.mjs) for minimal client snippets, and [docs/ROADMAP.md](docs/ROADMAP.md) for the full roadmap.

### CLI Mode

```bash
flux-engine list-presets

# Prep RAG chunks with PII redaction + true O(1)-RAM Bloom dedup
flux-engine run --preset ai_rag_prep --dedup-mode bloom \
  --bloom-items 1000000 --bloom-fpr 0.01 \
  --input docs.csv --clean-out rag.jsonl --errors-out errors.csv
```

### Verify & Reproduce Benchmarks

```bash
docker build -t flux-bench:dev -f benchmarks/Dockerfile.bench benchmarks

docker run --rm -v "$(pwd):/work" -v flux-cargo-registry:/usr/local/cargo/registry \
  -v flux-cargo-target:/tmp/target -e CARGO_TARGET_DIR=/tmp/target \
  flux-bench:dev bash -c "cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test"

docker run --rm -v "$(pwd):/work" -v flux-cargo-registry:/usr/local/cargo/registry \
  -v flux-cargo-target:/tmp/target -e CARGO_TARGET_DIR=/tmp/target \
  -e BIN_PATH=/tmp/target/release/flux-engine -e BENCH_DIR=/tmp/bench \
  flux-bench:dev bash -c "cargo build --release && bash /work/benchmarks/run_all.sh"
```

## License

[MIT](LICENSE)
