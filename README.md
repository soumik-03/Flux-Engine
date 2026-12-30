# FluxEngine

High-throughput, low-memory streaming CSV cleaning, PII redaction, RAG chunking & dead-letter quarantine engine in Rust — built to replace slow, RAM-heavy Python/Node.js background workers for messy partner/customer data onboarding.

## Architecture

```text
Client (UI / curl / Python / Node)
  │  POST /v1/jobs/preview  (dry-run first 100 rows)
  │  POST /v1/jobs          (streaming multipart -> disk, Idempotency-Key)
  ▼
┌──────────────────────────────────────────────────────────────────────┐
│ FluxEngine (Axum + Tokio, 47.4 MB distroless non-root container)    │
│  • Optional X-API-Key auth & sliding-window rate limiter (401/429)  │
│  • Optional Redis Streams queue (XADD/XREADGROUP/XACK/XAUTOCLAIM)   │
│  • Bounded Semaphore worker pool + spawn_blocking CPU isolation     │
│  • Streaming CSV core (BufReader + reusable ByteRecord + BufWriter) │
│  • Dedup: exact xxh3 HashSet<u64> OR O(1)-RAM Bloom filter          │
│  • PipelineSpec JSON rules + 4 vertical presets + PII/RAG transforms│
│  • Dead-letter quarantine: clean.jsonl/csv + errors.csv             │
│  • Live SSE (/v1/jobs/{id}/stream) + Prometheus (/metrics)          │
│  • HMAC-SHA256 signed completion webhooks (3 exponential retries)   │
└──────────────────────────────────────────────────────────────────────┘
```

## Key Features (Weeks 1–6 Complete)

- **Constant-memory file streaming (`src/engine/`)**: `BufReader` + reusable `csv::ByteRecord` + `BufWriter` — never buffers full uploads or CSV files in RAM.
- **Honest deduplication modes**:
  - `exact` (default): 64-bit `xxh3` hashes (`O(unique rows)` — ~14 bytes/unique row including `HashSet` overhead)
  - `bloom`: fixed-memory Bloom filter with Kirsch–Mitzenmacher double hashing (true `O(1)` RAM after allocation, zero false negatives, reports `bloom_memory_bytes`)
- **Declarative `PipelineSpec` JSON rules** (`--spec <path.json>`) + **4 built-in presets**: `ecommerce_catalog`, `fintech_ledger`, `hr_candidates`, `ai_rag_prep`
- **Built-in transforms**: `trim`, `lowercase`, `uppercase`, `strip_html`, `iso_date`, `pii_redact` (email, **Luhn-checked** credit cards, phone, Indian PAN/Aadhaar), sliding-window `chunk_text`
- **Embedded Live Monitor UI (`GET /`)**: offline-capable drag-and-drop CSV uploader, dry-run preview, live SSE rows/sec counters, and instant artifact downloads
- **Production hardening**: distroless non-root `Dockerfile` (**47.4 MB**), graceful `SIGTERM` / `Ctrl-C` shutdown, `migrations/001_init.sql`, `docker-compose.yml` (Postgres 16 + Redis 7), `.github/workflows/ci.yml`
- **Engineering standards**: zero `.unwrap()` / `.expect()` in `src/`; `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` (**20/20 passing**)

## Verified Benchmarks

Measured inside Linux Docker containers (`flux-bench:dev`). Single-file runs verify **exact parity** (`total`, `clean`, `duplicates`, `invalid`) across all three engines with external OS peak RSS via `/usr/bin/time -f '%M'`.

### Single-File: 100,000 rows (12 MB CSV)
`clean=85,038 | duplicates=10,054 | invalid=4,908`

| Engine | Wall Time | Throughput | Peak RSS | vs. Rust |
| :--- | ---: | ---: | ---: | :--- |
| **Rust (`flux-engine`)** | **132.3 ms** | **756,105 rows/s** | **5.96 MB** | baseline |
| Python (`csv` stdlib) | 923.3 ms | 108,309 rows/s | 25.97 MB | 7.0× slower · 4.4× RAM |
| Node.js (streams) | 1,271.5 ms | 78,646 rows/s | 124.91 MB | 9.6× slower · 21.0× RAM |

### Single-File: 1,000,000 rows (121 MB CSV)
`clean=850,465 | duplicates=99,690 | invalid=49,845`

| Engine | Wall Time | Throughput | Peak RSS | vs. Rust |
| :--- | ---: | ---: | ---: | :--- |
| **Rust (`flux-engine`)** | **1.40 s** | **715,629 rows/s** | **17.68 MB** | baseline |
| Python (`csv` stdlib) | 8.91 s | 112,218 rows/s | 132.88 MB | 6.4× slower · 7.5× RAM |
| Node.js (streams) | 12.90 s | 77,539 rows/s | 415.03 MB | 9.2× slower · 23.5× RAM |

### Concurrency Stress Test: 20 × 100k-row Jobs Inside `512 MB RAM / 1 vCPU`

Each engine ran in its own isolated `--memory=512m --memory-swap=512m --cpus=1` container via `benchmarks/run_stress_inner.py`:

| Engine | Completed | Wall Time | Container Peak RAM | Outcome |
| :--- | :---: | ---: | ---: | :--- |
| **Rust (`flux-engine`)** | **20 / 20** | **6.72 s** | **370.5 MB** | Clean finish, 141.5 MB headroom |
| Python (`csv` stdlib) | 20 / 20 | 49.15 s | 512.0 MB | **7.3× slower**, pinned at ceiling |
| Node.js (streams) | — | > 4 min (killed) | 496.8 / 512 MiB (97%) | Wedged thrashing GC at 107% CPU |

## Quickstart

### Run the Live Monitor UI & API (Docker)

```bash
docker build -t flux-engine:prod .
docker run --rm -p 8080:8080 flux-engine:prod
# Open http://localhost:8080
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

MIT
