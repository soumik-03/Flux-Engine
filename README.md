# FluxEngine

High-throughput, low-memory streaming CSV cleaning & dead-letter quarantine engine in Rust — built to replace slow, RAM-heavy Python/Node.js background workers for messy partner/customer data onboarding.

## Current Status: Weeks 1–4 Complete (Engine + Presets + REST API + Live SSE + Prometheus + Redis Streams)

- **Streaming CSV engine (`src/engine/`)**: `BufReader` + reusable `csv::ByteRecord` + `BufWriter` (constant-memory file I/O)
- **Two dedup modes**:
  - `exact` (default): 64-bit `xxh3` hashes (`O(unique rows)` — ~14 bytes/unique record including `HashSet` overhead)
  - `bloom`: fixed-memory Bloom filter with Kirsch–Mitzenmacher double hashing (true `O(1)` RAM after allocation, zero false negatives)
- **Declarative `PipelineSpec` JSON rules** (`--spec <path.json>`) + **4 built-in presets** (`ecommerce_catalog`, `fintech_ledger`, `hr_candidates`, `ai_rag_prep`)
- **Transforms & AI/RAG prep**: `trim`, `lowercase`, `uppercase`, `strip_html`, `iso_date`, `pii_redact` (email, Luhn-checked credit card, phone, Indian PAN/Aadhaar), sliding-window `chunk_text`
- **Axum REST API (`flux-engine serve`)**:
  - `GET /healthz` & `GET /metrics` (Prometheus exposition format)
  - `POST /v1/jobs/preview` — synchronous dry-run on first 100 rows
  - `POST /v1/jobs` — streams multipart upload directly to disk + `Idempotency-Key` + bounded `spawn_blocking` worker pool (`SIGTERM` graceful shutdown)
  - `GET /v1/jobs/{id}`, `GET /v1/jobs/{id}/stream` (live SSE progress every 10,000 rows), `/clean`, `/errors` (streaming downloads)
- **Ops & Durability**: Optional `RedisStreamQueue` (`XADD`/`XREADGROUP`/`XACK`/`XAUTOCLAIM`, fail-open when unset), optional `--api-keys` sliding-window rate limiter (`401`/`429` + `X-RateLimit-Remaining` + `Retry-After`), `migrations/001_init.sql`, `docker-compose.yml`
- Zero `.unwrap()` / `.expect()` in `src/`; strict `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test` (**18/18 passing**)
- Full roadmap in [docs/ROADMAP.md](docs/ROADMAP.md)

### HTTP API Quickstart

```bash
flux-engine serve --bind 0.0.0.0:8080 --data-dir ./flux_data --max-concurrent-jobs 4

# Dry-run validate first 100 rows
curl -F "preset=ecommerce_catalog" -F "file=@catalog.csv" \
  http://localhost:8080/v1/jobs/preview

# Submit background job with idempotency key
curl -H "Idempotency-Key: batch-2025-01-15" \
  -F "preset=fintech_ledger" -F "file=@ledger.csv" \
  http://localhost:8080/v1/jobs
```

### Preset & Pipeline CLI Examples

```bash
flux-engine list-presets

# Run built-in preset with JSONL output
flux-engine run --preset ecommerce_catalog \
  --input catalog.csv --clean-out clean.jsonl --errors-out errors.csv

# Prep RAG chunks with PII redaction + true O(1)-RAM Bloom dedup
flux-engine run --preset ai_rag_prep --dedup-mode bloom \
  --bloom-items 1000000 --bloom-fpr 0.01 \
  --input docs.csv --clean-out rag.jsonl --errors-out errors.csv

# Run custom JSON PipelineSpec
flux-engine run --spec pipeline.json --output-format csv \
  --input raw.csv --clean-out clean.csv --errors-out errors.csv
```

## Verified Week 1 Benchmarks

Measured inside a single Linux container (`flux-bench:dev`) with external OS peak RSS via `/usr/bin/time -f '%M'`. All three engines produce **identical** `total` / `clean` / `duplicates` / `invalid` counts.

### 100,000 rows (12 MB CSV)
`clean=85,038 | duplicates=10,054 | invalid=4,908`

| Engine | Wall Time | Throughput | Peak RSS | vs. Rust |
| :--- | ---: | ---: | ---: | :--- |
| **Rust (`flux-engine`)** | **132.3 ms** | **756,105 rows/s** | **5.96 MB** | baseline |
| Python (`csv` stdlib) | 923.3 ms | 108,309 rows/s | 25.97 MB | 7.0x slower · 4.4x RAM |
| Node.js (streams) | 1,271.5 ms | 78,646 rows/s | 124.91 MB | 9.6x slower · 21.0x RAM |

### 1,000,000 rows (121 MB CSV)
`clean=850,465 | duplicates=99,690 | invalid=49,845`

| Engine | Wall Time | Throughput | Peak RSS | vs. Rust |
| :--- | ---: | ---: | ---: | :--- |
| **Rust (`flux-engine`)** | **1.40 s** | **715,629 rows/s** | **17.68 MB** | baseline |
| Python (`csv` stdlib) | 8.91 s | 112,218 rows/s | 132.88 MB | 6.4x slower · 7.5x RAM |
| Node.js (streams) | 12.90 s | 77,539 rows/s | 415.03 MB | 9.2x slower · 23.5x RAM |

## Quickstart

```bash
# Build benchmark image (Rust + rustfmt + clippy + Python + Node + time)
docker build -t flux-bench:dev -f benchmarks/Dockerfile.bench benchmarks

# Run fmt, clippy, and unit/integration tests
docker run --rm -v "$(pwd):/work" -v flux-cargo-registry:/usr/local/cargo/registry \
  -v flux-cargo-target:/tmp/target -e CARGO_TARGET_DIR=/tmp/target \
  flux-bench:dev bash -c "cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test"

# Build release binary and run 100k + 1M row benchmarks
docker run --rm -v "$(pwd):/work" -v flux-cargo-registry:/usr/local/cargo/registry \
  -v flux-cargo-target:/tmp/target -e CARGO_TARGET_DIR=/tmp/target \
  -e BIN_PATH=/tmp/target/release/flux-engine -e BENCH_DIR=/tmp/bench \
  flux-bench:dev bash -c "cargo build --release && bash /work/benchmarks/run_all.sh"
```

## License

MIT
