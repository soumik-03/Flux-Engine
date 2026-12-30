# FluxEngine — 6-Week Execution Roadmap

Build in two clear milestones:
- **Milestone A (Weeks 1–3)**: Resume-ready MVP (core engine + benchmarks + dynamic rules + REST API + Postgres).
- **Milestone B (Weeks 4–6)**: Production & B2B SaaS layer (Redis Streams + SSE + webhooks + mini UI + 512MB container concurrency stress test).

## Week 1: Benchmarking & The Streaming Core
- [x] Scaffold `GEMINI.md`, `docs/ROADMAP.md`, and `Cargo.toml`.
- [x] Build `benchmarks/generate_data.py` for deterministic 100k and 1M row CSV datasets (`id,name,email,company,amount,currency,created_at,notes_html`) with ~10% exact duplicates and ~5% corrupted rows.
- [x] Build baseline scripts: `benchmarks/bench_python.py` (stdlib `csv`), `benchmarks/bench_node.mjs` (Node streams + manual/streaming CSV), and optional Polars comparison note.
- [x] Build `src/engine/` streaming CSV pipeline using reusable `csv::ByteRecord`, `xxh3_64` deduplication, email/amount/currency/ISO-date validation, `BufWriter` outputs (`clean.jsonl` + `errors.csv`), and JSON run summary.
- [x] Run `benchmarks/run_all.sh` comparing Wall Time, Peak RSS RAM, and throughput across Python, Node, and Rust. Verify identical clean/duplicate/invalid row counts.

## Week 2: Dynamic `PipelineSpec` Rules, Transforms & Presets
- [x] Define `PipelineSpec` JSON schema (column rules, transforms, dedup key config, output format `jsonl`/`csv`).
- [x] Add transforms: `trim`, `lowercase`, `uppercase`, `iso_date`, `strip_html`, `pii_redact` (email/phone/Luhn-checked CC/PAN/Aadhaar), and `chunk_text` for AI/RAG datasets.
- [x] Add optional fixed-memory Bloom filter dedup mode (true O(1) memory with documented false-positive rate) for 10M+ row scale.
- [x] Add 4 presets: `ecommerce_catalog`, `fintech_ledger`, `hr_candidates`, `ai_rag_prep` (`flux-engine list-presets`, `--preset <name>`, `--spec <file.json>`).
- [x] Blocked fuzzy dedup (`strsim` Jaro-Winkler within prefix buckets, bounded per-bucket size, never O(N²)).
- [ ] *(Optional follow-up)* Bounded-size `.xlsx` ingestion via `calamine` (with documented non-streaming memory caveat).

## Week 3: Axum REST API, Streaming Uploads & Storage Layer
- [x] Add `docker-compose.yml` (PostgreSQL + Redis) and `migrations/001_init.sql` (`jobs`, `api_keys` tables).
- [x] Implement `JobStore` trait + `InMemoryJobStore` for fast offline tests *(live `sqlx` Postgres adapter wired in Week 4 alongside Redis Streams)*.
- [x] Endpoints:
  - [x] `GET /healthz`
  - [x] `POST /v1/jobs/preview` — synchronous dry-run on first 100 rows.
  - [x] `POST /v1/jobs` — streams multipart upload directly to disk (zero RAM spike), supports `Idempotency-Key`, executes in bounded `spawn_blocking` worker semaphore, returns `202 Accepted` (`200 OK` on idempotent retry).
  - [x] `GET /v1/jobs/{id}` — job status + row metrics (`total`, `clean`, `chunks_emitted`, `duplicates`, `invalid`, `rows_per_sec`).
  - [x] `GET /v1/jobs/{id}/clean` & `GET /v1/jobs/{id}/errors` — streaming file downloads via `ReaderStream`.

## Week 4: Redis Streams Queue, Worker Pool & Live SSE
- [x] Implement `RedisStreamQueue` using `XGROUP CREATE ... MKSTREAM`, `XADD`, `XREADGROUP`, `XACK`, and stale-job recovery (`XAUTOCLAIM`) — fail-open when `--redis-url` is unset or unreachable.
- [x] Bounded Tokio worker pool (`Semaphore`, `spawn_blocking`, graceful `SIGTERM` / `Ctrl-C` shutdown).
- [x] Emit progress updates every 10,000 rows via in-process broadcast channels -> `GET /v1/jobs/{id}/stream` (Server-Sent Events, with immediate terminal event replay for late subscribers).
- [x] Optional per-API-key auth & sliding-window rate limiting (`--api-keys`, `X-API-Key`, `X-RateLimit-Remaining`, `Retry-After`, `429`) + Prometheus `/metrics` (`flux_jobs_total`, `flux_jobs_in_flight`, `flux_rows_processed_total`, `flux_rows_by_outcome_total`, `flux_job_duration_seconds`, `flux_rate_limit_rejects_total`).

## Week 5: Webhooks, Mini Dashboard & Client Snippets
- [x] Implement `src/webhook.rs`: HMAC-SHA256 signed completion/failure JSON payloads (`X-Flux-Signature: sha256=<hex>`) with 3 exponential-backoff retries (100ms, 400ms, 1600ms).
- [x] Serve offline-capable single-page live dashboard at `GET /` (embedded via `include_str!`, drag-and-drop CSV, preset picker, dry-run preview, live SSE rows/sec progress, clean/dead-letter downloads).
- [x] Add `examples/flux_client.py` (stdlib) and `examples/flux_client.mjs` (Node 20+ zero-dep).

## Post-Core Professional Polish Pass (Complete)
- [x] Live PostgreSQL `JobStore` (`sqlx`, `src/store_postgres.rs`) applying `migrations/001_init.sql` automatically on startup (`--database-url` / `DATABASE_URL`).
- [x] Real multi-worker Redis Streams consumer loop (`src/worker.rs`): persists `spec.json`, consumes via `XREADGROUP`, reclaims stalled entries via `XAUTOCLAIM`, and immediately `XACK`s upon completion (detached 5s SSE channel retention).
- [x] One-command `docker compose up --build` full stack (`postgres` + `redis` + non-root `flux-engine:prod` with UID `65532` writable `/data`).
- [x] `GET /v1/jobs` job history endpoint + Recent Jobs table in the Live Monitor UI.
- [x] Polars 100k & 1M row benchmark comparison (`benchmarks/bench_polars.py`) with exact row-count parity verified.
- [x] End-to-end live Compose verification script (`benchmarks/e2e_compose.py`), `LICENSE` (MIT), `SECURITY.md`, and badged `README.md`.

## Week 6: Hardening, 512MB Container Stress Test & Polish
- [x] Multi-stage distroless non-root `Dockerfile` (`flux-engine:prod` = **47.4 MB** final image, stripped release binary).
- [x] **512MB RAM / 1 vCPU Docker concurrency benchmark** (`benchmarks/run_stress_inner.py`, 20 simultaneous 100k-row jobs):
  - **Rust (`flux-engine`)**: `20/20 ok`, `0` OOM, **`6.72s`**, **`370.5 MB` cgroup peak**
  - **Python (`csv` stdlib)**: `20/20 ok`, `0` OOM, `49.15s` (7.3× slower), `512.0 MB` cgroup peak (pinned at ceiling)
  - **Node.js (streams)**: stalled >4 min at `496.8 MiB / 512 MiB` (97.0% RAM, 107% CPU) — terminated
- [x] GitHub Actions CI (`.github/workflows/ci.yml`: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test`, `docker build`).
- [x] Resume-ready `README.md` with architecture diagram, verified benchmark tables, quickstart, and client examples.
