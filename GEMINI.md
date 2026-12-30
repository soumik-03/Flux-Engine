# Project Rules: FluxEngine (Constant-Memory File Streaming Rust Data Engine)

You are building **FluxEngine**, a high-throughput, low-memory background data onboarding and cleaning engine in Rust designed to replace slow, RAM-heavy Python/Node.js workers.

## 1. Non-Negotiable Systems & Memory Rules
- **Constant-memory file I/O streaming**: NEVER read entire CSV/JSONL files or HTTP multipart uploads into memory. Stream uploads directly to temp disk, and process files row-by-row using `BufReader` + reusable `csv::ByteRecord` and `BufWriter`.
- **Honest deduplication memory bounds**:
  - Exact deduplication hashes normalized dedup keys to 64-bit `xxhash_rust::xxh3::xxh3_64` (`u64`) inside a `HashSet<u64>`. This is **O(unique rows)** (8-byte hash payload plus hash-table overhead), NOT O(1) — never claim O(1) dedup RAM unless fixed-size Bloom filter mode is active.
  - Add a fixed-memory Bloom filter mode for 10M+ row scale when bounded RAM with a documented false-positive rate is acceptable.
  - Scope any fuzzy matching (`strsim`) to blocked keys (e.g., prefix/normalized buckets) — never O(N²) full-dataset scans.
- **Async vs CPU isolation**: When adding Axum/Tokio (Weeks 3–4), run file parsing, hashing, validation, and transforms inside `tokio::task::spawn_blocking` so the HTTP/SSE runtime never blocks.
- **Dead-letter quarantine**: Never abort a batch job on invalid rows. Write valid records to `clean.jsonl` (or `clean.csv`) and invalid rows (with `row_number`, `error_reason`, `raw_row`) to `errors.csv`.
- **Zero `.unwrap()` or `.expect()` in `src/`**: Always propagate errors cleanly using `Result<T, AppError>` via `thiserror`. `.unwrap()` is allowed only inside `#[cfg(test)]` and `tests/`.
- **Zero unnecessary allocations in hot loops**: Prefer borrowing (`&str`, `&[u8]`) and reusable buffers (`csv::ByteRecord`, reusable output `String` buffer) over per-row `String` cloning.

## 2. Core Crate Stack
- **Week 1 (Core Engine)**: `clap` (derive), `csv`, `serde`, `serde_json`, `thiserror`, `xxhash-rust` (`xxh3`), `regex` (`LazyLock`), `chrono`
- **Week 2 (Rules & Formats)**: `strsim`, `calamine` (note: `.xlsx` is not true constant-memory streaming — enforce a documented upload size limit)
- **Weeks 3–4 (Service & Queue)**: `axum`, `tokio`, `tower-http`, `redis` (Redis Streams `XADD`/`XREADGROUP`/`XACK`/`XAUTOCLAIM`), `sqlx` (PostgreSQL)
- **Weeks 5–6 (Webhooks & Observability)**: `reqwest`, `hmac`, `sha2`, `tracing`, `metrics`, `metrics-exporter-prometheus`

## 3. Verification Requirement (Definition of Done)
After modifying any Rust code, you MUST run and pass:
1. `cargo fmt --check`
2. `cargo clippy --all-targets -- -D warnings`
3. `cargo test`
Do not report a phase complete if any check fails.
