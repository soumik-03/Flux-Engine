# FluxEngine

High-throughput, low-memory streaming CSV cleaning & dead-letter quarantine engine in Rust — built to replace slow, RAM-heavy Python/Node.js background workers for messy partner/customer data onboarding.

## Current Status: Week 1 Complete (Streaming Core + Benchmarks)

- Row-by-row streaming CSV ingestion using `BufReader` + reusable `csv::ByteRecord` + `BufWriter` (never loads full input files into RAM)
- Exact deduplication using 64-bit `xxh3` hashes (`O(unique rows)` — ~14 bytes/unique record including `HashSet` overhead; fixed-memory Bloom filter mode planned for Week 2)
- Dead-letter quarantine: invalid rows are never dropped silently and never crash the batch — written to `errors.csv` with `row_number`, `error_reason`, and `raw_row`
- Zero `.unwrap()` / `.expect()` in `src/`; strict `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test`
- Full roadmap in [docs/ROADMAP.md](docs/ROADMAP.md)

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
