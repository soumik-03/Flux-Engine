#!/usr/bin/env bash
set -euo pipefail

# Runs 20 concurrent 100k-row CSV jobs inside a hard-capped 512MB RAM / 1 vCPU container
# comparing Rust (flux-engine), Python (csv stdlib), and Node.js (streams).
# Reports wall time, succeeded count, and OOM-killed (exit code 137 / SIGKILL) count.

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DATA_DIR="$ROOT/benchmarks/data"
mkdir -p "$DATA_DIR"

INPUT="$DATA_DIR/dirty_100000.csv"
if [ ! -f "$INPUT" ]; then
  python3 "$ROOT/benchmarks/generate_data.py" --rows 100000 --out "$INPUT"
fi

CONCURRENCY="${CONCURRENCY:-20}"
BIN_PATH="${BIN_PATH:-/tmp/target/release/flux-engine}"

run_engine() {
  local label="$1"
  local cmd_template="$2"

  echo "=== 512MB / 1 vCPU Stress Test: $label (${CONCURRENCY}x 100k concurrent) ==="
  docker run --rm --memory=512m --memory-swap=512m --cpus=1 \
    -v "$ROOT:/work:ro" \
    -v "$DATA_DIR:/data:ro" \
    -v flux-cargo-target:/tmp/target:ro \
    flux-bench:dev bash -c "
      set +e
      mkdir -p /tmp/out
      t0=\$(date +%s%3N)
      pids=()
      for i in \$(seq 1 ${CONCURRENCY}); do
        ${cmd_template} > /tmp/out/log_\${i}.json 2>/tmp/out/err_\${i}.log &
        pids+=(\$!)
      done
      ok=0; oom=0; fail=0
      for p in \"\${pids[@]}\"; do
        wait \"\$p\"
        rc=\$?
        if [ \"\$rc\" -eq 0 ]; then
          ok=\$((ok + 1))
        elif [ \"\$rc\" -eq 137 ]; then
          oom=\$((oom + 1))
        else
          fail=\$((fail + 1))
        fi
      done
      t1=\$(date +%s%3N)
      echo \"RESULT engine=${label} concurrency=${CONCURRENCY} ok=\${ok} oom_137=\${oom} other_fail=\${fail} wall_ms=\$((t1 - t0))\"
    "
}

run_engine "rust" "${BIN_PATH} run --input /data/dirty_100000.csv --clean-out /tmp/out/r_\${i}.jsonl --errors-out /tmp/out/r_\${i}.csv"
run_engine "python-csv" "python3 /work/benchmarks/bench_python.py --input /data/dirty_100000.csv --clean-out /tmp/out/p_\${i}.jsonl --errors-out /tmp/out/p_\${i}.csv"
run_engine "node-stream" "node /work/benchmarks/bench_node.mjs --input /data/dirty_100000.csv --clean-out /tmp/out/n_\${i}.jsonl --errors-out /tmp/out/n_\${i}.csv"
