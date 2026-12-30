#!/usr/bin/env bash
set -euo pipefail

# Runs Week 1 benchmarks inside Linux container with external peak RSS measurement.
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BENCH_DIR="${BENCH_DIR:-$ROOT/benchmarks}"
DATA_DIR="$BENCH_DIR/data"
OUT_DIR="$BENCH_DIR/out"
BIN_PATH="${BIN_PATH:-$ROOT/target/release/flux-engine}"
mkdir -p "$DATA_DIR" "$OUT_DIR"

ROWS_LIST="${ROWS_LIST:-100000 1000000}"

for ROWS in $ROWS_LIST; do
  INPUT="$DATA_DIR/dirty_${ROWS}.csv"
  if [ ! -f "$INPUT" ]; then
    python3 "$ROOT/benchmarks/generate_data.py" --rows "$ROWS" --out "$INPUT"
  fi
  echo "=== Benchmark: ${ROWS} rows ==="
  python3 - "$ROOT" "$INPUT" "$OUT_DIR" "$ROWS" "$BIN_PATH" <<'PY'
import json, subprocess, sys, time

root, inp, out_dir, rows, bin_path = sys.argv[1:6]
cmds = [
    ("rust", [bin_path, "run", "--input", inp, "--clean-out", f"{out_dir}/rust_{rows}.jsonl", "--errors-out", f"{out_dir}/rust_{rows}.csv"]),
    ("python-csv", ["python3", f"{root}/benchmarks/bench_python.py", "--input", inp, "--clean-out", f"{out_dir}/py_{rows}.jsonl", "--errors-out", f"{out_dir}/py_{rows}.csv"]),
    ("node-stream", ["node", f"{root}/benchmarks/bench_node.mjs", "--input", inp, "--clean-out", f"{out_dir}/node_{rows}.jsonl", "--errors-out", f"{out_dir}/node_{rows}.csv"]),
]
results = []
for name, cmd in cmds:
    # Measure peak RSS accurately via /usr/bin/time -f '%M' (KB) if available.
    t0 = time.perf_counter()
    p = subprocess.run(["/usr/bin/time", "-f", "%M", *cmd], capture_output=True, text=True)
    if p.returncode != 0:
        print(f"FAILED {name}: {p.stderr}", file=sys.stderr)
        sys.exit(p.returncode)
    wall_ms = (time.perf_counter() - t0) * 1000.0
    stats = json.loads(p.stdout.strip().splitlines()[-1])
    rss_kb = int(p.stderr.strip().splitlines()[-1])
    stats["proc_wall_ms"] = round(wall_ms, 1)
    stats["peak_rss_mb"] = round(rss_kb / 1024.0, 2)
    results.append(stats)
    print(json.dumps(stats))

base = (results[0]["total"], results[0]["clean"], results[0]["duplicates"], results[0]["invalid"])
for r in results[1:]:
    cur = (r["total"], r["clean"], r["duplicates"], r["invalid"])
    assert cur == base, f"Parity mismatch for {r['engine']}: {cur} != {base}"
print(f"PARITY OK: total={base[0]} clean={base[1]} duplicates={base[2]} invalid={base[3]}")
PY
done
