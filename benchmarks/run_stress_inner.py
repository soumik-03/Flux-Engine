#!/usr/bin/env python3
"""Spawns N concurrent 100k-row jobs inside a 512MB/1-vCPU container and reports OOMs."""

import json
import os
import subprocess
import sys
import time

CONCURRENCY = int(os.environ.get("CONCURRENCY", "20"))
INPUT = "/tmp/stress_data/dirty_100000.csv"
OUT = "/tmp/stress_out"


def read_cgroup_peak_mb() -> float | None:
    for path in (
        "/sys/fs/cgroup/memory.peak",
        "/sys/fs/cgroup/memory/memory.max_usage_in_bytes",
    ):
        try:
            with open(path) as fh:
                return round(int(fh.read().strip()) / (1024 * 1024), 1)
        except OSError:
            continue
    return None


def main() -> None:
    engine = sys.argv[1]
    os.makedirs(OUT, exist_ok=True)
    for fn in os.listdir(OUT):
        os.remove(os.path.join(OUT, fn))

    def cmd_for(i: int) -> list[str]:
        clean = f"{OUT}/{engine}_{i}.jsonl"
        err = f"{OUT}/{engine}_{i}.csv"
        if engine == "rust":
            return ["/tmp/target/release/flux-engine", "run", "--input", INPUT, "--clean-out", clean, "--errors-out", err]
        if engine == "python-csv":
            return ["python3", "/work/benchmarks/bench_python.py", "--input", INPUT, "--clean-out", clean, "--errors-out", err]
        if engine == "node-stream":
            return ["node", "/work/benchmarks/bench_node.mjs", "--input", INPUT, "--clean-out", clean, "--errors-out", err]
        raise SystemExit(f"unknown engine {engine}")

    t0 = time.perf_counter()
    procs = [
        subprocess.Popen(cmd_for(i), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for i in range(CONCURRENCY)
    ]
    ok = oom = fail = 0
    for p in procs:
        rc = p.wait()
        if rc == 0:
            ok += 1
        elif rc in (-9, 137):
            oom += 1
        else:
            fail += 1
    wall_ms = round((time.perf_counter() - t0) * 1000.0, 1)
    peak_mb = read_cgroup_peak_mb()

    print(
        json.dumps(
            {
                "engine": engine,
                "concurrency": CONCURRENCY,
                "ok": ok,
                "oom_killed": oom,
                "other_fail": fail,
                "wall_ms": wall_ms,
                "cgroup_peak_mb": peak_mb,
            }
        )
    )


if __name__ == "__main__":
    main()
