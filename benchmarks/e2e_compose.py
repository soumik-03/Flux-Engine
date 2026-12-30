#!/usr/bin/env python3
"""End-to-end verification against a live Docker Compose FluxEngine stack."""

import json
import sys
import time
import urllib.error
import urllib.request

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080"


def main() -> None:
    boundary = "----compose-e2e"
    csv_data = (
        "txn_id,account_email,amount,currency,txn_date,notes\n"
        "T1,alice@bank.in,150.0,inr,15/01/2025,PAN ABCDE1234F\n"
        "T1,alice@bank.in,150.0,INR,15/01/2025,dup\n"
        "T2,bad,10,USD,2025-01-16,err\n"
    )
    body = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="preset"\r\n\r\n'
        "fintech_ledger\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="t.csv"\r\n'
        "Content-Type: text/csv\r\n\r\n"
        f"{csv_data}\r\n"
        f"--{boundary}--\r\n"
    ).encode("utf-8")

    req = urllib.request.Request(
        f"{BASE}/v1/jobs",
        data=body,
        headers={
            "Content-Type": f"multipart/form-data; boundary={boundary}",
            "Idempotency-Key": f"compose-e2e-{int(time.time())}",
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req) as resp:
            job = json.loads(resp.read())
            print("CREATED:", resp.status, job["id"], job["status"])
    except urllib.error.HTTPError as err:
        print("HTTP ERROR:", err.code, err.read().decode())
        raise SystemExit(1)

    job_id = job["id"]
    for _ in range(50):
        with urllib.request.urlopen(f"{BASE}/v1/jobs/{job_id}") as resp:
            cur = json.loads(resp.read())
        if cur["status"] in ("completed", "failed"):
            print("FINAL:", json.dumps(cur))
            assert cur["status"] == "completed", cur
            assert cur["stats"]["clean"] == 1
            assert cur["stats"]["duplicates"] == 1
            assert cur["stats"]["invalid"] == 1
            break
        time.sleep(0.1)
    else:
        raise SystemExit("Timed out waiting for job completion")

    with urllib.request.urlopen(f"{BASE}/v1/jobs/{job_id}/clean") as resp:
        clean = resp.read().decode().strip()
        print("CLEAN:", clean)
        assert "[REDACTED_PAN]" in clean
        assert "2025-01-15" in clean

    with urllib.request.urlopen(f"{BASE}/v1/jobs/{job_id}/errors") as resp:
        errors = resp.read().decode().strip()
        print("ERRORS:", errors)
        assert "invalid_email_account_email" in errors

    with urllib.request.urlopen(f"{BASE}/v1/jobs") as resp:
        jobs = json.loads(resp.read())
        assert any(j["id"] == job_id for j in jobs)
        print("LIST_OK count=", len(jobs))

    with urllib.request.urlopen(f"{BASE}/metrics") as resp:
        metrics = resp.read().decode()
        assert "flux_jobs_total" in metrics
        print("METRICS_OK")


if __name__ == "__main__":
    main()
