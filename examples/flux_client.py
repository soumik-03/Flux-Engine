"""Minimal Python client for FluxEngine REST API (stdlib only)."""

import json
import sys
import time
import urllib.request

BASE_URL = "http://localhost:8080"


def submit_and_wait(csv_path: str, preset: str = "fintech_ledger") -> dict:
    boundary = "----fluxclient"
    with open(csv_path, "rb") as fh:
        file_bytes = fh.read()
    body = (
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"preset\"\r\n\r\n{preset}\r\n"
        f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"data.csv\"\r\n"
        f"Content-Type: text/csv\r\n\r\n"
    ).encode() + file_bytes + f"\r\n--{boundary}--\r\n".encode()

    req = urllib.request.Request(
        f"{BASE_URL}/v1/jobs",
        data=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    with urllib.request.urlopen(req) as resp:
        job = json.loads(resp.read())

    while job["status"] not in ("completed", "failed"):
        time.sleep(0.1)
        with urllib.request.urlopen(f"{BASE_URL}/v1/jobs/{job['id']}") as resp:
            job = json.loads(resp.read())
    return job


if __name__ == "__main__":
    print(json.dumps(submit_and_wait(sys.argv[1]), indent=2))
