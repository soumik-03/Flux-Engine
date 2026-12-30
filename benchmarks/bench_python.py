#!/usr/bin/env python3
"""Streaming stdlib Python baseline matching FluxEngine Week 1 validation rules."""

import argparse
import csv
import json
import math
import re
import time
from datetime import date

EXPECTED_HEADER = ["id", "name", "email", "company", "amount", "currency", "created_at", "notes_html"]
EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$")
TAG_RE = re.compile(r"<[^>]*>")
CURRENCIES = {"USD", "EUR", "GBP", "INR", "JPY"}


def is_valid_iso_date(raw: str) -> bool:
    if len(raw) != 10 or raw[4] != "-" or raw[7] != "-":
        return False
    if not (raw[:4].isdigit() and raw[5:7].isdigit() and raw[8:10].isdigit()):
        return False
    try:
        date.fromisoformat(raw)
        return True
    except ValueError:
        return False


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--clean-out", required=True)
    parser.add_argument("--errors-out", required=True)
    args = parser.parse_args()

    t0 = time.perf_counter()
    seen: set[str] = set()
    total = clean = duplicates = invalid = 0

    with (
        open(args.input, "r", encoding="utf-8", newline="") as fin,
        open(args.clean_out, "w", encoding="utf-8", buffering=256 * 1024) as fclean,
        open(args.errors_out, "w", encoding="utf-8", newline="", buffering=256 * 1024) as ferr,
    ):
        reader = csv.reader(fin)
        header = next(reader, None)
        if header is None or [h.strip() for h in header] != EXPECTED_HEADER:
            raise SystemExit("Invalid CSV header")

        err_writer = csv.writer(ferr)
        err_writer.writerow(["row_number", "error_reason", "raw_row"])

        row_number = 1
        for row in reader:
            row_number += 1
            total += 1
            reason = None

            if len(row) != 8:
                reason = "wrong_column_count"
            else:
                rid = row[0].strip()
                name = row[1].strip()
                email = row[2].strip().lower()
                company = row[3].strip()
                amount_raw = row[4].strip()
                currency = row[5].strip().upper()
                created_at = row[6].strip()
                notes_raw = row[7]

                if not rid:
                    reason = "missing_id"
                elif not name:
                    reason = "missing_name"
                elif len(email) < 5 or len(email) > 254 or not EMAIL_RE.match(email):
                    reason = "invalid_email"
                else:
                    try:
                        val = float(amount_raw)
                        if not math.isfinite(val) or val < 0.0:
                            reason = "invalid_amount"
                        else:
                            cents = round(val * 100.0)
                            amount = cents / 100.0
                    except ValueError:
                        reason = "invalid_amount"

                if reason is None and currency not in CURRENCIES:
                    reason = "invalid_currency"
                if reason is None and not is_valid_iso_date(created_at):
                    reason = "invalid_date"

            if reason is not None:
                invalid += 1
                err_writer.writerow([row_number, reason, ",".join(row)])
                continue

            key = f"{email}|{created_at}|{cents}|{currency}"
            if key in seen:
                duplicates += 1
                continue
            seen.add(key)

            notes = TAG_RE.sub("", notes_raw).strip()
            fclean.write(
                json.dumps(
                    {
                        "id": rid,
                        "name": name,
                        "email": email,
                        "company": company,
                        "amount": amount,
                        "currency": currency,
                        "created_at": created_at,
                        "notes": notes,
                    },
                    separators=(",", ":"),
                )
            )
            fclean.write("\n")
            clean += 1

    wall_ms = (time.perf_counter() - t0) * 1000.0
    rows_per_sec = total / (wall_ms / 1000.0) if wall_ms > 0 else 0.0
    print(
        json.dumps(
            {
                "engine": "python-csv",
                "total": total,
                "clean": clean,
                "duplicates": duplicates,
                "invalid": invalid,
                "wall_ms": wall_ms,
                "rows_per_sec": rows_per_sec,
            }
        )
    )


if __name__ == "__main__":
    main()
