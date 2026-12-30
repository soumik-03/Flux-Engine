#!/usr/bin/env python3
"""Deterministic synthetic dirty CSV generator for FluxEngine benchmarks."""

import argparse
import csv
import os
import random
from datetime import date, timedelta

HEADER = ["id", "name", "email", "company", "amount", "currency", "created_at", "notes_html"]
FIRST_NAMES = ["Aarav", "Alice", "Priya", "Bob", "Rohan", "Carol", "Meera", "Dan", "Isha", "Eve"]
LAST_NAMES = ["Sharma", "Smith", "Patel", "Jones", "Verma", "Lee", "Nair", "Kim", "Rao", "Wu"]
COMPANIES = ["Acme, Inc.", "NovaTech", "FinFlow Ltd", "CloudPulse", "Orbit Labs", "DataForge"]
DOMAINS = ["acme.com", "novatech.io", "finflow.in", "cloudpulse.dev", "orbit.org", "dataforge.co"]
CURRENCIES = ["USD", "EUR", "GBP", "INR", "JPY"]
START_DATE = date(2023, 1, 1)


def make_valid_row(rng: random.Random, row_id: int) -> list[str]:
    fn = rng.choice(FIRST_NAMES)
    ln = rng.choice(LAST_NAMES)
    name = f"{fn} {ln}"
    domain = rng.choice(DOMAINS)
    email = f"{fn.lower()}.{ln.lower()}.{row_id}@{domain}"
    if row_id % 3 == 0:
        email = email.upper()
    company = rng.choice(COMPANIES)
    amount = f"{rng.uniform(1.0, 9999.99):.2f}"
    currency = rng.choice(CURRENCIES)
    if row_id % 4 == 0:
        currency = currency.lower()
    created_at = (START_DATE + timedelta(days=rng.randint(0, 900))).isoformat()
    notes_html = f"<p>Customer note for <b>{fn}</b> #{row_id}</p>"
    return [str(row_id), name, email, company, amount, currency, created_at, notes_html]


def make_corrupt_row(rng: random.Random, row_id: int) -> list[str]:
    row = make_valid_row(rng, row_id)
    kind = row_id % 5
    if kind == 0:
        row[2] = "not-an-email"
    elif kind == 1:
        row[4] = f"-{rng.uniform(1, 500):.2f}"
    elif kind == 2:
        row[5] = "BTC"
    elif kind == 3:
        row[6] = "2023-02-29"
    else:
        row[1] = "   "
    return row


def generate(rows: int, out_path: str, seed: int) -> None:
    rng = random.Random(seed)
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)

    # Keep a bounded sample of recent valid rows to inject ~10% exact duplicates.
    dup_pool: list[list[str]] = []
    pool_cap = 2000

    with open(out_path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(HEADER)

        for i in range(1, rows + 1):
            roll = rng.random()
            if roll < 0.05:
                row = make_corrupt_row(rng, i)
            elif roll < 0.15 and dup_pool:
                src = rng.choice(dup_pool)
                row = [str(i), src[1], src[2], src[3], src[4], src[5], src[6], src[7]]
            else:
                row = make_valid_row(rng, i)
                if len(dup_pool) < pool_cap:
                    dup_pool.append(row)
                elif i % 17 == 0:
                    dup_pool[rng.randrange(pool_cap)] = row
            writer.writerow(row)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    generate(args.rows, args.out, args.seed)
    print(f"Generated {args.rows} rows -> {args.out}")


if __name__ == "__main__":
    main()
