#!/usr/bin/env python3
"""Polars baseline matching FluxEngine Week 1 rules for honest analytics vs onboarding comparison."""

import argparse
import json
import time

import polars as pl

CURRENCIES = ["USD", "EUR", "GBP", "INR", "JPY"]
EMAIL_PATTERN = r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$"
DATE_PATTERN = r"^\d{4}-\d{2}-\d{2}$"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--clean-out", required=True)
    parser.add_argument("--errors-out", required=True)
    args = parser.parse_args()

    t0 = time.perf_counter()
    df = pl.read_csv(args.input, infer_schema_length=0)
    total = df.height

    norm = df.with_columns(
        pl.col("id").str.strip_chars().alias("id"),
        pl.col("name").str.strip_chars().alias("name"),
        pl.col("email").str.strip_chars().str.to_lowercase().alias("email"),
        pl.col("company").str.strip_chars().alias("company"),
        pl.col("amount").str.strip_chars().cast(pl.Float64, strict=False).alias("amount_num"),
        pl.col("currency").str.strip_chars().str.to_uppercase().alias("currency"),
        pl.col("created_at").str.strip_chars().alias("created_at"),
        pl.col("notes_html").str.replace_all(r"<[^>]*>", "").str.strip_chars().alias("notes"),
    ).with_columns(
        pl.col("created_at").str.to_date("%Y-%m-%d", strict=False).alias("parsed_date"),
        (pl.col("amount_num") * 100.0).round(0).cast(pl.Int64, strict=False).alias("amount_cents"),
    )

    valid_mask = (
        (pl.col("id").str.len_chars() > 0)
        & (pl.col("name").str.len_chars() > 0)
        & pl.col("email").str.contains(EMAIL_PATTERN)
        & pl.col("amount_num").is_finite()
        & (pl.col("amount_num") >= 0.0)
        & pl.col("currency").is_in(CURRENCIES)
        & pl.col("created_at").str.contains(DATE_PATTERN)
        & pl.col("parsed_date").is_not_null()
    )

    valid_df = norm.filter(valid_mask)
    invalid_df = norm.filter(~valid_mask)
    dedup_df = valid_df.unique(
        subset=["email", "created_at", "amount_cents", "currency"],
        keep="first",
        maintain_order=True,
    )

    duplicates = valid_df.height - dedup_df.height
    invalid = invalid_df.height
    clean = dedup_df.height

    dedup_df.select(
        [
            "id",
            "name",
            "email",
            "company",
            (pl.col("amount_cents").cast(pl.Float64) / 100.0).alias("amount"),
            "currency",
            "created_at",
            "notes",
        ]
    ).write_ndjson(args.clean_out)
    invalid_df.select(["id", "name", "email", "company", "amount", "currency", "created_at"]).write_csv(
        args.errors_out
    )

    wall_ms = (time.perf_counter() - t0) * 1000.0
    print(
        json.dumps(
            {
                "engine": "python-polars",
                "total": total,
                "clean": clean,
                "duplicates": duplicates,
                "invalid": invalid,
                "wall_ms": wall_ms,
                "rows_per_sec": total / (wall_ms / 1000.0) if wall_ms > 0 else 0.0,
            }
        )
    )


if __name__ == "__main__":
    main()
