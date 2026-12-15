"""Ingest the finance datasets into Bronze Delta tables."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from spark_jobs.bronze._ingestion import batch_day, raw_strings, read_batch, write_bronze
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    day = batch_day(batch_date)
    landing = get_landing_root(landing_root)
    lakehouse = get_lakehouse_root(lakehouse_root)
    fx_rates = read_batch(
        spark.read.format("json")
        .option("multiLine", True)
        .option("mode", "FAILFAST")
        .schema(raw_strings("rate_date", "currency_from", "currency_to", "rate")),
        landing,
        "fx_rates",
        day,
        "part-000.json",
        optional=True,
    )
    invoices = read_batch(
        spark.read.format("json")
        .option("mode", "FAILFAST")
        .schema(
            raw_strings(
                "inv_id", "client_id", "project_id", "amount", "currency", "issued_at", "paid_at"
            )
        ),
        landing,
        "invoices",
        day,
        "part-000.jsonl",
    )
    expenses = read_batch(
        spark.read.format("csv")
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .schema(
            raw_strings("exp_id", "department", "category", "amount", "currency", "expense_date")
        ),
        landing,
        "expenses",
        day,
        "part-000.csv",
    )
    write_bronze(fx_rates, lakehouse, "fx_rates", day, spark=spark)
    write_bronze(invoices, lakehouse, "invoices", day)
    write_bronze(expenses, lakehouse, "expenses", day)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest finance datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-finance")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()
