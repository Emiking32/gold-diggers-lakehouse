"""Silver FX calendar spine & LOCF forward-fill for `silver_fx_rates_daily`.

Problem: `fx_rates` only arrive on weekdays, but invoices and expenses also
happen on Saturdays and Sundays, so they need a rate for every calendar day.

Logic:
1. Read `bronze/fx_rates` and type the raw columns (date, upper-case currencies,
   double rate). If a day was re-delivered, keep the latest ingested copy.
2. Build a calendar spine: every date from the first available rate date up to
   `batch_date`, cross-joined with every currency pair (6 pairs).
3. Left-join the real rates onto the spine -> weekend/holiday rows have NULL rate.
4. Forward-fill (LOCF) per currency pair with
   `F.last("rate", ignorenulls=True)` over a window ordered by date.
5. Overwrite the whole Silver table (full rebuild -> idempotent re-runs).
6. Hard DQ check: zero NULL rates, persisted to `dq_audit_results`.

Output columns: `rate_date`, `currency_from`, `currency_to`, `rate`,
`source_rate_date` (business day the rate came from), `is_forward_filled`,
`_silver_updated_at`.

Expected on Days 1-14 (`2026-01-01`..`2026-01-14`): 84 rows (14 days x 6 pairs),
0 NULL rates. See `docs/SANITY_CHECKS.md`.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver._batch import batch, replace, split


def transform_fx_rates(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> DataFrame:
    """Build `silver/silver_fx_rates_daily` from `bronze/fx_rates` up to `batch_date`."""
    end_date = date.fromisoformat(batch_date)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "fx_rates")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_fx_rates_daily")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    if DeltaTable.isDeltaTable(spark, silver_path):
        latest_date = (
            spark.read.format("delta").load(silver_path).agg(F.max("rate_date")).first()[0]
        )
        if latest_date is not None:
            end_date = max(end_date, latest_date)

    # 1. Type the raw Bronze columns and keep one rate per (date, pair).
    latest_first = Window.partitionBy("rate_date", "currency_from", "currency_to").orderBy(
        F.col("_ingested_at").desc(), F.col("rate").asc(), F.col("_source_file").asc()
    )
    raw = spark.read.format("delta").load(bronze_path)
    typed = raw.withColumns(
        {
            "rate_date": F.expr("try_cast(rate_date as date)"),
            "currency_from": F.upper(F.trim("currency_from")),
            "currency_to": F.upper(F.trim("currency_to")),
            "rate": F.expr("try_cast(rate as double)"),
        }
    )
    currencies = ("EUR", "USD", "CZK")
    valid, rejected = split(
        typed,
        F.when(
            F.col("rate_date").isNull() | (F.col("rate_date") != F.col("_batch_date")),
            "invalid_rate_date",
        ),
        F.when(F.col("rate").isNull() | F.isnan("rate") | (F.col("rate") <= 0), "invalid_rate"),
        F.when(
            F.col("currency_from").isNull()
            | F.col("currency_to").isNull()
            | ~F.col("currency_from").isin(*currencies)
            | ~F.col("currency_to").isin(*currencies)
            | (F.col("currency_from") == F.col("currency_to")),
            "invalid_currency_pair",
        ),
    )
    ranked = valid.withColumn("_rn", F.row_number().over(latest_first))
    duplicates = (
        ranked.filter("_rn > 1")
        .drop("_rn")
        .withColumn("dq_reasons", F.array(F.lit("duplicate_fx_quote")))
    )
    replace(
        batch(rejected.unionByName(duplicates), batch_date),
        resolved_lakehouse,
        "silver_quarantine",
        "fx_rates",
        batch_date,
    )
    rates_df = ranked.filter((F.col("_rn") == 1) & (F.col("rate_date") <= F.lit(end_date))).select(
        "rate_date", "currency_from", "currency_to", "rate"
    )

    start_date = rates_df.agg(F.min("rate_date")).first()[0]
    if start_date is None:
        raise ValueError(f"No fx_rates found in {bronze_path} on or before {batch_date}.")

    # 2. Calendar spine: every day from start_date to batch_date x every currency pair.
    calendar_df = spark.range(1).select(
        F.explode(F.sequence(F.lit(start_date), F.lit(end_date))).alias("rate_date")
    )
    pairs_df = rates_df.select("currency_from", "currency_to").distinct()
    spine_df = calendar_df.crossJoin(pairs_df)

    # 3. Left-join real rates (weekends stay NULL) and 4. forward-fill per pair.
    pair_history = (
        Window.partitionBy("currency_from", "currency_to")
        .orderBy("rate_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    silver_df = (
        spine_df.join(rates_df, ["rate_date", "currency_from", "currency_to"], "left")
        .withColumn(
            "source_rate_date",
            F.last(F.when(F.col("rate").isNotNull(), F.col("rate_date")), ignorenulls=True).over(
                pair_history
            ),
        )
        .withColumn("rate", F.last("rate", ignorenulls=True).over(pair_history))
        .withColumn("is_forward_filled", F.col("source_rate_date") != F.col("rate_date"))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(
            "rate_date",
            "currency_from",
            "currency_to",
            "rate",
            "source_rate_date",
            "is_forward_filled",
            "_silver_updated_at",
        )
    )

    # Rebuild history through the latest published day, including on an older replay.
    (
        silver_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(silver_path)
    )

    # 6. Hard DQ gate: every calendar day must have a rate.
    written_df = spark.read.format("delta").load(silver_path)
    dq_result = check_not_null(
        written_df,
        "rate",
        run_id=resolved_run_id,
        batch_date=batch_date,
        layer="silver",
        table_name="silver_fx_rates_daily",
        severity="ERROR",
    )
    write_audit_results(spark, [dq_result], audit_path)
    enforce_dq_gate([dq_result])

    return written_df


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    """Entry point used by Airflow / spark-submit."""
    df = transform_fx_rates(spark, batch_date, lakehouse_root, run_id)
    filled = df.filter("is_forward_filled").count()
    print(
        f"silver_fx_rates_daily complete for batch_date={batch_date}: "
        f"rows={df.count()}, forward_filled={filled}"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_fx_rates_daily.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-fx-rates")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
