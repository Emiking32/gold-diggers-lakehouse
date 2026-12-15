"""Silver transformation & quarantine for `silver_invoices` and `silver_expenses`.

Both jobs read one `_batch_date` partition from Bronze, convert amounts to EUR with
`silver_fx_rates_daily`, and write idempotently (only that `_batch_date` is replaced
in Silver and in `silver_quarantine`). Nothing is silently dropped: every rejected
row lands in `silver_quarantine/<table>` with its `dq_reasons`.

`silver_invoices`
- `issued_at` / `paid_at` arrive as ISO `YYYY-MM-DD` or European `DD.MM.YYYY`;
  both are parsed into `issued_date` / `paid_date` (format chosen by pattern, so a
  value in one format is never mis-read with the other).
- Negative amounts are valid credit notes (`is_credit_note = true`) and are kept.
- `paid_at = NULL` is a valid open invoice (`is_paid = false`) and is kept.
- Quarantine reasons: `orphan_project_id` (not in the projects table, e.g.
  `PRJ_ORPHAN_*`), `missing_project_id`, `invalid_issued_at`, `invalid_paid_at`,
  `invalid_amount`, `unsupported_currency`, `duplicate_inv_id`.
- `amount_eur` uses the FX rate of `issued_date` (EUR = 1.0); `net_amount_eur` is the
  signed EUR amount (credit notes negative).

`silver_expenses`
- Exact and near duplicates share an `exp_id`. Tie-breaker (deterministic): keep the
  copy with the **lowest amount**, then department, category. Extra copies go to
  quarantine as `duplicate_exp_id` (no silent loss).
- Other quarantine reasons: `missing_exp_id`, `invalid_amount`, `invalid_expense_date`,
  `unsupported_currency`.
- `amount_eur` uses the FX rate of `expense_date` (EUR = 1.0).

DQ (persisted to `dq_audit_results`):
- ERROR: `not_null_amount_eur` for both tables (fails the run).
- WARN : `quarantine_ratio` (> 8% of the batch quarantined).

Run order for a batch: Bronze -> `transform_fx_rates.py` -> this job.

Expected on Days 1-14 (`docs/SANITY_CHECKS.md`): invoices 4,445 raw rows, 211 European
`issued_at` dates, 43 orphans quarantined, 232 credit notes and 1,352 unpaid invoices
kept; expenses 6,894 raw rows -> 6,552 unique `exp_id`.

Reference: `docs/STUDENT_ASSIGNMENT.md` (Sections 3.4, 3.5, 4.2.B.4-5, 4.3).
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date, datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

SUPPORTED_CURRENCIES = ("EUR", "USD", "CZK")
MAX_QUARANTINE_RATIO = 0.08

PROJECTS_TABLE = ("silver", "silver_projects")

# --------------------------------------------------------------------------- helpers


def _clean_str(column_name: str) -> Column:
    """Trim a string column and turn empty strings into NULL."""
    trimmed = F.trim(F.col(column_name).cast("string"))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _parse_mixed_date(column_name: str) -> Column:
    """Parse `YYYY-MM-DD` or `DD.MM.YYYY`; anything else becomes NULL."""
    value = F.trim(F.col(column_name).cast("string"))
    return (
        F.when(
            value.rlike(r"^\d{4}-\d{2}-\d{2}$"),
            F.try_to_timestamp(value, F.lit("yyyy-MM-dd")).cast("date"),
        )
        .when(
            value.rlike(r"^\d{2}\.\d{2}\.\d{4}$"),
            F.try_to_timestamp(value, F.lit("dd.MM.yyyy")).cast("date"),
        )
        .otherwise(F.lit(None).cast("date"))
    )


def _reasons(*conditions: tuple[Column, str]) -> Column:
    """Build `dq_reasons: array<string>` from (condition, reason) pairs."""
    flagged = F.array(*[F.when(cond, F.lit(reason)) for cond, reason in conditions])
    return F.filter(flagged, lambda reason: reason.isNotNull())


def _load_fx_to_eur(spark: SparkSession, lakehouse: str) -> DataFrame:
    """Daily `<currency> -> EUR` rates from `silver_fx_rates_daily`."""
    fx_path = join_path(lakehouse, "silver", "silver_fx_rates_daily")
    if not DeltaTable.isDeltaTable(spark, fx_path):
        raise RuntimeError(f"{fx_path} not found: run transform_fx_rates.py for this batch first.")
    return (
        spark.read.format("delta")
        .load(fx_path)
        .filter(F.col("currency_to") == "EUR")
        .select(
            F.col("rate_date").alias("_fx_date"),
            F.col("currency_from").alias("_fx_currency"),
            F.col("rate").alias("_fx_rate"),
        )
    )


def _with_amount_eur(df: DataFrame, fx_df: DataFrame, date_column: str) -> DataFrame:
    """Add `fx_rate_to_eur` and `amount_eur` (EUR rows use rate 1.0)."""
    joined = df.join(
        fx_df,
        (F.col(date_column) == F.col("_fx_date")) & (F.col("currency") == F.col("_fx_currency")),
        "left",
    )
    return (
        joined.withColumn(
            "fx_rate_to_eur",
            F.when(F.col("currency") == "EUR", F.lit(1.0)).otherwise(F.col("_fx_rate")),
        )
        .withColumn("amount_eur", F.round(F.col("amount") * F.col("fx_rate_to_eur"), 2))
        .drop("_fx_date", "_fx_currency", "_fx_rate")
    )


def _read_bronze_batch(spark: SparkSession, lakehouse: str, table: str, batch_date: str):
    path = join_path(lakehouse, "bronze", table)
    if not DeltaTable.isDeltaTable(spark, path):
        raise RuntimeError(f"{path} not found: run the Bronze Finance ingestion first.")
    return (
        spark.read.format("delta")
        .load(path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )


def _replace_partition(df: DataFrame, path: str, batch_date: str) -> None:
    """Replace only the `_batch_date` partition (idempotent re-runs)."""
    (
        df.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = DATE '{batch_date}'")
        .save(path)
    )


def _ratio_check(
    *,
    check_name: str,
    failed: int,
    total: int,
    max_ratio: float,
    run_id: str,
    batch_date: str,
    table_name: str,
) -> DQCheckResult:
    """Soft (WARN) check: failed / total must stay at or below `max_ratio`."""
    ratio = failed / total if total else 0.0
    return DQCheckResult(
        run_id=run_id,
        batch_date=date.fromisoformat(batch_date),
        layer="silver",
        table_name=table_name,
        check_name=check_name,
        severity="WARN",
        status="WARN" if ratio > max_ratio else "PASS",
        failed_count=int(failed),
        total_count=int(total),
        checked_at=datetime.now(timezone.utc),
    )


def _finish(
    spark: SparkSession,
    valid_df: DataFrame,
    quarantine_df: DataFrame,
    *,
    table_name: str,
    silver_path: str,
    quarantine_path: str,
    audit_path: str,
    batch_date: str,
    run_id: str,
) -> tuple[int, int]:
    """Write Silver + quarantine, then persist and enforce DQ checks."""
    _replace_partition(valid_df, silver_path, batch_date)
    _replace_partition(quarantine_df, quarantine_path, batch_date)

    written = (
        spark.read.format("delta")
        .load(silver_path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
    )
    valid_count = written.count()
    quarantined_count = (
        spark.read.format("delta")
        .load(quarantine_path)
        .filter(F.col("_batch_date") == F.to_date(F.lit(batch_date)))
        .count()
        if DeltaTable.isDeltaTable(spark, quarantine_path)
        else 0
    )

    results = [
        check_not_null(
            written,
            "amount_eur",
            run_id=run_id,
            batch_date=batch_date,
            layer="silver",
            table_name=table_name,
            severity="ERROR",
        ),
        _ratio_check(
            check_name="quarantine_ratio",
            failed=quarantined_count,
            total=valid_count + quarantined_count,
            max_ratio=MAX_QUARANTINE_RATIO,
            run_id=run_id,
            batch_date=batch_date,
            table_name=table_name,
        ),
    ]
    write_audit_results(spark, results, audit_path)
    enforce_dq_gate(results)
    return valid_count, quarantined_count


# -------------------------------------------------------------------------- invoices


def transform_invoices(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> tuple[int, int]:
    """Build `silver/silver_invoices` for one batch; return (valid, quarantined) counts."""
    batch_date = date.fromisoformat(batch_date).isoformat()
    lakehouse = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_df = _read_bronze_batch(spark, lakehouse, "invoices", batch_date)
    projects_df = (
        spark.read.format("delta")
        .load(join_path(lakehouse, *PROJECTS_TABLE))
        .select(F.trim(F.col("project_id")).alias("_known_project_id"))
        .filter(F.col("_known_project_id").isNotNull())
        .distinct()
    )

    typed_df = (
        bronze_df.withColumn("inv_id", _clean_str("inv_id"))
        .withColumn("client_id", _clean_str("client_id"))
        .withColumn("project_id", _clean_str("project_id"))
        .withColumn("currency", F.upper(_clean_str("currency")))
        .withColumn("issued_at", _clean_str("issued_at"))
        .withColumn("paid_at", _clean_str("paid_at"))
        .withColumn("amount", F.expr("try_cast(amount as double)"))
        .withColumn("issued_date", _parse_mixed_date("issued_at"))
        .withColumn("paid_date", _parse_mixed_date("paid_at"))
    )

    project_match = F.col("project_id") == F.col("_known_project_id")
    known = typed_df.join(F.broadcast(projects_df), project_match, "left_semi").withColumn(
        "_orphan", F.lit(False)
    )
    unknown = typed_df.join(F.broadcast(projects_df), project_match, "left_anti").withColumn(
        "_orphan", F.lit(True)
    )
    typed_df = known.unionByName(unknown)

    # Defensive dedup: one row per inv_id (none expected in the source data).
    dedup_window = Window.partitionBy("inv_id").orderBy(
        F.col("amount").asc_nulls_last(),
        "project_id",
        "client_id",
        "currency",
        "issued_at",
        "paid_at",
        "_source_file",
    )
    evaluated_df = (
        typed_df.withColumn("_rn", F.row_number().over(dedup_window))
        .withColumn(
            "dq_reasons",
            _reasons(
                (F.col("inv_id").isNull(), "missing_inv_id"),
                (F.col("inv_id").isNotNull() & (F.col("_rn") > 1), "duplicate_inv_id"),
                (F.col("project_id").isNull(), "missing_project_id"),
                (
                    F.col("project_id").isNotNull() & F.col("_orphan"),
                    "orphan_project_id",
                ),
                (F.col("issued_date").isNull(), "invalid_issued_at"),
                (F.col("paid_at").isNotNull() & F.col("paid_date").isNull(), "invalid_paid_at"),
                (F.col("amount").isNull() | F.isnan("amount"), "invalid_amount"),
                (
                    F.col("currency").isNull() | ~F.col("currency").isin(*SUPPORTED_CURRENCIES),
                    "unsupported_currency",
                ),
            ),
        )
        .drop("_rn", "_orphan")
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
    )

    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0).withColumn(
        "_quarantined_at", F.current_timestamp()
    )
    valid_df = (
        _with_amount_eur(
            evaluated_df.filter(F.size("dq_reasons") == 0).drop("dq_reasons"),
            _load_fx_to_eur(spark, lakehouse),
            "issued_date",
        )
        .withColumn("is_credit_note", F.col("amount") < 0)
        .withColumn("is_paid", F.col("paid_date").isNotNull())
        .withColumn("net_amount_eur", F.col("amount_eur"))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(
            "inv_id",
            "client_id",
            "project_id",
            "amount",
            "currency",
            "issued_at",
            "paid_at",
            "issued_date",
            "paid_date",
            "is_paid",
            "is_credit_note",
            "fx_rate_to_eur",
            "amount_eur",
            "net_amount_eur",
            "_batch_date",
            "_ingested_at",
            "_source_file",
            "_silver_updated_at",
        )
    )

    return _finish(
        spark,
        valid_df,
        quarantine_df,
        table_name="silver_invoices",
        silver_path=join_path(lakehouse, "silver", "silver_invoices"),
        quarantine_path=join_path(lakehouse, "silver_quarantine", "invoices"),
        audit_path=join_path(lakehouse, "dq", "dq_audit_results"),
        batch_date=batch_date,
        run_id=run_id,
    )


# -------------------------------------------------------------------------- expenses


def transform_expenses(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> tuple[int, int]:
    """Build `silver/silver_expenses` for one batch; return (valid, quarantined) counts."""
    batch_date = date.fromisoformat(batch_date).isoformat()
    lakehouse = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_df = _read_bronze_batch(spark, lakehouse, "expenses", batch_date)

    typed_df = (
        bronze_df.withColumn("exp_id", _clean_str("exp_id"))
        .withColumn("department", _clean_str("department"))
        .withColumn("category", _clean_str("category"))
        .withColumn("currency", F.upper(_clean_str("currency")))
        .withColumn("amount", F.expr("try_cast(amount as double)"))
        .withColumn("expense_date", _parse_mixed_date("expense_date"))
    )

    # Tie-breaker for exact & near duplicates: lowest amount, then department, category.
    dedup_window = Window.partitionBy("exp_id").orderBy(
        F.col("amount").asc_nulls_last(),
        F.col("department").asc_nulls_last(),
        F.col("category").asc_nulls_last(),
        "currency",
        "expense_date",
        "_source_file",
    )
    evaluated_df = (
        typed_df.withColumn("_rn", F.row_number().over(dedup_window))
        .withColumn(
            "dq_reasons",
            _reasons(
                (F.col("exp_id").isNull(), "missing_exp_id"),
                (F.col("exp_id").isNotNull() & (F.col("_rn") > 1), "duplicate_exp_id"),
                (F.col("amount").isNull() | F.isnan("amount"), "invalid_amount"),
                (F.col("expense_date").isNull(), "invalid_expense_date"),
                (
                    F.col("currency").isNull() | ~F.col("currency").isin(*SUPPORTED_CURRENCIES),
                    "unsupported_currency",
                ),
            ),
        )
        .drop("_rn")
        .withColumn("_batch_date", F.to_date(F.lit(batch_date)))
    )

    quarantine_df = evaluated_df.filter(F.size("dq_reasons") > 0).withColumn(
        "_quarantined_at", F.current_timestamp()
    )
    valid_df = (
        _with_amount_eur(
            evaluated_df.filter(F.size("dq_reasons") == 0).drop("dq_reasons"),
            _load_fx_to_eur(spark, lakehouse),
            "expense_date",
        )
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(
            "exp_id",
            "department",
            "category",
            "amount",
            "currency",
            "expense_date",
            "fx_rate_to_eur",
            "amount_eur",
            "_batch_date",
            "_ingested_at",
            "_source_file",
            "_silver_updated_at",
        )
    )

    return _finish(
        spark,
        valid_df,
        quarantine_df,
        table_name="silver_expenses",
        silver_path=join_path(lakehouse, "silver", "silver_expenses"),
        quarantine_path=join_path(lakehouse, "silver_quarantine", "expenses"),
        audit_path=join_path(lakehouse, "dq", "dq_audit_results"),
        batch_date=batch_date,
        run_id=run_id,
    )


# ---------------------------------------------------------------------------- entry


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    """Build `silver_invoices` and `silver_expenses` for one `batch_date`."""
    inv_valid, inv_quarantined = transform_invoices(spark, batch_date, lakehouse_root, run_id)
    exp_valid, exp_quarantined = transform_expenses(spark, batch_date, lakehouse_root, run_id)
    print(
        f"silver_invoices complete for batch_date={batch_date}: "
        f"valid={inv_valid}, quarantined={inv_quarantined}"
    )
    print(
        f"silver_expenses complete for batch_date={batch_date}: "
        f"valid={exp_valid}, quarantined={exp_quarantined}"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_invoices and silver_expenses.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-invoices-expenses")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
