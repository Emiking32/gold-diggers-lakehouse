"""Deduplicate and validate Bronze timesheets against employee history."""

from __future__ import annotations

import argparse
import uuid
from datetime import date, datetime, timezone
from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dq.checks import check_quarantine_ratio
from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.bronze._ingestion import batch_day
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

SILVER_SCHEMA = StructType(
    [
        StructField("ts_id", StringType(), nullable=False),
        StructField("emp_id", StringType(), nullable=True),
        StructField("project_id", StringType(), nullable=True),
        StructField("work_date", DateType(), nullable=True),
        StructField("hours", DoubleType(), nullable=True),
        StructField("_batch_date", DateType(), nullable=False),
        StructField("_silver_updated_at", TimestampType(), nullable=False),
    ]
)

QUARANTINE_SCHEMA = StructType(
    [
        StructField("ts_id", StringType(), nullable=True),
        StructField("emp_id", StringType(), nullable=True),
        StructField("project_id", StringType(), nullable=True),
        StructField("work_date", DateType(), nullable=True),
        StructField("hours", DoubleType(), nullable=True),
        StructField("dq_reasons", ArrayType(StringType(), containsNull=False), nullable=False),
        StructField("_batch_date", DateType(), nullable=False),
        StructField("_ingested_at", TimestampType(), nullable=True),
        StructField("_source_file", StringType(), nullable=True),
    ]
)


def _clean_string(column_name: str):
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _normalize_batch(bronze_df: DataFrame) -> DataFrame:
    return (
        bronze_df.withColumn("ts_id", _clean_string("ts_id"))
        .withColumn("emp_id", _clean_string("emp_id"))
        .withColumn("project_id", _clean_string("project_id"))
        .withColumn("work_date", F.expr("try_cast(work_date AS DATE)"))
        .withColumn("hours", F.expr("try_cast(hours AS DOUBLE)"))
    )


def _employee_match(spark: SparkSession, candidates: DataFrame, employee_path: str) -> DataFrame:
    """Left-join candidates to the employee version covering work_date."""
    employees = (
        spark.read.format("delta")
        .load(employee_path)
        .select("emp_id", "termination_date", "valid_from", "valid_to")
    )

    retrospective_terminations = (
        employees.filter(F.col("termination_date") < F.col("valid_from"))
        .groupBy("emp_id")
        .agg(F.max(F.struct("valid_from", "termination_date")).alias("_retrospective"))
    )

    return (
        candidates.alias("t")
        .join(
            employees.alias("e"),
            (F.col("t.emp_id") == F.col("e.emp_id"))
            & (F.col("t.work_date") >= F.col("e.valid_from"))
            & (F.col("e.valid_to").isNull() | (F.col("t.work_date") < F.col("e.valid_to"))),
            "left",
        )
        .select("t.*", F.col("e.termination_date").alias("_matched_termination"))
        .join(retrospective_terminations, on="emp_id", how="left")
        .withColumn(
            "termination_date",
            F.coalesce(
                F.when(
                    F.col("work_date") < F.col("_retrospective.valid_from"),
                    F.col("_retrospective.termination_date"),
                ),
                F.col("_matched_termination"),
            ),
        )
        .drop("_matched_termination", "_retrospective")
    )


def _dq_result(
    *,
    run_id: str,
    day: date,
    check_name: str,
    failed_count: int,
    total_count: int,
    severity: str,
) -> DQCheckResult:
    return DQCheckResult(
        run_id=run_id,
        batch_date=day,
        layer="silver",
        table_name="silver_timesheets",
        check_name=check_name,
        severity=severity,
        status="PASS" if failed_count == 0 else ("WARN" if severity == "WARN" else "FAIL"),
        failed_count=failed_count,
        total_count=total_count,
        checked_at=datetime.now(timezone.utc),
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    """Build `silver/silver_timesheets` and `silver_quarantine/timesheets`."""
    day = batch_day(batch_date)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "timesheets")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_timesheets")
    quarantine_path = join_path(resolved_lakehouse, "silver_quarantine", "timesheets")
    employee_path = join_path(resolved_lakehouse, "silver", "silver_employees_scd2")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    bronze = _normalize_batch(spark.read.format("delta").load(bronze_path))
    batch = bronze.filter(F.col("_batch_date") == day)
    existing_outputs = [
        spark.read.format("delta").load(path).select("ts_id", "_batch_date")
        for path in (silver_path, quarantine_path)
        if DeltaTable.isDeltaTable(spark, path)
    ]
    existing = reduce(
        DataFrame.unionByName, existing_outputs, batch.limit(0).select("ts_id", "_batch_date")
    )
    newer_keys = existing.where(F.col("_batch_date") > day).select("ts_id")
    affected = (
        batch.select("ts_id")
        .unionByName(existing.where(F.col("_batch_date") == day).select("ts_id"))
        .where("ts_id IS NOT NULL")
        .join(newer_keys, "ts_id", "left_anti")
        .distinct()
    )
    # Replay older candidates only when the current partition drops a published key.
    affected_ids = [row.ts_id for row in affected.collect()]
    dropped = affected.join(batch.select("ts_id"), "ts_id", "left_anti")
    processed_days = existing.select("_batch_date")
    if DeltaTable.isDeltaTable(spark, audit_path):
        audited_days = (
            spark.read.format("delta")
            .load(audit_path)
            .where("layer = 'silver' AND table_name = 'silver_timesheets'")
            .select(F.col("batch_date").alias("_batch_date"))
        )
        processed_days = processed_days.unionByName(audited_days)

    candidates = batch.unionByName(
        bronze.where(F.col("_batch_date") < day)
        .join(processed_days, "_batch_date", "left_semi")
        .join(dropped, "ts_id", "left_semi")
    )
    candidate_with_employee = _employee_match(spark, candidates, employee_path)

    reason_expr = F.array(
        F.when(F.col("ts_id").isNull(), F.lit("missing_ts_id")),
        F.when(F.col("project_id").isNull(), F.lit("missing_project_id")),
        F.when(F.col("work_date").isNull(), F.lit("invalid_work_date")),
        F.when(F.col("hours").isNull() | F.isnan("hours"), F.lit("invalid_hours")),
        F.when(F.col("hours") <= F.lit(0), F.lit("hours_nonpositive")),
        F.when((F.col("hours") > 24) & ~F.isnan("hours"), F.lit("hours_over_24")),
        F.when(
            F.col("termination_date").isNotNull()
            & F.col("work_date").isNotNull()
            & (F.col("work_date") >= F.col("termination_date")),
            F.lit("post_termination"),
        ),
    )

    evaluated = candidate_with_employee.withColumn(
        "dq_reasons", F.filter(reason_expr, lambda reason: reason.isNotNull())
    ).withColumn(
        "_stable_hash",
        F.sha2(
            F.to_json(F.struct("ts_id", "emp_id", "project_id", "work_date", "hours")),
            256,
        ),
    )

    ranking = Window.partitionBy("ts_id").orderBy(
        F.col("_batch_date").desc(),
        F.size("dq_reasons").asc(),
        F.col("hours").asc_nulls_last(),
        F.col("work_date").asc_nulls_last(),
        F.col("_source_file").asc_nulls_last(),
        F.col("_stable_hash").asc(),
        F.col("_ingested_at").desc_nulls_last(),
    )
    invalid = F.size("dq_reasons") > 0
    # Retain all missing-key rows for quarantine and the hard PK audit.
    ranked = evaluated.withColumn("_rank", F.row_number().over(ranking)).cache()
    try:
        is_winner = (F.col("_rank") == 1) | F.col("ts_id").isNull()
        daily_counts = (
            ranked.where(F.col("_batch_date") == day)
            .agg(
                F.count("*").alias("raw"),
                F.count(F.when(is_winner, 1)).alias("total"),
                F.count(F.when(is_winner & invalid, 1)).alias("quarantined"),
                F.count(F.when(F.array_contains("dq_reasons", "post_termination"), 1)).alias(
                    "zombies"
                ),
                F.count(F.when(F.col("ts_id").isNull(), 1)).alias("missing_keys"),
            )
            .first()
        )
        total = daily_counts.total
        quarantine_count = daily_counts.quarantined
        checks = [
            check_quarantine_ratio(
                total - quarantine_count,
                quarantine_count,
                run_id=resolved_run_id,
                batch_date=day,
                table_name="silver_timesheets",
            ),
            _dq_result(
                run_id=resolved_run_id,
                day=day,
                check_name="silver_timesheets_zombie_timesheets",
                failed_count=daily_counts.zombies,
                total_count=daily_counts.raw,
                severity="WARN",
            ),
            _dq_result(
                run_id=resolved_run_id,
                day=day,
                check_name="silver_timesheets_non_null_pk",
                failed_count=daily_counts.missing_keys,
                total_count=daily_counts.raw,
                severity="ERROR",
            ),
            _dq_result(
                run_id=resolved_run_id,
                day=day,
                check_name="duplicate_timesheet_rows",
                failed_count=daily_counts.raw - total,
                total_count=daily_counts.raw,
                severity="WARN",
            ),
        ]
        keys = ", ".join(f"'{key.encode().hex().upper()}'" for key in affected_ids)
        predicate = f"hex(ts_id) IN ({keys})" if keys else "false"
        winners = ranked.where(is_winner).where(F.expr(predicate) | F.col("ts_id").isNull())
        valid = winners.where(~invalid).withColumn(
            "_silver_updated_at", F.coalesce("_ingested_at", F.col("_batch_date").cast("timestamp"))
        )
        quarantined = winners.where(invalid)
        null_keys = f"ts_id IS NULL AND _batch_date = DATE '{day.isoformat()}'"
        for path, rows, schema in (
            (silver_path, valid, SILVER_SCHEMA),
            (quarantine_path, quarantined, QUARANTINE_SCHEMA),
        ):
            scope = f"({predicate}) OR ({null_keys})"
            writer = rows.select(*schema.fieldNames()).write.format("delta").mode("overwrite")
            if not DeltaTable.isDeltaTable(spark, path):
                writer = writer.partitionBy("_batch_date")
            writer.option("replaceWhere", scope).save(path)

        write_audit_results(spark, checks, audit_path)
        enforce_dq_gate(checks)
    finally:
        ranked.unpersist()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build silver_timesheets.")
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--lakehouse-root")
    parser.add_argument("--run-id")
    args = parser.parse_args()
    spark = get_spark_session("silver-transform-timesheets")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
