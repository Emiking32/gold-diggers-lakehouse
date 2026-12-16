"""Silver SCD Type 2 transformation for `silver_employees_scd2`."""

from __future__ import annotations

import argparse
import uuid
from datetime import date, datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.bronze._ingestion import batch_day
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TRACKED_ATTRIBUTES = (
    "department",
    "role",
    "seniority_level",
    "hourly_rate_eur",
    "hire_date",
    "last_promotion_date",
    "work_mode",
    "distance_km",
    "manager_id",
    "is_active",
    "termination_date",
    "churn_type",
)

BUSINESS_ATTRIBUTES = (
    "emp_id",
    "full_name",
    "department",
    "role",
    "seniority_level",
    "hourly_rate_eur",
    "hire_date",
    "last_promotion_date",
    "work_mode",
    "distance_km",
    "manager_id",
    "is_active",
    "termination_date",
    "churn_type",
)

SILVER_SCHEMA = StructType(
    [
        StructField("emp_id", StringType(), nullable=False),
        StructField("full_name", StringType(), nullable=True),
        StructField("department", StringType(), nullable=True),
        StructField("role", StringType(), nullable=True),
        StructField("seniority_level", StringType(), nullable=True),
        StructField("hourly_rate_eur", DoubleType(), nullable=True),
        StructField("hire_date", DateType(), nullable=True),
        StructField("last_promotion_date", DateType(), nullable=True),
        StructField("work_mode", StringType(), nullable=True),
        StructField("distance_km", DoubleType(), nullable=True),
        StructField("manager_id", StringType(), nullable=True),
        StructField("is_active", BooleanType(), nullable=True),
        StructField("termination_date", DateType(), nullable=True),
        StructField("churn_type", StringType(), nullable=True),
        StructField("valid_from", DateType(), nullable=False),
        StructField("valid_to", DateType(), nullable=True),
        StructField("is_current", BooleanType(), nullable=False),
        StructField("_batch_date", DateType(), nullable=False),
        StructField("_silver_updated_at", TimestampType(), nullable=False),
    ]
)


def _trimmed(column_name: str):
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def _normalize_snapshot(bronze_df: DataFrame) -> DataFrame:
    """Clean source strings and cast employee fields without inventing categorical rules."""
    normalized = (
        bronze_df.withColumn("_raw_termination", _trimmed("termination_date"))
        .withColumn("emp_id", _trimmed("emp_id"))
        .withColumn("full_name", _trimmed("full_name"))
        .withColumn("department", _trimmed("department"))
        .withColumn("role", _trimmed("role"))
        .withColumn("seniority_level", _trimmed("seniority_level"))
        .withColumn("hourly_rate_eur", F.expr("try_cast(hourly_rate_eur AS DOUBLE)"))
        .withColumn("hire_date", F.expr("try_cast(trim(hire_date) AS DATE)"))
        .withColumn(
            "last_promotion_date",
            F.expr("try_cast(trim(last_promotion_date) AS DATE)"),
        )
        .withColumn("work_mode", _trimmed("work_mode"))
        .withColumn("distance_km", F.expr("try_cast(distance_km AS DOUBLE)"))
        .withColumn("manager_id", _trimmed("manager_id"))
        .withColumn("termination_date", F.expr("try_cast(trim(termination_date) AS DATE)"))
        .withColumn("churn_type", _trimmed("churn_type"))
        .withColumn("snapshot_date", F.expr("try_cast(trim(snapshot_date) AS DATE)"))
        .withColumn(
            "is_active",
            F.when(F.lower(_trimmed("is_active")) == "true", F.lit(True))
            .when(F.lower(_trimmed("is_active")) == "false", F.lit(False))
            .otherwise(F.lit(None).cast("boolean")),
        )
    )

    reasons = F.array(
        F.when(F.col("emp_id").isNull(), F.lit("missing_emp_id")),
        F.when(F.col("snapshot_date").isNull(), F.lit("invalid_snapshot_date")),
        F.when(F.col("hire_date").isNull(), F.lit("invalid_hire_date")),
        F.when(
            F.col("hourly_rate_eur").isNull() | F.isnan("hourly_rate_eur"),
            F.lit("invalid_hourly_rate_eur"),
        ),
        F.when(F.col("is_active").isNull(), F.lit("invalid_is_active")),
        F.when(
            F.col("_raw_termination").isNotNull() & F.col("termination_date").isNull(),
            F.lit("invalid_termination_date"),
        ),
    )
    return normalized.withColumn("dq_reasons", F.filter(reasons, lambda reason: reason.isNotNull()))


def _build_history(valid: DataFrame, through: date) -> DataFrame:
    payload = F.sha2(F.to_json(F.struct(*BUSINESS_ATTRIBUTES)), 256)
    dedup = Window.partitionBy("emp_id", "snapshot_date").orderBy(
        F.col("_ingested_at").desc_nulls_last(),
        F.col("_source_file").asc_nulls_last(),
        payload.asc(),
    )
    chronological = Window.partitionBy("emp_id").orderBy("snapshot_date")
    snapshots = (
        valid.withColumn("_rank", F.row_number().over(dedup))
        .where("_rank = 1")
        .withColumn("_tracked", F.struct(*TRACKED_ATTRIBUTES))
        .withColumn("_previous", F.lag("_tracked").over(chronological))
        .withColumn("_changed", (~F.col("_tracked").eqNullSafe(F.col("_previous"))).cast("int"))
        .withColumn("_version", F.sum("_changed").over(chronological))
    )
    version = Window.partitionBy("emp_id", "_version")
    # Keep the latest untracked attributes for each unchanged stretch.
    latest = version.orderBy(F.col("snapshot_date").desc())
    intervals = Window.partitionBy("emp_id").orderBy("valid_from")
    return (
        snapshots.withColumn("valid_from", F.min("snapshot_date").over(version))
        .withColumn("_latest", F.row_number().over(latest))
        .where("_latest = 1")
        .withColumn("valid_to", F.lead("valid_from").over(intervals))
        .withColumn("is_current", F.col("valid_to").isNull())
        .withColumn("_batch_date", F.lit(through))
        .withColumn(
            "_silver_updated_at",
            F.lit(datetime(through.year, through.month, through.day, tzinfo=timezone.utc)),
        )
        .select(*SILVER_SCHEMA.fieldNames())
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
    status = "PASS" if failed_count == 0 else ("WARN" if severity == "WARN" else "FAIL")
    return DQCheckResult(
        run_id=run_id,
        batch_date=day,
        layer="silver",
        table_name="silver_employees_scd2",
        check_name=check_name,
        severity=severity,
        status=status,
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
    """Build employee timelines through the latest processed Bronze batch."""
    day = batch_day(batch_date)
    resolved_lakehouse = get_lakehouse_root(lakehouse_root)
    resolved_run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    bronze_path = join_path(resolved_lakehouse, "bronze", "employees")
    silver_path = join_path(resolved_lakehouse, "silver", "silver_employees_scd2")
    quarantine_path = join_path(resolved_lakehouse, "silver_quarantine", "employees")
    audit_path = join_path(resolved_lakehouse, "dq", "dq_audit_results")

    bronze_df = spark.read.format("delta").load(bronze_path)
    batch_bronze = bronze_df.filter(F.col("_batch_date") == F.lit(day).cast("date"))

    through = day
    if DeltaTable.isDeltaTable(spark, silver_path):
        latest = spark.read.format("delta").load(silver_path).agg(F.max("_batch_date")).first()[0]
        if latest is not None:
            through = max(day, latest)

    evaluated = _normalize_snapshot(bronze_df.filter(F.col("_batch_date") <= through))
    daily = evaluated.filter(F.col("_batch_date") == day)
    quarantine_df = daily.filter(F.size("dq_reasons") > 0)
    quarantine_df.write.format("delta").mode("overwrite").option(
        "replaceWhere", f"_batch_date = DATE '{day.isoformat()}'"
    ).partitionBy("_batch_date").save(quarantine_path)

    valid_history = evaluated.filter(
        (F.size("dq_reasons") == 0) & (F.col("snapshot_date") <= through)
    )
    silver_df = _build_history(valid_history, through)

    # Check the proposed history before publishing it.
    not_null_emp = check_not_null(
        silver_df,
        "emp_id",
        run_id=resolved_run_id,
        batch_date=day,
        layer="silver",
        table_name="silver_employees_scd2",
    )
    not_null_from = check_not_null(
        silver_df,
        "valid_from",
        run_id=resolved_run_id,
        batch_date=day,
        layer="silver",
        table_name="silver_employees_scd2",
    )

    duplicate_count = (
        silver_df.groupBy("emp_id", "valid_from").count().filter(F.col("count") > 1).count()
    )
    unique_result = _dq_result(
        run_id=resolved_run_id,
        day=day,
        check_name="unique_emp_id_valid_from",
        failed_count=duplicate_count,
        total_count=silver_df.count(),
        severity="ERROR",
    )

    overlap_window = Window.partitionBy("emp_id").orderBy("valid_from")
    overlap_count = (
        silver_df.withColumn("previous_valid_to", F.lag("valid_to").over(overlap_window))
        .withColumn("_interval_rank", F.row_number().over(overlap_window))
        .filter(
            (F.col("_interval_rank") > 1)
            & (
                F.col("previous_valid_to").isNull()
                | (F.col("valid_from") < F.col("previous_valid_to"))
            )
        )
        .count()
    )
    overlap_result = _dq_result(
        run_id=resolved_run_id,
        day=day,
        check_name="scd2_no_overlapping_intervals",
        failed_count=overlap_count,
        total_count=silver_df.count(),
        severity="ERROR",
    )

    current_violation_count = (
        silver_df.groupBy("emp_id")
        .agg(
            F.sum(F.when(F.col("is_current"), F.lit(1)).otherwise(F.lit(0))).alias("current_count")
        )
        .filter(F.col("current_count") != 1)
        .count()
    )
    current_result = _dq_result(
        run_id=resolved_run_id,
        day=day,
        check_name="one_current_version_per_employee",
        failed_count=current_violation_count,
        total_count=silver_df.select("emp_id").distinct().count(),
        severity="ERROR",
    )

    partition_count = batch_bronze.count()
    partition_result = _dq_result(
        run_id=resolved_run_id,
        day=day,
        check_name="non_empty_employee_partition",
        failed_count=0 if partition_count > 0 else 1,
        total_count=partition_count,
        severity="ERROR",
    )

    valid_count = daily.filter(F.size("dq_reasons") == 0).count()
    quarantined_count = quarantine_df.count()
    total_count = valid_count + quarantined_count
    quarantine_ratio = quarantined_count / total_count if total_count else 0.0
    quarantine_result = _dq_result(
        run_id=resolved_run_id,
        day=day,
        check_name="employee_quarantine_ratio",
        failed_count=1 if quarantine_ratio > 0.08 else 0,
        total_count=total_count,
        severity="WARN",
    )

    dq_results = [
        not_null_emp,
        not_null_from,
        unique_result,
        overlap_result,
        current_result,
        partition_result,
        quarantine_result,
    ]
    write_audit_results(spark, dq_results, audit_path)
    enforce_dq_gate(dq_results)
    silver_df.write.format("delta").mode("overwrite").save(silver_path)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_employees_scd2.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-employees-scd2")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
