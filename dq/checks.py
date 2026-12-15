"""Reusable hard and soft validation rules."""

from __future__ import annotations

from datetime import date, datetime, timezone

from pyspark.sql import functions as F

from dq.framework import DQCheckResult


def result(
    check_name,
    failed_count,
    total_count,
    *,
    run_id,
    batch_date,
    layer,
    table_name,
    severity="ERROR",
    triggered=None,
):
    failed = bool(failed_count) if triggered is None else triggered
    return DQCheckResult(
        run_id,
        date.fromisoformat(batch_date) if isinstance(batch_date, str) else batch_date,
        layer,
        table_name,
        check_name,
        severity,
        ("WARN" if severity == "WARN" else "FAIL") if failed else "PASS",
        failed_count,
        total_count,
        datetime.now(timezone.utc),
    )


def check_unique_key(df, key_columns, **scope):
    duplicates = df.groupBy(*key_columns).count().filter("count > 1")
    failed = duplicates.agg(F.sum(F.col("count") - 1)).first()[0] or 0
    return result("unique_" + "_".join(key_columns), failed, df.count(), **scope)


def check_non_empty_partition(df, *, allow_weekends_empty=False, **scope):
    day = scope["batch_date"]
    day = date.fromisoformat(day) if isinstance(day, str) else day
    total = df.filter(F.col("_batch_date") == F.lit(day)).count()
    allowed = allow_weekends_empty and day.weekday() >= 5
    return result("non_empty_partition", int(total == 0 and not allowed), total, **scope)


def check_scd2_no_overlaps(df, **scope):
    """Check employee history once the SCD2 job is integrated."""
    raise NotImplementedError("Implement the SCD2 interval check with the employee history job.")


def check_zero_null_eur(df, eur_column, **scope):
    return result(
        "zero_null_eur", df.filter(F.col(eur_column).isNull()).count(), df.count(), **scope
    )



def check_quarantine_ratio(
    valid_count: int,
    quarantined_count: int,
    *,
    max_ratio: float = 0.08,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str,
    severity: str = "WARN",
) -> DQCheckResult:
    """Check whether the quarantine ratio exceeds the threshold."""
    total_count = valid_count + quarantined_count
    ratio = quarantined_count / total_count if total_count else 0.0

    return result(
        "quarantine_ratio",
        quarantined_count,
        total_count,
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity.upper(),
        triggered=ratio > max_ratio,
    )
