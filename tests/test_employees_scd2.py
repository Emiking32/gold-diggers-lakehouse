from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_employees_scd2 import run

EMPLOYEE_COLUMNS = (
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
    "snapshot_date",
)


def _employee(**overrides):
    row = {
        "emp_id": "EMP_0001",
        "full_name": "Test Employee",
        "department": "Engineering",
        "role": "Engineer",
        "seniority_level": "Mid",
        "hourly_rate_eur": "50.0",
        "hire_date": "2025-01-15",
        "last_promotion_date": "2025-06-01",
        "work_mode": "Hybrid",
        "distance_km": "10.0",
        "manager_id": "EMP_0099",
        "is_active": "true",
        "termination_date": "",
        "churn_type": "",
        "snapshot_date": "2026-01-01",
    }
    row.update(overrides)
    return row


def _write_bronze_batch(
    spark, lakehouse_root: Path, day: date, rows: list[dict], *, ingestion_at=None
) -> None:
    bronze_path = join_path(str(lakehouse_root), "bronze", "employees")
    schema = T.StructType([T.StructField(name, T.StringType(), True) for name in EMPLOYEE_COLUMNS])
    schema.add(T.StructField("_batch_date", T.DateType(), False))
    schema.add(T.StructField("_ingested_at", T.TimestampType(), False))
    schema.add(T.StructField("_source_file", T.StringType(), True))

    data = []
    ingested = ingestion_at or datetime(2026, 1, 1, 12, 0)
    for row in rows:
        data.append(tuple(row[name] for name in EMPLOYEE_COLUMNS) + (day, ingested, "part-000.csv"))

    df = spark.createDataFrame(data, schema=schema)
    df.write.format("delta").mode("overwrite").option(
        "replaceWhere", f"_batch_date = DATE '{day.isoformat()}'"
    ).partitionBy("_batch_date").save(bronze_path)


def _read_silver(spark, lakehouse_root: Path):
    return spark.read.format("delta").load(
        join_path(str(lakehouse_root), "silver", "silver_employees_scd2")
    )


def _assert_scd_invariants(silver_df) -> None:
    assert silver_df.groupBy("emp_id", "valid_from").count().filter("count > 1").count() == 0

    overlap_count = (
        silver_df.alias("a")
        .join(
            silver_df.alias("b"),
            (F.col("a.emp_id") == F.col("b.emp_id")),
            "inner",
        )
        .filter(
            (F.col("a.valid_from") < F.col("b.valid_from"))
            & (F.col("a.valid_to").isNull() | (F.col("a.valid_to") > F.col("b.valid_from")))
        )
        .count()
    )
    assert overlap_count == 0

    current_counts = (
        silver_df.groupBy("emp_id")
        .agg(F.sum(F.when(F.col("is_current"), F.lit(1)).otherwise(F.lit(0))).alias("n"))
        .collect()
    )
    assert current_counts and all(row["n"] == 1 for row in current_counts)


def test_initial_load_unchanged_and_tracked_change(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _write_bronze_batch(spark, lakehouse, date(2026, 1, 1), [_employee()])
    run(spark, "2026-01-01", str(lakehouse), "test-1")

    silver = _read_silver(spark, lakehouse)
    row = silver.collect()[0]
    assert row["emp_id"] == "EMP_0001"
    assert row["valid_from"] == date(2026, 1, 1)
    assert row["valid_to"] is None
    assert row["is_current"] is True
    _assert_scd_invariants(silver)

    run(spark, "2026-01-01", str(lakehouse), "test-rerun")
    assert _read_silver(spark, lakehouse).count() == 1

    _write_bronze_batch(
        spark,
        lakehouse,
        date(2026, 1, 2),
        [_employee(snapshot_date="2026-01-02")],
    )
    run(spark, "2026-01-02", str(lakehouse), "test-2")
    assert _read_silver(spark, lakehouse).count() == 1

    _write_bronze_batch(
        spark,
        lakehouse,
        date(2026, 1, 3),
        [
            _employee(
                snapshot_date="2026-01-03",
                department="Data",
                role="Data Engineer",
                hourly_rate_eur="55.5",
            )
        ],
    )
    run(spark, "2026-01-03", str(lakehouse), "test-3")

    silver = _read_silver(spark, lakehouse)
    assert silver.count() == 2
    assert silver.filter("is_current = true").first()["department"] == "Data"
    assert silver.filter("valid_to = DATE '2026-01-03'").count() == 1
    _assert_scd_invariants(silver)


def test_null_transitions_and_termination(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _write_bronze_batch(
        spark, lakehouse, date(2026, 2, 1), [_employee(snapshot_date="2026-02-01", churn_type="")]
    )
    run(spark, "2026-02-01", str(lakehouse), "null-1")

    _write_bronze_batch(
        spark,
        lakehouse,
        date(2026, 2, 2),
        [_employee(snapshot_date="2026-02-02", churn_type="voluntary")],
    )
    run(spark, "2026-02-02", str(lakehouse), "null-2")

    _write_bronze_batch(
        spark,
        lakehouse,
        date(2026, 2, 3),
        [
            _employee(
                snapshot_date="2026-02-03",
                is_active="false",
                termination_date="2026-02-03",
                churn_type="voluntary",
            )
        ],
    )
    run(spark, "2026-02-03", str(lakehouse), "termination")

    silver = _read_silver(spark, lakehouse)
    assert silver.count() == 3
    current = silver.filter("is_current = true").first()
    assert current["is_active"] is False
    assert current["termination_date"] == date(2026, 2, 3)
    assert current["churn_type"] == "voluntary"
    _assert_scd_invariants(silver)


def test_duplicate_snapshots_and_rerun_are_deterministic(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    first = _employee(snapshot_date="2026-03-01", department="Engineering")
    second = _employee(snapshot_date="2026-03-01", department="Data")
    _write_bronze_batch(spark, lakehouse, date(2026, 3, 1), [first, second])

    run(spark, "2026-03-01", str(lakehouse), "duplicate-1")
    first_result = _read_silver(spark, lakehouse).collect()

    run(spark, "2026-03-01", str(lakehouse), "duplicate-2")
    second_result = _read_silver(spark, lakehouse).collect()

    assert len(first_result) == 1
    assert len(second_result) == 1
    assert {
        (r["emp_id"], r["department"], r["valid_from"], r["valid_to"], r["is_current"])
        for r in first_result
    } == {
        (r["emp_id"], r["department"], r["valid_from"], r["valid_to"], r["is_current"])
        for r in second_result
    }


def test_historical_backfill_preserves_future_versions(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _write_bronze_batch(
        spark,
        lakehouse,
        date(2026, 4, 1),
        [_employee(snapshot_date="2026-04-01", department="Engineering")],
    )
    run(spark, "2026-04-01", str(lakehouse), "backfill-1")

    _write_bronze_batch(
        spark,
        lakehouse,
        date(2026, 4, 2),
        [_employee(snapshot_date="2026-04-02", department="Data")],
    )
    run(spark, "2026-04-02", str(lakehouse), "backfill-2")

    _write_bronze_batch(
        spark,
        lakehouse,
        date(2026, 4, 3),
        [_employee(snapshot_date="2026-04-03", department="Data", role="Lead Engineer")],
    )
    run(spark, "2026-04-03", str(lakehouse), "backfill-3")

    # Correct the earliest snapshot. Existing versions after 2026-04-01 must remain.
    _write_bronze_batch(
        spark,
        lakehouse,
        date(2026, 4, 1),
        [_employee(snapshot_date="2026-04-01", department="Finance")],
    )
    run(spark, "2026-04-01", str(lakehouse), "backfill-corrected")

    silver = _read_silver(spark, lakehouse)
    assert silver.count() == 3
    assert silver.filter("department = 'Data'").count() >= 1
    assert silver.filter("role = 'Lead Engineer'").count() == 1
    assert silver.filter("is_current = true").count() == 1
    _assert_scd_invariants(silver)


def test_churn_feature_attributes_preserve_history(spark, tmp_path: Path) -> None:
    """Preserve historical attributes for point-in-time ML features."""

    lakehouse = tmp_path / "lakehouse"

    employee = _employee(snapshot_date="2026-01-17")

    _write_bronze_batch(
        spark,
        lakehouse,
        date(2026, 1, 17),
        [employee.copy()],
    )

    changes = [
        (18, {"seniority_level": "Senior"}),
        (19, {"hire_date": "2024-01-15"}),
        (20, {"last_promotion_date": "2026-01-20"}),
        (21, {"work_mode": "Remote"}),
        (22, {"distance_km": "25.0"}),
        (23, {"manager_id": "EMP_0088"}),
        (24, {}),
    ]

    for day, updates in changes:
        snapshot = date(2026, 1, day)

        employee.update(updates)
        employee["snapshot_date"] = snapshot.isoformat()

        _write_bronze_batch(
            spark,
            lakehouse,
            snapshot,
            [employee.copy()],
        )

    run(
        spark,
        "2026-01-24",
        str(lakehouse),
        "churn-feature-history",
    )

    silver = _read_silver(spark, lakehouse)

    # Six individual changes create six new versions.
    # The unchanged final snapshot creates no new version.
    assert silver.count() == 7

    historical = silver.filter(
        "valid_from <= DATE '2026-01-17' AND (valid_to IS NULL OR valid_to > DATE '2026-01-17')"
    ).collect()

    assert len(historical) == 1

    original = historical[0]

    assert original["seniority_level"] == "Mid"
    assert original["hire_date"] == date(2025, 1, 15)
    assert original["last_promotion_date"] == date(2025, 6, 1)
    assert original["work_mode"] == "Hybrid"
    assert original["distance_km"] == 10.0
    assert original["manager_id"] == "EMP_0099"

    current = silver.filter("is_current = true").first()

    assert current["seniority_level"] == "Senior"
    assert current["hire_date"] == date(2024, 1, 15)
    assert current["last_promotion_date"] == date(2026, 1, 20)
    assert current["work_mode"] == "Remote"
    assert current["distance_km"] == 25.0
    assert current["manager_id"] == "EMP_0088"

    assert current["valid_from"] == date(2026, 1, 23)

    _assert_scd_invariants(silver)
