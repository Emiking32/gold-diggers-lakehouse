from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_timesheets import run

TIMESHEET_COLUMNS = ("ts_id", "emp_id", "project_id", "work_date", "hours")


def _write_bronze_timesheets(spark, lakehouse_root: Path, day: date, rows: list[dict]) -> None:
    path = join_path(str(lakehouse_root), "bronze", "timesheets")
    fields = [
        T.StructField("ts_id", T.StringType(), True),
        T.StructField("emp_id", T.StringType(), True),
        T.StructField("project_id", T.StringType(), True),
        T.StructField("work_date", T.StringType(), True),
        T.StructField("hours", T.StringType(), True),
        T.StructField("_batch_date", T.DateType(), False),
        T.StructField("_ingested_at", T.TimestampType(), True),
        T.StructField("_source_file", T.StringType(), True),
    ]
    schema = T.StructType(fields)
    data = []
    for index, row in enumerate(rows):
        data.append(
            tuple(row.get(name) for name in TIMESHEET_COLUMNS)
            + (
                day,
                datetime(2026, 1, 1, 12, index),
                f"part-{index:03d}.parquet",
            )
        )

    df = spark.createDataFrame(data, schema=schema)
    df.write.format("delta").mode("overwrite").option(
        "replaceWhere", f"_batch_date = DATE '{day.isoformat()}'"
    ).partitionBy("_batch_date").save(path)


def _write_employee_versions(spark, lakehouse_root: Path, rows: list[dict]) -> None:
    path = join_path(str(lakehouse_root), "silver", "silver_employees_scd2")
    schema = T.StructType(
        [
            T.StructField("emp_id", T.StringType(), True),
            T.StructField("termination_date", T.DateType(), True),
            T.StructField("valid_from", T.DateType(), False),
            T.StructField("valid_to", T.DateType(), True),
            T.StructField("is_current", T.BooleanType(), False),
            T.StructField("_batch_date", T.DateType(), False),
            T.StructField("_silver_updated_at", T.TimestampType(), False),
        ]
    )
    data = [
        (
            row["emp_id"],
            row.get("termination_date"),
            row["valid_from"],
            row.get("valid_to"),
            row.get("is_current", row.get("valid_to") is None),
            row.get("batch_date", date(2026, 1, 1)),
            datetime(2026, 1, 1, 12, 0),
        )
        for row in rows
    ]
    spark.createDataFrame(data, schema=schema).write.format("delta").mode("overwrite").save(path)


def _read_silver(spark, lakehouse_root: Path):
    return spark.read.format("delta").load(
        join_path(str(lakehouse_root), "silver", "silver_timesheets")
    )


def _read_quarantine(spark, lakehouse_root: Path):
    return spark.read.format("delta").load(
        join_path(str(lakehouse_root), "silver_quarantine", "timesheets")
    )


def test_dedup_prefers_valid_and_preserves_multiple_reasons(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    day = date(2026, 1, 2)
    _write_employee_versions(
        spark,
        lakehouse,
        [
            {
                "emp_id": "EMP_1",
                "termination_date": date(2026, 1, 10),
                "valid_from": date(2026, 1, 1),
                "valid_to": None,
            }
        ],
    )
    _write_bronze_timesheets(
        spark,
        lakehouse,
        day,
        [
            {
                "ts_id": "TS_DUP",
                "emp_id": "EMP_1",
                "project_id": None,
                "work_date": "2026-01-09",
                "hours": "5",
            },
            {
                "ts_id": "TS_DUP",
                "emp_id": "EMP_1",
                "project_id": "PRJ_1",
                "work_date": "2026-01-09",
                "hours": "30",
            },
            {
                "ts_id": "TS_DUP",
                "emp_id": "EMP_1",
                "project_id": "PRJ_1",
                "work_date": "2026-01-09",
                "hours": "8",
            },
            {
                "ts_id": "TS_DUP",
                "emp_id": "EMP_1",
                "project_id": "PRJ_1",
                "work_date": "2026-01-09",
                "hours": "9",
            },
            {
                "ts_id": "TS_MULTI",
                "emp_id": "EMP_1",
                "project_id": None,
                "work_date": "2026-01-11",
                "hours": "25",
            },
        ],
    )

    run(spark, day.isoformat(), str(lakehouse), "test-dedup")

    silver = _read_silver(spark, lakehouse)
    quarantine = _read_quarantine(spark, lakehouse)
    assert silver.count() == 1
    assert silver.filter("ts_id = 'TS_DUP'").first()["hours"] == 8.0
    assert quarantine.count() == 1

    multi = quarantine.filter("ts_id = 'TS_MULTI'").first()
    assert set(multi["dq_reasons"] if multi else []) == {
        "missing_project_id",
        "hours_over_24",
        "post_termination",
    }


def test_all_quarantine_conditions_and_malformed_fields(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    day = date(2026, 2, 1)
    _write_employee_versions(
        spark,
        lakehouse,
        [
            {
                "emp_id": "EMP_TERM",
                "termination_date": date(2026, 2, 10),
                "valid_from": date(2026, 2, 1),
                "valid_to": None,
            }
        ],
    )
    _write_bronze_timesheets(
        spark,
        lakehouse,
        day,
        [
            {
                "ts_id": "TS_NULL_PROJECT",
                "emp_id": "EMP_TERM",
                "project_id": None,
                "work_date": "2026-02-01",
                "hours": "8",
            },
            {
                "ts_id": "TS_ZERO",
                "emp_id": "EMP_TERM",
                "project_id": "PRJ_1",
                "work_date": "2026-02-01",
                "hours": "0",
            },
            {
                "ts_id": "TS_OVER",
                "emp_id": "EMP_TERM",
                "project_id": "PRJ_1",
                "work_date": "2026-02-01",
                "hours": "25",
            },
            {
                "ts_id": "TS_TERMINATED",
                "emp_id": "EMP_TERM",
                "project_id": "PRJ_1",
                "work_date": "2026-02-10",
                "hours": "8",
            },
            {
                "ts_id": "TS_BAD_DATE",
                "emp_id": "EMP_TERM",
                "project_id": "PRJ_1",
                "work_date": "not-a-date",
                "hours": "8",
            },
            {
                "ts_id": "TS_BAD_HOURS",
                "emp_id": "EMP_TERM",
                "project_id": "PRJ_1",
                "work_date": "2026-02-01",
                "hours": "bad",
            },
            {
                "ts_id": "TS_NULL_FIELDS",
                "emp_id": "EMP_TERM",
                "project_id": "PRJ_1",
                "work_date": None,
                "hours": None,
            },
            {
                "ts_id": "TS_UNMATCHED",
                "emp_id": "EMP_UNKNOWN",
                "project_id": "PRJ_1",
                "work_date": "2026-02-10",
                "hours": "24",
            },
        ],
    )

    run(spark, day.isoformat(), str(lakehouse), "test-quarantine")
    quarantine = _read_quarantine(spark, lakehouse)
    reasons = {row["ts_id"]: set(row["dq_reasons"]) for row in quarantine.collect()}

    assert "missing_project_id" in reasons["TS_NULL_PROJECT"]
    assert "hours_nonpositive" in reasons["TS_ZERO"]
    assert "hours_over_24" in reasons["TS_OVER"]
    assert "post_termination" in reasons["TS_TERMINATED"]
    assert "invalid_work_date" in reasons["TS_BAD_DATE"]
    assert "invalid_hours" in reasons["TS_BAD_HOURS"]

    assert reasons["TS_NULL_FIELDS"] == {"invalid_work_date", "invalid_hours"}
    assert {row.ts_id for row in _read_silver(spark, lakehouse).collect()} == {"TS_UNMATCHED"}
    audit = spark.read.format("delta").load(str(lakehouse / "dq" / "dq_audit_results"))
    statuses = {row.check_name: row.status for row in audit.collect()}
    assert statuses["quarantine_ratio"] == "WARN"
    assert statuses["silver_timesheets_zombie_timesheets"] == "WARN"
    assert statuses["silver_timesheets_non_null_pk"] == "PASS"


def test_half_open_termination_boundaries_and_historical_correction(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    day = date(2026, 3, 1)
    _write_employee_versions(
        spark,
        lakehouse,
        [
            {
                "emp_id": "EMP_RETURN",
                "termination_date": date(2026, 2, 1),
                "valid_from": date(2026, 1, 1),
                "valid_to": date(2026, 3, 1),
            },
            {
                "emp_id": "EMP_RETURN",
                "valid_from": date(2026, 3, 1),
            },
            {
                "emp_id": "EMP_HIST",
                "termination_date": None,
                "valid_from": date(2026, 1, 1),
                "valid_to": date(2026, 2, 1),
            },
            {
                "emp_id": "EMP_HIST",
                "termination_date": date(2026, 3, 1),
                "valid_from": date(2026, 2, 1),
                "valid_to": None,
            },
        ],
    )
    _write_bronze_timesheets(
        spark,
        lakehouse,
        day,
        [
            {
                "ts_id": "TS_RETURN",
                "emp_id": "EMP_RETURN",
                "project_id": "PRJ_1",
                "work_date": "2026-03-01",
                "hours": "8",
            },
            {
                "ts_id": "TS_BEFORE",
                "emp_id": "EMP_HIST",
                "project_id": "PRJ_1",
                "work_date": "2026-02-28",
                "hours": "8",
            },
            {
                "ts_id": "TS_AT_TERMINATION",
                "emp_id": "EMP_HIST",
                "project_id": "PRJ_1",
                "work_date": "2026-03-01",
                "hours": "8",
            },
        ],
    )

    run(spark, day.isoformat(), str(lakehouse), "test-boundary")
    assert _read_silver(spark, lakehouse).filter("ts_id = 'TS_BEFORE'").count() == 1
    assert _read_silver(spark, lakehouse).filter("ts_id = 'TS_RETURN'").count() == 1
    quarantine = _read_quarantine(spark, lakehouse)
    assert quarantine.filter("ts_id = 'TS_AT_TERMINATION'").count() == 1

    _write_employee_versions(
        spark,
        lakehouse,
        [
            {
                "emp_id": "EMP_HIST",
                "termination_date": None,
                "valid_from": date(2026, 1, 1),
                "valid_to": date(2026, 2, 1),
            },
            {
                "emp_id": "EMP_HIST",
                "termination_date": date(2026, 3, 15),
                "valid_from": date(2026, 2, 1),
                "valid_to": None,
            },
        ],
    )
    run(spark, day.isoformat(), str(lakehouse), "test-corrected")

    silver = _read_silver(spark, lakehouse)
    assert silver.filter("ts_id = 'TS_AT_TERMINATION'").count() == 1
    assert _read_quarantine(spark, lakehouse).isEmpty()


def test_cross_batch_duplicates_and_idempotent_rerun(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    first = date(2026, 4, 1)
    second = date(2026, 4, 2)
    _write_employee_versions(
        spark,
        lakehouse,
        [
            {
                "emp_id": "EMP_1",
                "termination_date": None,
                "valid_from": date(2026, 1, 1),
                "valid_to": None,
            }
        ],
    )

    _write_bronze_timesheets(
        spark,
        lakehouse,
        first,
        [
            {
                "ts_id": "TS_CROSS",
                "emp_id": "EMP_1",
                "project_id": "PRJ_1",
                "work_date": "2026-04-01",
                "hours": "8",
            },
        ],
    )
    run(spark, first.isoformat(), str(lakehouse), "cross-1")

    _write_bronze_timesheets(
        spark,
        lakehouse,
        second,
        [
            {
                "ts_id": "TS_CROSS",
                "emp_id": "EMP_1",
                "project_id": "PRJ_2",
                "work_date": "2026-04-02",
                "hours": "7",
            },
        ],
    )
    run(spark, second.isoformat(), str(lakehouse), "cross-2")

    silver = _read_silver(spark, lakehouse)
    assert silver.filter("ts_id = 'TS_CROSS'").count() == 1
    row = silver.filter("ts_id = 'TS_CROSS'").first()
    assert row["project_id"] == "PRJ_2"

    before = silver.select(
        "ts_id", "emp_id", "project_id", "work_date", "hours", "_batch_date"
    ).collect()
    run(spark, second.isoformat(), str(lakehouse), "cross-rerun")
    after = (
        _read_silver(spark, lakehouse)
        .select("ts_id", "emp_id", "project_id", "work_date", "hours", "_batch_date")
        .collect()
    )
    assert before == after


def test_quarantine_correction_removes_stale_records_in_both_directions(
    spark, tmp_path: Path
) -> None:
    lakehouse = tmp_path / "lakehouse"
    employee_day = date(2026, 5, 1)
    _write_employee_versions(
        spark,
        lakehouse,
        [
            {
                "emp_id": "EMP_1",
                "termination_date": None,
                "valid_from": employee_day,
                "valid_to": None,
            }
        ],
    )

    _write_bronze_timesheets(
        spark,
        lakehouse,
        employee_day,
        [
            {
                "ts_id": "TS_Q_TO_V",
                "emp_id": "EMP_1",
                "project_id": None,
                "work_date": "2026-05-01",
                "hours": "8",
            },
            {
                "ts_id": "TS_V_TO_Q",
                "emp_id": "EMP_1",
                "project_id": "PRJ_1",
                "work_date": "2026-05-01",
                "hours": "8",
            },
        ],
    )
    run(spark, employee_day.isoformat(), str(lakehouse), "stale-1")

    correction_day = date(2026, 5, 2)
    _write_bronze_timesheets(
        spark,
        lakehouse,
        correction_day,
        [
            {
                "ts_id": "TS_Q_TO_V",
                "emp_id": "EMP_1",
                "project_id": "PRJ_2",
                "work_date": "2026-05-02",
                "hours": "7",
            },
            {
                "ts_id": "TS_V_TO_Q",
                "emp_id": "EMP_1",
                "project_id": None,
                "work_date": "2026-05-02",
                "hours": "7",
            },
        ],
    )
    run(spark, correction_day.isoformat(), str(lakehouse), "stale-2")

    silver = _read_silver(spark, lakehouse)
    quarantine = _read_quarantine(spark, lakehouse)
    assert silver.filter("ts_id = 'TS_Q_TO_V'").count() == 1
    assert quarantine.filter("ts_id = 'TS_Q_TO_V'").count() == 0
    assert silver.filter("ts_id = 'TS_V_TO_Q'").count() == 0
    assert quarantine.filter("ts_id = 'TS_V_TO_Q'").count() == 1

    corrected = {
        "emp_id": "EMP_1",
        "project_id": "PRJ_3",
        "work_date": "2026-05-02",
        "hours": "10",
    }
    _write_bronze_timesheets(
        spark,
        lakehouse,
        correction_day,
        [
            {**corrected, "ts_id": "TS_Q_TO_V", "hours": "0"},
            {**corrected, "ts_id": "TS_V_TO_Q"},
        ],
    )
    run(spark, correction_day.isoformat(), str(lakehouse), "same-day-correction")
    assert [(row.ts_id, row.project_id) for row in _read_silver(spark, lakehouse).collect()] == [
        ("TS_V_TO_Q", "PRJ_3")
    ]
    assert [
        (row.ts_id, row.dq_reasons) for row in _read_quarantine(spark, lakehouse).collect()
    ] == [("TS_Q_TO_V", ["hours_nonpositive"])]


def test_cross_batch_authority_is_order_independent(spark, tmp_path: Path) -> None:
    employee_day = date(2026, 6, 1)

    def process(reverse: bool, suffix: str):
        lakehouse = tmp_path / suffix
        _write_employee_versions(
            spark,
            lakehouse,
            [
                {
                    "emp_id": "EMP_1",
                    "termination_date": None,
                    "valid_from": employee_day,
                    "valid_to": None,
                }
            ],
        )
        older = date(2026, 6, 2)
        newer = date(2026, 6, 3)
        _write_bronze_timesheets(
            spark,
            lakehouse,
            older,
            [
                {
                    "ts_id": "TS_ORDER",
                    "emp_id": "EMP_1",
                    "project_id": "PRJ_OLD",
                    "work_date": "2026-06-02",
                    "hours": "8",
                }
            ],
        )
        _write_bronze_timesheets(
            spark,
            lakehouse,
            newer,
            [
                {
                    "ts_id": "TS_ORDER",
                    "emp_id": "EMP_1",
                    "project_id": "PRJ_NEW",
                    "work_date": "2026-06-03",
                    "hours": "7",
                }
            ],
        )
        for day in [newer, older] if reverse else [older, newer]:
            run(spark, day.isoformat(), str(lakehouse), f"{suffix}-{day.isoformat()}")

        final = _read_silver(spark, lakehouse).collect()
        assert [(row.ts_id, row.project_id, row._batch_date) for row in final] == [
            ("TS_ORDER", "PRJ_NEW", newer)
        ]
        assert _read_quarantine(spark, lakehouse).isEmpty()

        # A newer Bronze edit becomes authoritative when that batch is run.
        _write_bronze_timesheets(spark, lakehouse, newer, [])
        run(spark, older.isoformat(), str(lakehouse), f"{suffix}-historical-rerun")
        assert _read_silver(spark, lakehouse).collect() == final
        assert _read_quarantine(spark, lakehouse).isEmpty()

        run(spark, newer.isoformat(), str(lakehouse), f"{suffix}-withdraw-newer")
        restored = _read_silver(spark, lakehouse).collect()
        assert [(row.ts_id, row.project_id, row._batch_date) for row in restored] == [
            ("TS_ORDER", "PRJ_OLD", older)
        ]
        assert _read_quarantine(spark, lakehouse).isEmpty()

    process(reverse=False, suffix="chronological")
    process(reverse=True, suffix="reverse")


def test_actual_14_day_timesheet_counts_if_available(spark, tmp_path: Path) -> None:
    source = Path("/opt/workspace/lakehouse")
    bronze_path = source / "bronze" / "timesheets"
    employee_path = source / "silver" / "silver_employees_scd2"
    for path in (bronze_path, employee_path):
        if not (path / "_delta_log").is_dir():
            pytest.skip(f"Actual Delta input is not mounted: {path}")

    bronze = spark.read.format("delta").load(str(bronze_path))
    bronze_slice = bronze.filter(
        (F.col("_batch_date") >= F.lit(date(2026, 1, 1)).cast("date"))
        & (F.col("_batch_date") <= F.lit(date(2026, 1, 14)).cast("date"))
    )
    bronze_counts = bronze_slice.agg(
        F.count("*").alias("raw"),
        F.count("ts_id").alias("non_null"),
        F.countDistinct("ts_id").alias("distinct_keys"),
    ).first()
    raw_count = bronze_counts.raw
    distinct_count = bronze_counts.distinct_keys
    extra_duplicate_count = raw_count - distinct_count

    assert raw_count == 36368
    assert bronze_counts.non_null == raw_count
    assert distinct_count == 33051
    assert extra_duplicate_count == 3317

    lakehouse = tmp_path / "actual-lakehouse"
    bronze_slice.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(
        join_path(str(lakehouse), "bronze", "timesheets")
    )

    employees = spark.read.format("delta").load(str(employee_path))
    employees.write.format("delta").mode("overwrite").save(
        join_path(str(lakehouse), "silver", "silver_employees_scd2")
    )

    for day_number in range(1, 15):
        run(spark, date(2026, 1, day_number).isoformat(), str(lakehouse), f"actual-14-{day_number}")

    silver = _read_silver(spark, lakehouse)
    quarantine = _read_quarantine(spark, lakehouse)

    valid_count = silver.count()
    quarantine_count = quarantine.count()
    combined = silver.select("ts_id").unionByName(quarantine.select("ts_id"))
    assert combined.groupBy("ts_id").count().filter("count > 1 OR ts_id IS NULL").count() == 0
    assert valid_count > 0
    assert quarantine_count > 0
    assert valid_count + quarantine_count == distinct_count
    assert combined.join(bronze_slice.select("ts_id"), "ts_id", "left_anti").isEmpty()

    reason_rows = quarantine.select("dq_reasons").collect()
    reasons = {reason for row in reason_rows for reason in row["dq_reasons"]}
    assert {
        "missing_project_id",
        "hours_nonpositive",
        "hours_over_24",
    }.issubset(reasons)
    latest_work_date = bronze_slice.agg(F.max("work_date")).first()[0]
    has_termination_in_range = not employees.where(
        F.col("termination_date") <= latest_work_date
    ).isEmpty()
    # This slice can only exercise the termination rule if the source history
    # contains an applicable date. The targeted SCD2 fixtures exercise the rule.
    if not has_termination_in_range:
        assert "post_termination" not in reasons
    else:
        post_termination = quarantine.where(F.array_contains("dq_reasons", "post_termination"))
        assert not post_termination.isEmpty()

    silver_before = silver.orderBy("ts_id").collect()
    quarantine_before = quarantine.orderBy("ts_id").collect()

    run(spark, "2026-01-14", str(lakehouse), "actual-14-rerun")

    assert silver_before == _read_silver(spark, lakehouse).orderBy("ts_id").collect()
    assert quarantine_before == _read_quarantine(spark, lakehouse).orderBy("ts_id").collect()

    print(
        f"ACTUAL 14-DAY TIMESHEET VALIDATION: raw={raw_count}, distinct_ts_id={distinct_count}, "
        f"duplicates={extra_duplicate_count}, valid={valid_count}, quarantined={quarantine_count}, "
        f"reasons={sorted(reasons)}"
    )


@pytest.mark.parametrize("prior_termination", [None, date(2026, 1, 25), date(2026, 1, 5)])
def test_retrospective_termination_date_precedes_snapshot_valid_from(
    spark, tmp_path: Path, prior_termination: date | None
) -> None:
    lakehouse = tmp_path / "lakehouse"
    day = date(2026, 7, 1)
    _write_employee_versions(
        spark,
        lakehouse,
        [
            {
                "emp_id": "EMP_RETRO",
                "termination_date": prior_termination,
                "valid_from": date(2026, 1, 1),
                "valid_to": date(2026, 2, 1),
            },
            {
                "emp_id": "EMP_RETRO",
                "termination_date": date(2026, 1, 15),
                "valid_from": date(2026, 2, 1),
                "valid_to": None,
            },
        ],
    )
    _write_bronze_timesheets(
        spark,
        lakehouse,
        day,
        [
            {
                "ts_id": "TS_RETRO_AFFECTED",
                "emp_id": "EMP_RETRO",
                "project_id": "PRJ_1",
                "work_date": "2026-01-20",
                "hours": "8",
            },
            {
                "ts_id": "TS_RETRO_BEFORE",
                "emp_id": "EMP_RETRO",
                "project_id": "PRJ_1",
                "work_date": "2026-01-10",
                "hours": "8",
            },
        ],
    )

    run(spark, day.isoformat(), str(lakehouse), "retro-termination")

    assert _read_silver(spark, lakehouse).filter("ts_id = 'TS_RETRO_BEFORE'").count() == 1
    quarantine = _read_quarantine(spark, lakehouse)
    retro = quarantine.filter("ts_id = 'TS_RETRO_AFFECTED'").first()
    assert retro is not None
    assert "post_termination" in retro["dq_reasons"]


def test_empty_corrected_batch_removes_both_outputs(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    day = date(2026, 8, 1)
    _write_employee_versions(spark, lakehouse, [{"emp_id": "EMP_1", "valid_from": day}])
    valid = {
        "ts_id": "TS_VALID",
        "emp_id": "EMP_1",
        "project_id": "PRJ_1",
        "work_date": day.isoformat(),
        "hours": "8",
    }
    rejected = {**valid, "ts_id": "TS_INVALID", "project_id": None}
    _write_bronze_timesheets(spark, lakehouse, day, [valid, rejected])
    run(spark, day.isoformat(), str(lakehouse), "before-empty")
    assert _read_silver(spark, lakehouse).count() == 1
    assert _read_quarantine(spark, lakehouse).count() == 1

    _write_bronze_timesheets(spark, lakehouse, day, [])
    run(spark, day.isoformat(), str(lakehouse), "after-empty")
    assert _read_silver(spark, lakehouse).isEmpty()
    assert _read_quarantine(spark, lakehouse).isEmpty()
