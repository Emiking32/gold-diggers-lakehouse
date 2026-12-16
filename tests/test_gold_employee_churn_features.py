"""Tests for point-in-time Gold employee churn features."""

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_jobs.gold.build_employee_churn_features import run


def test_employee_churn_features_without_leakage(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Verify historical features, future labels and replay."""

    jan1 = date(2026, 1, 1)
    jan10 = date(2026, 1, 10)
    jan17 = date(2026, 1, 17)
    feb1 = date(2026, 2, 1)
    mar1 = date(2026, 3, 1)
    apr17 = date(2026, 4, 17)
    apr18 = date(2026, 4, 18)

    hire_date = date(2024, 1, 17)
    promotion_date = date(2025, 7, 17)

    # 1. Employee history, including future changes.
    employee_schema = (
        "emp_id string, department string, "
        "seniority_level string, hourly_rate_eur double, "
        "hire_date date, last_promotion_date date, "
        "work_mode string, distance_km double, "
        "manager_id string, is_active boolean, "
        "valid_from date, valid_to date, "
        "termination_date date, _batch_date date"
    )

    def employee(
        emp_id,
        rate,
        valid_from,
        valid_to=None,
        active=True,
        termination=None,
        work_mode="Hybrid",
    ):
        return (
            emp_id,
            "IT",
            "Junior",
            float(rate),
            hire_date,
            promotion_date,
            work_mode,
            10.0,
            "M1",
            active,
            valid_from,
            valid_to,
            termination,
            apr18,
        )

    employees = spark.createDataFrame(
        [
            employee("E1", 40, jan1, feb1),
            employee(
                "E1",
                120,
                feb1,
                mar1,
                work_mode="Remote",
            ),
            employee(
                "E1",
                120,
                mar1,
                active=False,
                termination=mar1,
                work_mode="Remote",
            ),
            employee("E2", 60, jan1),
            employee("E3", 80, jan1, apr18),
            employee(
                "E3",
                80,
                apr18,
                active=False,
                termination=apr18,
            ),
            employee("E4", 100, jan1, jan10),
            employee(
                "E4",
                100,
                jan10,
                active=False,
                termination=jan10,
            ),
            employee("E5", 120, feb1),
        ],
        employee_schema,
    )

    # 2. Timesheets, including weekend and future work.
    timesheets = spark.createDataFrame(
        [
            ("T1", "E1", jan1, 8.0, jan1),
            ("T2", "E1", date(2026, 1, 3), 2.0, date(2026, 1, 3)),
            ("T3", "E1", date(2026, 1, 3), 3.0, date(2026, 1, 3)),
            ("T4", "E1", date(2026, 1, 4), 2.0, date(2026, 1, 4)),
            ("T5", "E1", feb1, 20.0, feb1),
            ("T6", "E2", jan1, 8.0, jan1),
            ("T7", "E3", jan1, 6.0, jan1),
            # Late-arriving data must not affect features.
            ("T8", "E1", jan10, 10.0, feb1),
        ],
        "ts_id string, emp_id string, work_date date, hours double, _batch_date date",
    )

    # 3. Survey responses from both waves.
    response_data = [
        (
            "SRV-20260109-1-0001",
            "E1",
            datetime(2026, 1, 9),
            2,
        ),
        (
            "SRV-20260116-1-0001",
            "E1",
            datetime(2026, 1, 16),
            8,
        ),
        (
            "SRV-20260221-2-0001",
            "E1",
            datetime(2026, 2, 21),
            10,
        ),
        (
            "SRV-20260221-2-0003",
            "E3",
            datetime(2026, 2, 21),
            9,
        ),
    ]

    responses = spark.createDataFrame(
        [(*row, row[2].date()) for row in response_data],
        "survey_id string, emp_id string, submitted_at timestamp, enps_score int, _batch_date date",
    )

    # 4. Survey driver scores.
    answers = spark.createDataFrame(
        [
            (
                "SRV-20260109-1-0001",
                "E1",
                "Q02",
                1,
                date(2026, 1, 9),
            ),
            (
                "SRV-20260116-1-0001",
                "E1",
                "Q02",
                4,
                date(2026, 1, 16),
            ),
            (
                "SRV-20260116-1-0001",
                "E1",
                "Q03",
                5,
                date(2026, 1, 16),
            ),
            (
                "SRV-20260116-1-0001",
                "E1",
                "Q04",
                11,
                date(2026, 1, 16),
            ),
            (
                "SRV-20260116-1-0001",
                "E1",
                "Q10",
                3,
                date(2026, 1, 16),
            ),
            (
                "SRV-20260221-2-0001",
                "E1",
                "Q02",
                5,
                date(2026, 2, 21),
            ),
        ],
        "survey_id string, emp_id string, question_id string, numeric_score int, _batch_date date",
    )

    # 5. Write temporary Silver Delta tables.
    tables = {
        "silver_employees_scd2": employees,
        "silver_timesheets": timesheets,
        "silver_survey_responses": responses,
        "silver_survey_answers": answers,
    }

    for name, df in tables.items():
        df.write.format("delta").mode("overwrite").save(str(tmp_path / "silver" / name))

    output_path = str(tmp_path / "gold" / "gold_employee_churn_features")

    # 6. Run on the feature snapshot date.
    run(spark, "2026-01-17", str(tmp_path))

    first_df = spark.read.format("delta").load(output_path)

    assert len(first_df.columns) == 24

    first = {row.emp_id: row.asDict() for row in first_df.collect()}

    assert first_df.count() == 3
    assert set(first) == {"E1", "E2", "E3"}

    # 7. Check exact peer-group median.
    assert first["E1"]["compa_ratio"] == pytest.approx(40 / 60)
    assert first["E2"]["compa_ratio"] == pytest.approx(1.0)
    assert first["E3"]["compa_ratio"] == pytest.approx(80 / 60)

    # 8. Check historical employee attributes.
    assert first["E1"]["work_mode"] == "Hybrid"

    assert first["E1"]["tenure_years"] == pytest.approx((jan17 - hire_date).days / 365.25)

    assert first["E1"]["months_since_promotion"] == pytest.approx(6)

    # 9. Check daily work and distinct weekend dates.
    # Daily hours: 8, 5 and 2.
    assert first["E1"]["avg_daily_hours"] == pytest.approx(5.0)
    assert first["E1"]["weekend_work_count"] == 2

    assert first["E2"]["weekend_work_count"] == 0

    # 10. Check latest valid Wave 1 survey.
    assert first["E1"]["enps_score"] == 8
    assert first["E1"]["q02"] == 4
    assert first["E1"]["q03"] == 5
    assert first["E1"]["q04"] is None
    assert first["E1"]["q10"] == 3

    assert first["E2"]["enps_score"] is None
    assert first["E3"]["enps_score"] is None

    # Future outcomes must not be visible on January 17.
    assert all(row["churned_within_quarter"] is None for row in first.values())

    assert all(row["snapshot_date"] == jan17 for row in first.values())

    # 11. Run after the prediction horizon is complete.
    run(spark, "2026-04-17", str(tmp_path))

    final_df = spark.read.format("delta").load(output_path)

    final = {row.emp_id: row.asDict() for row in final_df.collect()}

    assert final_df.count() == 3
    assert set(final) == set(first)

    assert final["E1"]["churned_within_quarter"] == 1
    assert final["E2"]["churned_within_quarter"] == 0
    assert final["E3"]["churned_within_quarter"] == 0

    # 12. Future data must not change any feature.
    excluded = {
        "churned_within_quarter",
        "label_as_of_date",
    }

    for emp_id in first:
        for column in first[emp_id]:
            if column not in excluded:
                assert first[emp_id][column] == final[emp_id][column]

        assert final[emp_id]["label_as_of_date"] == apr17

    # 13. Verify replay idempotency.
    run(spark, "2026-04-17", str(tmp_path))

    replay = spark.read.format("delta").load(output_path).orderBy("emp_id").collect()

    assert replay == final_df.orderBy("emp_id").collect()
