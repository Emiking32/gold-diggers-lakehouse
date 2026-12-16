"""Tests for the Gold HR eNPS analytics mart."""

from datetime import date, datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_jobs.gold.build_hr_enps_analytics import run


def test_hr_enps_analytics_and_replay(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Verify survey waves, eNPS, drivers and attrition."""

    d1 = date(2026, 1, 1)
    d12 = date(2026, 1, 12)
    d15 = date(2026, 1, 15)

    # 1. Create employee history
    employees = spark.createDataFrame(
        [
            ("E1", "IT", "Junior", "Hybrid", True, d1, None, None, None),
            ("E2", "IT", "Junior", "Hybrid", True, d1, d12, None, None),
            ("E2", "IT", "Junior", "Hybrid", False, d12, None, d12, "voluntary"),
            ("E3", "IT", "Junior", "Hybrid", True, d1, d15, None, None),
            ("E3", "IT", "Junior", "Hybrid", False, d15, None, d15, "involuntary"),
            ("E4", "Sales", "Senior", "Remote", True, d1, None, None, None),
        ],
        "emp_id string, department string, "
        "seniority_level string, work_mode string, "
        "is_active boolean, valid_from date, valid_to date, "
        "termination_date date, churn_type string",
    )

    # 2. Create survey responses across two waves
    response_data = [
        ("SRV-20260109-1-0001", "E1", datetime(2026, 1, 9), 2),
        ("SRV-20260113-1-0001", "E1", datetime(2026, 1, 13), 10),
        ("SRV-20260110-1-0002", "E2", datetime(2026, 1, 10), 4),
        ("SRV-20260111-1-0003", "E3", datetime(2026, 1, 11), 8),
        ("SRV-20260221-2-0001", "E1", datetime(2026, 2, 21), 7),
        ("SRV-20260222-2-0004", "E4", datetime(2026, 2, 22), 9),
    ]

    responses = spark.createDataFrame(
        [(*row, row[2].date()) for row in response_data],
        "survey_id string, emp_id string, submitted_at timestamp, enps_score int, _batch_date date",
    )

    # 3. Create answers to individual questions
    answers = spark.createDataFrame(
        [
            ("SRV-20260109-1-0001", "E1", "Q02", 1, date(2026, 1, 9)),
            ("SRV-20260113-1-0001", "E1", "Q02", 5, date(2026, 1, 13)),
            ("SRV-20260110-1-0002", "E2", "Q02", 1, date(2026, 1, 10)),
            ("SRV-20260113-1-0001", "E1", "Q03", 4, date(2026, 1, 13)),
            ("SRV-20260110-1-0002", "E2", "Q03", 9, date(2026, 1, 10)),
            ("SRV-20260111-1-0003", "E3", "Q03", 2, date(2026, 1, 11)),
            ("SRV-20260113-1-0001", "E1", "Q10", 5, date(2026, 1, 13)),
            ("SRV-20260221-2-0001", "E1", "Q02", 4, date(2026, 2, 21)),
            ("SRV-20260222-2-0004", "E4", "Q02", 5, date(2026, 2, 22)),
        ],
        "survey_id string, emp_id string, question_id string, numeric_score int, _batch_date date",
    )

    # 4. Write temporary Silver Delta tables
    tables = {
        "silver_employees_scd2": employees,
        "silver_survey_responses": responses,
        "silver_survey_answers": answers,
    }

    for name, df in tables.items():
        df.write.format("delta").mode("overwrite").save(str(tmp_path / "silver" / name))

    # 5. Run the Gold transformation
    run(spark, "2026-02-27", str(tmp_path))

    output_path = str(tmp_path / "gold" / "gold_hr_enps_analytics")

    first_result = (
        spark.read.format("delta")
        .load(output_path)
        .orderBy(
            "department",
            "seniority_level",
            "work_mode",
            "survey_wave",
        )
        .collect()
    )

    assert len(first_result) == 4

    rows = {(row.department, row.survey_wave): row for row in first_result}

    # 6. Verify Wave 1 eNPS
    it = rows[("IT", 1)]

    assert it.respondent_count == 3
    assert it.promoter_count == 1
    assert it.passive_count == 1
    assert it.detractor_count == 1
    assert float(it.enps_score) == pytest.approx(0.0)

    # 7. Verify driver averages
    assert it.avg_q02 == pytest.approx(3.0)
    assert it.q02_count == 2

    assert it.avg_q03 == pytest.approx(3.0)
    assert it.q03_count == 2

    assert it.avg_q04 is None
    assert it.q04_count == 0

    assert it.avg_q10 == pytest.approx(5.0)

    # 8. Verify attrition
    assert it.baseline_headcount == 3
    assert it.voluntary_departure_count == 1
    assert it.involuntary_departure_count == 1

    assert float(it.voluntary_attrition_rate) == pytest.approx(100 / 3)

    assert float(it.involuntary_attrition_rate) == pytest.approx(100 / 3)

    # 9. Verify department without survey responses
    sales = rows[("Sales", 1)]

    assert sales.baseline_headcount == 1
    assert sales.respondent_count == 0
    assert sales.enps_score is None
    assert sales.avg_q02 is None

    # 10. Verify the second survey wave
    it_wave2 = rows[("IT", 2)]
    sales_wave2 = rows[("Sales", 2)]

    assert it_wave2.baseline_headcount == 1
    assert it_wave2.respondent_count == 1
    assert it_wave2.passive_count == 1
    assert float(it_wave2.enps_score) == 0

    assert sales_wave2.respondent_count == 1
    assert float(sales_wave2.enps_score) == 100

    assert it_wave2.voluntary_departure_count == 0
    assert it_wave2.involuntary_departure_count == 0

    # 11. Verify unique and non-null keys
    keys = [
        (
            row.department,
            row.seniority_level,
            row.work_mode,
            row.survey_wave,
        )
        for row in first_result
    ]

    assert len(set(keys)) == len(keys)
    assert all(None not in key for key in keys)

    # 12. Verify idempotency
    run(spark, "2026-02-27", str(tmp_path))

    second_result = (
        spark.read.format("delta")
        .load(output_path)
        .orderBy(
            "department",
            "seniority_level",
            "work_mode",
            "survey_wave",
        )
        .collect()
    )

    assert first_result == second_result
