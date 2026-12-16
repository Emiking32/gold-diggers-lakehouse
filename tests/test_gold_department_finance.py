"""Tests for the Gold department finance mart."""

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_jobs.gold.build_department_finance import run


def test_department_finance_and_replay(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Verify expense KPIs, historical departments and replay."""

    d1 = date(2026, 1, 1)
    d2 = date(2026, 1, 2)
    d3 = date(2026, 1, 3)
    d5 = date(2026, 1, 5)
    d6 = date(2026, 1, 6)

    # 1. Create test expenses
    expenses = spark.createDataFrame(
        [
            ("X1", "IT", "Hardware", 100.0, d1, d1),
            ("X2", "IT", "Hardware", 50.0, d2, d2),
            ("X3", "IT", "Software", 75.0, d2, d2),
            ("X4", "HR", "Training", 40.0, d5, d5),
            ("X5", "Finance", "Hardware", 20.0, d5, d5),
            ("X6", "IT", "Hardware", 999.0, d6, d6),
        ],
        "exp_id string, department string, category string, "
        "amount_eur double, expense_date date, _batch_date date",
    )

    # 2. Create historical employee records
    employees = spark.createDataFrame(
        [
            ("E1", "IT", True, d1, d5),
            ("E1", "HR", True, d5, None),
            ("E2", "IT", True, d1, d3),
            ("E2", "IT", False, d3, None),
            ("E3", "Sales", True, d1, None),
        ],
        "emp_id string, department string, is_active boolean, valid_from date, valid_to date",
    )

    # 3. Create project timesheets
    timesheets = spark.createDataFrame(
        [
            ("T1", "E1", d2, 4.0, d2),
            ("T2", "E1", d3, 2.0, d3),
            ("T3", "E1", d5, 6.0, d5),
            ("T4", "E2", d1, 4.0, d1),
            ("T5", "E1", d6, 8.0, d6),
        ],
        "ts_id string, emp_id string, work_date date, hours double, _batch_date date",
    )

    # 4. Save temporary Silver Delta tables
    tables = {
        "silver_expenses": expenses,
        "silver_employees_scd2": employees,
        "silver_timesheets": timesheets,
    }

    for name, df in tables.items():
        df.write.format("delta").mode("overwrite").save(str(tmp_path / "silver" / name))

    # 5. Run the Gold transformation
    run(spark, "2026-01-05", str(tmp_path))

    output_path = str(tmp_path / "gold" / "gold_department_finance")

    first_result = (
        spark.read.format("delta")
        .load(output_path)
        .orderBy("department", "category", "year_month")
        .collect()
    )

    assert len(first_result) == 5
    assert all(row.year_month == "2026-01" for row in first_result)

    rows = {(row.department, row.category): row for row in first_result}

    # 6. Verify expense aggregation
    hardware = rows[("IT", "Hardware")]
    software = rows[("IT", "Software")]

    assert hardware.total_expense_eur == pytest.approx(150.0)
    assert hardware.expense_count == 2

    assert software.total_expense_eur == pytest.approx(75.0)
    assert software.expense_count == 1

    # 7. Verify historical workforce metrics
    for row in (hardware, software):
        assert row.headcount == 0
        assert row.billable_hours == pytest.approx(10.0)
        assert row.available_hours == 32
        assert row.billable_utilization_pct == pytest.approx(31.25)

    # 8. Verify department transfer
    hr = rows[("HR", "Training")]

    assert hr.headcount == 1
    assert hr.billable_hours == pytest.approx(6.0)
    assert hr.available_hours == 8
    assert hr.billable_utilization_pct == pytest.approx(75.0)

    # 9. Verify department without expenses
    sales = rows[("Sales", "NO_EXPENSE")]

    assert sales.total_expense_eur == 0
    assert sales.expense_count == 0
    assert sales.headcount == 1
    assert sales.available_hours == 24
    assert sales.billable_hours == 0
    assert sales.billable_utilization_pct == 0

    # 10. Verify expenses without workforce information
    finance = rows[("Finance", "Hardware")]

    assert finance.total_expense_eur == pytest.approx(20.0)
    assert finance.headcount is None
    assert finance.billable_utilization_pct is None

    # 11. Verify unique keys and expense conservation
    assert len(rows) == len(first_result)
    assert sum(row.total_expense_eur for row in first_result) == pytest.approx(285.0)

    # 12. Verify idempotency
    run(spark, "2026-01-05", str(tmp_path))

    second_result = (
        spark.read.format("delta")
        .load(output_path)
        .orderBy("department", "category", "year_month")
        .collect()
    )

    assert first_result == second_result
