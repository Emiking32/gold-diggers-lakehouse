"""Tests for the Gold project profitability mart."""

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_jobs.gold.build_project_profitability import run


def test_project_profitability_and_replay(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Verify financial KPIs, historical rates and idempotency."""

    # 1. Create test invoices
    invoices = spark.createDataFrame(
        [
            ("A", date(2026, 1, 5), 1000.0),
            ("A", date(2026, 1, 6), -100.0),
            ("B", date(2026, 1, 7), 300.0),
        ],
        "project_id string, issued_date date, amount_eur double",
    )

    # 2. Create test timesheets
    timesheets = spark.createDataFrame(
        [
            ("T1", "E1", "A", date(2026, 1, 5), 2.0),
            ("T2", "E1", "A", date(2026, 1, 15), 3.0),
            ("T3", "E1", "C", date(2026, 1, 16), 1.0),
            ("T4", "E2", "D", date(2026, 1, 16), 2.0),
        ],
        "ts_id string, emp_id string, project_id string, work_date date, hours double",
    )

    # 3. Create historical employee hourly rates
    employees = spark.createDataFrame(
        [
            ("E1", 40.0, date(2026, 1, 1), date(2026, 1, 15)),
            ("E1", 50.0, date(2026, 1, 15), None),
        ],
        "emp_id string, hourly_rate_eur double, valid_from date, valid_to date",
    )

    # 4. Create project budgets
    projects = spark.createDataFrame(
        [
            ("A", 1000.0),
            ("B", 500.0),
            ("C", 1000.0),
            ("D", 1000.0),
        ],
        "project_id string, budget_eur double",
    )

    # 5. Save temporary Silver Delta tables
    tables = {
        "silver_invoices": invoices,
        "silver_timesheets": timesheets,
        "silver_employees_scd2": employees,
        "silver_projects": projects,
    }

    for name, df in tables.items():
        df.write.format("delta").mode("overwrite").save(str(tmp_path / "silver" / name))

    # 6. Run the Gold transformation
    run(spark, "2026-01-31", str(tmp_path))

    output_path = str(tmp_path / "gold" / "gold_project_profitability")

    first_result = (
        spark.read.format("delta").load(output_path).orderBy("project_id", "year_month").collect()
    )

    assert len(first_result) == 4

    rows = {row.project_id: row for row in first_result}

    # 7. Check project A: revenue, credit notes and labor
    a = rows["A"]

    assert a.year_month == "2026-01"
    assert a.invoiced_revenue_eur == pytest.approx(1000.0)
    assert a.credit_notes_eur == pytest.approx(-100.0)
    assert a.net_revenue_eur == pytest.approx(900.0)
    assert a.billable_hours == pytest.approx(5.0)
    assert a.labor_cost_eur == pytest.approx(230.0)
    assert a.gross_margin_eur == pytest.approx(670.0)
    assert a.gross_margin_pct == pytest.approx(670 / 900 * 100)
    assert a.budget_utilization_pct == pytest.approx(23.0)

    # 8. Project B: revenue without timesheets
    b = rows["B"]

    assert b.net_revenue_eur == pytest.approx(300.0)
    assert b.billable_hours == 0
    assert b.labor_cost_eur == 0

    # 9. Project C: labor without revenue
    c = rows["C"]

    assert c.net_revenue_eur == 0
    assert c.labor_cost_eur == pytest.approx(50.0)
    assert c.gross_margin_eur == pytest.approx(-50.0)
    assert c.gross_margin_pct is None

    # 10. Project D: missing employee hourly rate
    d = rows["D"]

    assert d.billable_hours == pytest.approx(2.0)
    assert d.labor_cost_eur is None
    assert d.gross_margin_eur is None

    # 11. Check idempotency
    run(spark, "2026-01-31", str(tmp_path))

    second_result = (
        spark.read.format("delta").load(output_path).orderBy("project_id", "year_month").collect()
    )

    assert first_result == second_result
