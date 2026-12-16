"""Build the Gold department finance mart.

Grain: department, category, year_month.

Business assumptions:
- Headcount is measured at the end of the observed month.
- Available hours are 8 hours per active employee per weekday.
- All valid project timesheet hours are considered billable.
- Department assignment follows historical SCD2 intervals.
- HR metrics repeat across expense categories.
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    """Build monthly department finance through the batch date."""

    root = get_lakehouse_root(lakehouse_root)
    cutoff = date.fromisoformat(batch_date).isoformat()

    # 1. Read Silver Delta tables
    tables = {
        "dept_expenses": "silver_expenses",
        "dept_employees": "silver_employees_scd2",
        "dept_timesheets": "silver_timesheets",
    }

    for view, table in tables.items():
        spark.read.format("delta").load(join_path(root, "silver", table)).createOrReplaceTempView(
            view
        )

    # 2. Build historical daily employee roster
    roster = spark.sql(f"""
        WITH intervals AS (
            SELECT
                emp_id,
                department,
                is_active,
                valid_from,
                LEAST(
                    COALESCE(
                        DATE_SUB(valid_to, 1),
                        DATE '{cutoff}'
                    ),
                    DATE '{cutoff}'
                ) AS end_date
            FROM dept_employees
        )
        SELECT
            emp_id,
            department,
            is_active,
            EXPLODE(
                SEQUENCE(valid_from, end_date)
            ) AS work_day
        FROM intervals
        WHERE valid_from <= end_date
    """)

    roster.createOrReplaceTempView("dept_daily_roster")

    # 3. Calculate headcount and available working hours
    workforce = spark.sql(f"""
        SELECT
            department,
            DATE_FORMAT(work_day, 'yyyy-MM') AS year_month,
            COUNT(DISTINCT CASE
                WHEN is_active = TRUE
                AND work_day = LEAST(
                    LAST_DAY(work_day),
                    DATE '{cutoff}'
                )
                THEN emp_id
            END) AS headcount,
            SUM(CASE
                WHEN is_active = TRUE
                AND DAYOFWEEK(work_day) BETWEEN 2 AND 6
                THEN 8
                ELSE 0
            END) AS available_hours
        FROM dept_daily_roster
        GROUP BY department, DATE_FORMAT(work_day, 'yyyy-MM')
    """)

    workforce.createOrReplaceTempView("dept_workforce")

    # 4. Assign timesheets to historical departments
    assigned_hours = spark.sql(f"""
        SELECT
            t.ts_id,
            t.work_date,
            t.hours,
            e.department
        FROM dept_timesheets t
        LEFT JOIN dept_daily_roster e
            ON t.emp_id = e.emp_id
            AND t.work_date = e.work_day
        WHERE t._batch_date <= DATE '{cutoff}'
          AND t.work_date <= DATE '{cutoff}'
    """)

    assigned_hours.createOrReplaceTempView("dept_assigned_hours")

    # Prevent missing or duplicated department assignments
    invalid_assignments = spark.sql("""
        SELECT ts_id
        FROM dept_assigned_hours
        GROUP BY ts_id
        HAVING COUNT(*) != 1
            OR COUNT(department) != 1
    """)

    if invalid_assignments.limit(1).count() > 0:
        raise ValueError("Missing or overlapping employee department history.")

    # 5. Aggregate billable hours by department and month
    billable = spark.sql("""
        SELECT
            department,
            DATE_FORMAT(work_date, 'yyyy-MM') AS year_month,
            SUM(hours) AS billable_hours
        FROM dept_assigned_hours
        GROUP BY department, DATE_FORMAT(work_date, 'yyyy-MM')
    """)

    billable.createOrReplaceTempView("dept_billable")

    # 6. Aggregate expenses and calculate final KPIs
    result = spark.sql(f"""
        WITH expenses AS (
            SELECT
                department,
                category,
                DATE_FORMAT(
                    expense_date, 'yyyy-MM'
                ) AS year_month,
                SUM(amount_eur) AS total_expense_eur,
                COUNT(*) AS expense_count
            FROM dept_expenses
            WHERE _batch_date <= DATE '{cutoff}'
              AND expense_date <= DATE '{cutoff}'
            GROUP BY
                department,
                category,
                DATE_FORMAT(expense_date, 'yyyy-MM')
        ),
        hr AS (
            SELECT
                w.department,
                w.year_month,
                w.headcount,
                w.available_hours,
                COALESCE(b.billable_hours, 0.0)
                    AS billable_hours
            FROM dept_workforce w
            LEFT JOIN dept_billable b
                ON w.department = b.department
                AND w.year_month = b.year_month
        )
        SELECT
            COALESCE(e.department, h.department)
                AS department,
            COALESCE(e.category, 'NO_EXPENSE')
                AS category,
            COALESCE(e.year_month, h.year_month)
                AS year_month,
            COALESCE(e.total_expense_eur, 0.0)
                AS total_expense_eur,
            COALESCE(e.expense_count, 0)
                AS expense_count,
            h.headcount,
            h.billable_hours,
            h.available_hours,
            CASE
                WHEN h.available_hours > 0
                THEN h.billable_hours
                    / h.available_hours * 100
                ELSE NULL
            END AS billable_utilization_pct
        FROM expenses e
        FULL OUTER JOIN hr h
            ON e.department = h.department
            AND e.year_month = h.year_month
    """)

    # 7. Write Gold Delta table idempotently
    output_path = join_path(root, "gold", "gold_department_finance")

    result.write.format("delta").mode("overwrite").save(output_path)

    print(f"gold_department_finance completed for {batch_date}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_department_finance.")
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--lakehouse-root", default=None)
    parser.add_argument("--run-id", default=None)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-department-finance")
    try:
        run(
            spark,
            args.batch_date,
            args.lakehouse_root,
            args.run_id,
        )
    finally:
        spark.stop()
