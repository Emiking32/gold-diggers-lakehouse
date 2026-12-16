"""Build the point-in-time Gold employee churn feature table."""

from __future__ import annotations

import argparse
from datetime import date, timedelta

from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_spark_session,
    join_path,
)

FEATURE_START = date(2026, 1, 1)
SNAPSHOT_DATE = date(2026, 1, 17)
HORIZON_END = SNAPSHOT_DATE + timedelta(days=90)

WAVE_START = date(2026, 1, 9)
WAVE_END = date(2026, 1, 16)

QUESTIONS = [f"Q{i:02d}" for i in range(2, 11)]

OUTPUT_SCHEMA = (
    "emp_id string, "
    "department string, "
    "seniority_level string, "
    "compa_ratio double, "
    "tenure_years double, "
    "months_since_promotion double, "
    "work_mode string, "
    "distance_km double, "
    "manager_id string, "
    "avg_daily_hours double, "
    "weekend_work_count long, "
    "enps_score int, "
    + ", ".join(f"{q.lower()} int" for q in QUESTIONS)
    + ", churned_within_quarter int, "
    "snapshot_date date, "
    "label_as_of_date date"
)


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    """Build employee features without using future observations."""

    root = get_lakehouse_root(lakehouse_root)
    cutoff = date.fromisoformat(batch_date)

    output_path = join_path(root, "gold", "gold_employee_churn_features")

    # 1. The feature snapshot is not available before day 17.
    if cutoff < SNAPSHOT_DATE:
        empty = spark.createDataFrame([], OUTPUT_SCHEMA)
        empty.write.format("delta").mode("overwrite").save(output_path)
        print("Churn feature snapshot not yet available.")
        return

    # 2. Read Silver input tables.
    tables = [
        "silver_employees_scd2",
        "silver_timesheets",
        "silver_survey_responses",
        "silver_survey_answers",
    ]

    for table in tables:
        spark.read.format("delta").load(join_path(root, "silver", table)).createOrReplaceTempView(
            table
        )

    employees = spark.table("silver_employees_scd2")

    processed_through = employees.agg({"_batch_date": "max"}).first()[0]

    if processed_through is None or processed_through < SNAPSHOT_DATE:
        raise RuntimeError("Employee history is incomplete for day 17.")

    label_as_of = min(cutoff, processed_through)

    # 3. Select active employees at the feature cutoff.
    spark.sql(f"""
        SELECT
            emp_id,
            department,
            seniority_level,
            hourly_rate_eur,
            hire_date,
            last_promotion_date,
            work_mode,
            distance_km,
            manager_id
        FROM silver_employees_scd2
        WHERE valid_from <= DATE '{SNAPSHOT_DATE}'
          AND (
              valid_to IS NULL
              OR valid_to > DATE '{SNAPSHOT_DATE}'
          )
          AND is_active = TRUE
    """).createOrReplaceTempView("churn_cohort")

    invalid_cohort = spark.sql("""
        SELECT emp_id
        FROM churn_cohort
        GROUP BY emp_id
        HAVING emp_id IS NULL OR COUNT(*) > 1
    """).count()

    if invalid_cohort:
        raise RuntimeError("Invalid employee keys in churn snapshot.")

    # 4. Calculate exact peer-group median hourly rates.
    spark.sql("""
        SELECT
            department,
            seniority_level,
            MEDIAN(hourly_rate_eur) AS peer_median_rate
        FROM churn_cohort
        WHERE hourly_rate_eur > 0
          AND department IS NOT NULL
          AND seniority_level IS NOT NULL
        GROUP BY department, seniority_level
    """).createOrReplaceTempView("churn_peer_rates")

    # 5. Aggregate timesheets to employee-day level.
    spark.sql(f"""
        SELECT
            emp_id,
            work_date,
            SUM(hours) AS daily_hours
        FROM silver_timesheets
        WHERE work_date BETWEEN
              DATE '{FEATURE_START}'
              AND DATE '{SNAPSHOT_DATE}'
          AND _batch_date <= DATE '{SNAPSHOT_DATE}'
        GROUP BY emp_id, work_date
    """).createOrReplaceTempView("churn_daily_hours")

    # 6. Calculate employee-level work features.
    spark.sql("""
        SELECT
            emp_id,
            AVG(daily_hours) AS avg_daily_hours,
            COUNT(
                CASE
                    WHEN DAYOFWEEK(work_date) IN (1, 7)
                         AND daily_hours > 0
                    THEN 1
                END
            ) AS weekend_work_count
        FROM churn_daily_hours
        GROUP BY emp_id
    """).createOrReplaceTempView("churn_work_features")

    # 7. Select the latest valid Wave 1 survey per employee.
    spark.sql(f"""
        WITH ranked AS (
            SELECT
                survey_id,
                emp_id,
                enps_score,
                submitted_at,
                _batch_date,
                ROW_NUMBER() OVER (
                    PARTITION BY emp_id
                    ORDER BY
                        submitted_at DESC,
                        _batch_date DESC,
                        survey_id DESC,
                        enps_score DESC
                ) AS rn
            FROM silver_survey_responses
            WHERE TO_DATE(submitted_at) BETWEEN
                  DATE '{WAVE_START}'
                  AND DATE '{WAVE_END}'
              AND _batch_date <= DATE '{SNAPSHOT_DATE}'
              AND survey_id RLIKE '^SRV-[0-9]+-1-'
              AND emp_id IS NOT NULL
              AND enps_score BETWEEN 0 AND 10
        )
        SELECT
            survey_id,
            emp_id,
            enps_score,
            _batch_date
        FROM ranked
        WHERE rn = 1
    """).createOrReplaceTempView("churn_wave1")

    # 8. Keep valid answers belonging to the selected surveys.
    spark.sql(f"""
        SELECT DISTINCT
            r.emp_id,
            a.question_id,
            a.numeric_score
        FROM churn_wave1 r
        INNER JOIN silver_survey_answers a
            ON r.survey_id = a.survey_id
            AND r.emp_id = a.emp_id
            AND r._batch_date = a._batch_date
        WHERE a._batch_date <= DATE '{SNAPSHOT_DATE}'
          AND a.question_id IN (
              'Q02', 'Q03', 'Q04', 'Q05', 'Q06',
              'Q07', 'Q08', 'Q09', 'Q10'
          )
          AND a.numeric_score BETWEEN 1 AND 5
    """).createOrReplaceTempView("churn_valid_answers")

    conflicting_answers = spark.sql("""
        SELECT emp_id, question_id
        FROM churn_valid_answers
        GROUP BY emp_id, question_id
        HAVING COUNT(*) > 1
    """).count()

    if conflicting_answers:
        raise RuntimeError("Conflicting answers in selected Wave 1 surveys.")

    # Pivot Q02-Q10 into individual feature columns.
    question_sql = ",\n".join(
        f"CAST(MAX(CASE WHEN question_id = '{q}' THEN numeric_score END) AS INT) AS {q.lower()}"
        for q in QUESTIONS
    )

    spark.sql(f"""
        SELECT
            emp_id,
            {question_sql}
        FROM churn_valid_answers
        GROUP BY emp_id
    """).createOrReplaceTempView("churn_driver_features")

    # 9. Derive future churn outcomes separately from features.
    spark.sql(f"""
        SELECT
            emp_id,
            MAX(
                CASE
                    WHEN is_active = FALSE
                         AND termination_date >
                             DATE '{SNAPSHOT_DATE}'
                         AND termination_date <=
                             DATE '{HORIZON_END}'
                         AND termination_date <=
                             DATE '{label_as_of}'
                    THEN 1
                    ELSE 0
                END
            ) AS departed_within_horizon,
            MAX(
                CASE
                    WHEN valid_from <= DATE '{HORIZON_END}'
                         AND (
                             valid_to IS NULL
                             OR valid_to > DATE '{HORIZON_END}'
                         )
                         AND is_active = TRUE
                    THEN 1
                    ELSE 0
                END
            ) AS active_at_horizon
        FROM silver_employees_scd2
        WHERE valid_from <= DATE '{label_as_of}'
        GROUP BY emp_id
    """).createOrReplaceTempView("churn_outcomes")

    driver_columns = ", ".join(f"a.{q.lower()}" for q in QUESTIONS)

    # 10. Join all features at employee grain.
    result = spark.sql(f"""
        SELECT
            e.emp_id,
            e.department,
            e.seniority_level,

            CAST(
                CASE
                    WHEN e.hourly_rate_eur > 0
                         AND p.peer_median_rate > 0
                    THEN e.hourly_rate_eur / p.peer_median_rate
                END AS DOUBLE
            ) AS compa_ratio,

            CAST(
                CASE
                    WHEN e.hire_date <= DATE '{SNAPSHOT_DATE}'
                    THEN DATEDIFF(
                        DATE '{SNAPSHOT_DATE}', e.hire_date
                    ) / 365.25
                END AS DOUBLE
            ) AS tenure_years,

            CAST(
                CASE
                    WHEN e.last_promotion_date BETWEEN
                         e.hire_date AND DATE '{SNAPSHOT_DATE}'
                    THEN MONTHS_BETWEEN(
                        DATE '{SNAPSHOT_DATE}',
                        e.last_promotion_date
                    )
                END AS DOUBLE
            ) AS months_since_promotion,

            e.work_mode,
            CAST(e.distance_km AS DOUBLE) AS distance_km,
            e.manager_id,

            CAST(w.avg_daily_hours AS DOUBLE)
                AS avg_daily_hours,

            CAST(COALESCE(w.weekend_work_count, 0) AS BIGINT)
                AS weekend_work_count,

            CAST(s.enps_score AS INT) AS enps_score,

            {driver_columns},

            CASE
                WHEN o.departed_within_horizon = 1
                    THEN 1

                WHEN DATE '{label_as_of}' >=
                     DATE '{HORIZON_END}'
                     AND o.active_at_horizon = 1
                    THEN 0

                ELSE CAST(NULL AS INT)
            END AS churned_within_quarter,

            DATE '{SNAPSHOT_DATE}' AS snapshot_date,
            DATE '{label_as_of}' AS label_as_of_date

        FROM churn_cohort e

        LEFT JOIN churn_peer_rates p
            ON e.department = p.department
            AND e.seniority_level = p.seniority_level

        LEFT JOIN churn_work_features w
            ON e.emp_id = w.emp_id

        LEFT JOIN churn_wave1 s
            ON e.emp_id = s.emp_id

        LEFT JOIN churn_driver_features a
            ON e.emp_id = a.emp_id

        LEFT JOIN churn_outcomes o
            ON e.emp_id = o.emp_id
    """)

    # 11. Validate the Gold primary key before writing.
    result.createOrReplaceTempView("churn_result")

    invalid_keys = spark.sql("""
        SELECT emp_id
        FROM churn_result
        GROUP BY emp_id
        HAVING emp_id IS NULL OR COUNT(*) > 1
    """).count()

    if invalid_keys:
        raise RuntimeError("Invalid primary keys in Gold churn features.")

    # 12. Publish the Gold Delta table.
    result.write.format("delta").mode("overwrite").save(output_path)

    print(f"gold_employee_churn_features completed for {batch_date}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_employee_churn_features.")
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--lakehouse-root", default=None)
    parser.add_argument("--run-id", default=None)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-employee-churn-features")

    try:
        run(
            spark,
            args.batch_date,
            args.lakehouse_root,
            args.run_id,
        )
    finally:
        spark.stop()
