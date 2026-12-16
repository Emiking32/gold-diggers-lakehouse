"""Build the Gold HR eNPS analytics mart.

Grain: department, seniority_level, work_mode, survey_wave.

Business rules:
- One response per employee per wave (latest valid submission).
- Employee dimensions are joined as of the submission date.
- Attrition uses the active workforce before each survey wave.
- Attrition rates are expressed as percentages.
- Driver averages exclude missing or invalid scores.
"""

from __future__ import annotations

import argparse
from datetime import date

from delta.tables import DeltaTable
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
    """Build HR survey analytics through the batch date."""

    root = get_lakehouse_root(lakehouse_root)
    cutoff = date.fromisoformat(batch_date).isoformat()

    # 1. Read employee history
    employees = spark.read.format("delta").load(join_path(root, "silver", "silver_employees_scd2"))

    employees.createOrReplaceTempView("hr_employees")

    # 2. Read survey tables
    # Surveys do not exist before the first survey wave.
    survey_tables = {
        "silver_survey_responses": (
            "survey_id string, emp_id string, "
            "submitted_at timestamp, enps_score int, "
            "_batch_date date"
        ),
        "silver_survey_answers": (
            "survey_id string, emp_id string, "
            "question_id string, numeric_score int, "
            "_batch_date date"
        ),
    }

    for name, schema in survey_tables.items():
        path = join_path(root, "silver", name)

        if DeltaTable.isDeltaTable(spark, path):
            df = spark.read.format("delta").load(path)
        elif cutoff < "2026-01-09":
            df = spark.createDataFrame([], schema)
        else:
            raise RuntimeError(f"Missing Silver table: {name}")

        df.createOrReplaceTempView(name)

    # 3. Extract survey wave from the survey identifier
    responses = spark.sql(f"""
        SELECT
            survey_id,
            emp_id,
            submitted_at,
            TO_DATE(submitted_at) AS survey_date,
            enps_score,
            _batch_date,
            TRY_CAST(
                REGEXP_EXTRACT(
                    survey_id,
                    '^SRV-[0-9]+-([0-9]+)-',
                    1
                ) AS INT
            ) AS survey_wave
        FROM silver_survey_responses
        WHERE _batch_date <= DATE '{cutoff}'
          AND TO_DATE(submitted_at) <= DATE '{cutoff}'
          AND enps_score BETWEEN 0 AND 10
    """)

    responses.createOrReplaceTempView("hr_responses")

    if responses.filter("survey_wave IS NULL OR emp_id IS NULL").limit(1).count():
        raise ValueError("Invalid survey wave or employee ID.")

    # 4. Determine survey wave periods
    waves = spark.sql(f"""
        SELECT
            survey_wave,
            CASE
                WHEN survey_wave = 1
                    THEN DATE '2026-01-09'
                WHEN survey_wave = 2
                    THEN DATE '2026-02-20'
                ELSE MIN(survey_date)
            END AS wave_start,

            LEAST(
                CASE
                    WHEN survey_wave = 1
                        THEN DATE '2026-01-16'
                    WHEN survey_wave = 2
                        THEN DATE '2026-02-27'
                    ELSE MAX(survey_date)
                END,
                DATE '{cutoff}'
            ) AS wave_end
        FROM hr_responses
        GROUP BY survey_wave
    """)

    waves.createOrReplaceTempView("hr_waves")

    invalid_dates = spark.sql("""
        SELECT r.survey_id
        FROM hr_responses r
        JOIN hr_waves w
            ON r.survey_wave = w.survey_wave
        WHERE r.survey_date < w.wave_start
           OR r.survey_date > w.wave_end
    """)

    if invalid_dates.limit(1).count():
        raise ValueError("Survey dates do not match wave periods.")

    # 5. Keep the latest response per employee and wave
    unique_responses = spark.sql("""
        WITH ranked AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY emp_id, survey_wave
                    ORDER BY
                        submitted_at DESC,
                        _batch_date DESC,
                        survey_id DESC,
                        enps_score DESC
                ) AS rn
            FROM hr_responses
        )
        SELECT *
        FROM ranked
        WHERE rn = 1
    """)

    unique_responses.createOrReplaceTempView("hr_unique_responses")

    # 6. Join responses to historical employee dimensions
    enriched = spark.sql("""
        SELECT
            r.survey_id,
            r.emp_id,
            r.survey_wave,
            r.enps_score,
            r._batch_date,
            e.department,
            e.seniority_level,
            e.work_mode
        FROM hr_unique_responses r
        LEFT JOIN hr_employees e
            ON r.emp_id = e.emp_id
            AND r.survey_date >= e.valid_from
            AND (
                e.valid_to IS NULL
                OR r.survey_date < e.valid_to
            )
    """)

    enriched.createOrReplaceTempView("hr_enriched")

    # Prevent missing or overlapping employee matches
    invalid_matches = spark.sql("""
        SELECT emp_id, survey_wave
        FROM hr_enriched
        GROUP BY emp_id, survey_wave
        HAVING COUNT(*) != 1
            OR COUNT(department) != 1
            OR COUNT(seniority_level) != 1
            OR COUNT(work_mode) != 1
    """)

    if invalid_matches.limit(1).count():
        raise ValueError("Invalid employee history for survey.")

    # 7. Calculate respondent counts and eNPS
    enps = spark.sql("""
        SELECT
            department,
            seniority_level,
            work_mode,
            survey_wave,

            COUNT(*) AS respondent_count,

            SUM(CASE
                WHEN enps_score BETWEEN 9 AND 10
                THEN 1 ELSE 0
            END) AS promoter_count,

            SUM(CASE
                WHEN enps_score BETWEEN 7 AND 8
                THEN 1 ELSE 0
            END) AS passive_count,

            SUM(CASE
                WHEN enps_score BETWEEN 0 AND 6
                THEN 1 ELSE 0
            END) AS detractor_count,

            100.0 * (
                SUM(CASE
                    WHEN enps_score BETWEEN 9 AND 10
                    THEN 1 ELSE 0
                END)
                -
                SUM(CASE
                    WHEN enps_score BETWEEN 0 AND 6
                    THEN 1 ELSE 0
                END)
            ) / COUNT(*) AS enps_score

        FROM hr_enriched

        GROUP BY department, seniority_level,
                 work_mode, survey_wave
    """)

    enps.createOrReplaceTempView("hr_enps")

    # 8. Prepare driver averages and valid answer counts
    questions = [f"Q{i:02d}" for i in range(2, 11)]

    driver_columns = []

    for question in questions:
        name = question.lower()

        condition = f"a.question_id = '{question}' AND a.numeric_score BETWEEN 1 AND 5"

        driver_columns.append(f"AVG(CASE WHEN {condition} THEN a.numeric_score END) AS avg_{name}")

        driver_columns.append(f"COUNT(CASE WHEN {condition} THEN 1 END) AS {name}_count")

    driver_sql = ",\n".join(driver_columns)

    drivers = spark.sql(f"""
        SELECT
            r.department,
            r.seniority_level,
            r.work_mode,
            r.survey_wave,
            {driver_sql}

        FROM hr_enriched r

        LEFT JOIN silver_survey_answers a
            ON r.survey_id = a.survey_id
            AND r.emp_id = a.emp_id
            AND r._batch_date = a._batch_date

        GROUP BY r.department, r.seniority_level,
                 r.work_mode, r.survey_wave
    """)

    drivers.createOrReplaceTempView("hr_drivers")

    # 9. Calculate attrition independently of surveys
    attrition = spark.sql(f"""
        WITH baseline AS (
            SELECT
                w.survey_wave,
                w.wave_start,
                w.wave_end,
                e.emp_id,
                e.department,
                e.seniority_level,
                e.work_mode

            FROM hr_waves w

            JOIN hr_employees e
                ON DATE_SUB(w.wave_start, 1)
                    >= e.valid_from
                AND (
                    e.valid_to IS NULL
                    OR DATE_SUB(w.wave_start, 1)
                        < e.valid_to
                )

            WHERE e.is_active = TRUE
        ),
        departures AS (
            SELECT DISTINCT
                emp_id,
                termination_date,
                LOWER(churn_type) AS churn_type
            FROM hr_employees
            WHERE termination_date IS NOT NULL
              AND termination_date <= DATE '{cutoff}'
              AND valid_from <= DATE '{cutoff}'
        )
        SELECT
            b.department,
            b.seniority_level,
            b.work_mode,
            b.survey_wave,

            COUNT(DISTINCT b.emp_id)
                AS baseline_headcount,

            COUNT(DISTINCT CASE
                WHEN d.churn_type = 'voluntary'
                THEN b.emp_id
            END) AS voluntary_departure_count,

            COUNT(DISTINCT CASE
                WHEN d.churn_type = 'involuntary'
                THEN b.emp_id
            END) AS involuntary_departure_count

        FROM baseline b

        LEFT JOIN departures d
            ON b.emp_id = d.emp_id
            AND d.termination_date
                BETWEEN b.wave_start AND b.wave_end

        GROUP BY b.department, b.seniority_level,
                 b.work_mode, b.survey_wave
    """)

    attrition.createOrReplaceTempView("hr_attrition")

    # 10. Combine all HR metrics
    result = spark.sql("""
        WITH survey_metrics AS (
            SELECT *
            FROM hr_enps
            LEFT JOIN hr_drivers
            USING (
                department,
                seniority_level,
                work_mode,
                survey_wave
            )
        )
        SELECT
            *,
            100.0 * voluntary_departure_count
                / NULLIF(baseline_headcount, 0)
                AS voluntary_attrition_rate,

            100.0 * involuntary_departure_count
                / NULLIF(baseline_headcount, 0)
                AS involuntary_attrition_rate

        FROM survey_metrics

        FULL OUTER JOIN hr_attrition
        USING (
            department,
            seniority_level,
            work_mode,
            survey_wave
        )
    """)

    # Groups without surveys have zero respondents,
    # but their eNPS remains NULL.
    count_columns = [
        "respondent_count",
        "promoter_count",
        "passive_count",
        "detractor_count",
        *[f"{q.lower()}_count" for q in questions],
    ]

    result = result.fillna(0, subset=count_columns)

    # 11. Save the Gold Delta table
    output_path = join_path(root, "gold", "gold_hr_enps_analytics")

    result.write.format("delta").mode("overwrite").save(output_path)

    print(f"gold_hr_enps_analytics completed for {batch_date}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_hr_enps_analytics.")
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--lakehouse-root", default=None)
    parser.add_argument("--run-id", default=None)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-hr-enps-analytics")

    try:
        run(
            spark,
            args.batch_date,
            args.lakehouse_root,
            args.run_id,
        )
    finally:
        spark.stop()
