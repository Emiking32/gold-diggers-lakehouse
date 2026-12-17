"""Build the Gold reporting table for employee survey comments."""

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
    root = get_lakehouse_root(lakehouse_root)
    cutoff = date.fromisoformat(batch_date).isoformat()

    output_path = join_path(root, "gold", "gold_hr_survey_comments")

    tables = [
        "silver_survey_responses",
        "silver_survey_answers",
        "silver_employees_scd2",
    ]

    missing = [
        table
        for table in tables
        if not DeltaTable.isDeltaTable(spark, join_path(root, "silver", table))
    ]

    if missing:
        if cutoff < "2026-01-09":
            spark.createDataFrame(
                [],
                """
                comment_id string,
                survey_wave int,
                department string,
                seniority_level string,
                work_mode string,
                question_id string,
                comment_text string
                """,
            ).write.format("delta").mode("overwrite").save(output_path)
            return

        raise RuntimeError(f"Missing Silver tables: {missing}")

    for table in tables:
        spark.read.format("delta").load(join_path(root, "silver", table)).createOrReplaceTempView(
            table
        )

    # Keep the latest valid response per employee and wave.
    spark.sql(
        f"""
        WITH responses AS (
            SELECT
                survey_id,
                emp_id,
                submitted_at,
                overall_comment,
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
        ),
        ranked AS (
            SELECT *,
                ROW_NUMBER() OVER (
                    PARTITION BY emp_id, survey_wave
                    ORDER BY submitted_at DESC,
                             _batch_date DESC,
                             survey_id DESC,
                             enps_score DESC
                ) AS rn
            FROM responses
        )
        SELECT
            r.survey_id,
            r.emp_id,
            r.survey_wave,
            r._batch_date,
            r.overall_comment,
            e.department,
            e.seniority_level,
            e.work_mode
        FROM ranked r
        LEFT JOIN silver_employees_scd2 e
            ON r.emp_id = e.emp_id
            AND TO_DATE(r.submitted_at) >= e.valid_from
            AND (
                e.valid_to IS NULL
                OR TO_DATE(r.submitted_at) < e.valid_to
            )
        WHERE r.rn = 1
        """
    ).createOrReplaceTempView("comment_responses")

    invalid = spark.sql(
        """
        SELECT emp_id, survey_wave
        FROM comment_responses
        GROUP BY emp_id, survey_wave
        HAVING COUNT(*) != 1
            OR COUNT(department) != 1
            OR COUNT(seniority_level) != 1
            OR COUNT(work_mode) != 1
            OR emp_id IS NULL
            OR survey_wave IS NULL
        """
    ).count()

    if invalid:
        raise RuntimeError("Invalid employee history or survey wave in HR comments.")

    # Combine question-level and overall comments.
    comments = spark.sql(
        """
        WITH all_comments AS (
            SELECT
                r.survey_id,
                r.survey_wave,
                r.department,
                r.seniority_level,
                r.work_mode,
                a.question_id,
                TRIM(a.written_answer) AS comment_text
            FROM comment_responses r
            INNER JOIN silver_survey_answers a
                ON r.survey_id = a.survey_id
                AND r.emp_id = a.emp_id
                AND r._batch_date = a._batch_date
            WHERE a.written_answer IS NOT NULL
              AND a.question_id IS NOT NULL
              AND LENGTH(TRIM(a.written_answer)) > 0

            UNION ALL

            SELECT
                survey_id,
                survey_wave,
                department,
                seniority_level,
                work_mode,
                'OVERALL' AS question_id,
                TRIM(overall_comment) AS comment_text
            FROM comment_responses
            WHERE overall_comment IS NOT NULL
              AND LENGTH(TRIM(overall_comment)) > 0
        )
        SELECT DISTINCT
            SHA2(
                TO_JSON(
                    NAMED_STRUCT(
                        'survey', survey_id,
                        'question', question_id,
                        'comment', comment_text
                    )
                ),
                256
            ) AS comment_id,
            survey_wave,
            department,
            seniority_level,
            work_mode,
            question_id,
            comment_text
        FROM all_comments
        """
    )

    comments.write.format("delta").mode("overwrite").save(output_path)

    print(f"gold_hr_survey_comments completed for {batch_date}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_hr_survey_comments.")
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--lakehouse-root", default=None)
    parser.add_argument("--run-id", default=None)
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-hr-survey-comments")

    try:
        run(
            spark,
            args.batch_date,
            args.lakehouse_root,
            args.run_id,
        )
    finally:
        spark.stop()
