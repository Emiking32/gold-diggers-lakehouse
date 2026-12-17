from __future__ import annotations

from spark_jobs.gold.build_hr_survey_comments import run


def test_gold_hr_survey_comments(spark, tmp_path):
    root = str(tmp_path / "lakehouse")

    employees = spark.sql("""
        SELECT
            'EMP_0001' AS emp_id,
            'Test Employee' AS full_name,
            'Engineering' AS department,
            'Mid' AS seniority_level,
            'Hybrid' AS work_mode,
            TRUE AS is_active,
            DATE '2026-01-01' AS valid_from,
            CAST(NULL AS DATE) AS valid_to,
            TRUE AS is_current
    """)

    responses = spark.sql("""
        SELECT
            'SRV-20260109-1-0001' AS survey_id,
            'EMP_0001' AS emp_id,
            TIMESTAMP '2026-01-09 10:00:00' AS submitted_at,
            8 AS enps_score,
            'Passive' AS enps_category,
            'Good working environment.' AS overall_comment,
            DATE '2026-01-09' AS _batch_date

        UNION ALL

        SELECT
            'SRV-20260220-2-0001',
            'EMP_0001',
            TIMESTAMP '2026-02-20 10:00:00',
            9,
            'Promoter',
            'Future survey comment.',
            DATE '2026-02-20'
    """)

    answers = spark.sql("""
        SELECT *
        FROM VALUES
            (
                'SRV-20260109-1-0001',
                'EMP_0001', 'Q02', 4,
                'Flexible working hours.',
                TRUE, DATE '2026-01-09'
            ),
            (
                'SRV-20260109-1-0001',
                'EMP_0001', 'Q03', 3,
                '   ',
                FALSE, DATE '2026-01-09'
            ),
            (
                'SRV-20260109-1-0001',
                'EMP_0001', 'Q04', 4,
                NULL,
                FALSE, DATE '2026-01-09'
            ),
            (
                'SRV-20260109-1-0001',
                'EMP_0001', 'Q05', 2,
                'More career opportunities.',
                TRUE, DATE '2026-01-09'
            ),
            (
                'SRV-20260220-2-0001',
                'EMP_0001', 'Q02', 5,
                'Future answer.',
                TRUE, DATE '2026-02-20'
            )
        AS answers(
            survey_id,
            emp_id,
            question_id,
            numeric_score,
            written_answer,
            has_written_comment,
            _batch_date
        )
    """)

    for name, df in (
        ("silver_employees_scd2", employees),
        ("silver_survey_responses", responses),
        ("silver_survey_answers", answers),
    ):
        df.write.format("delta").mode("overwrite").save(f"{root}/silver/{name}")

    run(spark, "2026-01-17", root, "comments-test")

    output = f"{root}/gold/gold_hr_survey_comments"
    gold = spark.read.format("delta").load(output)

    # Only three valid comments from Wave 1.
    assert gold.count() == 3

    actual = {row["question_id"]: row["comment_text"] for row in gold.collect()}

    assert actual == {
        "OVERALL": "Good working environment.",
        "Q02": "Flexible working hours.",
        "Q05": "More career opportunities.",
    }

    # Primary key integrity.
    assert gold.filter("comment_id IS NULL").count() == 0
    assert gold.select("comment_id").distinct().count() == 3

    # Historical employee attributes and survey wave.
    assert gold.filter("survey_wave != 1").count() == 0
    assert gold.filter("department = 'Engineering'").count() == 3
    assert gold.filter("seniority_level = 'Mid'").count() == 3
    assert gold.filter("work_mode = 'Hybrid'").count() == 3

    # Privacy: no direct employee identifiers.
    assert "emp_id" not in gold.columns
    assert "full_name" not in gold.columns

    # Idempotency.
    first_result = gold.orderBy("comment_id").collect()

    run(spark, "2026-01-17", root, "comments-rerun")

    second_result = spark.read.format("delta").load(output).orderBy("comment_id").collect()

    assert first_result == second_result
