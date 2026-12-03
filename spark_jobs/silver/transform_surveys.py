from __future__ import annotations

import argparse

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver._batch import batch, rank, read, replace, split


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    root = get_lakehouse_root(lakehouse_root)
    if not DeltaTable.isDeltaTable(spark, join_path(root, "bronze", "employee_surveys")):
        return

    raw = batch(read(spark, root, "bronze", "employee_surveys"), batch_date)
    valid_ids, invalid_ids = split(
        raw, F.when(F.col("survey_id").isNull(), F.lit("missing_survey_id"))
    )
    ranked = rank(valid_ids, "survey_id", F.col("submitted_at").asc_nulls_last())
    duplicates = (
        ranked.filter("_rank > 1")
        .drop("_rank")
        .withColumn("dq_reasons", F.array(F.lit("duplicate_survey_id")))
    )
    unique = ranked.filter("_rank = 1").drop("_rank")
    submissions = unique.withColumns(
        {
            "_score": F.expr("try_cast(enps_score as int)"),
            "_submitted": F.expr("try_cast(submitted_at as timestamp)"),
            "_answers": F.from_json(
                "answers",
                "array<struct<question_id:string,dimension:string,numeric_score:int,written_answer:string>>",
            ),
        }
    )
    responses, bad_responses = split(
        submissions,
        F.when(F.col("emp_id").isNull(), F.lit("missing_emp_id")),
        F.when(F.col("_submitted").isNull(), F.lit("invalid_submission_timestamp")),
        F.when(
            F.col("_score").isNull() | ~F.col("_score").between(0, 10),
            F.lit("invalid_enps_score"),
        ),
        F.when(
            F.col("_answers").isNull() | (F.size("_answers") != 10), F.lit("invalid_answer_array")
        ),
    )
    responses = responses.withColumn(
        "enps_category",
        F.when(F.col("_score") >= 9, "Promoter")
        .when(F.col("_score") >= 7, "Passive")
        .otherwise("Detractor"),
    )
    questions = read(spark, root, "bronze", "survey_questions").select(
        "question_id",
        "dimension",
        F.col("scale_min").cast("int").alias("scale_min"),
        F.col("scale_max").cast("int").alias("scale_max"),
        "prompt_text",
    )
    # Score the individual answers even if the submission-level eNPS value was invalid.
    answers = submissions.select(
        "survey_id", "emp_id", "_batch_date", F.explode("_answers").alias("answer")
    )
    answers = (
        answers.select(
            "survey_id",
            "emp_id",
            "_batch_date",
            "answer.question_id",
            "answer.numeric_score",
            "answer.written_answer",
        )
        .join(F.broadcast(questions), "question_id", "left")
        .withColumn(
            "has_written_comment", F.coalesce(F.length(F.trim("written_answer")) > 0, F.lit(False))
        )
    )
    valid, rejected = split(
        answers,
        F.when(F.col("emp_id").isNull(), F.lit("missing_emp_id")),
        F.when(F.col("scale_min").isNull(), F.lit("unknown_question")),
        F.when(
            F.col("numeric_score").isNull()
            | ~F.col("numeric_score").between(F.col("scale_min"), F.col("scale_max")),
            F.lit("score_out_of_bounds"),
        ),
    )
    replace(
        responses.drop("answers", "_answers", "enps_score", "submitted_at")
        .withColumnRenamed("_score", "enps_score")
        .withColumnRenamed("_submitted", "submitted_at"),
        root,
        "silver",
        "silver_survey_responses",
        batch_date,
    )
    replace(valid, root, "silver", "silver_survey_answers", batch_date)
    replace(
        bad_responses.drop("_answers", "_score", "_submitted")
        .unionByName(invalid_ids)
        .unionByName(duplicates),
        root,
        "silver_quarantine",
        "survey_responses",
        batch_date,
    )
    replace(rejected, root, "silver_quarantine", "survey_answers", batch_date)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build silver_survey_responses and silver_survey_answers."
    )
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-surveys")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
