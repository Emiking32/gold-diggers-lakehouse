"""Ingest the reference datasets into Bronze Delta tables."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from spark_jobs.bronze._ingestion import batch_day, raw_strings, write_bronze
from spark_jobs.common.spark_session import (
    get_lakehouse_root,
    get_landing_root,
    get_spark_session,
    join_path,
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> None:
    day = batch_day(batch_date)
    landing = get_landing_root(landing_root)
    lakehouse = get_lakehouse_root(lakehouse_root)
    projects = (
        spark.read.option("header", True)
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .schema(raw_strings("project_id", "client_id", "budget_eur", "status"))
        .csv(join_path(landing, "projects", "projects.csv"))
    )
    questions = (
        spark.read.option("multiLine", True)
        .option("mode", "FAILFAST")
        .schema(raw_strings("question_id", "dimension", "scale_min", "scale_max", "prompt_text"))
        .json(join_path(landing, "survey_questions", "survey_questions.json"))
    )
    write_bronze(projects, lakehouse, "projects", day, daily=False)
    write_bronze(questions, lakehouse, "survey_questions", day, daily=False)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest reference datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-reference")
    try:
        run(spark, args.batch_date, args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()
