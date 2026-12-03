"""Clean the full project snapshot and retain rejected rows by date."""

import argparse
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver._batch import rank, read, replace, split


def run(spark: SparkSession, batch_date: str, lakehouse_root: str | None = None) -> None:
    root = get_lakehouse_root(lakehouse_root)
    clients = read(spark, root, "silver", "silver_clients").select(
        "client_id", F.lit(True).alias("_client_exists")
    )
    projects = read(spark, root, "bronze", "projects").withColumns(
        {
            "project_id": F.trim("project_id"),
            "client_id": F.trim("client_id"),
            "status": F.trim("status"),
            "budget_eur": F.expr("try_cast(budget_eur as double)"),
            "_batch_date": F.lit(date.fromisoformat(batch_date)),
        }
    )
    rows = rank(projects, "project_id").join(F.broadcast(clients), "client_id", "left")
    valid, rejected = split(
        rows,
        F.when(F.col("project_id").isNull() | (F.col("project_id") == ""), "missing_project_id"),
        F.when(F.col("_rank") > 1, "duplicate_project_id"),
        F.when(F.col("_client_exists").isNull(), "unknown_client"),
        F.when(
            F.col("budget_eur").isNull() | F.isnan("budget_eur") | (F.col("budget_eur") < 0),
            "invalid_budget",
        ),
        F.when(
            F.col("status").isNull()
            | ~F.col("status").isin("Planned", "Active", "Completed", "OnHold"),
            "invalid_project_status",
        ),
    )
    valid.drop("_rank", "_client_exists").write.format("delta").mode("overwrite").save(
        join_path(root, "silver", "silver_projects")
    )
    replace(
        rejected.drop("_rank", "_client_exists"), root, "silver_quarantine", "projects", batch_date
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--lakehouse-root")
    args = parser.parse_args()
    spark = get_spark_session("silver-transform-projects")
    try:
        run(spark, args.batch_date, args.lakehouse_root)
    finally:
        spark.stop()
