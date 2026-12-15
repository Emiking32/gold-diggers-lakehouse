"""Shared date-scoped Silver reads and writes."""

from datetime import date

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import join_path


def read(spark: SparkSession, root: str, *parts: str) -> DataFrame:
    return spark.read.format("delta").load(join_path(root, *parts))


def batch(frame: DataFrame, day: str) -> DataFrame:
    return frame.filter(F.col("_batch_date") == F.lit(date.fromisoformat(day)))


def replace(frame: DataFrame, root: str, zone: str, table: str, day: str) -> None:
    parsed = date.fromisoformat(day)
    (
        frame.write.format("delta")
        .mode("overwrite")
        .partitionBy("_batch_date")
        .option("replaceWhere", f"_batch_date = DATE '{parsed}'")
        .save(join_path(root, zone, table))
    )


def rank(frame: DataFrame, key: str, *order) -> DataFrame:
    business_columns = sorted(name for name in frame.columns if not name.startswith("_"))
    content = F.to_json(F.struct(*business_columns))
    window = Window.partitionBy(key).orderBy(*order, content, "_source_file")
    return frame.withColumn("_rank", F.row_number().over(window))


def split(frame: DataFrame, *reasons) -> tuple[DataFrame, DataFrame]:
    classified = frame.withColumn(
        "dq_reasons", F.filter(F.array(*reasons), lambda x: x.isNotNull())
    )
    invalid = F.size("dq_reasons") > 0
    return classified.filter(~invalid).drop("dq_reasons"), classified.filter(invalid)
