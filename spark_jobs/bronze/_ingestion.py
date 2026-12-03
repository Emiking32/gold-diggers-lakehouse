"""Shared read and Delta write operations for the Bronze jobs."""

from datetime import date

from delta.tables import DeltaTable
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, DataFrameReader, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType

from spark_jobs.common.spark_session import join_path


def batch_day(value: str) -> date:
    day = date.fromisoformat(value)
    if day.isoformat() != value:
        raise ValueError("batch_date must use YYYY-MM-DD")
    return day


def raw_strings(*columns: str) -> StructType:
    """Keep source tokens intact until Silver applies business types."""
    schema = StructType()
    for column in columns:
        schema.add(column, StringType())
    return schema


def read_batch(
    reader: DataFrameReader,
    landing_root: str,
    table: str,
    day: date,
    filename: str,
    *,
    optional: bool = False,
) -> DataFrame | None:
    source = join_path(landing_root, table, f"date={day}", filename)
    try:
        return reader.load(source)
    except AnalysisException as error:
        if not optional or error.getErrorClass() != "PATH_NOT_FOUND":
            raise
        print(f"No {table} delivery for {day}; skipping.")
        return None


def write_bronze(
    raw: DataFrame | None,
    lakehouse_root: str,
    table: str,
    day: date,
    *,
    daily: bool = True,
    spark: SparkSession | None = None,
) -> None:
    target = join_path(lakehouse_root, "bronze", table)
    if raw is None:
        if spark is not None and DeltaTable.isDeltaTable(spark, target):
            DeltaTable.forPath(spark, target).delete(f"_batch_date = DATE '{day}'")
        return

    bronze = (
        raw.withColumn("_batch_date", F.lit(day))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.input_file_name())
    )
    writer = bronze.write.format("delta").mode("overwrite")
    if daily:
        writer = writer.partitionBy("_batch_date").option(
            "replaceWhere", f"_batch_date = DATE '{day}'"
        )
    writer.save(target)
