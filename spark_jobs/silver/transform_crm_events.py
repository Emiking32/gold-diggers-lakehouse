from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session
from spark_jobs.silver._batch import batch, read, replace, split


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> None:
    root = get_lakehouse_root(lakehouse_root)
    raw = batch(read(spark, root, "bronze", "crm_events"), batch_date)
    clients = read(spark, root, "silver", "silver_clients").select(
        "client_id", "client_name", F.col("tier").alias("client_tier")
    )
    events = (
        raw.join(F.broadcast(clients), "client_id", "left")
        .withColumns(
            {
                "event_timestamp": F.expr("try_cast(timestamp as timestamp)"),
                "payload_raw": F.col("payload"),
                "page_url": F.get_json_object("payload", "$.path"),
                "api_latency_ms": F.expr(
                    "try_cast(get_json_object(payload, '$.latency_ms') as double)"
                ),
                "api_endpoint": F.get_json_object("payload", "$.endpoint"),
                "renewal_stage": F.get_json_object("payload", "$.stage"),
                "meeting_type": F.get_json_object("payload", "$.meeting_type"),
                "meeting_outcome": F.get_json_object("payload", "$.outcome"),
                "ticket_severity": F.get_json_object("payload", "$.severity"),
                "arr_delta_eur": F.expr(
                    "try_cast(get_json_object(payload, '$.arr_delta_eur') as double)"
                ),
            }
        )
        .withColumn("event_date", F.to_date("event_timestamp"))
    )
    valid, rejected = split(
        events,
        F.when(F.col("event_id").isNull(), F.lit("missing_event_id")),
        F.when(F.col("client_tier").isNull(), F.lit("unknown_client")),
        F.when(F.col("event_timestamp").isNull(), F.lit("invalid_timestamp")),
    )
    replace(valid, root, "silver", "silver_crm_events", batch_date)
    replace(rejected, root, "silver_quarantine", "crm_events", batch_date)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_crm_events.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-crm-events")
    try:
        run(spark, args.batch_date, args.lakehouse_root, args.run_id)
    finally:
        spark.stop()
