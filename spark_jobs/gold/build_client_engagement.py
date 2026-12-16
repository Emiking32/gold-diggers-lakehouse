"""Build the Gold client engagement mart.

Grain: client_id, client_tier, event_type, event_date.
"""

from __future__ import annotations

import argparse
from datetime import date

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
    """Build client engagement metrics through the batch date."""

    root = get_lakehouse_root(lakehouse_root)
    cutoff = date.fromisoformat(batch_date).isoformat()

    # 1. Read the Silver CRM Delta table
    events = spark.read.format("delta").load(join_path(root, "silver", "silver_crm_events"))

    events.createOrReplaceTempView("crm_events")

    # 2. Aggregate client engagement metrics
    result = spark.sql(f"""
        SELECT
            client_id,
            client_tier,
            event_type,
            event_date,

            COUNT(*) AS event_count,

            AVG(api_latency_ms) AS avg_api_latency_ms,

            COUNT(api_latency_ms) AS api_latency_count,

            SUM(
                CASE
                    WHEN LOWER(TRIM(ticket_severity)) = 'critical'
                    THEN 1
                    ELSE 0
                END
            ) AS critical_ticket_count,

            COALESCE(
                SUM(arr_delta_eur),
                0.0
            ) AS pipeline_arr_delta_eur

        FROM crm_events

        WHERE _batch_date <= DATE '{cutoff}'
          AND event_date <= DATE '{cutoff}'

        GROUP BY
            client_id,
            client_tier,
            event_type,
            event_date
    """)

    # 3. Write the Gold Delta table idempotently
    output_path = join_path(root, "gold", "gold_client_engagement")

    result.write.format("delta").mode("overwrite").save(output_path)

    print(f"gold_client_engagement completed for {batch_date}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_client_engagement.")

    parser.add_argument("--batch-date", required=True)
    parser.add_argument("--lakehouse-root", default=None)
    parser.add_argument("--run-id", default=None)

    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-client-engagement")

    try:
        run(
            spark,
            args.batch_date,
            args.lakehouse_root,
            args.run_id,
        )
    finally:
        spark.stop()
