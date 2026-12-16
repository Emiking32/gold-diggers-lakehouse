"""Tests for the Gold client engagement mart."""

from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_jobs.gold.build_client_engagement import run


def test_client_engagement_and_replay(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    """Verify CRM aggregations, batch cutoff and idempotency."""

    d1 = date(2026, 1, 1)
    d2 = date(2026, 1, 2)

    # 1. Create test CRM events
    events = spark.createDataFrame(
        [
            ("E1", "C1", "Enterprise", "api_call", d1, 100.0, None, None, d1),
            ("E2", "C1", "Enterprise", "api_call", d1, 200.0, None, None, d1),
            ("E3", "C1", "Enterprise", "api_call", d1, None, None, None, d1),
            ("E4", "C1", "Enterprise", "support_ticket", d1, None, "critical", None, d1),
            ("E5", "C1", "Enterprise", "support_ticket", d1, None, "high", None, d1),
            ("E6", "C1", "Enterprise", "support_ticket", d1, None, "CRITICAL", None, d1),
            ("E7", "C1", "Enterprise", "contract_renewal", d1, None, None, 5000.0, d1),
            ("E8", "C1", "Enterprise", "contract_renewal", d1, None, None, -1000.0, d1),
            ("E9", "C2", "Standard", "api_call", d1, 50.0, None, None, d1),
            ("E10", "C2", "Standard", "page_view", d1, None, None, None, d1),
            ("E11", "C1", "Enterprise", "api_call", d2, 900.0, None, None, d2),
            ("E12", "C1", "Enterprise", "api_call", d1, 800.0, None, None, d2),
        ],
        "event_id string, client_id string, client_tier string, "
        "event_type string, event_date date, api_latency_ms double, "
        "ticket_severity string, arr_delta_eur double, "
        "_batch_date date",
    )

    # 2. Save temporary Silver Delta table
    events.write.format("delta").mode("overwrite").save(
        str(tmp_path / "silver" / "silver_crm_events")
    )

    # 3. Run Gold transformation
    run(spark, "2026-01-01", str(tmp_path))

    output_path = str(tmp_path / "gold" / "gold_client_engagement")

    first_result = (
        spark.read.format("delta")
        .load(output_path)
        .orderBy("client_id", "client_tier", "event_type", "event_date")
        .collect()
    )

    assert len(first_result) == 5

    rows = {(row.client_id, row.event_type): row for row in first_result}

    # 4. Verify API latency
    api = rows[("C1", "api_call")]

    assert api.event_count == 3
    assert api.api_latency_count == 2
    assert api.avg_api_latency_ms == pytest.approx(150.0)
    assert api.critical_ticket_count == 0

    # 5. Verify critical support tickets
    tickets = rows[("C1", "support_ticket")]

    assert tickets.event_count == 3
    assert tickets.critical_ticket_count == 2
    assert tickets.avg_api_latency_ms is None

    # 6. Verify positive and negative ARR changes
    renewal = rows[("C1", "contract_renewal")]

    assert renewal.event_count == 2
    assert renewal.pipeline_arr_delta_eur == pytest.approx(4000.0)

    # 7. Verify events without API measurements
    page = rows[("C2", "page_view")]

    assert page.event_count == 1
    assert page.api_latency_count == 0
    assert page.avg_api_latency_ms is None
    assert page.pipeline_arr_delta_eur == 0

    # 8. Verify weighted average across clients
    latency_count = sum(row.api_latency_count for row in first_result)

    weighted_latency = (
        sum((row.avg_api_latency_ms or 0) * row.api_latency_count for row in first_result)
        / latency_count
    )

    assert latency_count == 3
    assert weighted_latency == pytest.approx(350 / 3)

    # 9. Verify event conservation and batch cutoff
    assert sum(row.event_count for row in first_result) == 10

    assert all(row.event_date == d1 for row in first_result)

    # 10. Verify unique keys
    keys = {
        (
            row.client_id,
            row.client_tier,
            row.event_type,
            row.event_date,
        )
        for row in first_result
    }

    assert len(keys) == len(first_result)

    # 11. Verify idempotency
    run(spark, "2026-01-01", str(tmp_path))

    second_result = (
        spark.read.format("delta")
        .load(output_path)
        .orderBy("client_id", "client_tier", "event_type", "event_date")
        .collect()
    )

    assert first_result == second_result
