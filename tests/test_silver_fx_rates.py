"""Unit tests for `silver_fx_rates_daily` (calendar spine + weekend forward-fill)."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_fx_rates import transform_fx_rates


def _write_bronze_fx(spark, lakehouse_root: Path, rows: list[tuple[str, str, str, float]]) -> None:
    """Create a small fake `bronze/fx_rates` table with the same schema as real Bronze."""
    data = [
        (
            rate_date,
            cur_from,
            cur_to,
            rate,
            date.fromisoformat(rate_date),
            datetime(2026, 1, 20, 12, 0, 0),
            f"fx_rates/date={rate_date}/part-000.json",
        )
        for rate_date, cur_from, cur_to, rate in rows
    ]
    df = spark.createDataFrame(
        data,
        "rate_date string, currency_from string, currency_to string, rate double, "
        "_batch_date date, _ingested_at timestamp, _source_file string",
    )
    path = join_path(str(lakehouse_root), "bronze", "fx_rates")
    df.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(path)


def test_weekend_forward_fill_and_idempotency(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    # Thu 1 Jan, Fri 2 Jan, (no Sat 3 / Sun 4), Mon 5 Jan - two currency pairs.
    _write_bronze_fx(
        spark,
        lakehouse,
        [
            ("2026-01-01", "EUR", "USD", 1.08),
            ("2026-01-01", "USD", "EUR", 0.92),
            ("2026-01-02", "EUR", "USD", 1.09),
            ("2026-01-02", "USD", "EUR", 0.91),
            ("2026-01-05", "EUR", "USD", 1.10),
            ("2026-01-05", "USD", "EUR", 0.90),
        ],
    )

    # Run twice for the same batch_date to prove idempotency.
    transform_fx_rates(spark, "2026-01-05", str(lakehouse), run_id="run-1")
    transform_fx_rates(spark, "2026-01-05", str(lakehouse), run_id="run-2")

    silver = spark.read.format("delta").load(
        join_path(str(lakehouse), "silver", "silver_fx_rates_daily")
    )

    assert silver.count() == 10  # 5 calendar days x 2 pairs, no duplicates
    assert silver.filter("rate IS NULL").count() == 0

    rates = {
        (r["rate_date"], r["currency_from"]): (r["rate"], r["is_forward_filled"])
        for r in silver.collect()
    }
    # Saturday and Sunday carry Friday's rate and are flagged as forward-filled.
    assert rates[(date(2026, 1, 3), "EUR")] == (1.09, True)
    assert rates[(date(2026, 1, 4), "USD")] == (0.91, True)
    # Real business days keep their own rate.
    assert rates[(date(2026, 1, 5), "EUR")] == (1.10, False)

    sunday = silver.filter("rate_date = DATE '2026-01-04' AND currency_from = 'EUR'").first()
    assert sunday["source_rate_date"] == date(2026, 1, 2)

    audit = spark.read.format("delta").load(join_path(str(lakehouse), "dq", "dq_audit_results"))
    rows = audit.filter("table_name = 'silver_fx_rates_daily'").collect()
    assert len(rows) == 1  # re-run replaced the audit row instead of adding one
    assert rows[0]["status"] == "PASS"
    assert rows[0]["run_id"] == "run-2"


def test_weekend_batch_date_is_filled_from_friday(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _write_bronze_fx(spark, lakehouse, [("2026-01-02", "EUR", "CZK", 25.07)])

    # batch_date is a Sunday: the spine must still reach it, filled from Friday.
    df = transform_fx_rates(spark, "2026-01-04", str(lakehouse), run_id="run-1")

    assert df.count() == 3  # Fri, Sat, Sun
    assert {r["rate"] for r in df.collect()} == {25.07}


def test_missing_weekday_is_filled_from_previous_quote(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _write_bronze_fx(spark, lakehouse, [("2026-01-05", "EUR", "USD", 1.08)])
    df = transform_fx_rates(spark, "2026-01-06", str(lakehouse), run_id="weekday-gap")
    tuesday = df.filter("rate_date = DATE '2026-01-06'").first()
    assert tuesday["rate"] == 1.08
    assert tuesday["source_rate_date"] == date(2026, 1, 5)
    assert tuesday["is_forward_filled"] is True
