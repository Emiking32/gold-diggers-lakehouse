"""Unit tests for `silver_invoices` and `silver_expenses` (dates, credit notes, FX, quarantine)."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest

from dq.framework import DQGateFailedError
from spark_jobs.common.spark_session import join_path
from spark_jobs.silver.transform_fx_rates import transform_fx_rates
from spark_jobs.silver.transform_invoices_expenses import transform_expenses, transform_invoices

BATCH = "2026-01-03"  # a Saturday: FX must come from Friday 2026-01-02
INGESTED = datetime(2026, 1, 20, 12, 0, 0)
META = "_batch_date date, _ingested_at timestamp, _source_file string"


def _save(
    spark,
    lakehouse: Path,
    table: str,
    rows: list[tuple],
    schema: str,
    partition=True,
    zone="bronze",
):
    writer = spark.createDataFrame(rows, schema).write.format("delta").mode("overwrite")
    if partition:
        writer = writer.partitionBy("_batch_date")
    writer.save(join_path(str(lakehouse), zone, table))


def _setup_fx_and_projects(spark, lakehouse: Path, pairs=(("USD", 0.92), ("CZK", 0.04))) -> None:
    fx_rows = [
        ("2026-01-02", cur, "EUR", rate, date(2026, 1, 2), INGESTED, "fx.json")
        for cur, rate in pairs
    ]
    _save(
        spark,
        lakehouse,
        "fx_rates",
        fx_rows,
        "rate_date string, currency_from string, currency_to string, rate double, " + META,
    )
    _save(
        spark,
        lakehouse,
        "silver_projects",
        [("PRJ_0001", "CLI_0001", "1000.0", "Active", date(2026, 1, 3), INGESTED, "p.csv")],
        "project_id string, client_id string, budget_eur string, status string, " + META,
        partition=False,
        zone="silver",
    )
    transform_fx_rates(spark, BATCH, str(lakehouse), run_id="fx-run")


def _load(spark, lakehouse: Path, *parts: str):
    return spark.read.format("delta").load(join_path(str(lakehouse), *parts))


def test_invoices_dates_credit_notes_fx_and_quarantine(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _setup_fx_and_projects(spark, lakehouse)

    batch = date.fromisoformat(BATCH)
    invoices = [
        ("INV-1", "CLI_0001", "PRJ_0001", 1000.0, "EUR", "2026-01-03", "2026-01-10"),
        ("INV-2", "CLI_0001", "PRJ_0001", -100.0, "USD", "03.01.2026", None),  # credit note
        ("INV-3", "CLI_0001", "PRJ_0001", 2500.0, "CZK", "2026-01-03", "20.01.2026"),
        ("INV-4", "CLI_0001", "PRJ_ORPHAN_1", 50.0, "EUR", "2026-01-03", None),  # orphan
        ("INV-5", "CLI_0001", "PRJ_0001", 10.0, "EUR", "2026/01/03", None),  # bad date
    ]
    _save(
        spark,
        lakehouse,
        "invoices",
        [(*row, batch, INGESTED, "inv.jsonl") for row in invoices],
        "inv_id string, client_id string, project_id string, amount double, currency string, "
        "issued_at string, paid_at string, " + META,
    )

    # Run twice: the second run must not duplicate Silver, quarantine or audit rows.
    transform_invoices(spark, BATCH, str(lakehouse), run_id="run-1")
    valid, quarantined = transform_invoices(spark, BATCH, str(lakehouse), run_id="run-2")
    assert (valid, quarantined) == (3, 2)

    silver = {
        r["inv_id"]: r for r in _load(spark, lakehouse, "silver", "silver_invoices").collect()
    }
    assert set(silver) == {"INV-1", "INV-2", "INV-3"}

    assert silver["INV-1"]["amount_eur"] == 1000.0
    assert silver["INV-1"]["paid_date"] == date(2026, 1, 10)

    credit = silver["INV-2"]
    assert credit["issued_date"] == date(2026, 1, 3)  # European format parsed
    assert credit["is_credit_note"] is True
    assert credit["is_paid"] is False  # unpaid invoices are kept
    assert credit["amount_eur"] == -92.0  # Saturday uses Friday's USD rate
    assert credit["net_amount_eur"] == -92.0

    assert silver["INV-3"]["amount_eur"] == 100.0
    assert silver["INV-3"]["paid_date"] == date(2026, 1, 20)

    quarantine = {
        r["inv_id"]: list(r["dq_reasons"])
        for r in _load(spark, lakehouse, "silver_quarantine", "invoices").collect()
    }
    assert quarantine == {"INV-4": ["orphan_project_id"], "INV-5": ["invalid_issued_at"]}

    audit = (
        _load(spark, lakehouse, "dq", "dq_audit_results")
        .filter("table_name = 'silver_invoices'")
        .collect()
    )
    checks = {r["check_name"]: r["status"] for r in audit}
    assert checks == {"not_null_amount_eur": "PASS", "quarantine_ratio": "WARN"}  # 2/5 > 8%
    assert {r["run_id"] for r in audit} == {"run-2"}


def test_expenses_dedup_tie_breaker_and_fx(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _setup_fx_and_projects(spark, lakehouse)

    batch = date.fromisoformat(BATCH)
    expenses = [
        ("EXP-1", "Data", "Training", "10.0", "EUR", BATCH),
        ("EXP-1", "Data", "Training", "10.0", "EUR", BATCH),  # exact duplicate
        ("EXP-2", "Sales", "Travel & Lodging", "55.0", "USD", BATCH),  # near duplicate
        ("EXP-2", "Sales", "Travel & Lodging", "50.0", "USD", BATCH),
        ("EXP-3", "Finance", "Hardware", "250.0", "CZK", BATCH),
    ]
    _save(
        spark,
        lakehouse,
        "expenses",
        [(*row, batch, INGESTED, "exp.csv") for row in expenses],
        "exp_id string, department string, category string, amount string, currency string, "
        "expense_date string, " + META,
    )

    transform_expenses(spark, BATCH, str(lakehouse), run_id="run-1")
    valid, quarantined = transform_expenses(spark, BATCH, str(lakehouse), run_id="run-2")
    assert (valid, quarantined) == (3, 2)

    silver = {
        r["exp_id"]: r for r in _load(spark, lakehouse, "silver", "silver_expenses").collect()
    }
    assert silver["EXP-1"]["amount_eur"] == 10.0
    assert silver["EXP-2"]["amount"] == 50.0  # tie-breaker keeps the lowest amount
    assert silver["EXP-2"]["amount_eur"] == 46.0  # 50 USD x 0.92 (Friday rate)
    assert silver["EXP-3"]["amount_eur"] == 10.0  # 250 CZK x 0.04

    reasons = [
        list(r["dq_reasons"])
        for r in _load(spark, lakehouse, "silver_quarantine", "expenses").collect()
    ]
    assert reasons == [["duplicate_exp_id"], ["duplicate_exp_id"]]


def test_missing_fx_rate_fails_hard_dq_gate(spark, tmp_path: Path) -> None:
    lakehouse = tmp_path / "lakehouse"
    _setup_fx_and_projects(spark, lakehouse, pairs=(("USD", 0.92),))  # no CZK rate at all

    _save(
        spark,
        lakehouse,
        "expenses",
        [("EXP-9", "Data", "Training", "100.0", "CZK", BATCH, date(2026, 1, 3), INGESTED, "e")],
        "exp_id string, department string, category string, amount string, currency string, "
        "expense_date string, " + META,
    )

    with pytest.raises(DQGateFailedError, match="not_null_amount_eur"):
        transform_expenses(spark, BATCH, str(lakehouse), run_id="run-1")
