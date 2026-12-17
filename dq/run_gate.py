"""Run the DQ gates or verify reporting readiness for a logical date."""

import argparse
from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from dq.checks import (
    check_non_empty_partition,
    check_quarantine_ratio,
    check_unique_key,
    check_zero_null_eur,
    result,
)
from dq.framework import audit_history_path, check_not_null, enforce_dq_gate, write_audit_results
from dq.gold_gate import BUSINESS_RULES, GOLD_KEYS, GOLD_TYPES, run_gold_checks
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.silver._batch import batch, read

BRONZE_MANDATORY = (
    "clients",
    "projects",
    "survey_questions",
    "employees",
    "timesheets",
    "fx_rates",
    "invoices",
    "expenses",
    "crm_events",
)
SILVER_KEYS = {
    "silver_clients": ("client_id",),
    "silver_projects": ("project_id",),
    "silver_fx_rates_daily": ("rate_date", "currency_from", "currency_to"),
    "silver_invoices": ("inv_id",),
    "silver_expenses": ("exp_id",),
    "silver_crm_events": ("event_id",),
    "silver_survey_responses": ("survey_id",),
    "silver_survey_answers": ("survey_id", "question_id"),
}
SILVER_TYPES = {
    "silver_clients": {"client_id": "string", "client_name": "string", "tier": "string"},
    "silver_projects": {
        "project_id": "string",
        "client_id": "string",
        "budget_eur": "double",
        "status": "string",
    },
    "silver_fx_rates_daily": {
        "rate_date": "date",
        "currency_from": "string",
        "currency_to": "string",
        "rate": "double",
    },
    "silver_invoices": {
        "inv_id": "string",
        "issued_date": "date",
        "paid_date": "date",
        "amount_eur": "double",
        "is_credit_note": "boolean",
        "net_amount_eur": "double",
    },
    "silver_expenses": {"exp_id": "string", "expense_date": "date", "amount_eur": "double"},
    "silver_crm_events": {
        "event_id": "string",
        "event_timestamp": "timestamp",
        "payload_raw": "string",
    },
    "silver_survey_responses": {
        "survey_id": "string",
        "enps_score": "int",
        "enps_category": "string",
    },
    "silver_survey_answers": {
        "survey_id": "string",
        "question_id": "string",
        "numeric_score": "int",
        "has_written_comment": "boolean",
    },
}
WARN_REASONS = {
    "silver_invoices": ("orphan_invoice_rate", "orphan_project_id"),
}
DUPLICATE_REASONS = {
    "silver_clients": "duplicate_client_id",
    "silver_projects": "duplicate_project_id",
    "silver_invoices": "duplicate_inv_id",
    "silver_expenses": "duplicate_exp_id",
    "silver_fx_rates_daily": "duplicate_fx_quote",
    "silver_survey_responses": "duplicate_survey_id",
}


def verify_reporting_audit(rows) -> None:
    """Require successful Gold checks and all three DQ layers for this run."""
    layers = {row.layer for row in rows}
    missing_layers = {"bronze", "silver", "gold"} - layers
    if missing_layers:
        raise RuntimeError(f"Missing DQ layers for reporting: {sorted(missing_layers)}")

    hard_failures = [
        f"{row.layer}.{row.table_name}.{row.check_name}"
        for row in rows
        if row.severity == "ERROR" and row.status != "PASS"
    ]
    if hard_failures:
        raise RuntimeError(f"Reporting blocked by hard DQ checks: {hard_failures}")

    passed = {
        (row.table_name, row.check_name)
        for row in rows
        if row.layer == "gold" and row.status == "PASS"
    }
    for table, keys in GOLD_KEYS.items():
        required = {
            "table_available",
            "expected_schema",
            "non_empty_table",
            "unique_" + "_".join(keys),
            *(f"not_null_{key}" for key in keys),
            *BUSINESS_RULES.get(table, {}),
        }
        missing = {name for name in required if (table, name) not in passed}
        if missing:
            raise RuntimeError(f"Missing successful Gold checks for {table}: {sorted(missing)}")


def verify_reporting(spark, root, day, run_id) -> None:
    """Verify published inputs; Streamlit reads Delta directly, without a cache."""
    audit_path = join_path(root, "dq", "dq_audit_results")
    history_path = audit_history_path(audit_path)
    for path in (audit_path, history_path):
        if not DeltaTable.isDeltaTable(spark, path):
            raise RuntimeError(f"Missing reporting audit table: {path}")

    # Verify both audit tables are readable. Use history for the exact run.
    spark.read.format("delta").load(audit_path).schema
    rows = (
        spark.read.format("delta")
        .load(history_path)
        .filter(
            (F.col("batch_date") == F.lit(date.fromisoformat(day)))
            & (F.col("run_id") == F.lit(run_id))
        )
        .select("layer", "table_name", "check_name", "severity", "status")
        .collect()
    )
    verify_reporting_audit(rows)

    for table, expected in GOLD_TYPES.items():
        path = join_path(root, "gold", table)
        if not DeltaTable.isDeltaTable(spark, path):
            raise RuntimeError(f"Missing reporting Gold table: {path}")
        actual = dict(spark.read.format("delta").load(path).dtypes)
        if any(actual.get(name) != kind for name, kind in expected.items()):
            raise RuntimeError(f"Reporting schema mismatch: {table}")

    print(f"Reporting inputs verified for {day}, run {run_id}")


def run(spark, root, day, layer, run_id):
    if layer == "reporting":
        verify_reporting(spark, root, day, run_id)
        return
    if layer == "gold":
        results = run_gold_checks(spark, root, day, run_id)
        write_audit_results(
            spark,
            results,
            join_path(root, "dq", "dq_audit_results"),
        )
        enforce_dq_gate(results)
        return

    parsed = date.fromisoformat(day)
    wave_one = date(2026, 1, 9) <= parsed <= date(2026, 1, 16)
    results = []
    names = (*BRONZE_MANDATORY, "employee_surveys") if layer == "bronze" else SILVER_KEYS
    for table in names:
        scope = dict(run_id=run_id, batch_date=day, layer=layer, table_name=table)
        absent_ok = (table == "fx_rates") or (
            not wave_one
            and table in {"employee_surveys", "silver_survey_responses", "silver_survey_answers"}
        )
        if not DeltaTable.isDeltaTable(spark, join_path(root, layer, table)):
            results.append(result("table_available", int(not absent_ok), 1, **scope))
            if table == "fx_rates" and parsed.weekday() < 5:
                results.append(result("weekday_fx_delivery", 1, 0, severity="WARN", **scope))
            continue
        data = read(spark, root, layer, table)
        if layer == "bronze":
            expected = {
                "_batch_date": "date",
                "_ingested_at": "timestamp",
                "_source_file": "string",
            }
        else:
            expected = SILVER_TYPES[table]
        if layer == "silver" and table != "silver_fx_rates_daily":
            expected = {**expected, "_batch_date": "date"}
        actual = dict(data.dtypes)
        missing = sum(actual.get(name) != kind for name, kind in expected.items())
        results.append(result("expected_schema", missing, len(expected), **scope))
        if missing:
            continue
        if layer == "bronze":
            if table == "fx_rates" and parsed.weekday() < 5:
                count = batch(data, day).count()
                results.append(
                    result("weekday_fx_delivery", int(count == 0), count, severity="WARN", **scope)
                )
            elif not absent_ok:
                results.append(check_non_empty_partition(data, **scope))
            continue
        if table == "silver_fx_rates_daily":
            data = data.filter(F.col("rate_date") == F.lit(parsed))
            count = data.count()
            results.append(result("six_daily_fx_pairs", int(count != 6), count, **scope))
        else:
            data = batch(data, day)
        keys = SILVER_KEYS[table]
        for key in keys:
            results.append(check_not_null(data, key, **scope))
        results.append(check_unique_key(data, keys, **scope))
        if table == "silver_fx_rates_daily":
            results.append(check_not_null(data, "rate", **scope))
        if table in ("silver_invoices", "silver_expenses"):
            results.append(check_zero_null_eur(data, "amount_eur", **scope))
        quarantine = {
            "silver_fx_rates_daily": "fx_rates",
        }.get(table, table.removeprefix("silver_"))
        path = join_path(root, "silver_quarantine", quarantine)
        if DeltaTable.isDeltaTable(spark, path):
            rejected = batch(read(spark, root, "silver_quarantine", quarantine), day)
            valid_rows = data.count()
            rejected_rows = rejected.count()
            results.append(check_quarantine_ratio(valid_rows, rejected_rows, **scope))
            metrics = [WARN_REASONS[table]] if table in WARN_REASONS else []
            if table in DUPLICATE_REASONS:
                metrics.append(("duplicate_rate", DUPLICATE_REASONS[table]))
            for name, reason in metrics:
                count = rejected.filter(F.array_contains("dq_reasons", reason)).count()
                results.append(
                    result(name, count, valid_rows + rejected_rows, severity="WARN", **scope)
                )
        if table == "silver_survey_answers":
            count = data.filter(~F.col("has_written_comment")).count()
            results.append(
                result("missing_written_comments", count, data.count(), severity="WARN", **scope)
            )

    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))
    enforce_dq_gate(results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--layer",
        choices=("bronze", "silver", "gold", "reporting"),
        required=True,
    )
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    spark = get_spark_session(f"dq-{args.layer}-gate")
    try:
        run(spark, get_lakehouse_root(), args.batch_date, args.layer, args.run_id)
    finally:
        spark.stop()
