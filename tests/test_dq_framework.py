"""Tests for latest DQ results, run history and reporting verification."""

from types import SimpleNamespace

import pytest

from dq.checks import result
from dq.framework import audit_history_path, write_audit_results
from dq.gold_gate import BUSINESS_RULES, GOLD_KEYS
from dq.run_gate import verify_reporting_audit


def test_audit_preserves_run_history(spark, tmp_path):
    """Latest results remain unique while history preserves separate executions."""
    path = str(tmp_path / "dq" / "dq_audit_results")
    history_path = audit_history_path(path)
    scope = {
        "batch_date": "2026-01-17",
        "layer": "gold",
        "table_name": "gold_employee_churn_features",
    }
    first = result("unique_emp_id", 1, 1200, run_id="run_001", **scope)
    second = result("unique_emp_id", 0, 1200, run_id="run_002", **scope)

    write_audit_results(spark, [first], path)
    write_audit_results(spark, [second], path)

    latest = spark.read.format("delta").load(path).collect()
    assert len(latest) == 1
    assert latest[0].run_id == "run_002"
    assert latest[0].status == "PASS"

    history = spark.read.format("delta").load(history_path).collect()
    assert len(history) == 2
    assert {row.run_id: row.status for row in history} == {
        "run_001": "FAIL",
        "run_002": "PASS",
    }

    # Same-run retries must not add rows to either table.
    write_audit_results(spark, [second], path)
    assert spark.read.format("delta").load(path).count() == 1
    assert spark.read.format("delta").load(history_path).count() == 2

    # A corrected check updates its existing run and becomes the latest result.
    corrected = result("unique_emp_id", 0, 1200, run_id="run_001", **scope)
    write_audit_results(spark, [corrected], path)
    latest = spark.read.format("delta").load(path).collect()
    assert len(latest) == 1
    assert latest[0].run_id == "run_001"
    history = spark.read.format("delta").load(history_path).collect()
    assert len(history) == 2
    assert {row.run_id: row.status for row in history} == {
        "run_001": "PASS",
        "run_002": "PASS",
    }


def test_reporting_verification_requires_complete_successful_gold_checks():
    def row(layer, table, check, status="PASS", severity="ERROR"):
        return SimpleNamespace(
            layer=layer, table_name=table, check_name=check, status=status, severity=severity
        )

    rows = [
        row("bronze", "clients", "expected_schema"),
        row("silver", "silver_clients", "expected_schema"),
    ]
    for table, keys in GOLD_KEYS.items():
        checks = {
            "table_available",
            "expected_schema",
            "non_empty_table",
            "unique_" + "_".join(keys),
            *(f"not_null_{key}" for key in keys),
            *BUSINESS_RULES.get(table, {}),
        }
        rows.extend(row("gold", table, check) for check in sorted(checks))

    verify_reporting_audit(rows)
    # Soft warnings do not prevent reporting.
    verify_reporting_audit([*rows, row("silver", "silver_clients", "ratio", "WARN", "WARN")])
    with pytest.raises(RuntimeError, match="Missing successful Gold checks"):
        verify_reporting_audit(rows[:-1])
    with pytest.raises(RuntimeError, match="hard DQ checks"):
        verify_reporting_audit([*rows, row("gold", "gold_client_engagement", "bad", "FAIL")])
    with pytest.raises(RuntimeError, match="Missing DQ layers"):
        verify_reporting_audit(rows[1:])
