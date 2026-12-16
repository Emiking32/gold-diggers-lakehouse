"""Tests for DQ audit history and idempotency."""

from dq.checks import result
from dq.framework import write_audit_results


def test_audit_preserves_run_history(spark, tmp_path):
    """Preserve distinct runs without duplicating repeated runs."""

    path = str(tmp_path / "dq" / "dq_audit_results")

    scope = {
        "batch_date": "2026-01-17",
        "layer": "gold",
        "table_name": "gold_employee_churn_features",
    }

    first = result(
        "unique_emp_id",
        1,
        1200,
        run_id="run_001",
        **scope,
    )

    second = result(
        "unique_emp_id",
        0,
        1200,
        run_id="run_002",
        **scope,
    )

    # Store a failed run and a successful run.
    write_audit_results(spark, [first], path)
    write_audit_results(spark, [second], path)

    audit = spark.read.format("delta").load(path)

    assert audit.count() == 2

    statuses = {row.run_id: row.status for row in audit.collect()}

    assert statuses == {
        "run_001": "FAIL",
        "run_002": "PASS",
    }

    # Repeating the same run must not create duplicates.
    write_audit_results(spark, [second], path)

    audit = spark.read.format("delta").load(path)

    assert audit.count() == 2

    # A corrected result for the same run updates that run.
    corrected = result(
        "unique_emp_id",
        0,
        1200,
        run_id="run_001",
        **scope,
    )

    write_audit_results(spark, [corrected], path)

    audit = spark.read.format("delta").load(path)

    assert audit.count() == 2
    assert audit.filter("status = 'PASS'").count() == 2
