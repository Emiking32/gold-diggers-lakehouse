"""Tests for the Gold Data Quality gate."""

from datetime import date

import pytest

from dq import gold_gate
from dq.framework import DQGateFailedError
from dq.run_gate import run
from spark_jobs.gold.build_employee_churn_features import OUTPUT_SCHEMA


def test_gold_gate_pass_and_fail(spark, tmp_path, monkeypatch):
    """Verify that the Gold gate accepts valid and rejects invalid data."""

    table = "gold_employee_churn_features"
    root = str(tmp_path)

    # Isolate one Gold table for this test.
    monkeypatch.setattr(
        gold_gate,
        "GOLD_KEYS",
        {table: ("emp_id",)},
    )

    path = str(tmp_path / "gold" / table)

    # 1. Create a valid employee.
    valid = {
        "emp_id": "E1",
        "department": "IT",
        "seniority_level": "Junior",
        "compa_ratio": 1.0,
        "tenure_years": 2.0,
        "months_since_promotion": 6.0,
        "work_mode": "Hybrid",
        "distance_km": 10.0,
        "manager_id": "M1",
        "avg_daily_hours": 8.0,
        "weekend_work_count": 0,
        "enps_score": 8,
        **{f"q{i:02d}": 4 for i in range(2, 11)},
        "churned_within_quarter": None,
        "snapshot_date": date(2026, 1, 17),
        "label_as_of_date": date(2026, 1, 17),
    }

    spark.createDataFrame([valid], OUTPUT_SCHEMA).write.format("delta").mode("overwrite").save(path)

    # 2. Valid data must pass the gate.
    run(spark, root, "2026-01-17", "gold", "gold-valid")

    audit_path = str(tmp_path / "dq" / "dq_audit_results")

    audit = spark.read.format("delta").load(audit_path)

    passed = audit.filter("run_id = 'gold-valid'")

    assert passed.count() == 22
    assert passed.filter("status != 'PASS'").count() == 0

    # 3. Introduce deliberately invalid data.
    invalid = {
        **valid,
        "emp_id": None,
        "q02": 9,
        "churned_within_quarter": 2,
    }

    spark.createDataFrame(
        [valid, valid.copy(), invalid],
        OUTPUT_SCHEMA,
    ).write.format("delta").mode("overwrite").save(path)

    # 4. Invalid data must stop the pipeline.
    with pytest.raises(DQGateFailedError):
        run(spark, root, "2026-01-18", "gold", "gold-invalid")

    # 5. Failed checks must still be recorded in the audit table.
    audit = spark.read.format("delta").load(audit_path)

    failures = {
        row.check_name
        for row in audit.filter("run_id = 'gold-invalid' AND status = 'FAIL'").collect()
    }

    assert failures == {
        "not_null_emp_id",
        "unique_emp_id",
        "valid_q02",
        "valid_churn_label",
    }
