"""Data Quality checks for Gold analytics and ML feature tables."""

from __future__ import annotations

from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from dq.checks import check_unique_key, result
from dq.framework import check_not_null
from spark_jobs.common.spark_session import join_path

GOLD_KEYS = {
    "gold_project_profitability": (
        "project_id",
        "year_month",
    ),
    "gold_department_finance": (
        "department",
        "category",
        "year_month",
    ),
    "gold_client_engagement": (
        "client_id",
        "client_tier",
        "event_type",
        "event_date",
    ),
    "gold_hr_enps_analytics": (
        "department",
        "seniority_level",
        "work_mode",
        "survey_wave",
    ),
    "gold_employee_churn_features": ("emp_id",),
    "gold_hr_survey_comments": ("comment_id",),
}

QUESTIONS = [f"q{i:02d}" for i in range(2, 11)]

GOLD_TYPES = {
    "gold_project_profitability": {
        "project_id": "string",
        "year_month": "string",
        "invoiced_revenue_eur": "double",
        "credit_notes_eur": "double",
        "net_revenue_eur": "double",
        "billable_hours": "double",
        "labor_cost_eur": "double",
        "gross_margin_eur": "double",
        "gross_margin_pct": "double",
        "budget_eur": "double",
        "budget_utilization_pct": "double",
    },
    "gold_department_finance": {
        "department": "string",
        "category": "string",
        "year_month": "string",
        "total_expense_eur": "double",
        "expense_count": "bigint",
        "headcount": "bigint",
        "billable_hours": "double",
        "available_hours": "bigint",
        "billable_utilization_pct": "double",
    },
    "gold_client_engagement": {
        "client_id": "string",
        "client_tier": "string",
        "event_type": "string",
        "event_date": "date",
        "event_count": "bigint",
        "avg_api_latency_ms": "double",
        "api_latency_count": "bigint",
        "critical_ticket_count": "bigint",
        "pipeline_arr_delta_eur": "double",
    },
    "gold_hr_enps_analytics": {
        "department": "string",
        "seniority_level": "string",
        "work_mode": "string",
        "survey_wave": "int",
        "respondent_count": "bigint",
        "promoter_count": "bigint",
        "passive_count": "bigint",
        "detractor_count": "bigint",
        "enps_score": "decimal(38,14)",
        **{f"avg_{q}": "double" for q in QUESTIONS},
        **{f"{q}_count": "bigint" for q in QUESTIONS},
        "baseline_headcount": "bigint",
        "voluntary_departure_count": "bigint",
        "involuntary_departure_count": "bigint",
        "voluntary_attrition_rate": "decimal(38,14)",
        "involuntary_attrition_rate": "decimal(38,14)",
    },
    "gold_employee_churn_features": {
        "emp_id": "string",
        "department": "string",
        "seniority_level": "string",
        "compa_ratio": "double",
        "tenure_years": "double",
        "months_since_promotion": "double",
        "work_mode": "string",
        "distance_km": "double",
        "manager_id": "string",
        "avg_daily_hours": "double",
        "weekend_work_count": "bigint",
        "enps_score": "int",
        **{q: "int" for q in QUESTIONS},
        "churned_within_quarter": "int",
        "snapshot_date": "date",
        "label_as_of_date": "date",
    },
    "gold_hr_survey_comments": {
        "comment_id": "string",
        "survey_wave": "int",
        "department": "string",
        "seniority_level": "string",
        "work_mode": "string",
        "question_id": "string",
        "comment_text": "string",
    },
}

# Additional business validation rules.
# Each expression identifies invalid rows.
BUSINESS_RULES = {
    "gold_project_profitability": {
        "net_revenue_consistency": (
            "ABS(net_revenue_eur - (invoiced_revenue_eur + credit_notes_eur)) > 0.01"
        ),
        "gross_margin_consistency": (
            "ABS(gross_margin_eur - (net_revenue_eur - labor_cost_eur)) > 0.01"
        ),
        "non_negative_labor_cost": "labor_cost_eur < 0",
        "non_positive_credit_notes": "credit_notes_eur > 0",
        "non_negative_billable_hours": "billable_hours < 0",
    },
    "gold_department_finance": {
        "non_negative_expense_count": "expense_count < 0",
        "non_negative_headcount": "headcount < 0",
        "non_negative_billable_hours": "billable_hours < 0",
        "non_negative_available_hours": "available_hours < 0",
    },
    "gold_client_engagement": {
        "positive_event_count": "event_count <= 0",
        "valid_critical_ticket_count": (
            "critical_ticket_count < 0 OR critical_ticket_count > event_count"
        ),
        "valid_api_latency_count": ("api_latency_count < 0 OR api_latency_count > event_count"),
        "non_negative_api_latency": "avg_api_latency_ms < 0",
    },
    "gold_hr_enps_analytics": {
        "valid_enps_range": "enps_score NOT BETWEEN -100 AND 100",
        "respondent_count_consistency": (
            "respondent_count != promoter_count + passive_count + detractor_count"
        ),
        "valid_voluntary_attrition_rate": ("voluntary_attrition_rate NOT BETWEEN 0 AND 100"),
        "valid_involuntary_attrition_rate": ("involuntary_attrition_rate NOT BETWEEN 0 AND 100"),
        **{f"valid_avg_{q}": f"avg_{q} NOT BETWEEN 1 AND 5" for q in QUESTIONS},
    },
    "gold_employee_churn_features": {
        "positive_compa_ratio": "compa_ratio <= 0",
        "non_negative_tenure": "tenure_years < 0",
        "non_negative_promotion_months": ("months_since_promotion < 0"),
        "non_negative_weekend_work": "weekend_work_count < 0",
        "valid_enps_range": "enps_score NOT BETWEEN 0 AND 10",
        "valid_churn_label": "churned_within_quarter NOT IN (0, 1)",
        "valid_snapshot_date": ("snapshot_date IS NULL OR snapshot_date != DATE '2026-01-17'"),
        "valid_label_date": ("label_as_of_date IS NULL OR label_as_of_date < snapshot_date"),
        **{f"valid_{q}": f"{q} NOT BETWEEN 1 AND 5" for q in QUESTIONS},
    },
    "gold_hr_survey_comments": {
        "non_empty_comment": ("comment_text IS NULL OR LENGTH(TRIM(comment_text)) = 0"),
        "valid_survey_wave": ("survey_wave IS NULL OR survey_wave <= 0"),
        "valid_question_id": (
            "question_id IS NULL OR "
            "NOT (question_id RLIKE '^Q(0[1-9]|10)$' "
            "OR question_id = 'OVERALL')"
        ),
        "valid_employee_dimensions": (
            "department IS NULL OR seniority_level IS NULL OR work_mode IS NULL"
        ),
    },
}


def run_gold_checks(spark, root, day, run_id):
    """Validate all mandatory Gold tables."""

    parsed = date.fromisoformat(day)
    results = []

    for table, keys in GOLD_KEYS.items():
        scope = {
            "run_id": run_id,
            "batch_date": day,
            "layer": "gold",
            "table_name": table,
        }

        path = join_path(root, "gold", table)

        # 1. Check table availability.
        exists = DeltaTable.isDeltaTable(spark, path)

        results.append(result("table_available", int(not exists), 1, **scope))

        if not exists:
            continue

        data = spark.read.format("delta").load(path)

        # 2. Validate required columns and data types.
        expected = GOLD_TYPES[table]
        actual = dict(data.dtypes)

        mismatches = sum(actual.get(name) != kind for name, kind in expected.items())

        results.append(
            result(
                "expected_schema",
                mismatches,
                len(expected),
                **scope,
            )
        )

        if mismatches:
            continue

        # 3. Check that the table contains data when expected.
        total = data.count()

        empty_allowed = (
            table
            in (
                "gold_hr_enps_analytics",
                "gold_hr_survey_comments",
            )
            and parsed < date(2026, 1, 9)
        ) or (table == "gold_employee_churn_features" and parsed < date(2026, 1, 17))

        results.append(
            result(
                "non_empty_table",
                int(total == 0 and not empty_allowed),
                total,
                **scope,
            )
        )

        # 4. Primary keys must not contain NULL values.
        for key in keys:
            results.append(check_not_null(data, key, **scope))

        # 5. Primary keys must be unique.
        results.append(check_unique_key(data, keys, **scope))

        # 6. Evaluate business rules in a single aggregation.
        rules = BUSINESS_RULES.get(table, {})

        if rules:
            counts = data.agg(
                *[
                    F.count(F.when(F.expr(condition), 1)).alias(name)
                    for name, condition in rules.items()
                ]
            ).first()

            for name in rules:
                results.append(
                    result(
                        name,
                        counts[name],
                        total,
                        **scope,
                    )
                )

    return results
