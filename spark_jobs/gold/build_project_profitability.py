"""Build the Gold project profitability mart."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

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
    """Refresh monthly project profitability from published Silver tables."""
    root = get_lakehouse_root(lakehouse_root)

    # 1. Read Silver Delta tables
    invoices = spark.read.format("delta").load(join_path(root, "silver", "silver_invoices"))
    timesheets = spark.read.format("delta").load(join_path(root, "silver", "silver_timesheets"))
    employees = spark.read.format("delta").load(join_path(root, "silver", "silver_employees_scd2"))
    projects = spark.read.format("delta").load(join_path(root, "silver", "silver_projects"))

    # 2. Aggregate invoice revenue by project and month
    revenue = (
        invoices.withColumn("year_month", F.date_format("issued_date", "yyyy-MM"))
        .groupBy("project_id", "year_month")
        .agg(
            F.sum(F.when(F.col("amount_eur") > 0, F.col("amount_eur")).otherwise(0.0)).alias(
                "invoiced_revenue_eur"
            ),
            F.sum(F.when(F.col("amount_eur") < 0, F.col("amount_eur")).otherwise(0.0)).alias(
                "credit_notes_eur"
            ),
        )
    )

    # 3. Match timesheets to historical employee hourly rates
    ts = timesheets.alias("ts")
    emp = employees.alias("emp")

    timesheets_with_rates = ts.join(
        emp,
        (
            (F.col("ts.emp_id") == F.col("emp.emp_id"))
            & (F.col("ts.work_date") >= F.col("emp.valid_from"))
            & (F.col("emp.valid_to").isNull() | (F.col("ts.work_date") < F.col("emp.valid_to")))
        ),
        "left",
    ).select(
        F.col("ts.project_id").alias("project_id"),
        F.col("ts.work_date").alias("work_date"),
        F.col("ts.hours").alias("hours"),
        F.col("emp.hourly_rate_eur").alias("hourly_rate_eur"),
    )

    # 4. Aggregate hours and labor costs
    labor = (
        timesheets_with_rates.withColumn("year_month", F.date_format("work_date", "yyyy-MM"))
        .groupBy("project_id", "year_month")
        .agg(
            F.sum("hours").alias("billable_hours"),
            F.sum(F.col("hours") * F.col("hourly_rate_eur")).alias("_calculated_labor_cost"),
            F.sum(F.when(F.col("hourly_rate_eur").isNull(), 1).otherwise(0)).alias(
                "_missing_rates"
            ),
        )
        .withColumn(
            "labor_cost_eur",
            F.when(
                F.col("_missing_rates") == 0,
                F.col("_calculated_labor_cost"),
            ).otherwise(F.lit(None).cast("double")),
        )
        .drop("_calculated_labor_cost", "_missing_rates")
    )

    # 5. Combine revenue, labor costs and project budgets
    result = revenue.join(
        labor,
        ["project_id", "year_month"],
        "full_outer",
    )

    # No timesheets means zero labor cost.
    # Missing hourly rates must not be treated as zero cost.
    result = result.withColumn(
        "labor_cost_eur",
        F.when(F.col("billable_hours").isNull(), 0.0).otherwise(F.col("labor_cost_eur")),
    )

    result = result.fillna(
        0.0,
        subset=[
            "invoiced_revenue_eur",
            "credit_notes_eur",
            "billable_hours",
        ],
    )

    result = result.join(
        projects.select("project_id", "budget_eur"),
        "project_id",
        "left",
    )

    # 6. Calculate business KPIs
    result = (
        result.withColumn(
            "net_revenue_eur",
            F.col("invoiced_revenue_eur") + F.col("credit_notes_eur"),
        )
        .withColumn(
            "gross_margin_eur",
            F.col("net_revenue_eur") - F.col("labor_cost_eur"),
        )
        .withColumn(
            "gross_margin_pct",
            F.when(
                F.col("net_revenue_eur") != 0,
                F.col("gross_margin_eur") / F.col("net_revenue_eur") * 100,
            ),
        )
        .withColumn(
            "budget_utilization_pct",
            F.when(
                F.col("budget_eur") > 0,
                F.col("labor_cost_eur") / F.col("budget_eur") * 100,
            ),
        )
    )

    # 7. Select final Gold columns
    result = result.select(
        "project_id",
        "year_month",
        "invoiced_revenue_eur",
        "credit_notes_eur",
        "net_revenue_eur",
        "billable_hours",
        "labor_cost_eur",
        "gross_margin_eur",
        "gross_margin_pct",
        "budget_eur",
        "budget_utilization_pct",
    )

    # 8. Write the Gold Delta table idempotently
    output_path = join_path(root, "gold", "gold_project_profitability")

    result.write.format("delta").mode("overwrite").save(output_path)

    print(f"gold_project_profitability completed for {batch_date}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_project_profitability.")
    parser.add_argument(
        "--batch-date",
        required=True,
        help="Logical batch date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--lakehouse-root",
        default=None,
        help="Override Lakehouse root path.",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Orchestrator run identifier.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-project-profitability")
    try:
        run(
            spark,
            args.batch_date,
            args.lakehouse_root,
            args.run_id,
        )
    finally:
        spark.stop()
