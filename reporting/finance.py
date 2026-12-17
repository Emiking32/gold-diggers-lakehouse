"""Finance and project profitability dashboard."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from reporting.db import read_delta_table

GREEN = "#059669"
RED = "#DC2626"
BLUE = "#2563EB"
ORANGE = "#D97706"


def eur(value):
    """Format exact monetary values."""
    return f"€{value:,.2f}" if pd.notna(value) else "N/A"


def compact_eur(value):
    """Format monetary KPIs without truncation."""
    if pd.isna(value):
        return "N/A"
    if abs(value) >= 1_000_000_000:
        return f"€{value / 1_000_000_000:,.2f}B"
    if abs(value) >= 1_000_000:
        return f"€{value / 1_000_000:,.2f}M"
    if abs(value) >= 10_000:
        return f"€{value / 1_000:,.2f}K"
    return eur(value)


def margin_chart(data, title):
    """Color projects according to the sign of their margin."""
    data = data.copy()
    data["Result"] = data["gross_margin_eur"].apply(
        lambda value: "Profit" if value > 0 else ("Loss" if value < 0 else "Break-even")
    )

    fig = px.bar(
        data,
        x="gross_margin_eur",
        y="project_id",
        color="Result",
        orientation="h",
        title=title,
        labels={
            "gross_margin_eur": "Gross margin (EUR)",
            "project_id": "Project",
        },
        color_discrete_map={
            "Profit": GREEN,
            "Loss": RED,
            "Break-even": "#94A3B8",
        },
        category_orders={
            "project_id": data["project_id"].tolist()[::-1],
        },
    )

    fig.update_layout(
        height=max(250, len(data) * 28 + 100),
        margin=dict(l=10, r=10, t=55, b=30),
    )

    st.plotly_chart(fig, use_container_width=True)


def render_finance_tab() -> None:
    st.header("Finance & Project Profitability")

    projects = read_delta_table("gold/gold_project_profitability")
    expenses = read_delta_table("gold/gold_department_finance")

    if projects is None or expenses is None:
        st.warning("Required Gold finance tables are missing.")
        return

    months = sorted(set(projects["year_month"].dropna()) | set(expenses["year_month"].dropna()))

    st.caption(
        "Figures reflect available processed data. Monthly totals may represent incomplete months."
    )

    left, right = st.columns(2)

    with left:
        selected_months = st.multiselect(
            "Reporting months",
            options=months,
            default=[],
            placeholder="All months",
            format_func=lambda month: pd.Timestamp(month).strftime("%B %Y"),
            key="finance_months",
        )

    if not selected_months:
        selected_months = months

    projects = projects[projects["year_month"].isin(selected_months)].copy()

    expenses = expenses[expenses["year_month"].isin(selected_months)].copy()

    with right:
        selected_projects = st.multiselect(
            "Select projects",
            options=sorted(projects["project_id"].dropna().unique()),
            default=[],
            placeholder="All projects",
            key="finance_projects",
        )

    if selected_projects:
        projects = projects[projects["project_id"].isin(selected_projects)].copy()

    st.caption(
        f"Projects in selection: "
        f"{projects['project_id'].nunique():,}. "
        "Departmental expenses are filtered separately."
    )

    # Financial KPIs
    net_revenue = projects["net_revenue_eur"].sum(min_count=1)
    credit_notes = projects["credit_notes_eur"].sum(min_count=1)
    labor_cost = projects["labor_cost_eur"].sum(min_count=1)
    gross_margin = projects["gross_margin_eur"].sum(min_count=1)

    margin_pct = (
        gross_margin / net_revenue * 100
        if pd.notna(net_revenue) and net_revenue != 0
        else float("nan")
    )

    c1, c2, c3, c4, c5 = st.columns(5)

    c1.metric(
        "Net revenue",
        compact_eur(net_revenue),
        help=eur(net_revenue),
    )
    c2.metric(
        "Credit notes",
        compact_eur(credit_notes),
        help=eur(credit_notes),
    )
    c3.metric(
        "Labor cost",
        compact_eur(labor_cost),
        help=eur(labor_cost),
    )
    c4.metric(
        "Gross margin",
        compact_eur(gross_margin),
        help=eur(gross_margin),
    )
    c5.metric(
        "Gross margin %",
        f"{margin_pct:.1f}%" if pd.notna(margin_pct) else "N/A",
    )

    st.divider()

    if not projects.empty:
        # Monthly financial overview
        st.subheader("Monthly revenue and costs")

        monthly = (
            projects.groupby("year_month", as_index=False)[
                [
                    "net_revenue_eur",
                    "credit_notes_eur",
                    "labor_cost_eur",
                    "gross_margin_eur",
                ]
            ]
            .sum()
            .sort_values("year_month")
        )

        monthly_long = monthly.melt(
            id_vars="year_month",
            var_name="metric",
            value_name="amount_eur",
        )

        monthly_long["metric"] = monthly_long["metric"].map(
            {
                "net_revenue_eur": "Net revenue",
                "credit_notes_eur": "Credit notes",
                "labor_cost_eur": "Labor cost",
                "gross_margin_eur": "Gross margin",
            }
        )

        monthly_long["Month"] = pd.to_datetime(monthly_long["year_month"]).dt.strftime("%B %Y")

        fig = px.bar(
            monthly_long,
            x="Month",
            y="amount_eur",
            color="metric",
            barmode="group",
            labels={
                "amount_eur": "Amount (EUR)",
                "metric": "Metric",
            },
            color_discrete_map={
                "Net revenue": BLUE,
                "Credit notes": RED,
                "Labor cost": "#94A3B8",
                "Gross margin": GREEN,
            },
        )

        fig.update_xaxes(type="category")
        fig.update_layout(height=340)
        st.plotly_chart(fig, use_container_width=True)

        # Project-level summary
        summary = projects.groupby("project_id", as_index=False).agg(
            net_revenue_eur=("net_revenue_eur", "sum"),
            credit_notes_eur=("credit_notes_eur", "sum"),
            labor_cost_eur=("labor_cost_eur", "sum"),
            gross_margin_eur=("gross_margin_eur", "sum"),
            billable_hours=("billable_hours", "sum"),
            budget_eur=("budget_eur", "first"),
            budget_versions=("budget_eur", "nunique"),
        )

        inconsistent = summary["budget_versions"] > 1

        if inconsistent.any():
            st.warning("Some projects have inconsistent budget values.")
            summary.loc[inconsistent, "budget_eur"] = float("nan")

        summary["gross_margin_pct"] = (
            100
            * summary["gross_margin_eur"]
            / summary["net_revenue_eur"].where(summary["net_revenue_eur"] != 0)
        )

        summary["budget_utilization_pct"] = (
            100 * summary["labor_cost_eur"] / summary["budget_eur"].where(summary["budget_eur"] > 0)
        )

        summary = summary.drop(columns="budget_versions")

        # Project ranking
        st.subheader("Project profitability ranking")

        if len(summary) <= 20:
            margin_chart(
                summary.sort_values("gross_margin_eur"),
                "Selected project comparison",
            )
        else:
            left, right = st.columns(2)

            with left:
                margin_chart(
                    summary.nlargest(10, "gross_margin_eur").sort_values("gross_margin_eur"),
                    "Top 10 projects by gross margin",
                )

            with right:
                margin_chart(
                    summary.nsmallest(10, "gross_margin_eur").sort_values(
                        "gross_margin_eur", ascending=False
                    ),
                    "Bottom 10 projects by gross margin",
                )

        # Budget utilization
        st.subheader("Project budget utilization")

        st.caption("Labor cost in the selected months divided by the total project budget.")

        budget = summary.dropna(subset=["budget_utilization_pct"]).nlargest(
            15, "budget_utilization_pct"
        )

        budget = budget.sort_values("budget_utilization_pct")

        budget["Budget status"] = budget["budget_utilization_pct"].apply(
            lambda value: "Over budget" if value > 100 else "Within budget"
        )

        if budget.empty:
            st.info("No valid project budgets available.")
        else:
            fig = px.bar(
                budget,
                x="budget_utilization_pct",
                y="project_id",
                orientation="h",
                color="Budget status",
                text="budget_utilization_pct",
                labels={
                    "budget_utilization_pct": "Budget utilization (%)",
                    "project_id": "Project",
                },
                color_discrete_map={
                    "Within budget": ORANGE,
                    "Over budget": RED,
                },
                category_orders={
                    "project_id": budget["project_id"].tolist(),
                },
            )

            fig.update_traces(
                texttemplate="%{text:.2f}%",
                textposition="outside",
                cliponaxis=False,
            )

            fig.add_vline(
                x=100,
                line_dash="dash",
                annotation_text="Budget limit",
            )

            fig.update_xaxes(
                range=[
                    0,
                    max(
                        110,
                        budget["budget_utilization_pct"].max() * 1.15,
                    ),
                ]
            )

            fig.update_layout(height=max(250, len(budget) * 25 + 100))

            st.plotly_chart(fig, use_container_width=True)

        # Detailed project summary
        st.subheader("Project financial details")

        display_summary = summary.rename(
            columns={
                "project_id": "Project",
                "net_revenue_eur": "Net revenue (€)",
                "credit_notes_eur": "Credit notes (€)",
                "labor_cost_eur": "Labor cost (€)",
                "gross_margin_eur": "Gross margin (€)",
                "billable_hours": "Billable hours",
                "budget_eur": "Budget (€)",
                "gross_margin_pct": "Margin (%)",
                "budget_utilization_pct": "Budget used (%)",
            }
        )

        st.dataframe(
            display_summary.sort_values("Gross margin (€)", ascending=False).round(2),
            use_container_width=True,
            hide_index=True,
        )

        st.download_button(
            "Download displayed table (CSV)",
            data=summary.to_csv(index=False),
            file_name="project_financial_summary.csv",
            mime="text/csv",
        )
    else:
        st.info("No project data for the selected months.")

    st.divider()

    # Department expenses
    st.subheader("Departmental expense breakdown")

    actual_expenses = expenses[expenses["category"] != "NO_EXPENSE"].copy()

    departments = sorted(actual_expenses["department"].dropna().unique())

    selected_departments = st.multiselect(
        "Departments",
        options=departments,
        default=[],
        placeholder="All departments",
        key="finance_departments",
    )

    if selected_departments:
        actual_expenses = actual_expenses[actual_expenses["department"].isin(selected_departments)]

    breakdown = actual_expenses.groupby(
        ["department", "category"],
        as_index=False,
    ).agg(
        total_expense_eur=("total_expense_eur", "sum"),
        expense_count=("expense_count", "sum"),
    )

    if breakdown.empty:
        st.info("No expenses for the selected departments.")
        return

    c1, c2 = st.columns(2)

    total_expenses = breakdown["total_expense_eur"].sum()

    c1.metric(
        "Total departmental expenses",
        compact_eur(total_expenses),
        help=eur(total_expenses),
    )
    c2.metric(
        "Expense records",
        f"{breakdown['expense_count'].sum():,.0f}",
    )

    fig = px.bar(
        breakdown,
        x="department",
        y="total_expense_eur",
        color="category",
        barmode="relative",
        labels={
            "department": "Department",
            "total_expense_eur": "Expenses (EUR)",
            "category": "Expense category",
        },
    )

    fig.update_layout(height=380)
    st.plotly_chart(fig, use_container_width=True)

    st.dataframe(
        breakdown.rename(
            columns={
                "department": "Department",
                "category": "Expense category",
                "total_expense_eur": "Total expenses (€)",
                "expense_count": "Expense records",
            }
        ).round(2),
        use_container_width=True,
        hide_index=True,
    )
    st.download_button(
        "Download displayed table (CSV)",
        data=breakdown.to_csv(index=False),
        file_name="departmental_expenses.csv",
        mime="text/csv",
        key="download_department_expenses",
    )
