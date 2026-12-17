"""Reporting application for the CorpTech Enterprise Lakehouse."""

from __future__ import annotations

import pandas as pd
import streamlit as st

from reporting.crm import render_crm_tab
from reporting.db import (
    get_lakehouse_root,
    get_table_row_count,
    table_exists,
)
from reporting.dq_health import render_dq_health_tab
from reporting.finance import render_finance_tab
from reporting.hr import render_hr_tab

EXPECTED_TABLES = [
    (
        "Gold",
        "gold/gold_project_profitability",
        "Project profitability, revenue, labor costs and margins",
    ),
    (
        "Gold",
        "gold/gold_department_finance",
        "Departmental expenses, headcount and utilization",
    ),
    (
        "Gold",
        "gold/gold_client_engagement",
        "Client activity, API performance and support tickets",
    ),
    (
        "Gold",
        "gold/gold_hr_enps_analytics",
        "Employee satisfaction, eNPS and attrition",
    ),
    (
        "Gold",
        "gold/gold_employee_churn_features",
        "Point-in-time employee churn features",
    ),
    (
        "Gold",
        "gold/gold_hr_survey_comments",
        "Written employee survey feedback",
    ),
    (
        "DQ Audit",
        "dq/dq_audit_results",
        "Latest data quality checks per batch",
    ),
    (
        "DQ Audit",
        "dq/dq_audit_results_history",
        "Data quality results by execution ID",
    ),
]


def render_overview_tab() -> None:
    """Display the reporting overview and table availability."""

    st.subheader("Lakehouse Overview")

    rows = []

    for layer, relative_path, description in EXPECTED_TABLES:
        exists = table_exists(relative_path)
        row_count = get_table_row_count(relative_path) if exists else None

        rows.append(
            {
                "Layer": layer,
                "Table": relative_path.split("/")[-1],
                "Status": "Ready" if exists else "Missing",
                "Row count": row_count,
                "Purpose": description,
            }
        )

    overview = pd.DataFrame(rows)

    ready_count = int((overview["Status"] == "Ready").sum())
    gold_count = int(((overview["Layer"] == "Gold") & (overview["Status"] == "Ready")).sum())

    col1, col2, col3, col4 = st.columns(4)

    col1.metric("Reporting dashboards", 4)
    col2.metric("Gold tables available", f"{gold_count}/6")
    col3.metric("Tables available", f"{ready_count}/{len(EXPECTED_TABLES)}")
    col4.metric("Missing tables", len(EXPECTED_TABLES) - ready_count)

    st.divider()

    st.subheader("Reporting dashboards")

    left, right = st.columns(2)

    with left:
        st.markdown("**Finance & Project Profitability**")
        st.write(
            "Revenue, credit notes, labor costs, project margins, "
            "budget utilization and departmental expenses."
        )

        st.markdown("**HR, Attrition & eNPS**")
        st.write("Employee satisfaction, survey results, attrition and written employee feedback.")

    with right:
        st.markdown("**CRM Client Engagement**")
        st.write(
            "Client activity, event distribution, API performance, "
            "support tickets and pipeline ARR changes."
        )

        st.markdown("**Pipeline & Data Quality Health**")
        st.write("Daily ingestion, quarantined records, quality checks and DQ run history.")

    st.divider()

    st.subheader("Lakehouse Table Availability")

    st.dataframe(
        overview,
        use_container_width=True,
        hide_index=True,
        column_config={
            "Row count": st.column_config.NumberColumn(
                "Row count",
                format="%d",
            ),
        },
    )


def main() -> None:
    st.set_page_config(
        page_title="CorpTech Lakehouse Analytics",
        page_icon=":bar_chart:",
        layout="wide",
    )

    st.title("CorpTech Consulting — Enterprise Lakehouse")

    st.caption("Enterprise analytics and data quality monitoring")

    with st.sidebar:
        st.header("Lakehouse Status")

        if st.button("Refresh data"):
            st.rerun()

        st.divider()

        for _, relative_path, _ in EXPECTED_TABLES:
            exists = table_exists(relative_path)
            table_name = relative_path.split("/")[-1]

            if exists:
                st.markdown(f":green[●] {table_name}")
            else:
                st.markdown(f":red[●] {table_name}")

        st.divider()

        with st.expander("Data source"):
            st.code(str(get_lakehouse_root()), language="text")

        st.caption("Powered by Streamlit, DuckDB and Delta Lake")

    tab_home, tab_finance, tab_hr, tab_crm, tab_dq = st.tabs(
        [
            "Home / Overview",
            "1. Finance & Profitability",
            "2. HR, Attrition & eNPS",
            "3. CRM Engagement",
            "4. Pipeline & DQ Health",
        ]
    )

    with tab_home:
        render_overview_tab()

    with tab_finance:
        render_finance_tab()

    with tab_hr:
        render_hr_tab()

    with tab_crm:
        render_crm_tab()

    with tab_dq:
        render_dq_health_tab()


if __name__ == "__main__":
    main()
