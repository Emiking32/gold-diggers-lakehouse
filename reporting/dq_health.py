"""Pipeline and data quality monitoring dashboard."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from reporting.db import read_delta_table

BLUE = "#2563EB"
GREEN = "#059669"
RED = "#DC2626"
ORANGE = "#D97706"

STATUS_COLORS = {
    "PASS": GREEN,
    "WARN": ORANGE,
    "FAIL": RED,
    "UNKNOWN": "#94A3B8",
}


def download_table(data, filename, key):
    """Export the displayed table to CSV."""
    st.download_button(
        label="Download displayed table (CSV)",
        data=data.to_csv(index=False).encode("utf-8-sig"),
        file_name=filename,
        mime="text/csv",
        key=key,
    )


def status_style(value):
    """Apply consistent colors to DQ statuses."""

    styles = {
        "PASS": ("background-color: #DCFCE7; color: #166534; font-weight: bold;"),
        "WARN": ("background-color: #FEF3C7; color: #92400E; font-weight: bold;"),
        "FAIL": ("background-color: #FEE2E2; color: #991B1B; font-weight: bold;"),
    }

    return styles.get(str(value), "")


def format_date_axis(fig, dates):
    """Display compact dates while preserving chronological order."""

    dates = sorted({str(value) for value in dates})

    if not dates:
        return

    years = {pd.Timestamp(value).year for value in dates}

    date_format = "%b %d" if len(years) == 1 else "%b %d, %Y"

    step = max(1, (len(dates) + 19) // 20)
    tick_dates = dates[::step]

    if dates[-1] not in tick_dates:
        tick_dates.append(dates[-1])

    fig.update_xaxes(
        type="category",
        categoryorder="array",
        categoryarray=dates,
        tickmode="array",
        tickvals=tick_dates,
        ticktext=[pd.Timestamp(value).strftime(date_format) for value in tick_dates],
        tickangle=-30,
    )


def render_daily_volume(data):
    """Display recorded ingestion and quarantine volumes."""

    st.subheader(
        "Daily ingestion and quarantine",
        help=(
            "Latest recorded volume checks per batch and table. "
            "Repeated checks are not added together. "
            "Only tables with available volume metrics are included."
        ),
    )

    latest = data.sort_values("checked_at").drop_duplicates(
        subset=[
            "batch_date",
            "layer",
            "table_name",
            "check_name",
        ],
        keep="last",
    )

    bronze = latest[(latest["layer"] == "bronze") & (latest["check_name"] == "non_empty_partition")]

    quarantine = latest[
        (latest["layer"] == "silver")
        & latest["check_name"].isin(
            [
                "quarantine_ratio",
                "employee_quarantine_ratio",
            ]
        )
    ]

    quarantine = quarantine.sort_values("checked_at").drop_duplicates(
        subset=["batch_date", "table_name"],
        keep="last",
    )

    ingested = bronze.groupby("batch_date").agg(
        bronze_rows=("total_count", "sum"),
        bronze_tables=("table_name", "nunique"),
    )

    quarantined = quarantine.groupby("batch_date").agg(
        quarantined_rows=("failed_count", "sum"),
        silver_tables=("table_name", "nunique"),
    )

    daily = ingested.join(quarantined, how="outer").reset_index().sort_values("batch_date")

    if daily.empty:
        st.info("No ingestion or quarantine counts available.")
        return

    daily["batch_date"] = daily["batch_date"].astype(str)

    chart_data = daily.melt(
        id_vars="batch_date",
        value_vars=[
            "bronze_rows",
            "quarantined_rows",
        ],
        var_name="metric",
        value_name="rows",
    ).dropna(subset=["rows"])

    chart_data["metric"] = chart_data["metric"].map(
        {
            "bronze_rows": "Recorded Bronze rows",
            "quarantined_rows": "Recorded quarantined rows",
        }
    )

    fig = px.bar(
        chart_data,
        x="batch_date",
        y="rows",
        color="metric",
        barmode="group",
        text="rows",
        labels={
            "batch_date": "Batch date",
            "rows": "Records",
            "metric": "Metric",
        },
        color_discrete_map={
            "Recorded Bronze rows": BLUE,
            "Recorded quarantined rows": RED,
        },
    )

    format_date_axis(fig, daily["batch_date"])

    fig.update_layout(
        height=380,
        legend_title_text="",
    )

    fig.update_traces(
        texttemplate="%{text:,.0f}",
        textposition="auto",
    )

    st.plotly_chart(
        fig,
        use_container_width=True,
        key="dq_daily_volume",
    )

    if daily[["bronze_rows", "quarantined_rows"]].isna().any().any():
        st.caption("Missing values indicate unavailable audit counts.")

    display = daily.rename(
        columns={
            "batch_date": "Batch date",
            "bronze_rows": "Recorded Bronze rows",
            "quarantined_rows": "Recorded quarantined rows",
            "bronze_tables": "Bronze tables counted",
            "silver_tables": "Silver tables counted",
        }
    )

    display = display[
        [
            "Batch date",
            "Recorded Bronze rows",
            "Bronze tables counted",
            "Recorded quarantined rows",
            "Silver tables counted",
        ]
    ]

    st.dataframe(
        display,
        use_container_width=True,
        hide_index=True,
    )

    download_table(
        display,
        "daily_pipeline_volume.csv",
        "dq_download_volume",
    )


def render_check_distribution(data):
    """Display PASS, WARN and FAIL check distribution."""

    st.subheader("Data quality check distribution")

    counts = (
        data["status"]
        .value_counts()
        .reindex(
            ["PASS", "WARN", "FAIL"],
            fill_value=0,
        )
        .rename_axis("Status")
        .reset_index(name="Checks")
    )

    counts = counts[counts["Checks"] > 0]

    left, right = st.columns(2)

    with left:
        st.markdown("**Overall check results**")

        fig = px.pie(
            counts,
            names="Status",
            values="Checks",
            color="Status",
            hole=0.55,
            color_discrete_map=STATUS_COLORS,
        )

        fig.update_traces(
            textinfo="percent+label",
            textposition="inside",
        )

        fig.update_layout(height=350)

        st.plotly_chart(
            fig,
            use_container_width=True,
            key="dq_status_distribution",
        )

    with right:
        st.markdown("**Check results by layer**")

        by_layer = (
            data.groupby(
                ["layer", "status"],
                as_index=False,
            )
            .size()
            .rename(columns={"size": "checks"})
        )

        by_layer["layer"] = by_layer["layer"].str.capitalize()

        fig = px.bar(
            by_layer,
            x="layer",
            y="checks",
            color="status",
            barmode="stack",
            text="checks",
            labels={
                "layer": "Layer",
                "checks": "Checks",
                "status": "Status",
            },
            color_discrete_map=STATUS_COLORS,
            category_orders={
                "layer": [
                    "Bronze",
                    "Silver",
                    "Gold",
                ],
                "status": [
                    "PASS",
                    "WARN",
                    "FAIL",
                ],
            },
        )

        fig.update_layout(
            height=350,
            legend_title_text="",
        )

        fig.update_yaxes(
            rangemode="tozero",
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
            key="dq_layer_distribution",
        )


def render_failures(data):
    """Display warnings and failures by table and rule."""

    st.subheader(
        "Data quality issues",
        help=(
            "Counts of recorded DQ warnings and failed checks, "
            "not counts of individual invalid records."
        ),
    )

    issues = data[data["status"].isin(["WARN", "FAIL"])].copy()

    if issues.empty:
        st.success("No warnings or failed checks in the selected results.")
        return

    issues["table_label"] = issues["layer"].str.capitalize() + " / " + issues["table_name"]

    by_table = (
        issues.groupby(
            ["table_label", "status"],
            as_index=False,
        )
        .size()
        .rename(columns={"size": "checks"})
    )

    by_rule = (
        issues.groupby(
            ["check_name", "status"],
            as_index=False,
        )
        .size()
        .rename(columns={"size": "checks"})
    )

    left, right = st.columns(2)

    with left:
        st.markdown("**Warnings and failures by table**")

        fig = px.bar(
            by_table,
            x="checks",
            y="table_label",
            color="status",
            orientation="h",
            barmode="stack",
            text="checks",
            labels={
                "checks": "Checks",
                "table_label": "Table",
                "status": "Status",
            },
            color_discrete_map=STATUS_COLORS,
        )

        fig.update_yaxes(
            categoryorder="total ascending",
        )

        fig.update_layout(
            height=400,
            legend_title_text="",
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
            key="dq_issues_table",
        )

    with right:
        st.markdown("**Warnings and failures by rule**")

        fig = px.bar(
            by_rule,
            x="checks",
            y="check_name",
            color="status",
            orientation="h",
            barmode="stack",
            text="checks",
            labels={
                "checks": "Checks",
                "check_name": "DQ rule",
                "status": "Status",
            },
            color_discrete_map=STATUS_COLORS,
        )

        fig.update_yaxes(
            categoryorder="total ascending",
        )

        fig.update_layout(
            height=400,
            legend_title_text="",
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
            key="dq_issues_rule",
        )


def render_run_history(data):
    """Display recorded DQ results for each pipeline run."""

    st.subheader(
        "DQ run history",
        help=(
            "Based on recorded DQ checks, not Airflow task status. "
            "Includes all recorded runs in the selected period. "
            "FAIL takes priority over WARN, and WARN over PASS."
        ),
    )

    prepared = data.assign(
        passed=data["status"].eq("PASS").astype(int),
        warnings=data["status"].eq("WARN").astype(int),
        failed=data["status"].eq("FAIL").astype(int),
    )

    runs = prepared.groupby(
        ["batch_date", "run_id"],
        as_index=False,
        dropna=False,
    ).agg(
        total_checks=("status", "size"),
        passed=("passed", "sum"),
        warnings=("warnings", "sum"),
        failed=("failed", "sum"),
        last_checked=("checked_at", "max"),
    )

    runs["run_status"] = "UNKNOWN"

    runs.loc[
        runs["passed"] == runs["total_checks"],
        "run_status",
    ] = "PASS"

    runs.loc[
        runs["warnings"] > 0,
        "run_status",
    ] = "WARN"

    runs.loc[
        runs["failed"] > 0,
        "run_status",
    ] = "FAIL"

    counts = (
        runs.groupby(
            ["batch_date", "run_status"],
            as_index=False,
        )
        .size()
        .rename(columns={"size": "runs"})
        .sort_values("batch_date")
    )

    counts["batch_date"] = counts["batch_date"].astype(str)

    fig = px.bar(
        counts,
        x="batch_date",
        y="runs",
        color="run_status",
        barmode="stack",
        text="runs",
        labels={
            "batch_date": "Batch date",
            "runs": "Recorded DQ runs",
            "run_status": "DQ status",
        },
        color_discrete_map=STATUS_COLORS,
        category_orders={
            "run_status": [
                "PASS",
                "WARN",
                "FAIL",
                "UNKNOWN",
            ],
        },
    )

    format_date_axis(fig, counts["batch_date"])

    fig.update_layout(
        height=350,
        legend_title_text="",
    )

    fig.update_yaxes(
        rangemode="tozero",
        dtick=1,
    )

    st.plotly_chart(
        fig,
        use_container_width=True,
        key="dq_run_history_chart",
    )

    runs = runs.sort_values(
        ["batch_date", "last_checked"],
        ascending=False,
    )

    runs["last_checked"] = runs["last_checked"].dt.strftime("%Y-%m-%d %H:%M:%S")

    display = runs.rename(
        columns={
            "batch_date": "Batch date",
            "run_id": "Run ID",
            "total_checks": "Total checks",
            "passed": "Passed",
            "warnings": "Warnings",
            "failed": "Failed",
            "last_checked": "Last checked (UTC)",
            "run_status": "DQ status",
        }
    )

    styled = display.style.map(
        status_style,
        subset=["DQ status"],
    )

    st.dataframe(
        styled,
        use_container_width=True,
        hide_index=True,
    )

    download_table(
        display,
        "dq_run_history.csv",
        "dq_download_runs",
    )


def render_dq_health_tab():
    """Render the pipeline and data quality dashboard."""

    st.header("Pipeline & Data Quality Health")

    data = read_delta_table("dq/dq_audit_results")

    if data is None or data.empty:
        st.info("No data quality audit results available yet.")
        return

    data = data.copy()

    data["batch_date"] = pd.to_datetime(
        data["batch_date"],
        errors="coerce",
    ).dt.date

    data["checked_at"] = pd.to_datetime(
        data["checked_at"],
        errors="coerce",
        utc=True,
    )

    data = data.dropna(subset=["batch_date"])

    if data.empty:
        st.warning("No valid audit batch dates available.")
        return

    data["status"] = data["status"].str.upper()
    data["layer"] = data["layer"].str.lower()

    min_date = data["batch_date"].min()
    max_date = data["batch_date"].max()

    selected_dates = st.date_input(
        "Reporting period",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
        help="Applies to all sections of the dashboard.",
        key="dq_dates",
    )

    if not isinstance(selected_dates, (tuple, list)):
        selected_dates = (
            selected_dates,
            selected_dates,
        )

    if len(selected_dates) != 2:
        st.info("Select the start and end dates.")
        return

    start_date, end_date = selected_dates

    period_data = data[(data["batch_date"] >= start_date) & (data["batch_date"] <= end_date)].copy()

    if period_data.empty:
        st.info("No audit results in the selected period.")
        return

    # --------------------------------------------------
    # Filters
    # --------------------------------------------------

    c1, c2, c3 = st.columns(3)

    filter_help = (
        "Applies to check KPIs, check distribution, "
        "data quality issues and detailed results. "
        "Daily volumes and run history use the reporting period only."
    )

    with c1:
        selected_layers = st.multiselect(
            "Layers",
            options=sorted(period_data["layer"].dropna().unique()),
            placeholder="All layers",
            format_func=str.capitalize,
            help=filter_help,
            key="dq_layers",
        )

    filtered = period_data.copy()

    if selected_layers:
        filtered = filtered[filtered["layer"].isin(selected_layers)]

    with c2:
        selected_tables = st.multiselect(
            "Tables",
            options=sorted(filtered["table_name"].dropna().unique()),
            placeholder="All tables",
            key="dq_tables",
        )

    if selected_tables:
        filtered = filtered[filtered["table_name"].isin(selected_tables)]

    with c3:
        selected_statuses = st.multiselect(
            "DQ status",
            options=["PASS", "WARN", "FAIL"],
            placeholder="All statuses",
            help=(
                "PASS: check satisfied. "
                "WARN: non-blocking quality issue. "
                "FAIL: failed quality check."
            ),
            key="dq_statuses",
        )

    if selected_statuses:
        filtered = filtered[filtered["status"].isin(selected_statuses)]

    # --------------------------------------------------
    # KPIs
    # --------------------------------------------------

    total = len(filtered)

    passed = filtered["status"].eq("PASS").sum()
    warnings = filtered["status"].eq("WARN").sum()
    failed = filtered["status"].eq("FAIL").sum()

    pass_rate = 100 * passed / total if total > 0 else None

    k1, k2, k3, k4, k5 = st.columns(5)

    k1.metric(
        "Total checks",
        f"{total:,}",
        help="Latest result per batch, layer, table and check matching the filters.",
    )

    k2.metric(
        "Passed",
        f"{passed:,}",
    )

    k3.metric(
        "Warnings",
        f"{warnings:,}",
    )

    k4.metric(
        "Failed",
        f"{failed:,}",
    )

    k5.metric(
        "Pass rate",
        f"{pass_rate:.1f}%" if pass_rate is not None else "N/A",
        help=(
            "Passed checks divided by all selected checks. "
            "Includes the effect of the DQ status filter."
        ),
    )

    st.divider()

    # --------------------------------------------------
    # Dashboard sections
    # --------------------------------------------------

    render_daily_volume(period_data)

    st.divider()

    if not filtered.empty:
        render_check_distribution(filtered)

        st.divider()

        render_failures(filtered)
    else:
        st.info("No DQ checks match the selected filters.")

    st.divider()

    history = read_delta_table("dq/dq_audit_results_history")
    if history is None:
        st.caption("Legacy audit root: only available records can be shown as run history.")
        render_run_history(period_data)
    else:
        history = history.copy()
        history["batch_date"] = pd.to_datetime(history["batch_date"], errors="coerce").dt.date
        history["checked_at"] = pd.to_datetime(history["checked_at"], errors="coerce", utc=True)
        history = history.dropna(subset=["batch_date"])
        history["status"] = history["status"].str.upper()
        history = history[
            (history["batch_date"] >= start_date) & (history["batch_date"] <= end_date)
        ]
        if history.empty:
            st.info("No recorded DQ run history in the selected period.")
        else:
            render_run_history(history)

    st.divider()

    # --------------------------------------------------
    # Detailed audit results
    # --------------------------------------------------

    st.subheader("Detailed data quality results")

    display = filtered.sort_values(
        "checked_at",
        ascending=False,
    ).copy()

    display["checked_at"] = display["checked_at"].dt.strftime("%Y-%m-%d %H:%M:%S")

    display = display[
        [
            "batch_date",
            "run_id",
            "layer",
            "table_name",
            "check_name",
            "severity",
            "status",
            "failed_count",
            "total_count",
            "checked_at",
        ]
    ].rename(
        columns={
            "batch_date": "Batch date",
            "run_id": "Run ID",
            "layer": "Layer",
            "table_name": "Table",
            "check_name": "DQ rule",
            "severity": "Severity",
            "status": "Status",
            "failed_count": "Failed count",
            "total_count": "Total count",
            "checked_at": "Checked at (UTC)",
        }
    )

    display["Layer"] = display["Layer"].str.capitalize()

    search = st.text_input(
        "Search data quality results",
        placeholder="Search by table, rule or run ID",
        key="dq_search",
    )

    if search.strip():
        search = search.strip()

        mask = (
            display["Table"]
            .astype(str)
            .str.contains(
                search,
                case=False,
                regex=False,
            )
            | display["DQ rule"]
            .astype(str)
            .str.contains(
                search,
                case=False,
                regex=False,
            )
            | display["Run ID"]
            .astype(str)
            .str.contains(
                search,
                case=False,
                regex=False,
            )
        )

        display = display[mask]

    st.caption(f"Matching checks: {len(display):,}")

    styled = display.style.map(
        status_style,
        subset=["Status"],
    )

    st.dataframe(
        styled,
        use_container_width=True,
        hide_index=True,
    )

    download_table(
        display,
        "dq_audit_results.csv",
        "dq_download_audit",
    )
