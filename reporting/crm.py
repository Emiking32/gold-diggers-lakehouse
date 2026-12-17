"""Interactive CRM client engagement dashboard."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from reporting.db import read_delta_table

BLUE = "#2563EB"
GREEN = "#059669"
RED = "#DC2626"
ORANGE = "#D97706"

VIP_CLIENT = "VIP_CORP_001"

EVENT_LABELS = {
    "page_view": "Page view",
    "api_call": "API call",
    "support_ticket": "Support ticket",
    "meeting_logged": "Meeting",
    "contract_renewal": "Contract renewal",
}


def format_eur(value):
    """Format large monetary values for KPI cards."""
    if abs(value) >= 1_000_000:
        return f"€{value / 1_000_000:,.2f}M"
    if abs(value) >= 1_000:
        return f"€{value / 1_000:,.2f}K"
    return f"€{value:,.2f}"


def weighted_latency(data):
    """Calculate average latency weighted by valid API observations."""
    valid = data[data["avg_api_latency_ms"].notna() & (data["api_latency_count"] > 0)]

    count = valid["api_latency_count"].sum()

    if count == 0:
        return None

    return (valid["avg_api_latency_ms"] * valid["api_latency_count"]).sum() / count


def aggregate_metrics(data, group_columns):
    """Aggregate CRM measures without averaging averages."""

    prepared = data.copy()

    prepared["latency_sum"] = prepared["avg_api_latency_ms"] * prepared["api_latency_count"]

    grouped = prepared.groupby(group_columns, as_index=False).agg(
        event_count=("event_count", "sum"),
        latency_sum=("latency_sum", "sum"),
        api_latency_count=("api_latency_count", "sum"),
        critical_ticket_count=("critical_ticket_count", "sum"),
        pipeline_arr_delta_eur=("pipeline_arr_delta_eur", "sum"),
    )

    grouped["avg_api_latency_ms"] = grouped["latency_sum"].div(
        grouped["api_latency_count"].replace(0, float("nan"))
    )

    return grouped.drop(columns=["latency_sum"])


def render_crm_tab():
    """Render the CRM engagement reporting view."""

    st.header("CRM Client Engagement")

    data = read_delta_table("gold/gold_client_engagement")

    if data is None or data.empty:
        st.info("No Gold CRM engagement data is available yet.")
        return

    data = data.copy()

    data["event_date"] = pd.to_datetime(data["event_date"]).dt.date

    # --------------------------------------------------
    # Filters
    # --------------------------------------------------

    min_date = data["event_date"].min()
    max_date = data["event_date"].max()

    tiers = sorted(data["client_tier"].dropna().unique())
    event_types = sorted(data["event_type"].dropna().unique())
    clients = sorted(data["client_id"].dropna().unique())

    c1, c2 = st.columns(2)

    with c1:
        selected_dates = st.date_input(
            "Reporting period",
            value=(min_date, max_date),
            min_value=min_date,
            max_value=max_date,
            key="crm_dates",
        )

    with c2:
        selected_tiers = st.multiselect(
            "Client tiers",
            options=tiers,
            placeholder="All client tiers",
            key="crm_tiers",
        )

    c3, c4 = st.columns(2)

    with c3:
        selected_clients = st.multiselect(
            "Select clients",
            options=clients,
            placeholder="All clients",
            key="crm_clients",
        )

    with c4:
        selected_events = st.multiselect(
            "Event types",
            options=event_types,
            placeholder="All event types",
            format_func=lambda value: EVENT_LABELS.get(value, value),
            key="crm_events",
        )

    if not isinstance(selected_dates, (tuple, list)):
        selected_dates = (selected_dates, selected_dates)

    if len(selected_dates) != 2:
        st.info("Select the start and end dates.")
        return

    start_date, end_date = selected_dates

    period_data = data[(data["event_date"] >= start_date) & (data["event_date"] <= end_date)].copy()

    filtered = period_data.copy()

    if selected_tiers:
        filtered = filtered[filtered["client_tier"].isin(selected_tiers)]

    if selected_clients:
        filtered = filtered[filtered["client_id"].isin(selected_clients)]

    if selected_events:
        filtered = filtered[filtered["event_type"].isin(selected_events)]

    if filtered.empty:
        st.info("No CRM events match the selected filters.")

    # --------------------------------------------------
    # Main KPIs
    # --------------------------------------------------

    total_events = filtered["event_count"].sum()

    active_clients = filtered["client_id"].nunique()

    avg_latency = weighted_latency(filtered)

    critical_tickets = filtered["critical_ticket_count"].sum()

    arr_delta = filtered["pipeline_arr_delta_eur"].sum()

    k1, k2, k3, k4, k5 = st.columns(5)

    k1.metric(
        "Total events",
        f"{total_events:,.0f}",
    )

    k2.metric(
        "Active clients",
        f"{active_clients:,}",
    )

    k3.metric(
        "Average API latency",
        f"{avg_latency:,.1f} ms" if avg_latency is not None else "N/A",
    )

    k4.metric(
        "Critical tickets",
        f"{critical_tickets:,.0f}",
    )

    k5.metric(
        "Pipeline ARR delta",
        format_eur(arr_delta),
        help=f"€{arr_delta:,.2f}",
    )

    st.divider()

    # --------------------------------------------------
    # Client event distribution
    # --------------------------------------------------

    st.subheader("Client event distribution")

    tier_data = (
        filtered.groupby("client_tier", as_index=False)["event_count"]
        .sum()
        .sort_values("event_count", ascending=False)
    )

    event_data = (
        filtered.groupby("event_type", as_index=False)["event_count"]
        .sum()
        .sort_values("event_count", ascending=True)
    )

    event_data["event_label"] = (
        event_data["event_type"].map(EVENT_LABELS).fillna(event_data["event_type"])
    )

    left, right = st.columns(2)

    with left:
        st.markdown("**Event volume by client tier**")

        fig = px.bar(
            tier_data,
            x="client_tier",
            y="event_count",
            color="client_tier",
            text="event_count",
            labels={
                "client_tier": "Client tier",
                "event_count": "Events",
            },
            color_discrete_map={
                "Enterprise": "#0068C9",
                "Standard": "#83C9FF",
                "Silver": "#FF2B2B",
                "Gold": "#FFABAB",
            },
        )

        fig.update_layout(
            showlegend=False,
            height=350,
        )

        fig.update_traces(
            texttemplate="%{text:,.0f}",
            textposition="auto",
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
            key="crm_tier_chart",
        )

    with right:
        st.markdown("**Event volume by event type**")

        fig = px.bar(
            event_data,
            x="event_count",
            y="event_label",
            orientation="h",
            text="event_count",
            labels={
                "event_count": "Events",
                "event_label": "Event type",
            },
            color_discrete_sequence=[BLUE],
        )

        fig.update_layout(height=350)

        fig.update_traces(
            texttemplate="%{text:,.0f}",
            textposition="auto",
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
            key="crm_event_chart",
        )

    # --------------------------------------------------
    # Daily CRM activity
    # --------------------------------------------------

    st.subheader("Daily CRM activity")

    daily_activity = (
        filtered.groupby(
            ["event_date", "event_type"],
            as_index=False,
        )["event_count"]
        .sum()
        .sort_values("event_date")
    )

    daily_activity["event_label"] = (
        daily_activity["event_type"].map(EVENT_LABELS).fillna(daily_activity["event_type"])
    )

    fig = px.bar(
        daily_activity,
        x="event_date",
        y="event_count",
        color="event_label",
        barmode="stack",
        labels={
            "event_date": "Date",
            "event_count": "Events",
            "event_label": "Event type",
        },
    )

    fig.update_xaxes(
        type="category",
        tickformat="%d %b %Y",
    )

    fig.update_layout(height=350)

    st.plotly_chart(
        fig,
        use_container_width=True,
        key="crm_daily_activity",
    )

    st.divider()

    # --------------------------------------------------
    # VIP client event share
    # --------------------------------------------------

    st.subheader("Share of CRM events generated by VIP_CORP_001")

    period_events = period_data["event_count"].sum()

    vip_events = period_data.loc[
        period_data["client_id"] == VIP_CLIENT,
        "event_count",
    ].sum()

    other_events = period_events - vip_events

    vip_share = 100 * vip_events / period_events if period_events > 0 else None

    v1, v2, v3 = st.columns(3)

    v1.metric(
        "Share of all CRM events",
        f"{vip_share:.2f}%" if vip_share is not None else "N/A",
        help="Calculated across all clients in the selected reporting period.",
    )

    v2.metric(
        "Events from VIP_CORP_001",
        f"{vip_events:,.0f}",
    )

    v3.metric(
        "Events from all other clients",
        f"{other_events:,.0f}",
    )

    if period_events > 0:
        vip_distribution = pd.DataFrame(
            {
                "Client group": [
                    "VIP_CORP_001",
                    "All other clients",
                ],
                "Events": [
                    vip_events,
                    other_events,
                ],
            }
        )

        fig = px.pie(
            vip_distribution,
            names="Client group",
            values="Events",
            hole=0.55,
            color="Client group",
            color_discrete_map={
                "VIP_CORP_001": ORANGE,
                "All other clients": BLUE,
            },
        )

        fig.update_traces(
            textposition="inside",
            textinfo="percent",
            hovertemplate=("%{label}<br>Events: %{value:,.0f}<br>Share: %{percent}<extra></extra>"),
        )

        fig.update_layout(
            height=350,
            legend_title_text="",
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
            key="crm_vip_share",
        )

    st.divider()

    # --------------------------------------------------
    # API latency and critical support tickets
    # --------------------------------------------------

    st.subheader("API performance and support tickets")

    daily = aggregate_metrics(
        filtered,
        ["event_date"],
    ).sort_values("event_date")

    left, right = st.columns(2)

    with left:
        st.markdown("**Average API latency trend**")

        fig = px.line(
            daily,
            x="event_date",
            y="avg_api_latency_ms",
            markers=True,
            labels={
                "event_date": "Date",
                "avg_api_latency_ms": "Average latency (ms)",
            },
            color_discrete_sequence=[BLUE],
        )

        fig.update_xaxes(type="category")

        fig.update_yaxes(rangemode="tozero")

        fig.update_layout(height=350)

        st.plotly_chart(
            fig,
            use_container_width=True,
            key="crm_latency_trend",
        )

    with right:
        st.markdown("**Critical support ticket trend**")

        fig = px.line(
            daily,
            x="event_date",
            y="critical_ticket_count",
            markers=True,
            labels={
                "event_date": "Date",
                "critical_ticket_count": "Critical tickets",
            },
            color_discrete_sequence=[RED],
        )

        fig.update_xaxes(type="category")

        fig.update_yaxes(
            rangemode="tozero",
            tickformat="d",
        )

        fig.update_layout(height=350)

        st.plotly_chart(
            fig,
            use_container_width=True,
            key="crm_critical_trend",
        )

    st.divider()

    # --------------------------------------------------
    # Pipeline ARR
    # --------------------------------------------------

    st.subheader("Pipeline ARR changes")

    fig = px.bar(
        daily,
        x="event_date",
        y="pipeline_arr_delta_eur",
        labels={
            "event_date": "Date",
            "pipeline_arr_delta_eur": "Pipeline ARR delta (EUR)",
        },
        color_discrete_sequence=[GREEN],
    )

    fig.update_xaxes(type="category")

    fig.update_layout(height=350)

    st.plotly_chart(
        fig,
        use_container_width=True,
        key="crm_arr_trend",
    )

    st.divider()

    # --------------------------------------------------
    # Client engagement details
    # --------------------------------------------------

    st.subheader("Client engagement details")

    client_summary = aggregate_metrics(
        filtered,
        ["client_id", "client_tier"],
    ).sort_values(
        "event_count",
        ascending=False,
    )

    display_table = client_summary[
        [
            "client_id",
            "client_tier",
            "event_count",
            "avg_api_latency_ms",
            "critical_ticket_count",
            "pipeline_arr_delta_eur",
        ]
    ].copy()

    display_table = display_table.rename(
        columns={
            "client_id": "Client",
            "client_tier": "Client tier",
            "event_count": "Total events",
            "avg_api_latency_ms": "Average API latency (ms)",
            "critical_ticket_count": "Critical tickets",
            "pipeline_arr_delta_eur": "Pipeline ARR delta (€)",
        }
    )

    display_table = display_table.round(2)

    st.dataframe(
        display_table,
        use_container_width=True,
        hide_index=True,
    )

    st.download_button(
        label="Download displayed table (CSV)",
        data=display_table.to_csv(index=False).encode("utf-8-sig"),
        file_name="client_engagement_summary.csv",
        mime="text/csv",
        key="crm_download_summary",
    )
