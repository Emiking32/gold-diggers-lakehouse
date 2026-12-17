"""CRM client engagement dashboard."""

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


def format_eur(value: float) -> str:
    """Format large monetary values for KPI cards."""
    if abs(value) >= 1_000_000:
        return f"€{value / 1_000_000:,.2f}M"
    if abs(value) >= 1_000:
        return f"€{value / 1_000:,.2f}K"
    return f"€{value:,.2f}"


def weighted_latency(data: pd.DataFrame) -> float | None:
    """Calculate API latency weighted by valid latency observations."""
    count = data["api_latency_count"].sum()

    if count == 0:
        return None

    weighted_sum = (data["avg_api_latency_ms"].fillna(0) * data["api_latency_count"]).sum()

    return float(weighted_sum / count)


def render_crm_tab() -> None:
    """Render the CRM engagement reporting view."""
    st.header("CRM Client Engagement")

    data = read_delta_table("gold/gold_client_engagement")

    if data is None or data.empty:
        st.info("CRM engagement data is not available yet.")
        return

    data = data.copy()
    data["event_date"] = pd.to_datetime(data["event_date"])
    data["Event type"] = data["event_type"].map(EVENT_LABELS).fillna(data["event_type"])

    st.caption(
        "Analyze client activity, API performance, support tickets "
        "and commercial engagement across available processed data."
    )

    # ---------------------------------------------------------
    # Filters
    # ---------------------------------------------------------

    min_date = data["event_date"].min().date()
    max_date = data["event_date"].max().date()

    date_range = st.date_input(
        "Reporting period",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
        key="crm_dates",
    )

    if len(date_range) != 2:
        st.info("Select the start and end dates.")
        return

    start_date, end_date = date_range

    period = data[
        data["event_date"].between(
            pd.Timestamp(start_date),
            pd.Timestamp(end_date),
        )
    ].copy()

    col1, col2, col3 = st.columns(3)

    tiers = col1.multiselect(
        "Client tiers",
        options=sorted(period["client_tier"].unique()),
        placeholder="All client tiers",
        key="crm_tiers",
    )

    clients = col2.multiselect(
        "Select clients",
        options=sorted(period["client_id"].unique()),
        placeholder="All clients",
        key="crm_clients",
    )

    event_types = col3.multiselect(
        "Event types",
        options=sorted(period["Event type"].unique()),
        placeholder="All event types",
        key="crm_event_types",
    )

    filtered = period.copy()

    if tiers:
        filtered = filtered[filtered["client_tier"].isin(tiers)]

    if clients:
        filtered = filtered[filtered["client_id"].isin(clients)]

    if event_types:
        filtered = filtered[filtered["Event type"].isin(event_types)]

    if filtered.empty:
        st.warning("No CRM events match the selected filters.")
        return

    # ---------------------------------------------------------
    # Main KPIs
    # ---------------------------------------------------------

    total_events = filtered["event_count"].sum()
    active_clients = filtered["client_id"].nunique()
    critical_tickets = filtered["critical_ticket_count"].sum()
    arr_delta = filtered["pipeline_arr_delta_eur"].sum()
    latency = weighted_latency(filtered)

    cols = st.columns(5)

    cols[0].metric(
        "Total events",
        f"{total_events:,.0f}",
    )
    cols[1].metric(
        "Active clients",
        f"{active_clients:,}",
    )
    cols[2].metric(
        "Average API latency",
        f"{latency:,.1f} ms" if latency is not None else "N/A",
    )
    cols[3].metric(
        "Critical tickets",
        f"{critical_tickets:,.0f}",
    )
    cols[4].metric(
        "Pipeline ARR delta",
        format_eur(arr_delta),
        help=f"Exact amount: €{arr_delta:,.2f}",
    )

    st.divider()

    # ---------------------------------------------------------
    # Event volume
    # ---------------------------------------------------------

    st.subheader("Client event distribution")

    left, right = st.columns(2)

    tier_volume = (
        filtered.groupby("client_tier", as_index=False)["event_count"]
        .sum()
        .sort_values("event_count", ascending=False)
    )

    tier_fig = px.bar(
        tier_volume,
        x="client_tier",
        y="event_count",
        color="client_tier",
        text_auto=".3s",
        labels={
            "client_tier": "Client tier",
            "event_count": "Events",
        },
    )
    tier_fig.update_layout(
        showlegend=False,
        height=350,
    )

    with left:
        st.markdown("**Event volume by client tier**")
        st.plotly_chart(
            tier_fig,
            use_container_width=True,
        )

    type_volume = (
        filtered.groupby("Event type", as_index=False)["event_count"]
        .sum()
        .sort_values("event_count", ascending=False)
    )

    type_fig = px.bar(
        type_volume,
        x="event_count",
        y="Event type",
        orientation="h",
        text_auto=".3s",
        color_discrete_sequence=[BLUE],
        labels={"event_count": "Events"},
    )
    type_fig.update_layout(height=350)
    type_fig.update_yaxes(autorange="reversed")

    with right:
        st.markdown("**Event volume by event type**")
        st.plotly_chart(
            type_fig,
            use_container_width=True,
        )

    daily_events = (
        filtered.groupby(
            ["event_date", "Event type"],
            as_index=False,
        )["event_count"]
        .sum()
        .sort_values("event_date")
    )

    st.subheader("Daily CRM activity")

    daily_fig = px.line(
        daily_events,
        x="event_date",
        y="event_count",
        color="Event type",
        markers=True,
        labels={
            "event_date": "Date",
            "event_count": "Events",
        },
    )
    daily_fig.update_xaxes(tickformat="%d %b %Y")

    st.plotly_chart(
        daily_fig,
        use_container_width=True,
    )

    st.divider()

    # ---------------------------------------------------------
    # VIP client traffic share
    # ---------------------------------------------------------

    st.subheader("VIP client traffic share")

    st.caption(
        "VIP traffic share reflects all clients in the selected "
        "reporting period, independently of other CRM filters."
    )

    period_events = period["event_count"].sum()

    vip_events = period.loc[
        period["client_id"] == VIP_CLIENT,
        "event_count",
    ].sum()

    other_events = period_events - vip_events

    vip_share = 100 * vip_events / period_events if period_events else 0

    vip_col1, vip_col2, vip_col3 = st.columns(3)

    vip_col1.metric(
        "VIP traffic share",
        f"{vip_share:.2f}%",
    )
    vip_col2.metric(
        "VIP events",
        f"{vip_events:,.0f}",
    )
    vip_col3.metric(
        "Other client events",
        f"{other_events:,.0f}",
    )

    vip_data = pd.DataFrame(
        {
            "Client": [VIP_CLIENT, "Other clients"],
            "Events": [vip_events, other_events],
        }
    )

    vip_fig = px.pie(
        vip_data,
        names="Client",
        values="Events",
        hole=0.55,
        color="Client",
        color_discrete_map={
            VIP_CLIENT: ORANGE,
            "Other clients": BLUE,
        },
    )
    vip_fig.update_traces(
        textinfo="percent+label",
    )
    vip_fig.update_layout(height=350)

    st.plotly_chart(
        vip_fig,
        use_container_width=True,
    )

    st.divider()

    # ---------------------------------------------------------
    # API latency and critical tickets
    # ---------------------------------------------------------

    st.subheader("API performance and support tickets")

    performance = filtered.assign(
        weighted_latency_sum=(
            filtered["avg_api_latency_ms"].fillna(0) * filtered["api_latency_count"]
        )
    )

    daily_performance = (
        performance.groupby("event_date", as_index=False)
        .agg(
            latency_sum=("weighted_latency_sum", "sum"),
            latency_count=("api_latency_count", "sum"),
            critical_tickets=("critical_ticket_count", "sum"),
        )
        .sort_values("event_date")
    )

    daily_performance["average_latency"] = daily_performance["latency_sum"] / daily_performance[
        "latency_count"
    ].replace(0, float("nan"))

    left, right = st.columns(2)

    with left:
        st.markdown("**Average API latency trend**")

        latency_data = daily_performance.dropna(subset=["average_latency"])

        if latency_data.empty:
            st.info("No API latency observations for this selection.")
        else:
            latency_fig = px.line(
                latency_data,
                x="event_date",
                y="average_latency",
                markers=True,
                color_discrete_sequence=[BLUE],
                labels={
                    "event_date": "Date",
                    "average_latency": "Average latency (ms)",
                },
            )
            latency_fig.update_xaxes(tickformat="%d %b %Y")
            latency_fig.update_yaxes(rangemode="tozero")
            latency_fig.update_layout(height=350)

            st.plotly_chart(
                latency_fig,
                use_container_width=True,
            )

    with right:
        st.markdown("**Critical support ticket trend**")

        ticket_fig = px.line(
            daily_performance,
            x="event_date",
            y="critical_tickets",
            markers=True,
            color_discrete_sequence=[RED],
            labels={
                "event_date": "Date",
                "critical_tickets": "Critical tickets",
            },
        )
        ticket_fig.update_xaxes(tickformat="%d %b %Y")
        ticket_fig.update_yaxes(rangemode="tozero")
        ticket_fig.update_layout(height=350)

        st.plotly_chart(
            ticket_fig,
            use_container_width=True,
        )

    st.divider()

    # ---------------------------------------------------------
    # Commercial engagement
    # ---------------------------------------------------------

    st.subheader("Pipeline ARR changes")

    arr_by_date = (
        filtered.groupby("event_date", as_index=False)["pipeline_arr_delta_eur"]
        .sum()
        .sort_values("event_date")
    )

    arr_by_date["Result"] = arr_by_date["pipeline_arr_delta_eur"].apply(
        lambda value: "Increase" if value >= 0 else "Decrease"
    )

    arr_fig = px.bar(
        arr_by_date,
        x="event_date",
        y="pipeline_arr_delta_eur",
        color="Result",
        color_discrete_map={
            "Increase": GREEN,
            "Decrease": RED,
        },
        labels={
            "event_date": "Date",
            "pipeline_arr_delta_eur": "ARR change (€)",
        },
    )
    arr_fig.update_xaxes(tickformat="%d %b %Y")

    st.plotly_chart(
        arr_fig,
        use_container_width=True,
    )

    st.divider()

    # ---------------------------------------------------------
    # Client details and CSV export
    # ---------------------------------------------------------

    st.subheader("Client engagement details")

    summary = (
        performance.groupby(
            ["client_id", "client_tier"],
            as_index=False,
        )
        .agg(
            total_events=("event_count", "sum"),
            latency_sum=("weighted_latency_sum", "sum"),
            latency_count=("api_latency_count", "sum"),
            critical_tickets=("critical_ticket_count", "sum"),
            arr_delta=("pipeline_arr_delta_eur", "sum"),
        )
        .sort_values("total_events", ascending=False)
    )

    summary["average_latency"] = summary["latency_sum"] / summary["latency_count"].replace(
        0, float("nan")
    )

    display = summary[
        [
            "client_id",
            "client_tier",
            "total_events",
            "average_latency",
            "critical_tickets",
            "arr_delta",
        ]
    ].rename(
        columns={
            "client_id": "Client",
            "client_tier": "Client tier",
            "total_events": "Total events",
            "average_latency": "Average API latency (ms)",
            "critical_tickets": "Critical tickets",
            "arr_delta": "Pipeline ARR delta (€)",
        }
    )

    st.dataframe(
        display.round(2),
        use_container_width=True,
        hide_index=True,
    )

    st.download_button(
        "Download client engagement summary (CSV)",
        data=display.round(2).to_csv(index=False),
        file_name="client_engagement_summary.csv",
        mime="text/csv",
        key="crm_download_summary",
    )

    st.download_button(
        "Download daily CRM activity (CSV)",
        data=filtered.drop(columns=["Event type"]).to_csv(index=False),
        file_name="daily_crm_activity.csv",
        mime="text/csv",
        key="crm_download_daily",
    )
