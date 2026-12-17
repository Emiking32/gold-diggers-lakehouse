"""HR, attrition and employee satisfaction dashboard."""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from reporting.db import read_delta_table

GREEN = "#059669"
RED = "#DC2626"
BLUE = "#2563EB"
ORANGE = "#D97706"

DRIVERS = {
    "q02": "Work-life balance",
    "q03": "Compensation fairness",
    "q04": "Manager support",
    "q05": "Career growth",
    "q06": "Role clarity",
    "q07": "Team collaboration",
    "q08": "Tools and processes",
    "q09": "Leadership vision",
    "q10": "Recognition",
}


def enps(data):
    """Calculate weighted eNPS from respondent counts."""
    respondents = data["respondent_count"].sum()

    if respondents == 0:
        return float("nan")

    return 100 * (data["promoter_count"].sum() - data["detractor_count"].sum()) / respondents


def number(value):
    return f"{value:.1f}" if pd.notna(value) else "N/A"


def percentage(value):
    return f"{value:.1f}%" if pd.notna(value) else "N/A"


def filter_dimensions(data, filters):
    """Apply selected HR dimensions."""
    for column, selected in filters.items():
        if selected:
            data = data[data[column].isin(selected)]

    return data.copy()


def attrition_chart(data, group, title):
    """Calculate attrition rates from departure counts."""
    columns = [
        "baseline_headcount",
        "voluntary_departure_count",
        "involuntary_departure_count",
    ]

    summary = data.groupby(group, as_index=False)[columns].sum(min_count=1)

    summary = summary[summary["baseline_headcount"] > 0].copy()

    if summary.empty:
        st.info("No attrition baseline available.")
        return

    summary["Voluntary"] = (
        100 * summary["voluntary_departure_count"] / summary["baseline_headcount"]
    )

    summary["Involuntary"] = (
        100 * summary["involuntary_departure_count"] / summary["baseline_headcount"]
    )

    chart_data = summary.melt(
        id_vars=group,
        value_vars=["Voluntary", "Involuntary"],
        var_name="Departure type",
        value_name="Attrition rate (%)",
    )

    fig = px.bar(
        chart_data,
        x=group,
        y="Attrition rate (%)",
        color="Departure type",
        barmode="group",
        text_auto=".1f",
        title=title,
        labels={
            group: group.replace("_", " ").title(),
        },
        color_discrete_map={
            "Voluntary": ORANGE,
            "Involuntary": RED,
        },
    )

    fig.update_layout(height=330)
    st.plotly_chart(fig, use_container_width=True)


def render_compa_ratio(filters):
    """Display quarter churn by snapshot compensation group."""
    st.subheader("Attrition by compensation ratio")

    st.caption(
        "Fixed employee cohort from January 17, 2026. "
        "Quarter churn labels are independent of the selected survey wave."
    )

    features = read_delta_table("gold/gold_employee_churn_features")

    if features is None or features.empty:
        st.info("Employee churn features are not available yet.")
        return

    features = filter_dimensions(features, filters)

    if features.empty:
        st.info("No employees match the selected filters.")
        return

    features["Compensation ratio"] = (
        pd.cut(
            features["compa_ratio"],
            bins=[
                -float("inf"),
                0.8,
                1.0,
                1.2,
                float("inf"),
            ],
            labels=[
                "Below 0.80",
                "0.80 - <1.00",
                "1.00 - <1.20",
                "1.20 and above",
            ],
            right=False,
        )
        .astype(object)
        .fillna("Unknown")
    )

    features["known_label"] = features["churned_within_quarter"].isin([0, 1])

    features["churned"] = features["churned_within_quarter"].eq(1).fillna(False)

    summary = features.groupby(
        "Compensation ratio",
        as_index=False,
    ).agg(
        employees=("emp_id", "count"),
        known_labels=("known_label", "sum"),
        departures=("churned", "sum"),
    )

    summary["unknown_labels"] = summary["employees"] - summary["known_labels"]

    summary["attrition_rate_pct"] = (100 * summary["departures"] / summary["employees"]).where(
        summary["unknown_labels"] == 0
    )

    if summary["unknown_labels"].sum() > 0:
        st.info(
            "Some quarter churn outcomes are not known yet. "
            "Attrition rates are shown only for groups "
            "with complete labels."
        )

    complete = summary.dropna(subset=["attrition_rate_pct"])

    if not complete.empty:
        fig = px.bar(
            complete,
            x="Compensation ratio",
            y="attrition_rate_pct",
            text_auto=".1f",
            labels={
                "attrition_rate_pct": "Attrition rate (%)",
            },
            color_discrete_sequence=[ORANGE],
        )

        fig.update_layout(height=330)
        st.plotly_chart(fig, use_container_width=True)

    display_summary = summary.rename(
        columns={
            "employees": "Employees",
            "known_labels": "Known outcomes",
            "departures": "Confirmed departures",
            "unknown_labels": "Unknown outcomes",
            "attrition_rate_pct": "Attrition rate (%)",
        }
    ).round(2)

    st.dataframe(
        display_summary,
        use_container_width=True,
        hide_index=True,
    )

    st.download_button(
        "Download compensation ratio analysis (CSV)",
        data=display_summary.to_csv(index=False),
        file_name="hr_compensation_ratio.csv",
        mime="text/csv",
        key="download_hr_compa_ratio",
    )


def render_comments(wave, filters):
    """Display written comments from a Gold reporting table."""
    st.subheader("Employee written comments")

    comments = read_delta_table("gold/gold_hr_survey_comments")

    if comments is None:
        st.info("The Gold survey comments table has not been created yet.")
        return

    comments = comments[comments["survey_wave"] == wave]

    comments = filter_dimensions(comments, filters)

    questions = sorted(comments["question_id"].dropna().unique())

    left, right = st.columns(2)

    with left:
        selected_questions = st.multiselect(
            "Question",
            options=questions,
            key="hr_comment_questions",
            placeholder="All questions",
        )

    with right:
        keyword = st.text_input(
            "Search comments",
            key="hr_comment_search",
        )

    if selected_questions:
        comments = comments[comments["question_id"].isin(selected_questions)]

    if keyword.strip():
        comments = comments[
            comments["comment_text"]
            .astype("string")
            .str.contains(
                keyword.strip(),
                case=False,
                regex=False,
                na=False,
            )
        ]

    st.caption(f"Matching comments: {len(comments):,}")

    display_comments = comments[
        [
            "department",
            "seniority_level",
            "work_mode",
            "question_id",
            "comment_text",
        ]
    ].rename(
        columns={
            "department": "Department",
            "seniority_level": "Seniority",
            "work_mode": "Work mode",
            "question_id": "Question",
            "comment_text": "Comment",
        }
    )

    st.dataframe(
        display_comments,
        use_container_width=True,
        hide_index=True,
    )

    st.download_button(
        "Download employee comments (CSV)",
        data=display_comments.to_csv(index=False),
        file_name="hr_employee_comments.csv",
        mime="text/csv",
        key="download_hr_comments",
    )


def render_hr_tab() -> None:
    st.header("HR, Attrition & eNPS")

    data = read_delta_table("gold/gold_hr_enps_analytics")

    if data is None or data.empty:
        st.info("HR survey analytics are not available yet.")
        return

    waves = sorted(data["survey_wave"].dropna().unique())

    if not waves:
        st.info("No survey waves available.")
        return

    # HR filters
    c1, c2, c3, c4 = st.columns(4)

    with c1:
        wave = st.selectbox(
            "Survey wave",
            options=waves,
            format_func=lambda value: f"Wave {value}",
            key="hr_wave",
        )

    wave_data = data[data["survey_wave"] == wave].copy()

    filters = {}

    for column, widget, label in [
        ("department", c2, "Department"),
        ("seniority_level", c3, "Seniority"),
        ("work_mode", c4, "Work mode"),
    ]:
        with widget:
            filters[column] = st.multiselect(
                label,
                options=sorted(wave_data[column].dropna().unique()),
                default=[],
                placeholder="All",
                key=f"hr_{column}",
            )

    selected = filter_dimensions(wave_data, filters)

    if selected.empty:
        st.info("No records match the selected filters.")
        return

    # Company and filtered eNPS
    company_enps = enps(wave_data)
    filtered_enps = enps(selected)

    respondents = selected["respondent_count"].sum()
    promoters = selected["promoter_count"].sum()
    passives = selected["passive_count"].sum()
    detractors = selected["detractor_count"].sum()

    c1, c2, c3, c4, c5 = st.columns(5)

    c1.metric("Company eNPS", number(company_enps))
    c2.metric("Selected eNPS", number(filtered_enps))
    c3.metric("Respondents", f"{respondents:,.0f}")
    c4.metric("Promoters", f"{promoters:,.0f}")
    c5.metric("Detractors", f"{detractors:,.0f}")

    st.caption(
        "Company eNPS includes the entire selected wave. "
        "Other metrics reflect the selected HR filters."
    )

    st.divider()

    # eNPS distribution and departmental comparison
    left, right = st.columns(2)

    with left:
        st.subheader("Employee response distribution")

        distribution = pd.DataFrame(
            {
                "Category": [
                    "Promoters",
                    "Passives",
                    "Detractors",
                ],
                "Respondents": [
                    promoters,
                    passives,
                    detractors,
                ],
            }
        )

        if respondents > 0:
            fig = px.pie(
                distribution,
                names="Category",
                values="Respondents",
                hole=0.55,
                color="Category",
                color_discrete_map={
                    "Promoters": GREEN,
                    "Passives": "#94A3B8",
                    "Detractors": RED,
                },
            )

            fig.update_traces(
                textinfo="percent+label",
            )

            fig.update_layout(height=330)
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("No survey responses in this selection.")

    departmental = selected.groupby("department", as_index=False)[
        [
            "respondent_count",
            "promoter_count",
            "detractor_count",
        ]
    ].sum()

    departmental["eNPS"] = (
        100
        * (departmental["promoter_count"] - departmental["detractor_count"])
        / departmental["respondent_count"].where(departmental["respondent_count"] > 0)
    )

    with right:
        st.subheader("Departmental eNPS")

        fig = px.bar(
            departmental.dropna(subset=["eNPS"]),
            x="department",
            y="eNPS",
            text_auto=".1f",
            color="eNPS",
            color_continuous_scale=[
                RED,
                "#94A3B8",
                GREEN,
            ],
            range_color=[-100, 100],
            labels={"department": "Department"},
        )

        fig.update_yaxes(range=[-100, 100])
        fig.update_layout(
            height=330,
            coloraxis_showscale=False,
        )

        st.plotly_chart(fig, use_container_width=True)

    # Q02-Q10 satisfaction drivers
    st.subheader("Employee survey drivers (Q02–Q10)")

    st.caption("Q01 measures eNPS. Questions Q02-Q10 measure satisfaction on a scale from 1 to 5.")

    driver_rows = []

    for question, label in DRIVERS.items():
        counts = selected[f"{question}_count"]
        scores = selected[f"avg_{question}"]

        valid = counts.gt(0) & scores.notna()
        total = counts[valid].sum()

        score = (scores[valid] * counts[valid]).sum() / total if total > 0 else float("nan")

        driver_rows.append(
            {
                "Question": question.upper(),
                "Driver": label,
                "Average score (1–5)": score,
                "Valid answers": total,
            }
        )

    drivers = pd.DataFrame(driver_rows)

    fig = px.bar(
        drivers.dropna(subset=["Average score (1–5)"]),
        x="Average score (1–5)",
        y="Driver",
        orientation="h",
        text_auto=".2f",
        color="Average score (1–5)",
        color_continuous_scale=[
            RED,
            ORANGE,
            GREEN,
        ],
        range_color=[1, 5],
    )

    fig.update_xaxes(range=[0, 5.2])
    fig.update_layout(
        height=400,
        coloraxis_showscale=False,
    )

    st.plotly_chart(fig, use_container_width=True)

    st.dataframe(
        drivers.round(2),
        hide_index=True,
        use_container_width=True,
    )

    st.download_button(
        "Download survey results (CSV)",
        data=drivers.to_csv(index=False),
        file_name="hr_survey_results.csv",
        mime="text/csv",
        key="download_hr_drivers",
    )

    st.divider()

    # Attrition during the selected survey wave
    st.subheader("Employee attrition")

    st.caption(
        "Departures during the selected survey wave "
        "relative to active employees immediately before it."
    )

    baseline = selected["baseline_headcount"].sum(min_count=1)

    voluntary = selected["voluntary_departure_count"].sum(min_count=1)

    involuntary = selected["involuntary_departure_count"].sum(min_count=1)

    voluntary_rate = (
        100 * voluntary / baseline if pd.notna(baseline) and baseline > 0 else float("nan")
    )

    involuntary_rate = (
        100 * involuntary / baseline if pd.notna(baseline) and baseline > 0 else float("nan")
    )

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Baseline employees",
        f"{baseline:,.0f}" if pd.notna(baseline) else "N/A",
    )

    c2.metric(
        "Total departures",
        (f"{voluntary + involuntary:,.0f}" if pd.notna(voluntary + involuntary) else "N/A"),
    )

    c3.metric(
        "Voluntary attrition",
        percentage(voluntary_rate),
    )

    c4.metric(
        "Involuntary attrition",
        percentage(involuntary_rate),
    )

    left, right = st.columns(2)

    with left:
        attrition_chart(
            selected,
            "department",
            "Attrition by department",
        )

    with right:
        attrition_chart(
            selected,
            "work_mode",
            "Attrition by work mode",
        )

    st.divider()

    render_compa_ratio(filters)

    st.divider()

    render_comments(wave, filters)
