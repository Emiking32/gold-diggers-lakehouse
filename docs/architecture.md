# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

The diagram shows the implemented data flow and the Airflow task dependencies. The final reporting-refresh task is currently an orchestration placeholder; the application already reads the published Delta tables directly.

```mermaid
flowchart TD
    L["Landing zone: 10 datasets"] --> S["Airflow: sense_landing_files"]
    S --> B["Bronze: clients, projects, survey_questions, employees, timesheets, fx_rates, invoices, expenses, crm_events, employee_surveys"]
    B --> DB{"Bronze DQ gate"}
    DB --> SD["Silver dimensions: clients, projects, employees_scd2, fx_rates_daily"]
    DB --> SS["Silver surveys: survey_responses, survey_answers"]
    SD --> SF["Silver facts: timesheets, invoices, expenses, crm_events"]
    SD --> Q["Silver quarantine: rejected rows and reasons"]
    SF --> Q
    SS --> Q
    SD --> DS{"Silver DQ gate"}
    SF --> DS
    SS --> DS
    DS --> G["Gold: project_profitability, department_finance, client_engagement, hr_enps_analytics, employee_churn_features, hr_survey_comments"]
    G --> DG{"Gold DQ gate"}
    DB --> A["dq_audit_results"]
    DS --> A
    DG --> A
    DG --> R["refresh_reporting_layer (placeholder)"]
    G --> UI["Streamlit + DuckDB: Home and four dashboards"]
    A --> UI
```

The orchestration stages are serialized across logical dates (`max_active_runs=1`). Within each stage, independent jobs can execute in parallel. The diagram abbreviates the `silver_` and `gold_` table prefixes. Quarantine is produced by Silver transformations, not by the Gold reporting application.

---

## 2. Storage Format & Partitioning Strategy

All published tables use Delta Lake. The paths below are relative to the configured Lakehouse root.

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | Delta replaceWhere on the requested date |
| **Silver** | `lakehouse/silver/<table>` | `_batch_date` for daily facts and surveys | Replace the requested date. Overwrite full dimensions. Rebuild employee history from available snapshots and FX through the latest published day. |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Delta replaceWhere on the requested date |
| **Gold** | `lakehouse/gold/<table>` | None | Full-table Delta overwrite from published Silver data; no append of aggregate rows. |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delta MERGE by `run_id`, `batch_date`, `layer`, `table_name`, and `check_name` |

---

## 3. SCD Type 2 Design (`silver_employees_scd2`)

- **Interval Convention:** Half-open `[valid_from, valid_to)`. An interval includes `valid_from` and excludes `valid_to`.
- **Open-End Sentinel:** `valid_to = NULL` and `is_current = true` identify the latest version. Historical rows have a non-null `valid_to` and `is_current = false`.
- **Tracked Attributes:** `department`, `role`, `seniority_level`, `hourly_rate_eur`, `hire_date`, `last_promotion_date`, `work_mode`, `distance_km`, `manager_id`, `is_active`, `termination_date`, and `churn_type`. Comparisons are null-safe; for example, `NULL` to a value or a value to `NULL` creates a version change.
- **Untracked Attributes:** `full_name` is retained but does not split history. The additional historical attributes listed above are tracked so that the Gold churn snapshot and HR segmentation can use the values valid on their observation dates rather than later values.
- **Snapshot Collapse:** Consecutive snapshots with the same tracked tuple do not create another version. The employee is represented once for that unchanged period.
- **Deterministic Deduplication:** Within the same employee and `snapshot_date`, rows are ordered by `_ingested_at` descending, `_source_file` ascending, and a SHA-256 hash of the normalized snapshot payload ascending. This remains stable when ingestion timestamps and source filenames are identical.
- **History Rebuild:** The job rebuilds all employee timelines from valid Bronze snapshots through the later of the requested batch date and the latest date recorded in Silver. That upper bound preserves later history during a historical rerun. After the DQ gate passes, the job overwrites the employee Silver table in one Delta transaction.
- **Correction Behavior:** Rerunning or correcting one `_batch_date` replaces that date's quarantine partition and includes the correction in the next history rebuild.
- **Point-in-Time Join Condition:**
  ```sql
  ts.emp_id = emp.emp_id
  AND ts.work_date >= emp.valid_from
  AND (emp.valid_to IS NULL OR ts.work_date < emp.valid_to)
  ```

---

## 4. Near-Duplicate Tie-Breaker Policy

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | Batch date descending, then validation reason count, hours, work date, source file, and SHA-256 of the normalized payload ascending, followed by ingestion timestamp descending. Null hours, work dates, sources, and timestamps sort last. | The latest processed batch wins across dates. Within that batch, valid candidates rank first and ties resolve from the normalized payload and ingestion metadata. |
| `expenses` | `exp_id` | Within the requested `_batch_date`, `Window.partitionBy("exp_id").orderBy(amount ASC NULLS LAST, department ASC NULLS LAST, category ASC NULLS LAST, currency ASC, expense_date ASC, _source_file ASC)`, keep `row_number() = 1` for validation. | Lowest amount is the conservative pick for near-duplicates; additional business columns and source file break ties without relying on ingestion time. Extra copies go to `silver_quarantine/expenses` as `duplicate_exp_id`. Rows tied on all ordering fields are not further ordered. |
| `employee_surveys` | `survey_id` | Within the requested `_batch_date`, rank by `submitted_at` ascending, nulls last, using the shared `rank` helper in `spark_jobs/silver/_batch.py`. | Keep the first-ranked submission for validation; quarantine extra copies in `silver_quarantine/survey_responses` as `duplicate_survey_id`. The helper’s secondary tie-breakers still need verification. |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` accounts for roughly **45%** of all `crm_events` rows, causing severe skew during distributed joins/aggregations against `silver_clients`.

The Silver CRM job broadcasts the small client lookup. Each worker gets a copy, so Spark can join events without shuffling them across partitions by client ID.

### Spark UI comparison

The December 3, 2026 run used Spark 3.5.5 in Docker with four local worker threads, eight shuffle partitions, and adaptive execution disabled for both plans. It compared the join on the same January 1–14 landing inputs. Both plans returned 42,507 rows and the same checksum of event ID and client tier.

| Spark UI metric | Sort-merge join, stage 3 | Broadcast join, stage 6 |
| :--- | ---: | ---: |
| Join stage duration | 3,944 ms | 2,824 ms |
| Maximum task duration | 2,570 ms | 2,755 ms |
| Median task duration | 2,010 ms | 2,342 ms |
| Largest shuffle read per task | 165,014 bytes | 0 bytes |
| Memory / disk spill | 0 / 0 bytes | 0 / 0 bytes |

The final checksum stage still shuffled up to 335 bytes per task in the broadcast run. The join-stage shuffle was eliminated. The task times varied on this single local run. These figures come from the Spark UI REST API for application `local-1796305874191`. Its event log is available in the local Spark History Server. The plan and per-stage output are in `lakehouse/audit-dec03-crm/crm-evidence.json`.

---

## 6. Data Quality & Quarantine Architecture

The Bronze gate checks required daily deliveries and metadata types. The Silver gate checks expected column types, missing and duplicate keys, daily FX coverage, and null EUR amounts. It records quarantine rates, duplicates, orphan invoices, and missing survey comments. Quarantine includes a list of reasons on each rejected row. The threshold is 8% for quarantine rate and any detected issue triggers the individual warning counters.

| Layer | Table | Check Name | Severity | Rule / Threshold | Action on Failure |
| :--- | :--- | :--- | :---: | :--- | :--- |
| Silver | `silver_clients` | `not_null_client_id` | `ERROR` | `client_id IS NOT NULL` (Reference sample) | Fail task |
| Silver | `silver_fx_rates_daily` | `not_null_rate` | `ERROR` | After calendar spine + LOCF forward-fill, every day x currency pair has a `rate` | Fail task |
| Silver | `silver_invoices` | `not_null_amount_eur` | `ERROR` | `amount_eur IS NOT NULL` (FX found for `issued_date`; EUR = 1.0) | Fail task |
| Silver | `silver_invoices` | `quarantine_ratio` | `WARN` | quarantined / (valid + quarantined) <= 8%. Routed to `silver_quarantine/invoices`: `orphan_project_id`, `missing_project_id`, `invalid_issued_at`, `invalid_paid_at`, `invalid_amount`, `unsupported_currency`, `duplicate_inv_id`. Credit notes (negative amounts) and unpaid invoices (`paid_at` NULL) are valid and kept. | Log WARN, continue |
| Silver | `silver_expenses` | `not_null_amount_eur` | `ERROR` | `amount_eur IS NOT NULL` (FX found for `expense_date`; EUR = 1.0) | Fail task |
| Silver | `silver_expenses` | `quarantine_ratio` | `WARN` | quarantined / (valid + quarantined) <= 8%. Routed to `silver_quarantine/expenses`: `duplicate_exp_id`, `missing_exp_id`, `invalid_amount`, `invalid_expense_date`, `unsupported_currency`. Duplicates alone are ~9% on some days, so this WARN is expected there. | Log WARN, continue |
| Gold | All six Gold tables | `table_available`, `expected_schema`, `non_empty_table`, key non-null and uniqueness checks | `ERROR` | Required tables and column types; expected non-empty data; unique, non-null grain | Fail task |
| Gold | `gold_project_profitability` | Revenue and margin consistency, labor/hour and credit-note sign checks | `ERROR` | EUR consistency within 0.01; labor and hours nonnegative; credit notes nonpositive | Fail task |
| Gold | `gold_department_finance` | Nonnegative counts and hours | `ERROR` | Expense count, headcount, billable and available hours cannot be negative | Fail task |
| Gold | `gold_client_engagement` | Event, ticket and latency checks | `ERROR` | Positive event count; ticket and latency observation counts between zero and total events; nonnegative latency | Fail task |
| Gold | `gold_hr_enps_analytics` | eNPS, respondent consistency, attrition and driver ranges | `ERROR` | eNPS -100 to 100; respondent counts reconcile; attrition 0–100%; Q02–Q10 averages 1–5 | Fail task |
| Gold | `gold_employee_churn_features` | Feature ranges, snapshot date and label checks | `ERROR` | Positive compa ratio when known; nonnegative tenure/promotion months/weekend count; valid survey scores; binary known label; valid dates | Fail task |
| Gold | `gold_hr_survey_comments` | Nonempty comments, wave, question and employee dimensions | `ERROR` | Nonblank text; positive wave; Q01–Q10 or OVERALL; populated department, seniority and work mode | Fail task |

`dq/gold_gate.py` defines the required column types, keys and business predicates. All six tables must exist; empty HR survey tables are permitted before January 9 and an empty churn feature table before January 17. Missing optional metrics are not automatically treated as failures: SQL range predicates generally do not match NULL values. The checks are not a guarantee of complete source coverage.

`dq/framework.py` persists the audit records before enforcing hard failures. The schema contains `run_id`, `batch_date`, `layer`, `table_name`, `check_name`, `severity`, `status`, `failed_count`, `total_count`, and `checked_at`. Re-executing the same check within the same run updates its record; a different run ID preserves a separate historical record. A comparison of rerun outputs must therefore distinguish business-data idempotency from intentional new audit history.

---

## 7. Orchestration & Reporting Layer Design

### 7.1 Airflow orchestration

`medallion_daily_pipeline` passes `{{ ds }}` as the batch date and `{{ run_id }}` to jobs and gates that accept it. It has a daily schedule, `catchup=False`, one active run, two retries with a two-minute delay, a 30-minute task timeout, and structured task-failure logging. The Silver dependencies ensure that clients precede projects, CRM and FX; employees and projects precede timesheets; FX and projects precede finance.

The six Gold build jobs are wired in the `gold_marts` task group after the Silver gate. `dq_gold_gate` runs after all six jobs finish. `refresh_reporting_layer` is still an `EmptyOperator`; direct reading and manual refresh in Streamlit are implemented, but automatic refresh/verification is pending integration.

### 7.2 Gold data model

All Gold tables are produced by PySpark jobs under `spark_jobs/gold/`, with Spark SQL used for most aggregates. Each table is published as Delta under `lakehouse/gold/`. The following keys define the expected grain.

| Gold table | Grain / key | Silver inputs |
| :--- | :--- | :--- |
| `gold_project_profitability` | `project_id`, `year_month` | `silver_invoices`, `silver_timesheets`, `silver_employees_scd2`, `silver_projects` |
| `gold_department_finance` | `department`, `category`, `year_month` | `silver_expenses`, `silver_employees_scd2`, `silver_timesheets` |
| `gold_client_engagement` | `client_id`, `client_tier`, `event_type`, `event_date` | `silver_crm_events` |
| `gold_hr_enps_analytics` | `department`, `seniority_level`, `work_mode`, `survey_wave` | `silver_employees_scd2`, `silver_survey_responses`, `silver_survey_answers` |
| `gold_employee_churn_features` | `emp_id` (fixed snapshot) | `silver_employees_scd2`, `silver_timesheets`, `silver_survey_responses`, `silver_survey_answers` |
| `gold_hr_survey_comments` | `comment_id` | `silver_employees_scd2`, `silver_survey_responses`, `silver_survey_answers` |

#### Project profitability

- Invoice amounts are grouped by project and invoice issue month. Positive EUR amounts are invoiced revenue; negative EUR amounts are credit notes. `net_revenue_eur = invoiced_revenue_eur + credit_notes_eur`.
- Valid timesheet hours are treated as billable. Labor cost is the sum of hours multiplied by the employee hourly rate valid on `work_date`, using the half-open SCD2 interval. Revenue and labor are full-outer joined to retain projects/months with only one type of activity. When a project-month has timesheets with missing historical rates, its labor cost is NULL, not zero; a month without timesheets has zero labor cost.
- `gross_margin_eur = net_revenue_eur - labor_cost_eur`; `gross_margin_pct = 100 * gross_margin_eur / net_revenue_eur` for nonzero net revenue. `budget_utilization_pct = 100 * labor_cost_eur / budget_eur` for positive budgets. Undefined ratios remain NULL.
- The Finance dashboard builds the overall project summary from the selected months, recomputes percentages from the aggregated amounts, and uses a consistent single project budget rather than summing monthly copies. This summary is implemented in the application, not as a separate persisted SQL view.

#### Department finance

- Expense totals and counts are grouped by expense department, category and expense month. Employee intervals are expanded into a daily roster through the requested date. Headcount is the number of active employees at the end of the observed month (or the cutoff for a partial month).
- Available hours assume eight hours per active employee per Monday–Friday workday; no separate public-holiday calendar is applied. All valid project timesheet hours are treated as billable and assigned to the employee's historical department. Missing or overlapping department assignments raise an error.
- `billable_utilization_pct = 100 * billable_hours / available_hours` when available hours are positive. Workforce metrics repeat across expense categories, so downstream consumers must use one workforce row per department/month before aggregating these metrics. Departments with workforce data but no expenses use `NO_EXPENSE` as a category.

#### CRM client engagement

- Counts are grouped by client, tier, event type and event date. The mart stores event count, mean API latency (milliseconds), non-null latency observation count, critical ticket count and summed ARR change in EUR.
- Critical severity is compared after trimming and lowercasing. ARR changes are summed with zero when absent. Reporting combines latency using `SUM(avg_api_latency_ms * api_latency_count) / SUM(api_latency_count)`, not an unweighted mean of group means.
- VIP traffic share is `100 * events for VIP_CORP_001 / all events` in the selected date period. The single VIP account is the intentionally skewed key; this is not a share of the number of clients.

#### HR eNPS and survey analytics

- Survey wave is extracted from the survey ID. Wave 1 runs January 9–16 and Wave 2 February 20–27, 2026; other observed waves use their observed date range. The latest valid submission per employee/wave is selected with a deterministic ordering. Employee dimensions are joined as of the submission date; missing or multiple dimension matches fail the job.
- Promoters score 9–10, passives 7–8, detractors 0–6. `eNPS = 100 * (promoter_count - detractor_count) / respondent_count`. Reporting recomputes this from summed counts. Q02–Q10 store the average of valid 1–5 scores and the corresponding valid-answer count, allowing correctly weighted driver averages.
- Wave attrition is independent of survey participation. The denominator is the active workforce on the day before the wave starts, assigned to historical department, seniority and work mode. The numerators count distinct baseline employees with voluntary or involuntary termination within the observed wave. Each rate is `100 * departures / baseline_headcount`. Groups without survey respondents retain NULL eNPS. The wave-specific attrition rate must not be interpreted as a quarterly churn rate.

#### Point-in-time employee churn features

- The fixed feature snapshot is January 17, 2026. The cohort contains employees active at that date. Before that date the job publishes a typed empty table. Historical SCD2 attributes include department, seniority, work mode, distance and manager, as well as rate, hire date and last promotion date.
- Compa ratio is the employee's positive hourly rate divided by the exact median positive rate for the active snapshot peer group (department and seniority). Tenure is days since hire divided by 365.25; months since promotion uses Spark `MONTHS_BETWEEN` for valid dates.
- Work features use January 1–17 timesheets with `_batch_date` no later than January 17: average hours per observed employee work date, and number of weekend dates with positive recorded hours. Missing average hours are not fabricated; absent weekend work count defaults to zero. Wave 1 survey features use the latest valid response submitted January 9–16 and valid Q02–Q10 scores from its matching answers. Conflicting scores fail the job.
- The target `churned_within_quarter` is separate from the features. The 90-day horizon ends April 17, 2026. A confirmed termination after January 17 and through the horizon/label cutoff is 1. An employee known active at the horizon is 0 only when the label cutoff reaches the horizon; otherwise the label is NULL. `snapshot_date` and `label_as_of_date` record the feature date and observation cutoff (the earlier of requested date and maximum employee-history batch date). Maximum date is not itself proof of contiguous coverage.
- Feature cutoffs and tracked SCD2 history are intended to prevent look-ahead leakage. Full historical correction and replay behavior must still be verified; the published Silver timesheet table retains current winners, which can affect historical feature reconstruction after corrections.

#### Written survey comments (additional Gold table)

The additional mart makes written feedback available without exposing Silver tables to the reporting app. It selects the latest valid response per employee/wave, enriches it with historical HR dimensions, and collects nonblank trimmed question-level comments plus overall comments (`OVERALL`). The key is a SHA-256 hash of survey ID, question ID and comment text. Exact duplicate output rows are removed. Published columns are `comment_id`, `survey_wave`, `department`, `seniority_level`, `work_mode`, `question_id`, `comment_text`. Employee names and raw employee IDs are not included. Free text can still contain identifying details; this is not a guarantee of anonymization.

### 7.3 Reporting layer

`reporting/app.py` provides a Home page and four analytical tabs. `reporting/db.py` opens in-memory DuckDB connections with the Delta extension, queries `delta_scan(...)`, and returns pandas DataFrames. Streamlit and Plotly render metrics, interactive charts, filters and CSV exports. The application reads only the six Gold tables and `dq/dq_audit_results`; it does not read Landing, Bronze or Silver. The Docker reporting service mounts the Lakehouse read-only. `LAKEHOUSE_ROOT` selects the local data root. No persistent application cache or separate reporting database is required by this implementation.

| View | Data and filters | Main outputs |
| :--- | :--- | :--- |
| Home / Overview | All six Gold tables and audit table | Availability, row counts, dashboard descriptions, sidebar status and manual refresh. Availability means a Delta log exists, not that data is complete. |
| Finance & Profitability (`finance.py`) | Project and department marts; months, projects, separate department filter | Revenue, credit notes, labor and margin; monthly and project charts; budget usage; departmental expense breakdown; displayed-table CSVs. |
| HR, Attrition & eNPS (`hr.py`) | HR analytics, churn features and comments; wave, department, seniority, work mode, question and text search | Company and filtered eNPS, response distribution, departmental eNPS, weighted driver scores, voluntary/involuntary wave attrition, compa-ratio quarter churn, comments and CSVs. Company eNPS uses the entire selected wave. |
| CRM Engagement (`crm.py`) | CRM mart; date range, tier, client and event type | Event volumes, active clients, weighted latency, critical tickets, ARR changes, trends and client summary CSV. VIP share uses all clients in the selected period independently of the other filters. |
| Pipeline & DQ Health (`dq_health.py`) | Audit table; date range, layer, table, status and detail search | Recorded daily ingestion and quarantine volumes, check outcomes and pass rate, issues by table/rule, DQ run history and CSVs. |

Compensation groups use `<0.80`, `0.80–<1.00`, `1.00–<1.20`, `>=1.20` and an unknown bucket. Quarter churn is independent of the survey wave, and the UI displays a rate only for buckets with complete labels. The DQ dashboard takes the latest volume check per date/table instead of adding repeated audits. Missing volume measurements remain missing, rather than zero. DQ run status is derived from recorded checks (`FAIL` takes precedence over `WARN`, then `PASS`); it is not the Airflow task state. DQ pass rate counts checks, not clean business rows.

### 7.4 Refresh strategy and integration status

Gold jobs use full Delta overwrite. The project-profitability job reads the full published Silver tables without a batch-date cutoff; department finance, CRM, HR and comments rebuild through the requested date, and churn uses its fixed snapshot and label cutoff. A repeat with identical input and cutoff replaces the output rather than appending duplicate mart rows. Replaying an older date after later dates can truncate date-bounded Gold outputs or replace the churn snapshot with an empty table. This must be resolved or handled by an explicit latest-date rebuild in the integration procedure before declaring historical backfill safe. There is no cross-table atomic publication of all six Gold outputs.

The Gold jobs, gate and four dashboards have been exercised individually on local sample data. The complete Airflow backfill, final reporting refresh task, historical correction/replay safety and dashboard validation on all 200 development days remain integration work. The separate project summary view requirement should be confirmed if a SQL view rather than the application summary is expected.
---

## Timesheet Design

- A run validates the current Bronze partition and leaves published winners from newer dates in place. If the run removes a winning key from its own date, it looks for the latest remaining candidate in earlier processed Bronze partitions. Existing outputs and timesheet audit records identify processed dates.
- Silver timesheets and timesheet quarantine hold the current outcome for each key and new tables are partitioned by `_batch_date`. Each Delta write replaces the affected keys across batch dates, including when a replacement is empty. Batch runs should be serialized because Silver and quarantine commit in separate Delta transactions.
- Employee versions are matched on `work_date >= valid_from` and `valid_to IS NULL OR work_date < valid_to`. For work before the latest retrospective version starts, its corrected termination date takes precedence over the matched version's termination date. A retrospective version records a termination date earlier than its own `valid_from`. Days at or after the effective termination date are quarantined. An unmatched employee can pass the other checks.
- After an employee history correction, rerun the affected timesheet batch dates. The job reports a warning when more than 8% of the daily deduplicated candidates are quarantined.
