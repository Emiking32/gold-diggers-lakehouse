# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

<!-- TODO: Expand this Mermaid diagram to reflect all 10 Bronze tables, your Silver cleansed & quarantine tables, the 5 Gold marts, DQ gates, Airflow orchestration, and the Streamlit/DuckDB reporting layer. -->

```mermaid
flowchart LR
    Landing["Landing Zone (./data/landing)"] --> Bronze["Bronze Layer (Delta - Raw)"]
    Bronze --> DQBronze{"DQ Bronze Gate"}
    DQBronze --> Silver["Silver Layer (Delta - Conformed)"]
    DQBronze --> Quarantine["Silver Quarantine (Delta)"]
    Silver --> DQSilver{"DQ Silver Gate"}
    DQSilver --> Gold["Gold Layer (5 Data Marts)"]
    DQSilver --> Audit["dq_audit_results (Delta)"]
    Gold --> DQGold{"DQ Gold Gate"}
    DQGold --> Reporting["Reporting Layer (Streamlit + DuckDB)"]
```

---

## 2. Storage Format & Partitioning Strategy

<!-- TODO: Document your Delta Lake directory structure, partitioning keys, and idempotent write strategy (e.g., overwrite vs. replaceWhere / Delta MERGE / delete+append by _batch_date). -->

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/<table>` | None | Overwrite snapshot |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | Delta replaceWhere on the requested date |
| **Silver** | `lakehouse/silver/<table>` | `_batch_date` for daily facts and surveys | Replace the requested date. Overwrite full dimensions. Rebuild employee history from available snapshots and FX through the latest published day. |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | Delta replaceWhere on the requested date |
| **Gold** | `lakehouse/gold/<table>` | <!-- TODO --> | <!-- TODO --> |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delta merge by date, layer, table, and check name |

---

## 3. SCD Type 2 Design (`silver_employees_scd2`)

- **Interval Convention:** Half-open `[valid_from, valid_to)`. An interval includes `valid_from` and excludes `valid_to`.
- **Open-End Sentinel:** `valid_to = NULL` and `is_current = true` identify the latest version. Historical rows have a non-null `valid_to` and `is_current = false`.
- **Tracked Attributes:** `department`, `role`, `hourly_rate_eur`, `is_active`, `termination_date`, and `churn_type`. Comparisons are null-safe; for example, `NULL` to a value or a value to `NULL` creates a version change.
- **Untracked Attributes:** `full_name`, `seniority_level`, `hire_date`, `last_promotion_date`, `work_mode`, `distance_km`, and `manager_id` are cleansed and retained, but they do not split SCD history. When only an untracked attribute changes in consecutive Bronze snapshots, the latest value refreshes the current version in place. Historical snapshots remain unchanged unless a tracked attribute also changes.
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
| <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> |

---

## 7. Orchestration & Reporting Layer Design

Airflow runs daily. It checks landing files, starts Bronze by domain, runs the Bronze gate, builds Silver in dependency order, and runs its Silver gate. It allows one active run, two task retries, and a 30-minute task timeout. The Gold and reporting tasks are still placeholders.

<!-- TODO: Document the Gold mart refresh pattern and how DuckDB reads Delta tables in Streamlit once implemented. -->

---

## Timesheet Design

- A run validates the current Bronze partition and leaves published winners from newer dates in place. If the run removes a winning key from its own date, it looks for the latest remaining candidate in earlier processed Bronze partitions. Existing outputs and timesheet audit records identify processed dates.
- Silver timesheets and timesheet quarantine hold the current outcome for each key and new tables are partitioned by `_batch_date`. Each Delta write replaces the affected keys across batch dates, including when a replacement is empty. Batch runs should be serialized because Silver and quarantine commit in separate Delta transactions.
- Employee versions are matched on `work_date >= valid_from` and `valid_to IS NULL OR work_date < valid_to`. For work before the latest retrospective version starts, its corrected termination date takes precedence over the matched version's termination date. A retrospective version records a termination date earlier than its own `valid_from`. Days at or after the effective termination date are quarantined. An unmatched employee can pass the other checks.
- After an employee history correction, rerun the affected timesheet batch dates. The job reports a warning when more than 8% of the daily deduplicated candidates are quarantined.
