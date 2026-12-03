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

Cherry will document the employee-history interval rules and the point-in-time join when her Silver jobs are ready.

---

## 4. Near-Duplicate Tie-Breaker Policy

<!-- TODO: Document your deterministic tie-breaker rule (`Window.partitionBy(id).orderBy(...)`) for resolving exact and near-duplicates in `timesheets` (`ts_id`), `expenses` (`exp_id`), and `employee_surveys` (`survey_id`). Explain why it is deterministic across re-runs. -->

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | Pending Cherry?s implementation | Pending |
| `expenses` | `exp_id` | Lowest amount, nulls last, then department, category, currency, expense date, and source path | Keep one per delivery date and quarantine extra copies. |
| `employee_surveys` | `survey_id` | Earliest submitted timestamp, nulls last, then serialized business columns and source path | Keep one per delivery date and quarantine extra copies. |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` accounts for roughly **45%** of all `crm_events` rows, causing severe skew during distributed joins/aggregations against `silver_clients`.

The Silver CRM job broadcasts the small client lookup. Each worker gets a copy, so Spark can join events without shuffling them across partitions by client ID.

### Spark UI comparison

The December 3, 2026 run used Spark 3.5.5 in Docker with four local worker threads, eight shuffle partitions, and adaptive execution disabled for both plans. It compared the join on the same January 1?14 landing inputs. Both plans returned 42,507 rows and the same checksum of event ID and client tier.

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
