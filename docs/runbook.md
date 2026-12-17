# Operations Runbook

> **Instructions:** Keep this runbook up to date with your verified commands, backfill procedures, and troubleshooting notes.

---

## 1. Prerequisites & Environment Setup

- **Required:** Docker Desktop (with Docker Compose v2)
- **Optional (local linting / IDE support):** [`uv`](https://docs.astral.sh/uv/) (Python 3.11–3.12)

1. Create your local environment file from the template:
   ```bash
   cp .env.example .env
   ```
   *(On Linux/macOS, update `AIRFLOW_UID` in `.env` with `id -u` so container logs/outputs match your host user.)*

2. Build and start the local stack:
   ```bash
   docker compose up -d --build
   ```
   To include the optional local **MinIO** S3-compatible object store:
   ```bash
   docker compose --profile minio up -d --build
   ```

3. Verify all services are healthy:
   ```bash
   docker compose ps
   ```

---

## 2. Downloading & Verifying the Landing Dataset

Configure the Cloudflare R2 credentials provided by your instructor in `.env` (`R2_ACCOUNT_ID`, `R2_BUCKET_NAME`, `R2_PREFIX=course-2026`, `R2_STUDENT_ACCESS_KEY_ID`, `R2_STUDENT_SECRET_ACCESS_KEY`). The downloader reads `MANIFEST.sha256` under `R2_PREFIX`, downloads and verifies the ZIP archive, and extracts the 200-day dataset (`2026-01-01` – `2026-07-19`) into `./data/landing`.

### macOS / Linux / Git Bash
```bash
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
./scripts/download_data.sh

# Force re-download if ./data/landing already exists
./scripts/download_data.sh --force

# Verify existing ./data/landing without re-downloading
./scripts/download_data.sh --verify-only
```

### Windows (PowerShell)
```powershell
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
.\scripts\download_data.ps1

# Force re-download if .\data\landing already exists
.\scripts\download_data.ps1 -Force

# Verify existing .\data\landing without re-downloading
.\scripts\download_data.ps1 -VerifyOnly
```

### Inside the Spark Container (no local Python/uv required)
```bash
docker compose run --rm spark-master python3 /opt/workspace/scripts/download_data.py
```

---

## 3. Running Individual PySpark Jobs

Execute PySpark jobs inside the `spark-master` container against the local Spark cluster (or `local[*]`):

```bash
# Reference Bronze job (clients)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/bronze/ingest_clients.py \
  --batch-date 2026-01-01

# Reference Silver job (clients + quarantine + sample DQ audit)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_clients.py \
  --batch-date 2026-01-01
```

### Running Unit Tests
```bash
docker compose run --rm spark-master pytest -v
```

---

## 4. Daily Runs & Historical Backfills (Airflow)

1. Open the Airflow UI at `http://localhost:8080` (default credentials: `admin` / `admin`).
2. Unpause the `medallion_daily_pipeline` DAG.
3. Trigger a single logical date or run a backfill via CLI:

```bash
# Trigger a single batch date
docker compose exec airflow-scheduler airflow dags trigger medallion_daily_pipeline --logical-date 2026-01-01

# TODO: Document your verified 14-day slice (`2026-01-01` to `2026-01-14`) and full 200-day backfill (`2026-01-01` to `2026-07-19`) commands below, and ensure incremental runs remain ready for the 70-day holdout (`2026-07-20` to `2026-09-27`):
# docker compose exec airflow-scheduler airflow dags backfill ...
```

<!-- TODO: Document how long the 14-day slice and 200-day backfill took, and any concurrency/pool settings you tuned. -->

---

## 5. Idempotency Verification Procedure

<!-- Integration pending: Run the same batch_date twice across all layers and record counts, key uniqueness and content checksums. Compare business data separately from generated audit metadata; the audit writer intentionally preserves distinct run IDs. Test historical reruns after later dates have been processed. -->

```bash
# Example verification command template:
# 1. Run pipeline for 2026-01-05
# 2. Record row counts across bronze/*, silver/*, silver_quarantine/*, gold/*, dq/dq_audit_results
# 3. Re-run pipeline for 2026-01-05
# 4. Compare business row counts, key uniqueness and content checksums
# 5. Confirm same-run audit upserts and separate history for different run IDs
# 6. Confirm later data is preserved after an earlier-date replay
```

---

## 6. Service Web UIs

| Service | URL | Notes |
| :--- | :--- | :--- |
| **Apache Airflow** | `http://localhost:8080` | Default login: `admin` / `admin` |
| **Spark Master UI** | `http://localhost:8081` | Cluster workers & active applications |
| **Spark Worker UI** | `http://localhost:8082` | Worker executors & logs |
| **Spark History Server** | `http://localhost:18080` | Completed job stages & skew inspection |
| **Streamlit Reporting App** | `http://localhost:8501` | Reads Gold & DQ tables via DuckDB |
| **MinIO Console** *(optional profile)* | `http://localhost:9001` | Default login: `minioadmin` / `minioadmin` |

---

## 7. Troubleshooting & Resetting State

- **Clean Lakehouse Outputs (keep downloaded `./data/landing`):**
  ```bash
  # Destructive: only after stopping writers/readers and backing up required outputs
  rm -rf ./lakehouse/*
  ```
- **Full Stack Reset (wipes Airflow Postgres metadata database):**
  ```bash
  docker compose down -v
  docker compose up -d --build
  ```
- If Docker reports an internal engine/API error, check `docker info` and `docker compose ps`. Restarting Docker Desktop resolved intermittent local errors during development; the underlying cause was not established.
- For resource-constrained development, run isolated Spark jobs with `local[2]` rather than the whole stack. Use a separate Lakehouse root for smoke tests to avoid overwriting shared outputs.
- If Streamlit cannot access an isolated test directory, check read and directory traversal permissions for the reporting container's `appuser`. Grant only the access needed on that test root. The reporting mount is read-only.
- A table may exist but contain only a partial month or an empty pre-wave/snapshot result. Verify the selected data root and processing coverage before interpreting dashboard numbers.

## 8. Bronze and Silver sample audit

A missing FX delivery is allowed on any date. An absent weekday delivery is recorded as a Bronze warning. Silver carries forward the last available rate for each pair and requires all six pairs and zero null rates. A first-day gap with no earlier quotes still fails because there is no rate Silver can use. The targeted missing-weekday Spark test passed in Docker.

Run the January 1–14 sample, replay January 14, and compare the results in a new local audit directory:

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master "local[4]" --driver-memory 1g --conf spark.ui.showConsoleProgress=false /opt/workspace/scripts/verify_bronze_silver.py --root /opt/workspace/lakehouse/audit-my-run
```

The existing audit script covers the shared jobs, not the employee-history and Silver timesheet jobs, which are now implemented and wired into the DAG. Extend or supplement this audit during full integration. The audit compares counts and row checksums for Bronze, Silver, quarantine, and DQ across the entire sample. It excludes generated timestamps and run IDs from the checksum. Use a new directory name for each run. Add `--crm-only` for the Spark UI comparison on the January 1–14 landing data without running the other jobs.

The shared jobs were exercised in the January 1–14 Docker sample. The outputs included 84 daily exchange rates, 4,402 valid invoices, 6,552 expenses, and 42,507 CRM events. The January 14 replay preserved the table counts and checksums. The full Airflow backfill and holdout are still to be verified.


---

## 9. Gold jobs and validation

The six Gold build scripts accept `--batch-date`, optional `--lakehouse-root` and optional `--run-id`. They require the corresponding Silver inputs to have been published first. Do not execute an older cutoff against a production-like root containing later results until the historical replay behavior is addressed (see [architecture.md](architecture.md)).

The following example uses a separate root that already contains the required Silver outputs. Change the path and cutoff to match the actual processed data. It is an invocation example, not a verified full-pipeline backfill.

```powershell
$root = "/opt/workspace/lakehouse/audit-my-run"
$day = "2026-01-17"
$jobs = @("project_profitability", "department_finance", "client_engagement", "hr_enps_analytics", "employee_churn_features", "hr_survey_comments")
foreach ($job in $jobs) {
    docker compose run --rm -e "LAKEHOUSE_ROOT=$root" spark-master spark-submit --master "local[2]" --conf spark.sql.shuffle.partitions=4 "/opt/workspace/spark_jobs/gold/build_$job.py" --batch-date $day
    if ($LASTEXITCODE -ne 0) { throw "Gold job failed: $job" }
}
docker compose run --rm -e "LAKEHOUSE_ROOT=$root" spark-master spark-submit --master "local[2]" --conf spark.sql.shuffle.partitions=4 /opt/workspace/dq/run_gate.py --layer gold --batch-date $day --run-id gold-manual-validation
```

### Targeted automated tests

```powershell
docker compose run --rm spark-master pytest -v tests/test_gold_project_profitability.py tests/test_gold_department_finance.py tests/test_gold_client_engagement.py tests/test_gold_hr_enps_analytics.py tests/test_gold_employee_churn_features.py tests/test_gold_hr_survey_comments.py tests/test_gold_gate.py tests/test_dq_framework.py
```

The tests cover financial and CRM aggregation and replay, historical labor cost and employee attributes, HR survey metrics, the fixed churn snapshot and labels, written comments, hard Gold gate failures, and audit history. Individual targeted tests were run during development. The combined command above is provided for regression testing; the entire latest suite has not been re-run as part of this documentation update.

### Recorded local smoke-test results (December 16–17, 2026)

The isolated `lakehouse/pr6-smoke-h7t2syx4` root was used during Gold and reporting development. Finance and CRM inputs in this root cover January 1 only; employee history and timesheet coverage extend through January 17 and Wave 1 surveys cover January 9–16. It is not a complete 14-day or 200-day integrated backfill.

| Gold table | Observed rows |
| :--- | ---: |
| `gold_project_profitability` | 647 |
| `gold_department_finance` | 42 |
| `gold_client_engagement` | 931 |
| `gold_hr_enps_analytics` | 87 |
| `gold_employee_churn_features` | 1,200 |
| `gold_hr_survey_comments` | 10,768 |

Selected observed totals: project net revenue EUR 2,489,418.81; labor cost EUR 433,532.60; CRM events 2,991, of which 1,360 belong to `VIP_CORP_001` (45.47%); Wave 1 respondents 990 and eNPS approximately -67.98. The churn snapshot had 1,200 employees with unknown future labels because the quarter horizon had not been processed. The Gold DQ run `gold-dq-with-comments` recorded 86 PASS results and no WARN or FAIL results. These are development observations, not the expected final dataset totals or proof of full coverage.

## 10. Running and validating the reporting application

For the default Lakehouse root:

```powershell
docker compose up -d --build reporting
```

Open `http://localhost:8501`. Use **Refresh data** in the sidebar after the pipeline publishes its tables. The reporting app directly reads the Delta snapshots; a manual refresh is sufficient for the current UI. Stop the service with `docker compose stop reporting` when needed.

For an isolated root, the following command was used during local development. Stop any other service using port 8501 first. The named test root is local to the development machine; replace it with an existing root on another machine.

```powershell
docker compose run --rm --no-deps -p 127.0.0.1:8501:8501 -e LAKEHOUSE_ROOT=/opt/workspace/lakehouse/pr6-smoke-h7t2syx4 reporting
```

Press Ctrl+C in the terminal running the temporary reporting container to stop it. Source changes under `reporting/` are bind-mounted; use Streamlit rerun or browser refresh after saving. Rebuild the image when Dockerfile dependencies change.

Validation checklist:

- Home shows six Gold tables and the audit table, with actual row counts. Confirm the configured root under **Data source** and check the date coverage separately.
- Finance: reconcile totals and margin against the Gold table; change month/project/department filters, verify budget handling and CSV exports.
- HR: check wave and dimension filters, recomputed eNPS and weighted driver scores; verify the distinct wave-attrition and quarterly compa-ratio sections, unknown churn outcomes and comment search/export.
- CRM: check event totals, weighted latency, critical ticket trend and VIP share for the chosen period; verify client summary CSV.
- DQ: verify recorded volume counts, table/rule breakdown and audit-run history. Missing audit volume metrics must not appear as zero. Check filters and displayed-table CSVs.

All four tabs and Home were opened on the isolated smoke-test root. Repeat these checks after the full integrated backfill. The final Airflow `refresh_reporting_layer` task is currently a placeholder, and full coverage, end-to-end reruns, historical replay and holdout readiness are still to be verified.
