# CorpTech Enterprise Lakehouse & Medallion Pipeline

Student implementation of the **Apache Spark Lakehouse & Medallion Architecture** course project.

- **Assignment Specification:** [`docs/STUDENT_ASSIGNMENT.md`](./docs/STUDENT_ASSIGNMENT.md)
- **14-Day Data Sanity Checks & KPI Glossary:** [`docs/SANITY_CHECKS.md`](./docs/SANITY_CHECKS.md)
- **Architecture Design Document:** [`docs/architecture.md`](./docs/architecture.md)
- **Operations Runbook (Student Deliverable):** [`docs/runbook.md`](./docs/runbook.md)

---

## Repository Layout

```text
spark-lakehouse-starter/
├── .github/workflows/ci.yml      # Out-of-the-box CI & security workflow (uv, pytest, Gitleaks, Semgrep, Trivy)
├── .gitleaks.toml                # Gitleaks secret scan configuration
├── .semgrepignore                # Semgrep OSS exclusion list
├── docker/
│   ├── airflow/Dockerfile        # Airflow 2.10.5 (LocalExecutor) + PySpark 3.5.5 + Delta JARs
│   ├── reporting/Dockerfile      # Streamlit + DuckDB (with pre-installed delta extension)
│   └── spark/Dockerfile          # Spark 3.5.5 + Delta Lake 3.3.0 + Hadoop-AWS 3.3.4 JARs
├── docker-compose.yml            # Reproducible stack (+ optional --profile minio)
├── pyproject.toml                # Python dependency specification & pytest/ruff config
├── uv.lock                       # Reproducible dependency lockfile
├── .env.example                  # Environment variable template
├── scripts/
│   ├── download_data.py          # Manifest-driven Cloudflare R2 downloader & verifier
│   ├── download_data.sh          # Linux/macOS wrapper (uses uv / python3 / docker)
│   └── download_data.ps1         # Windows PowerShell wrapper (uses uv / python / docker)
├── dags/
│   └── medallion_daily_dag.py    # Parameterized Bronze/Silver/Gold DAG with DQ gates
├── spark_jobs/
│   ├── common/spark_session.py   # Shared Delta/S3A SparkSession builder & path helpers
│   ├── bronze/                   # Ingestion jobs for all ten datasets
│   ├── silver/                   # Cleansed dimensions, facts, SCD2 and quarantine
│   └── gold/                     # Five required Gold marts + survey comments
├── dq/
│   ├── framework.py              # `DQCheckResult`, `dq_audit_results` Delta writer, gate runner
│   ├── checks.py                 # Reusable DQ checks
│   ├── run_gate.py               # Bronze, Silver and Gold gate entry point
│   └── gold_gate.py              # Gold schema, key and business rules
├── reporting/
│   ├── db.py                     # DuckDB `delta_scan` helper
│   ├── app.py                    # Streamlit Home and four dashboard tabs
│   ├── finance.py                # Project profitability and department expenses
│   ├── hr.py                     # eNPS, attrition and survey comments
│   ├── crm.py                    # Client engagement
│   └── dq_health.py              # Pipeline DQ monitoring
├── tests/
│   ├── conftest.py               # PySpark local session fixture
│   ├── test_clients_pipeline.py  # Working tests for reference `clients` Bronze/Silver & DQ audit
│   ├── test_download_data.py     # Unit tests for manifest-driven R2 downloader & verification
│   ├── test_gold_*.py            # Gold marts and DQ gate tests
│   ├── test_dq_framework.py      # Audit history test
│   └── test_*.py                 # Additional Silver and HR tests
└── docs/
    ├── STUDENT_ASSIGNMENT.md
    ├── SANITY_CHECKS.md
    ├── architecture.md
    └── runbook.md
```

---

## Quickstart

### 1. Prerequisites
- **Docker Desktop** with **Docker Compose v2** (`docker compose`)
- *(Optional)* [`uv`](https://docs.astral.sh/uv/) for local linting/formatting without containers

> **Windows Note:** Running Spark and `pytest` inside the provided Docker containers avoids local Hadoop `winutils.exe` and JVM version issues.

### 2. Configure & Start the Local Stack
```bash
cp .env.example .env
docker compose up -d --build
```
*(To also start a local S3-compatible MinIO server, run `docker compose --profile minio up -d --build`.)*

### 3. Download & Verify the Landing Dataset
The course dataset contains **200 development days** (`2026-01-01` – `2026-07-19`) distributed via **Cloudflare R2** using a SHA-256 manifest (`MANIFEST.sha256`) under `R2_PREFIX=course-2026`. *(An additional **70-day holdout**, `2026-07-20` – `2026-09-27`, is reserved for final grading and out-of-time evaluation.)*

Fill in the `R2_*` variables provided by your instructor in `.env`, then run:

**macOS / Linux / Git Bash:**
```bash
./scripts/download_data.sh
```

**Windows (PowerShell):**
```powershell
.\scripts\download_data.ps1
```

*(Both wrappers invoke `scripts/download_data.py`, which reads `MANIFEST.sha256` from Cloudflare R2, downloads and SHA-256-verifies the listed archive before extracting it into `./data/landing`, and checks all 10 required dataset folders. Pass `--verify-only` / `-VerifyOnly` to re-verify locally without downloading, or `--url` / `-Url` for a direct HTTP mirror.)*

### 4. Run the Reference `clients` Mini-Pipeline (Optional Smoke Test)
```bash
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/bronze/ingest_clients.py \
  --batch-date 2026-01-01

docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_clients.py \
  --batch-date 2026-01-01
```

### 5. Run Unit Tests
```bash
docker compose run --rm spark-master pytest -v
```

### 6. Daily Pipeline and Reporting

The `medallion_daily_pipeline` DAG wires Bronze ingestion, Silver transformations, six Gold jobs and their DQ gates. Use the Airflow UI at `http://localhost:8080` or the trigger command in [the runbook](docs/runbook.md). The reference clients mini-pipeline alone does not populate the dashboards.

After the required Gold and DQ data has been published, start the reporting service:

```bash
docker compose up -d --build reporting
```

Open `http://localhost:8501`. The Home page displays table availability and row counts. The sidebar refresh reloads published Delta data. For isolated test roots and targeted validation commands, see the runbook. Do not commit `.env`, downloaded data, or generated Lakehouse outputs.

---

## CI & Security Checks

An out-of-the-box GitHub Actions workflow ([`.github/workflows/ci.yml`](./.github/workflows/ci.yml)) runs automatically on pushes and pull requests to `main` and `develop` without requiring paid tokens or external SaaS licenses:

| Job | Checks |
| :--- | :--- |
| **`lint-and-uv`** | `uv lock --check`, `uv sync --frozen --dev`, `ruff check .`, `ruff format --check .`, `bash -n scripts/download_data.sh`, `docker compose config --quiet` |
| **`unit-tests`** | `uv run pytest -v` on Python 3.11 + Temurin Java 17 |
| **`gitleaks`** | Full Git history secret scan via OSS Gitleaks binary ([`.gitleaks.toml`](./.gitleaks.toml)) |
| **`semgrep`** | OSS SAST across Python, Dockerfiles, Compose, and secrets (`semgrep scan`) |
| **`trivy`** | `CRITICAL,HIGH` vulnerability, secret, and Dockerfile/Compose IaC scans (`aquasecurity/trivy-action`) |

Run the local `uv` and Ruff checks before committing:
```bash
uv lock --check
uv run --no-project --with ruff ruff check .
uv run --no-project --with ruff ruff format --check .
```

---

## Local Service URLs

| Service | URL | Credentials |
| :--- | :--- | :--- |
| **Apache Airflow** | http://localhost:8080 | `admin` / `admin` |
| **Spark Master UI** | http://localhost:8081 | — |
| **Spark Worker UI** | http://localhost:8082 | — |
| **Spark History Server** | http://localhost:18080 | — |
| **Streamlit Reporting UI** | http://localhost:8501 | — |
| **MinIO Console** *(optional)* | http://localhost:9001 | `minioadmin` / `minioadmin` |

---

## Starter Components and Project Status

### Provided in Starter
- Dockerized **Spark 3.5.5 + Delta Lake 3.3.0 + Airflow 2.10.5 + DuckDB/Streamlit** environment (with JARs pre-baked for offline execution)
- Manifest-driven Cloudflare R2 dataset download & verification scripts (`scripts/download_data.{py,sh,ps1}`)
- Shared `SparkSession` builder (`spark_jobs/common/spark_session.py`)
- Reference Bronze → Silver mini-pipeline for **`clients`** (`ingest_clients.py` & `transform_clients.py`), `dq_audit_results` schema/writer (`dq/framework.py`), and unit tests (`tests/test_clients_pipeline.py`)
- Parameterized Airflow DAG skeleton (`dags/medallion_daily_dag.py`) and Streamlit overview skeleton (`reporting/app.py`)

### Project status

- **Bronze:** ingestion jobs for all ten source datasets.
- **Silver:** clients, projects, daily FX, invoices, expenses, CRM events, survey responses/answers, employee SCD2 history and timesheets; applicable quarantine outputs and validation.
- **Gold:** five required marts (project profitability, department finance, client engagement, HR eNPS analytics and point-in-time employee churn features) plus an additional written survey comments table.
- **Data quality:** Bronze/Silver gates, Gold schema/key/business rules, and a Delta audit history keyed by run and check.
- **Reporting:** Home / Overview and four interactive dashboards, with filters, charts and displayed-table CSV exports. DuckDB reads only Gold and DQ tables.
- **Orchestration:** Bronze, Silver and Gold jobs and DQ gates are wired in Airflow. The final reporting-refresh task remains an `EmptyOperator`.

Individual Gold tests and local sample dashboard checks have been performed. The Gold sample gate recorded 86 passing checks. Full 14-day end-to-end Airflow verification, the 200-day development backfill, historical replay and holdout readiness, and final dashboard reconciliation remain integration tasks. See [architecture.md](docs/architecture.md) for formulas and design assumptions and [runbook.md](docs/runbook.md) for reproducible commands and recorded sample results.
