# EDA Automation Pipeline — Apache Airflow

An automated Exploratory Data Analysis (EDA) pipeline built with **Apache Airflow 2.8.1**, containerised with Docker Compose. The pipeline runs daily, picks up the latest CSV file, cleans it (deduplication + outlier removal), and saves a ready-to-use output file — with zero manual intervention.

---

## Table of Contents

- [Overview](#overview)
- [Pipeline Architecture](#pipeline-architecture)
- [Task Reference](#task-reference)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [How It Works](#how-it-works)
- [Output](#output)
- [Dashboard](#dashboard)
- [Dependencies](#dependencies)

---

## Overview

| Property | Value |
|---|---|
| DAG ID | `eda_automation_pipeline` |
| Schedule | `@daily` (runs at 06:00 UTC) |
| Airflow Version | 2.8.1 |
| Python Version | 3.11 |
| Executor | LocalExecutor |
| Max Active Runs | 1 |

The pipeline performs the following steps on every run:

1. **Discovers** the latest CSV in `/data`
2. **Deduplicates** exact row matches
3. **Removes outliers** from all numeric columns using the IQR method
4. **Saves** the cleaned file to `/data/cleaned/`
5. **Prints** a full summary to the task logs

---

## Pipeline Architecture

```
find_latest_csv (ShortCircuitOperator)
        │
        ├─ No CSV found → all downstream tasks SKIPPED (pipeline stops cleanly)
        │
        ▼
check_and_remove_duplicates (PythonOperator)
        │
        ▼
remove_outliers (PythonOperator)
        │
        ▼
print_summary (PythonOperator)
```

---

## Task Reference

### `find_latest_csv` — ShortCircuitOperator
Scans `DATA_DIR` (`/opt/airflow/data`) for all `*.csv` files and selects the most recently modified one.

- Returns `True` → pipeline continues, CSV path pushed to XCom
- Returns `False` → all downstream tasks are automatically skipped

### `check_and_remove_duplicates` — PythonOperator
Loads the CSV with pandas, identifies and drops exact duplicate rows, then saves an intermediate file to `/tmp/eda_deduped.csv`.

- Pushes `deduped_path` and `dupes_removed` count to XCom

### `remove_outliers` — PythonOperator
Iterates over every numeric column and applies the **IQR fence method**:

```
Lower fence = Q1 − 1.5 × IQR
Upper fence = Q3 + 1.5 × IQR
```

Rows outside the fence on **any** numeric column are removed. NaN values are preserved (not treated as outliers). The cleaned DataFrame is saved to `CLEANED_DIR`.

- Pushes `cleaned_path`, `outliers_removed`, and `final_rows` to XCom

### `print_summary` — PythonOperator
Pulls all XCom values from upstream tasks and prints a structured summary to the Airflow task logs:

```
==================================================
  EDA PIPELINE SUMMARY
==================================================
  Source file        : sales_data.csv
  Duplicates removed : 12
  Outliers removed   : 46
  Final clean rows   : 942
  Output saved to    : /opt/airflow/data/cleaned/sales_data_cleaned.csv
==================================================
```

---

## Project Structure

```
eda_airflow_copy/
├── dags/
│   └── eda_automation_dag.py   # Main DAG definition
├── data/                       # Drop input CSV files here
│   └── cleaned/                # Cleaned CSVs are saved here (auto-created)
├── logs/                       # Airflow task logs (auto-created)
├── plugins/                    # Custom Airflow plugins (empty by default)
├── docker-compose.yml          # Full stack: Postgres + Airflow
├── requirements.txt            # Python dependencies
└── README.md
```

---

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) ≥ 24
- [Docker Compose](https://docs.docker.com/compose/install/) ≥ 2.x
- At least **4 GB RAM** allocated to Docker

---

## Quick Start

**1. Clone the repository**

```bash
git clone <your-repo-url>
cd eda_airflow_copy
```

**2. Set the Airflow UID (Linux only)**

```bash
echo -e "AIRFLOW_UID=$(id -u)" > .env
```

**3. Drop a CSV file into the data directory**

```bash
cp /path/to/your/file.csv ./data/
```

**4. Start the stack**

```bash
docker-compose up -d
```

The `airflow-init` service will initialise the database and create the admin user automatically. This takes ~30 seconds on first run.

**5. Open the Airflow UI**

```
http://localhost:8080
Username: admin
Password: admin
```

**6. Trigger the DAG**

The DAG runs automatically on its `@daily` schedule. To run it immediately, click the **▶ Trigger DAG** button in the UI, or use the CLI:

```bash
docker exec -it eda_airflow_scheduler airflow dags trigger eda_automation_pipeline
```

**7. Check the output**

```bash
ls ./data/cleaned/
# sales_data_cleaned.csv
```

---

## Configuration

Core paths and settings live at the top of `dags/eda_automation_dag.py`:

```python
DATA_DIR    = "/opt/airflow/data"      # Input directory (mapped from ./data)
CLEANED_DIR = "/opt/airflow/data/cleaned"  # Output directory
```

Airflow settings are controlled via environment variables in `docker-compose.yml`:

| Variable | Default | Description |
|---|---|---|
| `AIRFLOW__CORE__EXECUTOR` | `LocalExecutor` | Task executor type |
| `AIRFLOW__CORE__LOAD_EXAMPLES` | `false` | Disable example DAGs |
| `AIRFLOW__SCHEDULER__DAG_DIR_LIST_INTERVAL` | `10` | Seconds between DAG re-scans |
| `AIRFLOW__WEBSERVER__SECRET_KEY` | `eda-automation-secret` | Change in production |

**Default args (per task):**

| Property | Value |
|---|---|
| Owner | `data-team` |
| Retries | 1 |
| Retry delay | 3 minutes |

---

## How It Works

### Short-Circuit Behaviour
`find_latest_csv` uses Airflow's `ShortCircuitOperator`. If no CSV is present in the data directory, it returns `False` and all downstream tasks are marked `SKIPPED` — the pipeline exits cleanly without errors.

### XCom Data Flow
Tasks communicate via Airflow XCom:

```
find_latest_csv      → csv_path, csv_name
check_and_remove_duplicates → deduped_path, dupes_removed
remove_outliers      → cleaned_path, outliers_removed, final_rows
```

### Outlier Detection (IQR Method)
The IQR method is applied independently to each numeric column. A row is dropped if any of its numeric values fall outside the fence for that column. Missing values (`NaN`) are not counted as outliers and are retained.

---

## Output

The cleaned file is saved as:

```
/opt/airflow/data/cleaned/<original_name>_cleaned.csv
```

For example: `sales_data.csv` → `sales_data_cleaned.csv`

**Example run metrics (sales_data.csv):**

| Metric | Value |
|---|---|
| Raw rows | 1,000 |
| Duplicates removed | 12 |
| Outliers removed (IQR) | 46 |
| Final clean rows | 942 |

---

## Dashboard

A visual pipeline dashboard (`eda_pipeline_dashboard.html`) is included. Open it in any browser for a read-only summary of the last run, including task graph, duplicate check results, and per-column outlier breakdown.

---

## Dependencies

**Python (installed at runtime via `_PIP_ADDITIONAL_REQUIREMENTS`):**

| Package | Version |
|---|---|
| apache-airflow | 2.8.1 |
| apache-airflow-providers-postgres | latest |
| pandas | ≥ 2.0.0 |
| numpy | ≥ 1.24.0 |
| scikit-learn | ≥ 1.3.0 |
| matplotlib | ≥ 3.7.0 |
| seaborn | ≥ 0.12.0 |

**Infrastructure:**

| Service | Image |
|---|---|
| Airflow Webserver | `apache/airflow:2.8.1-python3.11` |
| Airflow Scheduler | `apache/airflow:2.8.1-python3.11` |
| Metadata Database | `postgres:15` |

---

## Stopping the Stack

```bash
docker-compose down          # Stop containers, keep data
docker-compose down -v       # Stop containers and delete all volumes
```
