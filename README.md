# Quant Pipeline

A learning-focused data engineering project for daily stock prices. It fetches
Alpha Vantage data, transforms it with Python, writes Parquet files to HDFS,
and exposes them through Hive SQL. Airflow runs the full workflow as the
`market_daily_prices` DAG.

```text
Alpha Vantage API -> Python -> Parquet -> HDFS -> Hive SQL
                                      ^
                                Airflow orchestrates
```

## Start Here

1. Read [the concept guide](docs/hadoop-hive-airflow.md) to understand the
   pipeline and its services.
2. Follow [the runbook](docs/hadoop-hive-airflow-runbook.md) to start, run,
   verify, stop, or reset the stack.
3. Use [the project structure guide](docs/project-structure.md) when you need
   to find a component.
4. اقرأ [دليل التشغيل اليومي بالعربية](docs/arabic-startup-guide.md) لخطوات
   التشغيل والتحقق والإيقاف بالعربية.

## Requirements

- Docker Desktop
- Python 3.11 or 3.12 for local scripts (3.12 matches the Airflow image)
- An Alpha Vantage API key

## Quick Start

Create a Docker Compose environment file and add your API key:

```powershell
Copy-Item .env.example .env
```

```text
ALPHAVANTAGE_API_KEY=your_real_key_here
AIRFLOW_UID=50000
HDFS_USER=airflow
```

Do not commit `.env` or a real API key.

Docker Compose reads `.env` and passes the key to Airflow. Direct local Python
execution does not read `.env`; set the key in the active PowerShell session
before running extraction code:

```powershell
$env:ALPHAVANTAGE_API_KEY = "your_real_key_here"
```

Start the local stack:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

On Windows, `scripts/start-stack.bat` runs the same command from the project
root:

```powershell
.\scripts\start-stack.bat
```

Open Airflow at `http://localhost:8080`, sign in with `airflow` / `airflow`,
and trigger `market_daily_prices`.

## Local Python

```powershell
# Use Python 3.12 when available; Python 3.11 also works.
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m unittest
```

`requirements.txt` is the shared dependency manifest for local scripts and the
Airflow image.

If you only have Python 3.11, replace `-3.12` with `-3.11`. Python 3.13 is not
supported by the pinned PyArrow version; install Python 3.11 or 3.12 instead.

## Project Layout

- `airflow/dags/market_prices_dag.py` is the scheduled Airflow workflow.
- `airflow/Dockerfile` builds the Airflow image.
- `hadoop/config/` contains the Hadoop and Hive container configuration.
- `market_pipeline/` contains the reusable Python pipeline code.
- `scripts/` contains manual helpers and the Windows stack launcher.

## Data Locations

- Hive database: `market`
- Hive tables: `market.symbols`, `market.prices`
- HDFS paths: `/warehouse/market/symbols`, `/warehouse/market/prices`

The detailed runbook includes query, chart, verification, shutdown, reset, and
troubleshooting commands.
