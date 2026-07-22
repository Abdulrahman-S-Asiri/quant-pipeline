# Project Structure

This project is organized by purpose. Start from the top-level folders first,
then open individual files only when you need that part.

## Recommended Reading Order

```text
1. README.md
2. docs/hadoop-hive-airflow.md
3. docs/hadoop-hive-airflow-runbook.md
4. airflow/dags/market_prices_dag.py
5. market_pipeline/
```

## Folder Map

```text
market_pipeline/      Python code for the data pipeline
airflow/              Airflow image and workflow definitions
  dags/               Airflow workflow definitions
hadoop/               Hadoop and Hive container configuration
  config/             Hadoop and Hive configuration files
hive/                 Hive image extension for PostgreSQL metastore support
scripts/              Manual PowerShell helpers and Windows stack launcher
docs/                 Learning guides and runbooks
tests/                Unit tests for important Python logic
```

Root files stay at the top because they are project entry points:

```text
README.md
.env.example
requirements.txt
docker-compose.yml
docker-compose.airflow.yml
```

## `market_pipeline/`

This is the core project code.

```text
symbols_config.py     List of tracked stock symbols
symbols_dataset.py    Converts symbol config into a table-like dataset
extract.py            Fetches and normalizes Alpha Vantage price data
warehouse.py          Writes clean Parquet datasets
hdfs_client.py        Uploads Parquet files to Hadoop HDFS
hive_client.py        Creates and validates Hive tables
```

Data flow through these files:

```text
symbols_config.py
  -> extract.py
  -> warehouse.py
  -> hdfs_client.py
  -> hive_client.py
```

## `scripts/`

These files are manual helper commands. They are not the main scheduled
pipeline.

```text
query_hive.py         Query recent prices from Hive
chart_prices.py       Build a chart from Hive data
start-stack.bat       Start the local Docker Compose stack on Windows
```

Run them from the project root:

```powershell
.\.venv\Scripts\python.exe -m scripts.query_hive
```

```powershell
.\.venv\Scripts\python.exe -m scripts.chart_prices
```

The chart is saved to `artifacts/charts/all_symbols_close.png` by default.

To start the stack with the Windows helper:

```powershell
.\scripts\start-stack.bat
```

## `airflow/dags/`

Airflow reads this folder.

```text
market_prices_dag.py
```

This is the production-style entry point. It connects the pipeline steps:

```text
fetch_transform_write_parquet
upload_parquet_to_hdfs
create_hive_market_tables
validate_hive_prices
```

The Airflow image is built from `airflow/Dockerfile`.

## `hadoop/config/`

These files configure the local Hadoop and Hive containers.

```text
core-site.xml
hdfs-site.xml
hive-site.xml
mapred-site.xml
```

Most learning work does not start here. Open these only when you need to
understand HDFS or Hive container configuration.

## `hive/`

`hive/Dockerfile` extends the official Hive image with the pinned PostgreSQL
JDBC driver required by the Hive Metastore.

## `docs/`

```text
hadoop-hive-airflow.md          Concept guide
hadoop-hive-airflow-runbook.md  Start, run, verify, stop, reset, troubleshoot
project-structure.md            This file
```

## `tests/`

Tests focus on logic that should stay correct:

```text
test_market_transform.py
```

Run:

```powershell
.\.venv\Scripts\python.exe -m unittest
```

## Where New Files Should Go

Use these rules:

```text
Pipeline logic       -> market_pipeline/
Manual command       -> scripts/
Windows stack runner -> scripts/start-stack.bat
Airflow workflow     -> airflow/dags/
Airflow image        -> airflow/Dockerfile
Hadoop/Hive config   -> hadoop/config/
Hive image extension -> hive/Dockerfile
Learning notes       -> docs/
Tests                -> tests/
```

Do not put generated data, secrets, or local outputs in these folders.
