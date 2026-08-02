# Quant Pipeline 101 — The Full Project Guide

> النسخة العربية من هذا الدليل: [README101.ar.md](README101.ar.md)

This guide explains the whole project from the very beginning to where it stands today. It assumes you know some Python and some SQL, but nothing about Hadoop, Hive, or Airflow.

Read it top to bottom once. After that, use it as a map.

## How to read this guide

The project has three levels of documentation. Use the right one for the job.

| Document | Use it when you want to |
| --- | --- |
| **`README101.md`** (this file) | Understand the project — what it is, why each tool is here, and what every file does |
| [`README.md`](README.md) | Look up a command, a port, a setting, or a table schema |
| [`docs/`](docs/) | Go deeper on one topic, or follow the Arabic run guide |
| [`CHANGELOG.md`](CHANGELOG.md) | See what changed and when |

If you only have five minutes, read [What this project is](#what-this-project-is) and [The whole flow in one picture](#the-whole-flow-in-one-picture).

---

## Table of contents

1. [What this project is](#what-this-project-is)
2. [The whole flow in one picture](#the-whole-flow-in-one-picture)
3. [The stack, tool by tool](#the-stack-tool-by-tool)
4. [How the project got here](#how-the-project-got-here)
5. [Before you start](#before-you-start)
6. [Installation and setup](#installation-and-setup)
7. [Your first run](#your-first-run)
8. [What just happened](#what-just-happened)
9. [Check that it worked](#check-that-it-worked)
10. [Understanding the code, file by file](#understanding-the-code-file-by-file)
11. [The two Hive tables](#the-two-hive-tables)
12. [Configuration reference](#configuration-reference)
13. [Running pieces without Airflow](#running-pieces-without-airflow)
14. [Build, test, and check commands](#build-test-and-check-commands)
15. [Project layout](#project-layout)
16. [Common tasks](#common-tasks)
17. [Troubleshooting](#troubleshooting)
18. [Limits and security](#limits-and-security)
19. [Contributing](#contributing)
20. [Glossary](#glossary)
21. [License](#license)

---

## What this project is

Quant Pipeline is a **local data engineering project built for learning**. It runs a small but complete data warehouse on one computer.

Every day it does the same eight things:

1. Gets daily stock prices from the Alpha Vantage API.
2. Checks and cleans the open, high, low, close, and volume values.
3. Builds two clean tables: `symbols` and `prices`.
4. Saves them as Parquet files on disk.
5. Uploads those files to Hadoop HDFS.
6. Creates two Hive tables that point at the HDFS files.
7. Checks that every stock has at least one price row.
8. Lets you query the result with SQL, or draw a chart.

Airflow runs steps 1 to 7 in the right order, retries failures, and shows you what happened.

The project tracks four stocks by default: `IBM`, `GOOGL`, `TSLA`, and `NVDA`.

### What it deliberately does not include

This list matters as much as the feature list. The project stays small on purpose.

- No Spark.
- No YARN cluster.
- No cloud services.
- No streaming or real-time data.
- No custom web app — you use the Airflow and Hadoop screens that come built in.
- No production security setup.

> This project is for local learning. It is not ready for production use or the public internet.

---

## The whole flow in one picture

```mermaid
flowchart TD
    API["Alpha Vantage API<br/>TIME_SERIES_DAILY"] --> PY["Python + pandas<br/>fetch, validate, clean"]
    PY --> PQ["Local Parquet files<br/>short temporary step"]
    PQ --> HDFS["Hadoop HDFS<br/>/warehouse/market"]
    HDFS --> HIVE["Hive external tables<br/>market.symbols, market.prices"]
    HIVE --> USE["Beeline SQL<br/>query_hive.py<br/>chart_prices.py"]

    AF["Airflow DAG<br/>market_daily_prices"] -. task 1 .-> PY
    AF -. task 2 .-> HDFS
    AF -. task 3 .-> HIVE
    AF -. task 4 .-> HIVE

    APG[("Airflow PostgreSQL<br/>Airflow state only")] -. supports .-> AF
    HPG[("Hive PostgreSQL<br/>table metadata only")] -. supports .-> HIVE
```

The single most important thing to understand from this diagram:

> **PostgreSQL never stores stock prices.** There are two PostgreSQL databases in the stack. One holds Airflow's own state. The other holds Hive's table definitions. The market data itself lives as Parquet files inside HDFS.

Beginners often assume the database holds the data. Here, HDFS holds the data and Hive only holds the *description* of that data.

---

## The stack, tool by tool

| Tool | Pinned version | Its job here |
| --- | --- | --- |
| Python + pandas | pandas `2.1.4` | Fetch, validate, and reshape the API response |
| PyArrow | `16.1.0` | Write pandas tables to Parquet |
| Parquet | — | The on-disk file format for clean data |
| Hadoop HDFS | `3.5.0` | Store the Parquet files |
| Hive | `4.2.0` | Put SQL tables on top of those files |
| Airflow | `2.10.5-python3.12` | Run, schedule, retry, and display the four steps |
| PostgreSQL | `16` (×2) | Metadata only — Airflow state and the Hive metastore |
| PostgreSQL JDBC | `42.7.8` | Lets the Hive metastore talk to its PostgreSQL |
| Docker Compose | — | Run all of the above on one machine |
| Matplotlib | `3.10.9` | Draw the local closing-price chart |

### Why each one

**pandas** — the API returns nested JSON with awkward key names like `"1. open"`. pandas turns that into a table in a few lines and handles the type conversions.

**Parquet** — a column-based file format made for analytics. It is better than CSV here for two reasons: Hive reads it efficiently, and it stores the schema inside the file so column types never get guessed wrong.

**HDFS** — the storage layer. It is a distributed filesystem, so it teaches the real pattern even though this project runs a single NameNode and a single DataNode with one copy of each block.

**Hive** — the SQL layer. Hive does not move or copy the data. It stores a *table definition* that says "there are Parquet files at this HDFS path, and these are their columns." Then you can run normal SQL against them.

**Airflow** — the orchestrator. It does not touch the market data itself. It runs the tasks in order, retries a failed task twice, and gives you a screen showing green and red boxes.

**PostgreSQL** — required by Airflow and by the Hive metastore to store their own internal state. Nothing more.

**Docker Compose** — Hadoop, Hive, and Airflow are each awkward to install directly. Compose starts all of them, wires up the network, and lets you throw it all away with one command.

---

## How the project got here

The project did not start with Hadoop.

The first design was simple:

```text
Alpha Vantage API -> Python -> PostgreSQL
```

That works, but it teaches nothing about the tools used in real data platforms. So the storage layer was replaced:

```text
Alpha Vantage API -> Python -> Parquet files -> Hadoop HDFS -> Hive SQL
```

PostgreSQL stayed in the stack, but its role changed completely — from *the data warehouse* to *a metadata store for two services*.

Two honest notes about this history:

- This migration is recorded in [`docs/hadoop-hive-airflow.md`](docs/hadoop-hive-airflow.md), but it **happened before the first commit**. The very first commit in this repository already uses HDFS and Hive, so you will not find the PostgreSQL warehouse version in git history.
- Everything that *is* in git history is listed in [`CHANGELOG.md`](CHANGELOG.md).

---

## Before you start

| Requirement | Why it is needed |
| --- | --- |
| Docker Desktop, set to Linux containers | Runs Hadoop, Hive, Airflow, and PostgreSQL |
| Internet access | Downloads the Docker images and the daily price data |
| A free Alpha Vantage API key | Required to get market data |
| Python 3.11 or 3.12 | Only needed for local scripts and tests |

Python 3.12 is the best match, because the Airflow image uses it.

> Do **not** use Python 3.13. The pinned PyArrow `16.1.0` has no build for it, and the install will fail.

These local ports must be free before you start:

| Port | Service |
| --- | --- |
| `8080` | Airflow web screen |
| `9870` | HDFS NameNode screen and WebHDFS |
| `8020` | HDFS file service |
| `9083` | Hive Metastore |
| `10000` | Hive SQL service (HiveServer2) |
| `10002` | HiveServer2 status screen |

---

## Installation and setup

Run every command from the project root.

### 1. Get an API key

Create a free key at [alphavantage.co](https://www.alphavantage.co/support/#api-key). The free tier is enough for this project.

### 2. Create your local settings file

```powershell
Copy-Item .env.example .env
```

Open `.env` and replace the placeholder:

```text
ALPHAVANTAGE_API_KEY=your_real_key_here
AIRFLOW_UID=50000
HDFS_USER=airflow
```

> `.env` is ignored by Git. Never put a real key in the code, in the README, in a log, or in a commit. If a key is ever exposed, rotate it at alphavantage.co.

### 3. Start the stack

First start, or after any change to a Dockerfile or to `requirements.txt`:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

Every start after that can skip the rebuild:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

On Windows there is a helper that always rebuilds:

```powershell
.\scripts\start-stack.bat
```

The first build takes several minutes. It pulls the Hadoop, Hive, PostgreSQL, and Airflow images and downloads the PostgreSQL JDBC driver for Hive.

### 4. Check the services came up

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps -a
```

Most services should show `Up`.

> `hadoop-storage-init` and `airflow-init` showing `Exited (0)` is **normal and expected**. They are one-shot setup jobs that run once and finish. `hadoop-storage-init` fixes the ownership of the Hadoop data folders, and `airflow-init` prepares the Airflow database and admin user.

---

## Your first run

Open [http://localhost:8080](http://localhost:8080) and sign in with the local account:

```text
Username: airflow
Password: airflow
```

Then:

1. Find the DAG named `market_daily_prices`.
2. It starts paused. Turn it on with the toggle on the left.
3. Select **Trigger DAG**.
4. Open the **Grid** or **Graph** view.
5. Wait until all four boxes turn green.

A **DAG** is Airflow's word for a workflow. **Trigger DAG** starts one run of it.

The four tasks run strictly in order:

```text
fetch_transform_write_parquet
  -> upload_parquet_to_hdfs
    -> create_hive_market_tables
      -> validate_hive_prices
```

The first task is the slow one. It waits 15 seconds between stocks so it stays inside the Alpha Vantage rate limit, so expect roughly a minute for four stocks.

The DAG is scheduled `@daily`. It does not backfill old dates, and only one run can be active at a time. A failed task retries twice, waiting two minutes between attempts.

---

## What just happened

Here is the same run again, this time naming the function that does each piece of work.

**Task 1 — `fetch_transform_write_parquet`**

- Reads the API key. An Airflow Variable named `ALPHAVANTAGE_API_KEY` wins if it exists; otherwise the value from `.env` is used.
- `fetch_prices_for_tickers()` loops over the four tickers and calls the Alpha Vantage `TIME_SERIES_DAILY` endpoint once per ticker, sleeping 15 seconds between calls.
- `normalize_daily_prices()` renames `"1. open"` to `open` and so on, checks that no OHLCV field is missing, casts prices to `float` and volume to `int64`, sorts by date, and adds `symbol` and `price_date` columns.
- `get_symbols_dataframe()` builds the small symbols table from `SYMBOLS`.
- `write_local_warehouse()` deletes the output folder if it exists, recreates it, and writes two Parquet files.

**Task 2 — `upload_parquet_to_hdfs`**

- `upload_market_warehouse()` talks to HDFS over the **WebHDFS REST API**, not the `hdfs` command-line tool.
- It creates `/warehouse/market`, then for each of `symbols` and `prices`: deletes the folder recursively, recreates it, asks HDFS to create the file (which answers with a `307` redirect to a DataNode), and uploads the bytes to that address.

**Task 3 — `create_hive_market_tables`**

- `create_market_tables()` connects to HiveServer2 with PyHive over Thrift.
- It runs `CREATE DATABASE IF NOT EXISTS market`, then drops and recreates both tables as `EXTERNAL` tables pointing at the HDFS folders.
- `EXTERNAL` matters: dropping the table removes only the definition, never the files.

**Task 4 — `validate_hive_prices`**

- `validate_market_tables()` runs `SELECT symbol, COUNT(*) FROM market.prices GROUP BY symbol`.
- If any expected ticker has zero rows, it raises `Missing Hive prices for: ...` and the task turns red.

---

## Check that it worked

List the files that landed in HDFS:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec namenode hdfs dfs -ls -R /warehouse/market
```

You should see a `symbols` folder and a `prices` folder, each holding one Parquet file.

List the Hive tables:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SHOW TABLES IN market;"
```

Read some actual rows:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SELECT symbol, price_date, close FROM market.prices LIMIT 10;"
```

You can also browse the stored files in a browser at [http://localhost:9870](http://localhost:9870) under **Utilities → Browse the file system**.

---

## Understanding the code, file by file

This section follows the data, not the alphabet. Read the files in this order and the project will make sense.

### 1. [`market_pipeline/symbols_config.py`](market_pipeline/symbols_config.py)

The **single source of truth** for which stocks the project tracks.

```python
SYMBOLS = [
    {"symbol": "IBM", "company_name": "International Business Machines", "sector": "Technology"},
    ...
]
TICKERS = [s["symbol"] for s in SYMBOLS]
```

`TICKERS` is *derived* from `SYMBOLS`, so there is no second list anywhere that could fall out of sync. This is the only file you edit to change the stock list.

### 2. [`market_pipeline/symbols_dataset.py`](market_pipeline/symbols_dataset.py)

Turns that config list into a pandas DataFrame.

- `get_symbols_dataframe()` builds the frame, then **fails loudly** if a requested ticker has no metadata — you get `Missing symbol metadata for requested tickers: ...` rather than a silently empty table.
- Output is sorted by `symbol` so the result is stable between runs.

### 3. [`market_pipeline/extract.py`](market_pipeline/extract.py)

Everything that touches the Alpha Vantage API.

| Function | What it does |
| --- | --- |
| `get_api_key()` | Returns the passed key, else `ALPHAVANTAGE_API_KEY`, else raises |
| `normalize_daily_prices()` | Turns one API response into a clean DataFrame |
| `fetch_daily_prices()` | One HTTP call for one ticker, with a 10-second timeout |
| `fetch_prices_for_tickers()` | Loops over tickers, sleeping between them |
| `run_extract()` | Convenience wrapper that prints a row count |

The cleaning work in `normalize_daily_prices()` is worth reading closely:

```python
df = df.rename(columns={"1. open": "open", "2. high": "high", ...})

missing = {"open", "high", "low", "close", "volume"} - set(df.columns)
if missing:
    raise RuntimeError(f"[{symbol}] missing price fields: {sorted(missing)}")

df = df.astype({"open": float, ..., "volume": "int64"})
df.index = pd.to_datetime(df.index)
df = df.sort_index()
df["price_date"] = df.index.strftime("%Y-%m-%d")
```

Line by line: rename the awkward API keys, refuse to continue if a price field is missing, force the correct types instead of leaving strings, sort oldest to newest, and store the date as a plain `YYYY-MM-DD` string.

**Two behaviors that differ by caller:**

- `fail_on_missing` defaults to `False` in this file, which means a ticker with no data prints a message and returns an empty frame. The Airflow DAG passes `True`, so in the scheduled pipeline it fails instead.
- `sleep_seconds` defaults to `2` here. The DAG passes `15`.

### 4. [`market_pipeline/warehouse.py`](market_pipeline/warehouse.py)

Joins the two datasets and writes the Parquet files.

- `build_market_datasets()` builds the symbols frame, fetches the prices, then sorts prices by `["symbol", "price_date"]`.
- `write_local_warehouse()` writes to `data/warehouse/latest/` by default.

The important detail is the first thing it does:

```python
if output_dir.exists():
    shutil.rmtree(output_dir)
```

**Every run wipes the output folder and starts fresh.** This is not an append. See [The two Hive tables](#the-two-hive-tables).

Output layout:

```text
<warehouse dir>/
  symbols/symbols.parquet
  prices/prices.parquet
```

### 5. [`market_pipeline/hdfs_client.py`](market_pipeline/hdfs_client.py)

Uploads those files to HDFS using the **WebHDFS REST API** over plain HTTP. There is no Hadoop client library and no `hdfs` binary needed on your machine — just `requests`.

`WebHdfsClient` offers three operations:

| Method | HTTP | Note |
| --- | --- | --- |
| `mkdirs()` | `PUT ?op=MKDIRS` | Creates a folder |
| `delete()` | `DELETE ?op=DELETE` | Recursive; a `404` is treated as success |
| `upload_file()` | `PUT ?op=CREATE` then `PUT` | Two steps — see below |

The two-step upload is how WebHDFS works. The first `PUT` goes to the NameNode, which answers `307 Temporary Redirect` with a `Location` header pointing at a DataNode. The bytes then go to that second address. The code checks for exactly `307` and fails clearly if it gets anything else.

`upload_market_warehouse()` is the function the DAG calls. For each dataset it runs delete → mkdirs → upload, so the HDFS folder always matches the local one.

### 6. [`market_pipeline/hive_client.py`](market_pipeline/hive_client.py)

Creates the tables and checks the result.

- `get_hive_connection()` connects with PyHive over Thrift to `HIVE_HOST:HIVE_PORT` using `NOSASL` — no authentication, which is fine only because this is local.
- `create_market_tables()` runs five statements: create the database, then drop and recreate each of the two tables as `EXTERNAL ... STORED AS PARQUET LOCATION '...'`.
- `validate_market_tables()` counts rows per symbol and raises if any expected ticker has none.

Note that `pyhive` is imported *inside* `get_hive_connection()`, not at the top of the file. That keeps the module importable — and the tests runnable — on a machine where PyHive is not installed.

### 7. [`airflow/dags/market_prices_dag.py`](airflow/dags/market_prices_dag.py)

The workflow definition, written with the Airflow TaskFlow API (`@dag` and `@task` decorators).

Three things in this file are easy to miss:

**It puts the project on the import path itself.**

```python
PROJECT_ROOT = Path("/opt/airflow/project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
```

The whole repository is bind-mounted into the container at `/opt/airflow/project`. This makes `import market_pipeline` work.

**Airflow Variables beat the `.env` file.**

```python
api_key = Variable.get("ALPHAVANTAGE_API_KEY", default_var=os.getenv("ALPHAVANTAGE_API_KEY"))
```

If you set an Airflow Variable with that name in the UI, it is used and `.env` is ignored.

**It overrides two library defaults** — `sleep_seconds=15` (instead of 2) and `fail_on_missing=True` (instead of `False`). The scheduled pipeline is slower and stricter than the same code run by hand.

DAG settings: `schedule="@daily"`, `catchup=False`, `max_active_runs=1`, `retries=2`, `retry_delay=2 minutes`, `start_date=2026-01-01`.

### 8. [`scripts/query_hive.py`](scripts/query_hive.py)

Prints the 10 newest `TSLA` rows.

It looks more complicated than a single `JOIN` would be, and that is deliberate. It runs two simple queries and does the sorting in Python instead of asking Hive to do a `JOIN` and an `ORDER BY`. On this local single-node setup with the `mr` execution engine, that is faster and more reliable.

### 9. [`scripts/chart_prices.py`](scripts/chart_prices.py)

Reads every row of `market.prices`, draws one closing-price line chart per ticker in a grid, and saves it:

```text
artifacts/charts/all_symbols_close.png
```

It creates the folder if needed, then also calls `plt.show()`, which opens a window when you run it on a desktop.

---

## The two Hive tables

| Table | Columns | HDFS location |
| --- | --- | --- |
| `market.symbols` | `symbol STRING`, `company_name STRING`, `sector STRING` | `/warehouse/market/symbols` |
| `market.prices` | `symbol STRING`, `price_date STRING`, `open DOUBLE`, `high DOUBLE`, `low DOUBLE`, `close DOUBLE`, `volume BIGINT` | `/warehouse/market/prices` |

### Why `price_date` is a STRING

It is stored as text in `YYYY-MM-DD` form, not as a Hive `DATE`. Because that format sorts correctly as text, `ORDER BY price_date` still gives the right answer, and the value survives the round trip through Parquet and Hive without any timezone surprises. The trade-off is that date arithmetic in SQL needs a cast first.

### Every run is a full replace

This is the single most important behavior to understand, and it is easy to get wrong:

| Layer | What happens on each run |
| --- | --- |
| Local Parquet folder | Deleted with `shutil.rmtree`, then rebuilt |
| HDFS `symbols/` and `prices/` | Deleted recursively, then recreated |
| Hive tables | `DROP TABLE`, then `CREATE EXTERNAL TABLE` |

Nothing is appended and no history is kept. Today's run replaces yesterday's data completely.

Two consequences worth knowing:

- **The replace is not atomic.** There is a short window where the HDFS folders are empty. A query running at that exact moment sees no rows.
- **Changing the ticker list rewrites everything.** A successful run after an edit to `SYMBOLS` leaves only the new list's data.

---

## Configuration reference

`.env` holds the three settings most people need:

| Name | Default | Use |
| --- | --- | --- |
| `ALPHAVANTAGE_API_KEY` | none — required | Your API key |
| `AIRFLOW_UID` | `50000` | User ID for the Airflow containers |
| `HDFS_USER` | `airflow` | User name sent with WebHDFS requests |

The Python code reads these as well. All have working defaults, so you rarely set them by hand:

| Name | Local default | Read in |
| --- | --- | --- |
| `MARKET_LOCAL_WAREHOUSE_DIR` | `data/warehouse/latest` | [warehouse.py:15](market_pipeline/warehouse.py#L15) |
| `HDFS_WEBHDFS_URL` | `http://localhost:9870/webhdfs/v1` | [hdfs_client.py:15](market_pipeline/hdfs_client.py#L15) |
| `HDFS_USER` | `airflow` | [hdfs_client.py:16](market_pipeline/hdfs_client.py#L16) |
| `HIVE_HOST` | `localhost` | [hive_client.py:17](market_pipeline/hive_client.py#L17) |
| `HIVE_PORT` | `10000` | [hive_client.py:18](market_pipeline/hive_client.py#L18) |
| `HIVE_USERNAME` | `airflow` | [hive_client.py:19](market_pipeline/hive_client.py#L19) |
| `HIVE_AUTH` | `NOSASL` | [hive_client.py:20](market_pipeline/hive_client.py#L20) |
| `HIVE_MARKET_HDFS_URI` | `hdfs://namenode:8020/warehouse/market` | [hive_client.py:35](market_pipeline/hive_client.py#L35) |

### The same settings inside Docker

Containers cannot reach `localhost`, so [`docker-compose.airflow.yml`](docker-compose.airflow.yml) overrides them with service names:

| Name | Value inside the containers |
| --- | --- |
| `HDFS_WEBHDFS_URL` | `http://namenode:9870/webhdfs/v1` |
| `HIVE_HOST` | `hiveserver2` |
| `MARKET_LOCAL_WAREHOUSE_DIR` | `/tmp/market_warehouse/latest` |
| `PYTHONPATH` | `/opt/airflow/project` |

This is why the local defaults use `localhost` and the container values do not — the same code runs in both places.

---

## Running pieces without Airflow

Useful when you want to test one step, or when Docker is not running.

Set the key for the current PowerShell window first:

```powershell
$env:ALPHAVANTAGE_API_KEY = "your_real_key_here"
```

| Command | What it does | Needs Docker? |
| --- | --- | --- |
| `.\.venv\Scripts\python.exe -m market_pipeline.symbols_dataset` | Prints the symbols table | No |
| `.\.venv\Scripts\python.exe -m market_pipeline.extract` | Fetches prices, prints the last 10 rows | No |
| `.\.venv\Scripts\python.exe -m market_pipeline.warehouse` | Builds both Parquet files locally | No |
| `.\.venv\Scripts\python.exe -m scripts.query_hive` | Prints the 10 newest TSLA rows | Yes |
| `.\.venv\Scripts\python.exe -m scripts.chart_prices` | Saves and shows the chart | Yes |

Two things to know:

- **None of these take command-line arguments.** To change what they do, edit the defaults in the file.
- `market_pipeline.warehouse` writes to `data/warehouse/latest/` and stops there. It does **not** upload to HDFS.

---

## Build, test, and check commands

Python is optional for the Docker workflow. Install it when you want to run tests or the helper scripts.

### Set up the environment

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Pinned dependencies, from [`requirements.txt`](requirements.txt):

```text
matplotlib==3.10.9
pandas==2.1.4
pyarrow==16.1.0
PyHive==0.7.0
requests==2.34.2
thrift==0.20.0
```

### Run the tests

```powershell
.\.venv\Scripts\python.exe -m unittest
```

The tests live in [`tests/test_market_transform.py`](tests/test_market_transform.py) and use the standard library `unittest` module — **not pytest**. They cover column normalization and sorting, API-key precedence, WebHDFS URL encoding and call ordering, the rebuild-from-scratch behavior, the missing-ticker validation error, headless chart rendering, and the query helper's Python-side sort.

Every test uses mocks and temporary folders. Nothing calls the real API and nothing needs a running Hive, so the suite is fast and safe to run any time.

### Validate the Compose files

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml config --quiet
```

Silence means both files parse and merge correctly.

### What does not exist

Be aware, so you do not go looking:

- No linter, formatter, or type checker is configured — no ruff, black, flake8, or mypy.
- No `pyproject.toml`, `setup.py`, or `Makefile`.
- **No CI.** There is no GitHub Actions workflow. Run the two commands above locally before you open a pull request.

---

## Project layout

```text
.
|-- airflow/
|   |-- dags/
|   |   `-- market_prices_dag.py    The daily workflow and its four tasks
|   `-- Dockerfile                  Airflow 2.10.5 + project Python packages
|-- docs/
|   |-- hadoop-hive-airflow.md      Concept guide for the three main tools
|   |-- hadoop-hive-airflow-runbook.md  Start, verify, stop, reset, fix
|   |-- project-structure.md        Where each kind of file belongs
|   `-- arabic-startup-guide.md     Full daily steps, in Arabic
|-- hadoop/config/                  core-site, hdfs-site, hive-site, mapred-site
|-- hive/
|   `-- Dockerfile                  Hive 4.2.0 + pinned PostgreSQL JDBC driver
|-- market_pipeline/                The pipeline code
|   |-- symbols_config.py           The stock list (single source of truth)
|   |-- symbols_dataset.py          Config -> DataFrame
|   |-- extract.py                  Alpha Vantage fetch, validate, clean
|   |-- warehouse.py                Build and write the Parquet files
|   |-- hdfs_client.py              WebHDFS upload
|   `-- hive_client.py              Create and validate the Hive tables
|-- scripts/
|   |-- query_hive.py               Print recent TSLA prices
|   |-- chart_prices.py             Save the closing-price chart
|   `-- start-stack.bat             Windows stack launcher
|-- tests/
|   `-- test_market_transform.py    Unit tests
|-- .env.example                    Safe settings template
|-- docker-compose.yml              Hadoop and Hive services
|-- docker-compose.airflow.yml      Airflow services
|-- requirements.txt                Pinned Python packages
|-- CHANGELOG.md                    What changed and when
|-- README.md                       Reference guide
`-- README101.md                    This guide
```

Where new files should go:

```text
Pipeline logic       -> market_pipeline/
Manual command       -> scripts/
Airflow workflow     -> airflow/dags/
Hadoop/Hive config   -> hadoop/config/
Learning notes       -> docs/
Tests                -> tests/
```

Never put generated data, secrets, or local outputs in these folders.

---

## Common tasks

### Change the stock list

Edit `SYMBOLS` in [`market_pipeline/symbols_config.py`](market_pipeline/symbols_config.py). Each entry needs `symbol`, `company_name`, and `sector`.

That is the only list. `TICKERS` is built from it, so there is nothing else to keep in sync.

Two follow-ups:

- The next successful run **replaces** all existing data with data for the new list.
- [`scripts/query_hive.py`](scripts/query_hive.py) defaults to `TSLA`. If you remove `TSLA`, change that default too or the script will raise `Unknown symbol: TSLA`.

### Stop the stack, keeping your data

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

### Full reset

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down -v
```

> `down -v` deletes the Docker volumes: HDFS data, Hive table definitions, Airflow run history, and Airflow logs. **This cannot be undone.** Use it only when you want to start completely clean.

---

## Troubleshooting

### Airflow says the API key is missing

Check that `.env` exists and holds a real `ALPHAVANTAGE_API_KEY`. If you edited `.env` while the stack was running, stop and start the stack so the containers pick up the new value.

Alternatively, create an Airflow Variable named `ALPHAVANTAGE_API_KEY` in the UI. It takes priority over `.env`.

### Alpha Vantage returns no price data

Open the failed task's log in Airflow. This is almost always a rate limit or a temporary API problem. The pipeline already waits 15 seconds between stocks. Wait a while and trigger again — do not fire off several runs in a row, which makes it worse.

### Hive has no rows

Check in this order:

1. Are all four Airflow tasks green?
2. Does `hdfs dfs -ls -R /warehouse/market` show files?
3. Does `SHOW TABLES IN market;` list both tables?
4. Does the failed task log show a connection or API error?

### A port is already in use

Stop whatever is using it, or change the left side of the port mapping in the Compose file. For example change `8080:8080` to `8081:8080`, then open Airflow at port `8081`.

### Python install fails on Python 3.13

Rebuild the virtual environment with Python 3.11 or 3.12. PyArrow `16.1.0` has no Python 3.13 build.

---

## Limits and security

Know these before you trust anything here.

**Scale**

- Single machine, one NameNode and one DataNode, one copy of each HDFS block.
- Hive uses the `mr` execution engine with `mapreduce.framework.name=local`. There is no YARN.

**Security — all deliberate, all local-only**

- HDFS file permissions are turned off.
- Hive uses `NOSASL`, which means no authentication at all.
- Airflow and both PostgreSQL databases use the default password `airflow`.
- **Never expose these services to the public internet.**

**Data correctness**

- Each run fully replaces the previous data, and the replace is not atomic.
- The final check is weak: it confirms only that each stock has *at least one* row. It does not check freshness, gaps, or whether the prices are sensible.

**Testing**

- Unit tests use local data and mocks only. There is no end-to-end test against the real API or a running Hive.
- There is no CI.

---

## Contributing

### Before you open a pull request

Run both checks locally, since nothing runs them for you:

```powershell
.\.venv\Scripts\python.exe -m unittest
docker compose -f docker-compose.yml -f docker-compose.airflow.yml config --quiet
```

### Branches and commits

- Work on a branch. The existing convention is `agent/short-description`.
- Write commit messages that describe the technical change: `Add dashboard summary cards`, `Fix invalid date handling`. Not `update`, `fixes`, or `wip`.
- Keep one focused change per pull request.

### Code

- Follow the style already in the file you are editing. The project uses plain functions, module-level constants for defaults, and `os.getenv` with a fallback for configuration.
- Add a test to [`tests/test_market_transform.py`](tests/test_market_transform.py) for any change to transformation, validation, or client logic.
- Keep [`market_pipeline/symbols_config.py`](market_pipeline/symbols_config.py) the only place the stock list is defined.
- Do not add a dependency unless it is genuinely needed. If you do, pin the exact version in `requirements.txt`.

### Documentation

- Add an entry under `[Unreleased]` in [`CHANGELOG.md`](CHANGELOG.md).
- Update [`README.md`](README.md) if you change a command, port, setting, or schema.
- Update this file if you change how the project *works*, not just what it does.

### Never

- Never commit `.env` or a real API key. If a key is exposed, rotate it immediately.
- Never commit generated output — Parquet files, charts, logs, or the `data/` and `artifacts/` folders. `.gitignore` already blocks these; do not force them in.
- Never add real credentials to the Compose files. The local `airflow`/`airflow` defaults are for local use only.

---

## Glossary

| Term | Meaning in this project |
| --- | --- |
| **DAG** | Directed Acyclic Graph — Airflow's word for a workflow. Here: `market_daily_prices` |
| **Task** | One step in a DAG. This project has four |
| **Trigger** | Start one run of a DAG by hand |
| **Backfill / catchup** | Running a DAG for past dates. Turned **off** here |
| **OHLCV** | Open, High, Low, Close, Volume — the five daily price fields |
| **Parquet** | Column-based file format for analytics. Stores its own schema |
| **HDFS** | Hadoop Distributed File System — where the Parquet files live |
| **NameNode** | The HDFS service that tracks where every file is. Web screen on port `9870` |
| **DataNode** | The HDFS service that stores the actual file blocks |
| **WebHDFS** | HDFS's REST API over HTTP. This project uses it instead of the `hdfs` CLI |
| **Hive** | Adds SQL tables on top of files in HDFS |
| **Metastore** | The database holding Hive's table definitions. Runs on PostgreSQL here |
| **External table** | A Hive table where dropping the table deletes only the definition, never the files |
| **HiveServer2** | The service that accepts SQL connections, on port `10000` |
| **Beeline** | Hive's command-line SQL client |
| **Thrift** | The network protocol PyHive uses to reach HiveServer2 |
| **NOSASL** | A Hive connection mode with no authentication. Local use only |
| **Ticker / symbol** | The short stock code, like `TSLA` |

---

## License

**No license file has been added to this project.**

Under copyright law that default means **all rights reserved** — the code cannot be reused, modified, or redistributed by others without explicit permission from the author.

If you want people to be able to learn from or build on this project, add a `LICENSE` file. MIT is the usual choice for a portfolio or learning repository.
