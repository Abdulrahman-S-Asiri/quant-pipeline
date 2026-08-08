# explain_full — The Complete Guide to quant-pipeline

> Arabic version: [explain_full.ar.md](explain_full.ar.md)

This document explains the entire project from zero. It assumes you know Python and SQL. It assumes you know **nothing** about Hadoop, HDFS, Hive, Parquet, or Airflow — every one of those is explained where it first appears.

Read it top to bottom once. After that, use the table of contents to jump.

---

## Table of contents

1. [What this project is](#1-what-this-project-is)
2. [Why it exists](#2-why-it-exists)
3. [The big picture](#3-the-big-picture)
4. [The stack, and why each piece is here](#4-the-stack-and-why-each-piece-is-here)
5. [Repository map](#5-repository-map)
6. [Data flow, stage by stage](#6-data-flow-stage-by-stage)
7. [Code walkthrough, function by function](#7-code-walkthrough-function-by-function)
8. [Infrastructure walkthrough](#8-infrastructure-walkthrough)
9. [Configuration and environment variables](#9-configuration-and-environment-variables)
10. [Secrets](#10-secrets)
11. [How to run it](#11-how-to-run-it)
12. [Output schemas](#12-output-schemas)
13. [Design decisions and their reasons](#13-design-decisions-and-their-reasons)
14. [Current state — what works, what is broken, what is missing](#14-current-state--what-works-what-is-broken-what-is-missing)
15. [Glossary](#15-glossary)
16. [Where to go next](#16-where-to-go-next)

---

## 1. What this project is

`quant-pipeline` is a small data pipeline that runs entirely on one laptop.

Once a day it does five things:

1. Downloads the daily stock prices for four companies — **IBM, GOOGL, TSLA, NVDA** — from a free public API called Alpha Vantage.
2. Cleans that data with pandas: renames the ugly API field names, converts text to real numbers, sorts by date.
3. Saves the clean result as **Parquet** files (a compact, column-oriented file format).
4. Uploads those files into **HDFS**, a distributed file system, running in Docker on the same laptop.
5. Registers them as **Hive** tables, so you can query the files with ordinary SQL.

An **Airflow** DAG runs those five steps in order, on a schedule, with retries. Everything — Hadoop, Hive, Airflow, and two PostgreSQL databases — runs as Docker containers started by two `docker compose` files.

The end result: you can open a SQL client and type `SELECT * FROM market.prices LIMIT 10;` and get real stock prices back, out of files that live in a real distributed file system.

---

## 2. Why it exists

This is a **learning project**, not a product and not a trading system.

The goal is to build the classic "big data" stack — Hadoop + Hive + Airflow — end to end, on a machine you control, with a dataset small enough to reason about. Four tickers and ~100 rows each is deliberately tiny. The point is not the volume of data. The point is that every layer of a real production data platform is present and wired together:

- an external data source you do not control (rate limits, missing fields, flaky responses),
- a transformation layer,
- a file format built for analytics,
- a distributed storage layer,
- a SQL query engine on top of that storage,
- an orchestrator that runs it all on a schedule and retries on failure,
- and metadata databases that hold the orchestrator's and the query engine's own state.

Learning this locally is far cheaper and far faster than learning it on a cloud bill.

**What it is not:** it is not production-ready, it is not secure enough to expose to a network, and nothing in it constitutes financial or investment advice.

---

## 3. The big picture

```mermaid
flowchart TD
    subgraph Trigger
        U[You] --> AUI[Airflow UI :8080]
        AUI --> DAG[DAG: market_daily_prices]
    end

    subgraph Pipeline
        AV[Alpha Vantage API] -->|JSON over HTTPS| PY[Python + pandas]
        PY -->|clean DataFrames| PQ[Local Parquet files]
        PQ -->|WebHDFS REST upload| HDFS[(HDFS /warehouse/market)]
        HDFS -->|EXTERNAL TABLE points here| HIVE[Hive: market.symbols, market.prices]
    end

    subgraph Consumers
        HIVE --> BEE[Beeline CLI]
        HIVE --> QRY[scripts/query_hive.py]
        HIVE --> CHT[scripts/chart_prices.py]
        CHT --> PNG[artifacts/charts/all_symbols_close.png]
    end

    subgraph Supporting["Supporting databases — no market data"]
        PG1[(PostgreSQL: Airflow state)]
        PG2[(PostgreSQL: Hive metastore)]
    end

    DAG --> PY
    DAG -.state.-> PG1
    HIVE -.table definitions.-> PG2
```

**The narrative version.** You open the Airflow UI in a browser and trigger the DAG. The DAG's first task calls Alpha Vantage over HTTPS and gets back JSON, cleans it in pandas, and writes two Parquet files to the local disk inside the Airflow container. The second task uploads those two files into HDFS using WebHDFS, which is HDFS's plain HTTP interface. The third task connects to Hive and creates two *external* tables that simply point at those HDFS directories — no data is copied, Hive just learns where the files are and what columns they contain. The fourth task runs a `COUNT(*)` per symbol and fails the DAG if any ticker came back with zero rows.

Once that finishes, three different consumers can read the data: the Beeline command-line SQL client, a small Python script, and a Matplotlib script that draws a 2×2 grid of closing-price charts.

The two PostgreSQL databases at the bottom are worth calling out because they confuse people: **neither of them ever stores a single stock price.** One holds Airflow's own bookkeeping (which DAG runs happened, which tasks succeeded). The other holds Hive's *metastore* — the table definitions, column names, and file locations. The prices themselves live only in Parquet files inside HDFS.

---

## 4. The stack, and why each piece is here

### Alpha Vantage
**What it does.** A free stock-market API. This project calls one endpoint: `TIME_SERIES_DAILY`, which returns roughly the last 100 trading days of open/high/low/close/volume for a ticker.
**Why it is here.** It is free, needs only an API key, and returns awkward enough JSON to make the cleaning step meaningful.
**Without it.** No data enters the pipeline at all.
**Its cost.** The free tier is heavily rate-limited, which is why the DAG sleeps 15 seconds between tickers.

### pandas
**What it does.** In-memory tables (DataFrames). Used for renaming columns, type casting, sorting, and filtering.
**Why it is here.** The transformation step is small enough that a full processing engine like Spark would be pure overhead.
**Without it.** You would hand-write the JSON→table conversion.

### Parquet
**What it does.** A binary, columnar file format. Stores column types inside the file, and compresses well.
**Why it is here.** Hive can read Parquet directly and knows each column's type without you re-declaring it. CSV would lose types and be far larger.
**Without it.** You would be storing CSV and fighting type inference at query time.

### HDFS (Hadoop Distributed File System)
**What it does.** A file system that spreads files across many machines. It has a **NameNode** (holds the directory tree and knows which machine holds which block) and one or more **DataNodes** (hold the actual bytes).
**Why it is here.** It is the storage layer this project exists to learn. Here it runs with a single DataNode and `dfs.replication=1`, so it is "distributed" in architecture only.
**Without it.** The Parquet files would sit on the local disk and Hive would have nothing to point at.

### Hive
**What it does.** Puts a SQL interface on top of files. You define a table, tell it where the files are and what the columns are, and then write ordinary SQL.
**Why it is here.** It turns a directory of Parquet files into something queryable. Two moving parts matter:
- **HiveServer2** — the thing you connect to on port `10000` to run SQL.
- **The metastore** — a separate service (port `9083`) backed by PostgreSQL that remembers table definitions.

**External tables** are the key concept: `CREATE EXTERNAL TABLE ... LOCATION 'hdfs://...'` tells Hive "the data is already there, just describe it." Dropping an external table deletes the definition, never the files.
**Without it.** You could not run SQL against the files.

### Airflow
**What it does.** Schedules and runs workflows. A workflow is a **DAG** (directed acyclic graph) — a set of **tasks** with dependencies between them. It retries failures, keeps a run history, and gives you a web UI.
**Why it is here.** The pipeline is a chain of steps where each one depends on the previous one succeeding. That is exactly what an orchestrator is for.
**Without it.** You would run four Python scripts by hand, in order, and hope you noticed failures.

### PostgreSQL ×2
**What they do.** Two completely separate PostgreSQL 16 containers.
- `airflow-postgres` — Airflow's own metadata: DAG runs, task instances, XCom values, the user table.
- `hive-metastore-db` — Hive's metastore: table names, column definitions, HDFS locations.

**Why they are here.** Both Airflow and Hive require a relational database for their own bookkeeping. Neither is a data warehouse in this project.
**Say it once more:** **no market data is ever stored in PostgreSQL.**

### Docker Compose
**What it does.** Starts all nine containers with one command, on a shared network where they can reach each other by service name (`namenode`, `hiveserver2`, and so on).
**Why it is here.** Installing Hadoop and Hive natively on Windows is genuinely painful. Compose makes the whole stack reproducible and disposable.

---

## 5. Repository map

```
quant-pipeline/
├── market_pipeline/                 The core Python package — all pipeline logic
│   ├── __init__.py                  Marks the package
│   ├── symbols_config.py            SINGLE SOURCE OF TRUTH for the ticker list
│   ├── symbols_dataset.py           Builds the symbols metadata DataFrame
│   ├── extract.py                   Calls Alpha Vantage, cleans the response
│   ├── warehouse.py                 Builds both DataFrames, writes Parquet
│   ├── hdfs_client.py               WebHDFS REST client, uploads to HDFS
│   └── hive_client.py               Hive connection, DDL, validation
│
├── airflow/
│   ├── Dockerfile                   Airflow image + requirements.txt
│   └── dags/
│       └── market_prices_dag.py     THE DAG — the real DAG folder
│
├── scripts/                         Manual entry points, not run by the DAG
│   ├── __init__.py
│   ├── query_hive.py                Print the 10 newest TSLA closes
│   ├── chart_prices.py              Draw a 2×2 grid of closing-price charts
│   └── start-stack.bat              Windows one-click stack start
│
├── tests/
│   ├── __init__.py
│   └── test_market_transform.py     The entire test suite (stdlib unittest)
│
├── hadoop/config/                   Mounted read-only into Hadoop and Hive
│   ├── core-site.xml                fs.defaultFS + proxyuser rules
│   ├── hdfs-site.xml                replication, permissions, WebHDFS on
│   ├── hive-site.xml                execution engine, NOSASL auth
│   └── mapred-site.xml              MapReduce runs in local mode (no YARN)
│
├── hive/
│   └── Dockerfile                   Hive image + PostgreSQL JDBC driver
│
├── docs/
│   ├── hadoop-hive-airflow.md       Concept guide
│   ├── hadoop-hive-airflow-runbook.md  Start / verify / stop / reset
│   ├── project-structure.md         Folder map, where new files go
│   └── arabic-startup-guide.md      Arabic daily-operations guide
│
├── artifacts/charts/                Generated PNG output (gitignored)
├── dags/                            EMPTY AND UNUSED — see section 14
│
├── docker-compose.yml               Hadoop + Hive (5 services)
├── docker-compose.airflow.yml       Airflow (4 services)
├── requirements.txt                 6 fully pinned Python packages
├── .env                             Your real API key (gitignored)
├── .env.example                     Safe template (committed)
├── .gitignore
├── README.md                        Main reference guide
├── README101.md                     Long narrative guide (English)
├── README101.ar.md                  Long narrative guide (Arabic)
├── CHANGELOG.md                     Keep-a-Changelog history
├── explain_full.md                  This file
└── explain_full.ar.md               This file, in Arabic
```

---

## 6. Data flow, stage by stage

Follow one ticker, `IBM`, from the API to a chart.

### Stage 1 — Raw JSON from Alpha Vantage

`GET https://www.alphavantage.co/query?function=TIME_SERIES_DAILY&symbol=IBM&apikey=...`

```json
{
  "Meta Data": { "...": "..." },
  "Time Series (Daily)": {
    "2026-01-03": { "1. open": "12.0", "2. high": "13.5", "3. low": "11.5", "4. close": "13.0", "5. volume": "1000" },
    "2026-01-02": { "1. open": "10.0", "2. high": "11.0", "3. low": "9.5",  "4. close": "10.5", "5. volume": "900"  }
  }
}
```

Three problems with this shape: the field names have numeric prefixes, **every value is a string**, and the dates are newest-first dictionary keys rather than a column.

### Stage 2 — Normalized DataFrame

`normalize_daily_prices()` fixes all three:

| symbol | price_date | open | high | low | close | volume |
| --- | --- | --- | --- | --- | --- | --- |
| IBM | 2026-01-02 | 10.0 | 11.0 | 9.5 | 10.5 | 900 |
| IBM | 2026-01-03 | 12.0 | 13.5 | 11.5 | 13.0 | 1000 |

OHLC are now `float`, `volume` is `int64`, rows are sorted oldest→newest, and `price_date` is a `YYYY-MM-DD` **string**.

Alongside it, a second small DataFrame is built from the hard-coded ticker list:

| symbol | company_name | sector |
| --- | --- | --- |
| GOOGL | Alphabet Inc. | Communication Services |
| IBM | International Business Machines | Technology |
| NVDA | NVIDIA Corporation | Technology |
| TSLA | Tesla, Inc. | Consumer Discretionary |

### Stage 3 — Local Parquet

All four tickers are concatenated and sorted by `[symbol, price_date]`, then written to disk:

```
<warehouse dir>/symbols/symbols.parquet
<warehouse dir>/prices/prices.parquet
```

The directory is **deleted and recreated** first — no history is kept.

- On your laptop, `<warehouse dir>` defaults to `data/warehouse/latest`.
- Inside the Airflow container it is `/tmp/market_warehouse/latest`.

### Stage 4 — HDFS

Each file is uploaded via WebHDFS to:

```
/warehouse/market/symbols/symbols.parquet
/warehouse/market/prices/prices.parquet
```

Again, each target directory is deleted recursively first, then recreated, then filled.

### Stage 5 — Hive tables

Hive is told those directories exist and what columns they hold:

```sql
CREATE EXTERNAL TABLE market.prices (
    symbol STRING, price_date STRING,
    open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE,
    volume BIGINT
)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/warehouse/market/prices'
```

No data moves. Hive just records the mapping in its metastore.

### Stage 6 — Consumption

```sql
SELECT symbol, price_date, close FROM market.prices LIMIT 10;
```

…or `python -m scripts.query_hive`, or `python -m scripts.chart_prices` which produces `artifacts/charts/all_symbols_close.png`.

---

## 7. Code walkthrough, function by function

Presented in data-flow order, not alphabetical order — this is the order in which the code actually executes.

### 7.1 `market_pipeline/symbols_config.py` — the single source of truth

```python
SYMBOLS = [
    {"symbol": "IBM",   "company_name": "International Business Machines", "sector": "Technology"},
    {"symbol": "GOOGL", "company_name": "Alphabet Inc.",                   "sector": "Communication Services"},
    {"symbol": "TSLA",  "company_name": "Tesla, Inc.",                     "sector": "Consumer Discretionary"},
    {"symbol": "NVDA",  "company_name": "NVIDIA Corporation",              "sector": "Technology"},
]

TICKERS = [s["symbol"] for s in SYMBOLS]
```

Twelve lines, no functions, and the most important file in the repository. Seven other modules import from it.

The detail that matters: `TICKERS` is **derived** from `SYMBOLS`, not written out separately. That makes it structurally impossible for the two lists to drift apart. To add a ticker you edit exactly one place.

The comments in this file are in Arabic. That is intentional and should be preserved.

### 7.2 `market_pipeline/symbols_dataset.py` — the reference table

**`get_symbols_dataframe(symbols=None, tickers=None)`**

Builds the company-metadata DataFrame, forcing column order via `SYMBOL_COLUMNS = ["symbol", "company_name", "sector"]`.

The ticker-resolution logic on lines 12–16 looks fiddly but encodes a clear rule:

| `symbols` | `tickers` | Which tickers are used |
| --- | --- | --- |
| `None` | `None` | The global `TICKERS` |
| custom list | `None` | Every symbol in the caller's own list |
| either | explicit list | Exactly the explicit list |

Then it validates. If you ask for a ticker that has no metadata row, it raises rather than silently returning fewer rows:

```python
raise ValueError("Missing symbol metadata for requested tickers: AAPL")
```

That is a deliberate fail-loud choice. A silently-short table would produce a chart with a missing line and no explanation.

Finally it filters to the requested tickers, sorts by symbol, and resets the index.

**`setup_symbols(symbols=None, tickers=None)`** — the same thing, but prints each row in aligned columns. Running `python -m market_pipeline.symbols_dataset` executes it, and needs **no network and no Docker** — the cheapest possible smoke test that the package imports correctly.

### 7.3 `market_pipeline/extract.py` — the only file that touches the internet

**`get_api_key(api_key=None)`** — resolution order is: explicit argument → `ALPHAVANTAGE_API_KEY` environment variable → raise `RuntimeError`. There is deliberately **no** fallback to a local `config.py`, and a test enforces that absence by injecting a fake `config` module and asserting the error still fires. That prevents an old habit of keeping keys in a Python file from creeping back in.

**`empty_prices_frame()`** — returns an empty DataFrame with the correct columns. Having one canonical "nothing" value means downstream `pd.concat` never breaks on mismatched columns.

**`normalize_daily_prices(symbol, daily)`** — the transformation core, and the most-tested function in the project:

1. `pd.DataFrame.from_dict(daily, orient="index")` — dates become the index.
2. Rename `"1. open"` → `open`, and the other four.
3. Check all five fields survived; if not, raise `RuntimeError(f"[{symbol}] missing price fields: ...")`.
4. `astype` — OHLC to `float`, volume to `int64`. After this line no strings remain.
5. `pd.to_datetime(df.index)` then `sort_index()` — oldest first.
6. Add the `symbol` column and `price_date` as a `%Y-%m-%d` string.
7. Return `df[PRICE_COLUMNS].reset_index(drop=True)` — fixed column order, clean index.

**`fetch_daily_prices(symbol, api_key=None, fail_on_missing=False)`** — one HTTP GET with a 10-second timeout and `raise_for_status()`. If the response has no `"Time Series (Daily)"` key — which is what a rate-limit message or a bad ticker looks like — the behaviour depends on the flag:

- `fail_on_missing=True` → raise. The DAG uses this, because a silent empty table is worse than a red task.
- `fail_on_missing=False` → print the message and return an empty frame. Convenient when you are experimenting by hand.

**`fetch_prices_for_tickers(tickers=None, api_key=None, sleep_seconds=2, fail_on_missing=False)`** — loops over the tickers and concatenates. The sleep is guarded by `index < len(ticker_list) - 1`, so it sleeps *between* calls but not after the last one — no pointless wait at the end. Passing `tickers=[]` makes zero HTTP calls, which a test verifies.

**`run_extract(...)`** — a thin wrapper that adds a total-row-count print. Exists so `python -m market_pipeline.extract` gives useful console output.

### 7.4 `market_pipeline/warehouse.py` — build and persist

**`write_local_warehouse(symbols_df, prices_df, output_dir=None)`**

Directory resolution: explicit argument → `MARKET_LOCAL_WAREHOUSE_DIR` env var → `data/warehouse/latest`.

Then the line to be aware of:

```python
if output_dir.exists():
    shutil.rmtree(output_dir)
```

**Every run wipes the entire output directory.** There is no append and no history. Point `MARKET_LOCAL_WAREHOUSE_DIR` at a directory that holds anything you care about and it will be deleted.

It then creates `symbols/` and `prices/`, writes both Parquet files with `index=False`, and returns:

```python
{"base_dir": ..., "symbols_file": ..., "prices_file": ...}
```

That dictionary is a real contract: it is what the DAG passes between tasks as XCom, and exactly what `upload_market_warehouse` expects as input.

**`build_market_datasets(...)`** — builds the symbols frame, resolves the ticker list by the same rules as section 7.2, fetches prices, then sorts by `["symbol", "price_date"]` so the Parquet file is written in a predictable order.

**`build_and_write_local_warehouse(output_dir=None, **kwargs)`** — build then write. This is the single function the DAG calls.

### 7.5 `market_pipeline/hdfs_client.py` — talking to HDFS over plain HTTP

This module uses **WebHDFS**, HDFS's REST API, instead of a Hadoop client library. That is a deliberate choice: no JVM, no Hadoop installation, no native dependencies on the client side — just `requests`.

**`class WebHdfsClient`**

- `__init__` — base URL from argument → `HDFS_WEBHDFS_URL` → `http://localhost:9870/webhdfs/v1`; user from argument → `HDFS_USER` → `airflow`.
- `_url(path, params)` — normalises to a single leading slash, percent-encodes the path, and builds the query string with `user.name` first. A test asserts the exact resulting string.
- `_request(...)` — any status ≥ 400 becomes `RuntimeError` with the response body attached, so failures are readable in Airflow logs.
- `mkdirs(path)` — `PUT ?op=MKDIRS`.
- `delete(path, recursive=True, missing_ok=True)` — `DELETE ?op=DELETE&recursive=true`. A `404` with `missing_ok` returns `{"boolean": False}` instead of raising, which makes "delete if present" a one-liner.

**`upload_file(local_path, hdfs_path, overwrite=True)`** — the part worth understanding, because WebHDFS writes take **two** HTTP requests:

1. `PUT` to the NameNode with `op=CREATE` and `allow_redirects=False`. The NameNode does not accept the bytes. It replies **307 Temporary Redirect** with a `Location` header naming the DataNode that should receive them. Anything other than 307 is treated as failure.
2. `PUT` the file handle to that `Location` URL with `Content-Type: application/octet-stream`. Success is `200` or `201`.

The second request deliberately does not re-add `user.name` — the redirect URL already carries every parameter the DataNode needs.

**`upload_market_warehouse(local_paths, client=None)`** — the DAG's entry point. It creates `/warehouse/market`, then for each of `symbols` and `prices` does **delete → mkdirs → upload**. The `client=None` parameter exists so tests can inject a `Mock` and assert the exact call ordering.

### 7.6 `market_pipeline/hive_client.py` — DDL and validation

**`get_hive_connection(host=None, port=None, username=None, auth=None)`**

```python
def get_hive_connection(...):
    from pyhive import hive     # imported INSIDE the function, on purpose
```

That import is lazy for a real reason: PyHive and Thrift are awkward to install on Windows. Keeping the import inside the function means the module — and therefore the whole test suite — imports fine on a machine where PyHive is missing. You only pay the dependency when you actually open a connection.

Defaults: `localhost:10000`, user `airflow`, auth `NOSASL`, each overridable by `HIVE_HOST`, `HIVE_PORT`, `HIVE_USERNAME`, `HIVE_AUTH`.

**`execute_statements(statements)`** — one connection, one cursor, statements run in sequence, connection closed in a `finally` block so it closes even on failure.

**`create_market_tables()`** — reads `HIVE_MARKET_HDFS_URI` and runs five statements: create the `market` database, then for each table `DROP TABLE IF EXISTS` followed by `CREATE EXTERNAL TABLE ... STORED AS PARQUET LOCATION '...'`.

Dropping is safe precisely because the tables are **external** — Hive forgets the definition, the Parquet files in HDFS are untouched.

**`validate_market_tables(tickers=None)`** — the quality gate.

```python
if not expected:
    return {}          # empty ticker list → don't even open a connection
```

Otherwise it runs one `GROUP BY` query, builds `{symbol: count}`, and raises `RuntimeError(f"Missing Hive prices for: ...")` if any expected ticker has zero rows. Returns the counts dict so the DAG can print them.

This is a *weak* gate — it only asserts "more than zero rows". See section 14.

### 7.7 `airflow/dags/market_prices_dag.py` — the orchestration

**The `sys.path` bootstrap** (lines 9–11):

```python
PROJECT_ROOT = Path("/opt/airflow/project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
```

The whole repository is bind-mounted into the container at `/opt/airflow/project`. This makes `import market_pipeline` work even if `PYTHONPATH` is not set. The compose file *also* sets `PYTHONPATH`, so this is belt-and-braces — but it makes the DAG file self-sufficient.

**`get_alpha_vantage_key()`** — reads an Airflow **Variable** first, falling back to the environment variable. So a Variable set in the UI overrides `.env`, which is the standard Airflow pattern for rotating a key without editing files.

**The `@dag` decorator:**

| Setting | Value | What it means |
| --- | --- | --- |
| `dag_id` | `market_daily_prices` | The name you see in the UI |
| `start_date` | `datetime(2026, 1, 1)` | Scheduling anchor |
| `schedule` | `@daily` | Once a day |
| `catchup` | `False` | Do **not** backfill every day since the start date |
| `max_active_runs` | `1` | Never two runs at once — important, since every run wipes and replaces |
| `retries` | `2`, 2 min apart | Survives a transient API or network blip |
| `tags` | `market`, `hadoop`, `hive` | UI filtering |

**The four tasks:**

| # | Task | What it does | Receives → returns |
| --- | --- | --- | --- |
| 1 | `fetch_transform_write_parquet` | `build_and_write_local_warehouse(sleep_seconds=15, fail_on_missing=True)` | — → local paths dict |
| 2 | `upload_parquet_to_hdfs` | `upload_market_warehouse(local_paths)` | local paths → HDFS paths dict |
| 3 | `create_hive_market_tables` | `create_market_tables()` | HDFS paths (ordering only) → `None` |
| 4 | `validate_hive_prices` | `validate_market_tables(TICKERS)`, prints counts | — → counts dict |

Values passed between tasks travel through **XCom**, Airflow's small key-value store backed by its PostgreSQL database.

Task 3 takes a parameter named `_hdfs_paths` that it never reads. The leading underscore signals that: the argument exists purely to create the dependency edge, so Airflow knows task 3 must wait for task 2.

Task 4 has no data dependency on task 3 at all, so the edge is declared explicitly:

```python
tables_ready >> validate_hive_prices()
```

**A divergence worth memorising.** The DAG runs stricter and slower than the library defaults:

| Parameter | Library default | DAG value | Why |
| --- | --- | --- | --- |
| `sleep_seconds` | `2` | `15` | Alpha Vantage's free tier rate-limits aggressively |
| `fail_on_missing` | `False` | `True` | A scheduled run must go red, not quietly write an empty table |

The last line, `market_daily_prices()`, is required — without calling the decorated function, Airflow never registers the DAG.

### 7.8 `scripts/query_hive.py`

**`fetch_recent_prices(symbol="TSLA", limit=10)`**

Two guards first: `symbol` must be in `TICKERS`, and `limit` must be positive.

Then **two separate queries** — company name from `market.symbols`, then price rows from `market.prices` — and the combining and sorting happen **in Python**:

```python
price_rows = sorted(cur.fetchall(), key=lambda row: row[0], reverse=True)
```

Why not a single `JOIN ... ORDER BY ... LIMIT`? Because Hive here runs on the `mr` execution engine in local mode. A `JOIN` plus `ORDER BY` spawns MapReduce jobs that are slow and fragile on a single-node setup. With a few hundred rows, sorting in Python is instant and reliable. The test suite locks this in by asserting the string `JOIN` never appears in any executed SQL.

One note: the SQL uses f-string interpolation for `symbol`. It is safe **today** because of the `symbol in TICKERS` allowlist directly above it. If that guard is ever relaxed, this becomes an injection point.

### 7.9 `scripts/chart_prices.py`

**`load_prices()`** — one query, `SELECT symbol, price_date, close FROM market.prices ORDER BY symbol, price_date`, into a DataFrame.

**`build_chart(output_file=DEFAULT_CHART_OUTPUT)`** — raises `RuntimeError("Hive table market.prices has no rows.")` on empty input rather than saving a blank image. Then it lays out a grid:

```python
rows = 2
cols = max(2, (len(TICKERS) + 1) // 2)
```

For four tickers that is 2×2. It plots one closing-price line per ticker with title, axis labels, grid, and 45°-rotated date ticks, switches off any unused axes, creates the parent directory, and saves.

`DEFAULT_CHART_OUTPUT` is `Path("artifacts/charts/all_symbols_close.png")` — **relative to your current directory**, so run this from the repository root or the PNG lands somewhere unexpected.

### 7.10 `tests/test_market_transform.py`

407 lines, stdlib `unittest` (**not pytest**), run with `python -m unittest`. It sets `MPLBACKEND=Agg` at import so Matplotlib never tries to open a window. Every test uses mocks and temporary directories — **no network, no Docker, no Hive required**.

| Class | What it locks down |
| --- | --- |
| `MarketTransformTests` | Column order, chronological sort, integer volume; symbol filtering and sorting; the exact WebHDFS URL string |
| `ApiKeyResolutionTests` | Explicit key beats env; env is used; and no fallback to a legacy `config` module |
| `TickerSemanticsTests` | Defaults are used *only* when `tickers is None`; `tickers=[]` makes zero API calls; missing metadata raises; custom symbols resolve correctly |
| `WarehouseAndHiveTests` | `write_local_warehouse` deletes stale files and returns the 3-key dict; empty tickers never open a Hive connection; the exact mkdirs/delete/upload **call ordering**; missing tickers raise and the connection still closes |
| `ChartTests` | Default output path is under `artifacts/charts`; the PNG is written headless; empty results raise |
| `QueryHiveTests` | Python-side sort gives newest-first; **no `JOIN` in any SQL**; non-positive `limit` rejected |

**What is not covered:** the HTTP behaviour of `fetch_daily_prices` (timeout, `raise_for_status`, the rate-limit branch), the 307-redirect flow in `upload_file`, the `delete` 404 path, the exact DDL text in `create_market_tables`, and there is no DAG-import test and no end-to-end test.

---

## 8. Infrastructure walkthrough

### 8.1 `docker-compose.yml` — Hadoop and Hive

| Service | Image | Ports (host:container) |
| --- | --- | --- |
| `hadoop-storage-init` | `apache/hadoop:3.5.0` | — (runs once, exits) |
| `namenode` | `apache/hadoop:3.5.0` | `9870:9870`, `8020:8020` |
| `datanode` | `apache/hadoop:3.5.0` | none |
| `hive-metastore-db` | `postgres:16` | none |
| `hive-metastore` | built from `./hive` | `9083:9083` |
| `hiveserver2` | `apache/hive:4.2.0` | `10000:10000`, `10002:10002` |

**`hadoop-storage-init`** is a fix, not a feature. Docker creates named-volume mount roots owned by `root`, which blocked the non-root Hadoop daemons from writing. This one-shot container runs `chown -R 1001:100` on both data directories and exits. Both Hadoop services wait on `condition: service_completed_successfully`. Seeing it as `Exited (0)` in `docker compose ps -a` is **normal and correct**.

**`namenode`** formats itself on first boot only:

```bash
if [ ! -d /hadoop/dfs/name/current ]; then hdfs namenode -format -force -nonInteractive; fi
hdfs namenode
```

The guard is what makes restarts non-destructive.

**`hive-metastore`** is built from a local Dockerfile rather than pulled, and tagged `quant-pipeline-hive-metastore:4.2.0-postgresql-42.7.8` — the tag records both versions it combines. Its database credentials are passed as JDO options through `SERVICE_OPTS`.

**`hiveserver2`** sets `IS_RESUME: "true"`, telling it not to re-initialise the metastore schema, and points at `thrift://hive-metastore:9083`.

Three named volumes persist state: `hadoop_namenode`, `hadoop_datanode`, `hive_metastore_db`.

### 8.2 `docker-compose.airflow.yml` — Airflow

Uses a YAML anchor, `x-airflow-common: &airflow-common`, so the three Airflow services share one build config, one environment block, one volume list, and one dependency list. Change it once, all three follow.

| Service | Command | Port |
| --- | --- | --- |
| `airflow-postgres` | (postgres image) | none |
| `airflow-init` | `airflow db migrate` + `airflow users create` | none |
| `airflow-webserver` | `webserver` | `8080:8080` |
| `airflow-scheduler` | `scheduler` | none |

Three shared volume mounts matter:

- `./airflow/dags → /opt/airflow/dags` — **this is why `airflow/dags/` is the real DAG folder.**
- `./ → /opt/airflow/project` — the whole repository, so `market_pipeline` is importable and your edits are live without rebuilding.
- `airflow_logs → /opt/airflow/logs` — logs live in a volume, not on your disk.

`airflow-init` ends its user-creation command with `|| true` so that re-running the stack does not fail when the user already exists. The trade-off: a *genuine* failure is swallowed too.

`user: "${AIRFLOW_UID:-50000}:0"` sets the container user; `AIRFLOW_UID` comes from `.env`.

### 8.3 The two Dockerfiles

**`airflow/Dockerfile`** — four lines: start from `apache/airflow:2.10.5-python3.12`, copy `requirements.txt`, `pip install`. This is why the compose build context is the repository root rather than `airflow/`.

**`hive/Dockerfile`** — exists for one reason: the official Hive image ships **no PostgreSQL JDBC driver**, so the metastore cannot reach its own database. This adds it, and does so carefully:

```dockerfile
ARG POSTGRESQL_JDBC_VERSION=42.7.8
ARG POSTGRESQL_JDBC_SHA256=2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7
```

It downloads the JAR from Maven Central and verifies it with `sha256sum --check`. If Maven Central ever served a different file, the build fails instead of silently running an unverified JAR. That is good supply-chain hygiene and worth copying elsewhere.

### 8.4 `hadoop/config/` — four files, and the setting that matters in each

**`core-site.xml`** — `fs.defaultFS=hdfs://namenode:8020` tells every Hadoop component where the file system lives. The `proxyuser` entries let `airflow` and `hive` act on behalf of other users, which is what makes the WebHDFS `user.name` parameter work.

**`hdfs-site.xml`**

| Property | Value | Why |
| --- | --- | --- |
| `dfs.replication` | `1` | One DataNode — asking for 3 copies would warn forever |
| `dfs.permissions.enabled` | `false` | Turns off HDFS permission checks. Fine locally, **never** in production |
| `dfs.webhdfs.enabled` | `true` | **Required** — without this the entire `hdfs_client.py` module fails |
| `dfs.namenode.datanode.registration.ip-hostname-check` | `false` | Container IPs are unstable; this avoids registration failures |

**`hive-site.xml`**

| Property | Value | Why |
| --- | --- | --- |
| `hive.execution.engine` | `mr` | Classic MapReduce. Slow, but no Tez or Spark to install |
| `hive.server2.authentication` | `NOSASL` | No authentication — must match the client's `HIVE_AUTH=NOSASL` or connections hang |

**`mapred-site.xml`** — `mapreduce.framework.name=local` runs MapReduce inside the Hive process. No YARN, no ResourceManager, no NodeManager. Two fewer services, and correct for this data size.

---

## 9. Configuration and environment variables

| Variable | Read by | Local default | Inside Airflow containers |
| --- | --- | --- | --- |
| `ALPHAVANTAGE_API_KEY` | `extract.get_api_key`, the DAG | none — **required** | from `.env`; an Airflow Variable overrides it |
| `MARKET_LOCAL_WAREHOUSE_DIR` | `warehouse.py` | `data/warehouse/latest` | `/tmp/market_warehouse/latest` |
| `HDFS_WEBHDFS_URL` | `hdfs_client.py` | `http://localhost:9870/webhdfs/v1` | `http://namenode:9870/webhdfs/v1` |
| `HDFS_USER` | `hdfs_client.py` | `airflow` | `airflow` |
| `HIVE_HOST` | `hive_client.py` | `localhost` | `hiveserver2` |
| `HIVE_PORT` | `hive_client.py` | `10000` | `10000` |
| `HIVE_USERNAME` | `hive_client.py` | `airflow` | `airflow` |
| `HIVE_AUTH` | `hive_client.py` | `NOSASL` | `NOSASL` |
| `HIVE_MARKET_HDFS_URI` | `hive_client.py` | `hdfs://namenode:8020/warehouse/market` | same |
| `AIRFLOW_UID` | compose only | `50000` | container user id |
| `MPLBACKEND` | set to `Agg` by the test module | — | — |

The pattern is consistent throughout: **explicit function argument → environment variable → hard-coded default.** Every module follows it, which means you can override any behaviour without editing code, and the code still runs with zero configuration.

---

## 10. Secrets

There is exactly one real secret in this project: the Alpha Vantage API key.

**`.env.example`** — committed, safe, a template:

```
ALPHAVANTAGE_API_KEY=your_real_key_here
AIRFLOW_UID=50000
HDFS_USER=airflow
```

**`.env`** — your real values. Gitignored by three rules working together:

```gitignore
.env
.env.*
!.env.example
```

The third line is the important one — it re-includes the template that the second line would otherwise exclude.

**Verified:** the key has never been committed to this repository's git history.

**Not secrets, but hard-coded credentials** you should know about: the Airflow UI login is `airflow`/`airflow`, Airflow's PostgreSQL is `airflow`/`airflow`, and Hive's metastore PostgreSQL is `hive`/`hive`, passed in cleartext through `SERVICE_OPTS`. All acceptable for a local-only stack that binds to `localhost`. None acceptable on a network.

**Local tool metadata.** `.gitignore` also excludes `.agents/`, `.claude/`, `.codex/`, and `.openai/`. Editor and agent settings files are a common accidental route for a credential to reach a commit, so they are blocked at the repository level rather than relying on any machine's global ignore file.

---

## 11. How to run it

All commands are PowerShell, run from the repository root.

### 11.1 Prerequisites

- Docker Desktop, running.
- ~8 GB RAM available to Docker.
- These ports free:

| Port | Service |
| --- | --- |
| `8080` | Airflow web UI |
| `9870` | HDFS NameNode UI + WebHDFS |
| `8020` | HDFS RPC |
| `9083` | Hive metastore |
| `10000` | HiveServer2 SQL |
| `10002` | HiveServer2 status UI |

### 11.2 First-time setup

```powershell
Copy-Item .env.example .env
```

Open `.env` and replace `your_real_key_here` with a real key from <https://www.alphavantage.co/support/#api-key>.

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

The first run pulls several GB of images and builds two of them. Give it 10–15 minutes.

### 11.3 Daily start

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

Or double-click `scripts\start-stack.bat` (note: it always passes `--build`, so it is slower).

### 11.4 Check status

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps -a
```

`hadoop-storage-init` and `airflow-init` showing **`Exited (0)`** is expected — they are one-shot setup containers.

### 11.5 Run the pipeline

1. Open <http://localhost:8080>, log in with `airflow` / `airflow`.
2. Find `market_daily_prices`. It is **paused by default** — toggle it on.
3. Click **Trigger DAG**.
4. Watch the Grid view until all four tasks are green. Expect roughly a minute, most of it the 45 seconds of deliberate rate-limit sleeping.

### 11.6 Verify the data landed

```powershell
# Files in HDFS
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec namenode hdfs dfs -ls -R /warehouse/market

# Hive knows about the tables
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SHOW TABLES IN market;"

# Real rows come back
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SELECT symbol, price_date, close FROM market.prices LIMIT 10;"
```

Useful web UIs: HDFS at <http://localhost:9870>, HiveServer2 status at <http://localhost:10002>.

### 11.7 Local Python

The version constraint is real: **Python 3.11 or 3.12 only.** `pyarrow==16.1.0` has no build for Python 3.13.

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

```powershell
# Tests — no network, no Docker needed
.\.venv\Scripts\python.exe -m unittest

# Compose files are valid
docker compose -f docker-compose.yml -f docker-compose.airflow.yml config --quiet

# Package imports correctly — no network, no Docker
.\.venv\Scripts\python.exe -m market_pipeline.symbols_dataset

# Fetch only — needs network and a key, no Docker
$env:ALPHAVANTAGE_API_KEY = "your_real_key_here"
.\.venv\Scripts\python.exe -m market_pipeline.extract

# Fetch + write local Parquet — no HDFS upload
.\.venv\Scripts\python.exe -m market_pipeline.warehouse

# Read from Hive — needs the stack running
.\.venv\Scripts\python.exe -m scripts.query_hive
.\.venv\Scripts\python.exe -m scripts.chart_prices
```

### 11.8 Stop and reset

```powershell
# Stop, keep all data
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down

# Stop and DESTROY everything: HDFS files, Hive metadata, Airflow history, logs
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down -v
```

`down -v` is the full reset. It is not recoverable — the NameNode reformats on the next boot.

---

## 12. Output schemas

### `market.symbols`

Location: `hdfs://namenode:8020/warehouse/market/symbols`

| Column | Hive type | Example |
| --- | --- | --- |
| `symbol` | `STRING` | `IBM` |
| `company_name` | `STRING` | `International Business Machines` |
| `sector` | `STRING` | `Technology` |

Four rows, one per ticker. Pure reference data, sourced from `symbols_config.py` — it never touches the API.

### `market.prices`

Location: `hdfs://namenode:8020/warehouse/market/prices`

| Column | Hive type | Notes |
| --- | --- | --- |
| `symbol` | `STRING` | Joins to `market.symbols.symbol` |
| `price_date` | `STRING` | `YYYY-MM-DD` — a string, not a `DATE`. See section 13 |
| `open` | `DOUBLE` | |
| `high` | `DOUBLE` | |
| `low` | `DOUBLE` | |
| `close` | `DOUBLE` | |
| `volume` | `BIGINT` | Shares traded |

Roughly 100 trading days × 4 tickers ≈ 400 rows, replaced completely on every run.

---

## 13. Design decisions and their reasons

**`price_date` is a `STRING`, not a `DATE`.**
`YYYY-MM-DD` sorts correctly as text, so `ORDER BY price_date` still works. It also avoids timezone conversions silently shifting a date by a day as it crosses pandas → Parquet → Hive. The cost: Hive date functions need an explicit cast.

**Every run replaces everything.**
Three layers all do full-replace: `shutil.rmtree` locally, recursive `DELETE` in HDFS, `DROP TABLE` in Hive. The pipeline is therefore *idempotent* — running it twice gives the same result as running it once, which is exactly what you want from a scheduled job. The costs are that no history is kept and the replace is **not atomic**: between the delete and the upload there is a brief window where the Hive table points at an empty directory.

**Two queries instead of a `JOIN`.**
Hive here runs `mr` in local mode. `JOIN` + `ORDER BY` triggers MapReduce jobs — slow and fragile at this scale. Two simple queries plus a Python sort is faster and more reliable, and a test enforces it.

**PyHive is imported inside the function.**
Installing PyHive and Thrift on Windows is unpleasant. A lazy import keeps the module importable — and the test suite runnable — on machines without them.

**WebHDFS instead of a Hadoop client library.**
No JVM, no Hadoop install, no native dependencies on the Python side. Just `requests` and HTTP. The price is having to handle the two-step 307 redirect by hand.

**`hive.execution.engine=mr` and `mapreduce.framework.name=local`.**
No Tez, no Spark, no YARN. Two fewer services to run and debug, and at 400 rows the performance difference is irrelevant.

**The DAG overrides the library defaults.**
`sleep_seconds` 2 → 15 and `fail_on_missing` False → True. Interactive use wants speed and tolerance; a scheduled run wants to respect rate limits and fail loudly.

**`TICKERS` is derived from `SYMBOLS`.**
One list cannot drift from the other if one is computed from the other.

**Everything is pinned.**
All six Python packages use `==`. Hadoop `3.5.0`, Hive `4.2.0`, Airflow `2.10.5-python3.12`, PostgreSQL `16`, and the JDBC driver pinned by both version *and* SHA-256. The stack you build in six months is the stack you built today.

---

## 14. Current state — what works, what is broken, what is missing

Honest status as of this document. A guide that hides defects is not a complete guide.

### ✅ Works

The in-container path is the working path: Airflow → local Parquet → HDFS → Hive → query. That is the path the DAG uses and the one the project is designed around.

### ⚠️ The local `.venv` does not match `requirements.txt`

The virtual environment in this repository is **Python 3.13.11** with **pandas 3.0.3**, and it is missing **`pyarrow`, `PyHive`, and `thrift`** entirely. `requirements.txt` pins `pandas==2.1.4` and `pyarrow==16.1.0`, and every document says to use Python 3.11 or 3.12.

Consequences:
- `python -m market_pipeline.warehouse` fails — no Parquet engine installed.
- `python -m scripts.query_hive` and `python -m scripts.chart_prices` fail on `from pyhive import hive`.
- `python -m unittest` **still passes**, because Parquet writes are mocked and PyHive is lazily imported and patched. The test suite cannot catch this.

Fix: rebuild the venv with `py -3.12 -m venv .venv` and reinstall from `requirements.txt`. There are also leftover `psycopg`/`psycopg_binary` packages installed that are not in `requirements.txt` — residue from the original PostgreSQL-warehouse design.

### ⚠️ Host-side WebHDFS upload is latently broken

`hdfs_client.py` defaults to `HDFS_WEBHDFS_URL=http://localhost:9870/webhdfs/v1`, and the docs present that as a working local default. It is not, for uploads. The first `PUT` reaches the NameNode fine, but the `307` redirect points at the **DataNode's** hostname (`datanode:9864`), and the `datanode` service publishes no ports and is not resolvable from Windows. Reads work; the second `PUT` of an upload does not.

Only the in-container path — `http://namenode:9870/...` on the Docker network — actually uploads.

### ⚠️ The replace is not atomic

`upload_market_warehouse` does delete → mkdirs → upload per dataset. Between the delete and the upload completing, `market.prices` points at an empty directory and a concurrent query returns zero rows. `max_active_runs=1` prevents two DAG runs colliding, but not a human querying mid-run.

### ⚠️ `validate_market_tables` is a weak gate

It asserts only `count > 0` per ticker. It will happily pass on data that is stale by a month, missing half its trading days, or full of zeros. Freshness and row-count-range checks would be the obvious next step.

### ℹ️ Structural gaps

- **`dags/` at the repository root is empty and unused.** Airflow reads `airflow/dags/`. Anything dropped in the root `dags/` is silently ignored.
- **No LICENSE file** — which legally means all rights reserved.
- **No CI** — no `.github/` at all.
- **No linter, formatter, or type checker**; no `pyproject.toml`, `setup.py`, or `Makefile`.
- **No end-to-end test** — every test mocks its boundaries.
- The `TSLA` default in `scripts/query_hive.py` is the one place the ticker list is duplicated outside `symbols_config.py`. Remove TSLA from `SYMBOLS` and that default breaks.

### ℹ️ Documentation drift

- `CHANGELOG.md` `[Unreleased]` does not mention `README101.ar.md`, though it was added in a later commit.
- `docs/project-structure.md` lists only three files under `docs/` — it omits `arabic-startup-guide.md`.
- `docs/hadoop-hive-airflow-runbook.md` and `docs/arabic-startup-guide.md` both omit the `hadoop-storage-init` service from their service tables.
- Those two docs also use bare `docker compose exec` without the two `-f` flags the READMEs consistently use.

### ℹ️ Secrets hygiene

`.env` is the only place a credential is stored, and it is excluded from git by three rules in `.gitignore` (see section 10). The key has never appeared in this repository's git history.

Local editor and agent metadata directories — `.agents/`, `.claude/`, `.codex/`, `.openai/` — are all excluded by the repository's own `.gitignore`, so no tool-local settings file can carry a credential into a commit, on this machine or a fresh clone.

If a key is ever exposed, rotate it at the provider and update `.env`. Rotating costs nothing here: the key is read at runtime from the environment, so no code changes.

---

## 15. Glossary

| Term | Meaning |
| --- | --- |
| **OHLCV** | Open, High, Low, Close, Volume — the standard daily price record |
| **DataFrame** | pandas' in-memory table |
| **Parquet** | Binary columnar file format; stores types, compresses well |
| **HDFS** | Hadoop Distributed File System |
| **NameNode** | HDFS's brain — holds the directory tree and block locations |
| **DataNode** | HDFS's storage — holds the actual file blocks |
| **WebHDFS** | HDFS's REST/HTTP API; used here to avoid needing Hadoop client libraries |
| **Replication factor** | How many copies of each block HDFS keeps. `1` here |
| **Hive** | SQL query engine over files in HDFS |
| **Metastore** | The service (and PostgreSQL database) holding Hive's table definitions |
| **External table** | A Hive table over pre-existing files. Dropping it never deletes data |
| **HiveServer2** | The service you connect to on port `10000` to run SQL |
| **Beeline** | Hive's command-line SQL client |
| **MapReduce / `mr`** | Hadoop's original processing engine; slow but dependency-free |
| **YARN** | Hadoop's cluster resource manager. **Not used here** |
| **Airflow** | Workflow orchestrator |
| **DAG** | Directed Acyclic Graph — a workflow definition |
| **Task** | One step in a DAG |
| **XCom** | Airflow's small key-value store for passing data between tasks |
| **LocalExecutor** | Airflow executor that runs tasks as local processes |
| **Catchup** | Airflow backfilling every missed interval since `start_date`. Disabled here |
| **Idempotent** | Running it twice gives the same result as running it once |
| **`307` redirect** | HTTP "Temporary Redirect" — the first step of every WebHDFS write |
| **Bind mount** | A host directory mapped into a container; edits are live |
| **Named volume** | Docker-managed storage that survives `down` but not `down -v` |

---

## 16. Where to go next

**Other documents in this repository:**

- [README.md](README.md) — the main reference: setup, architecture diagram, troubleshooting.
- [README101.md](README101.md) — the long narrative guide, 21 sections, including the project's history.
- [README101.ar.md](README101.ar.md) — the Arabic version of the above.
- [CHANGELOG.md](CHANGELOG.md) — version history.
- [docs/hadoop-hive-airflow.md](docs/hadoop-hive-airflow.md) — concept guide.
- [docs/hadoop-hive-airflow-runbook.md](docs/hadoop-hive-airflow-runbook.md) — operational runbook.
- [docs/project-structure.md](docs/project-structure.md) — folder map and where new files belong.
- [docs/arabic-startup-guide.md](docs/arabic-startup-guide.md) — Arabic daily-operations guide.

**Suggested reading order if you are new:** this file → the DAG → `market_pipeline/` in data-flow order (`symbols_config` → `extract` → `warehouse` → `hdfs_client` → `hive_client`) → the compose files.

**Natural next steps for the project itself**, roughly by value:

1. Rebuild the `.venv` on Python 3.12 so the local scripts actually run.
2. Rotate the API key and add `.claude/` to `.gitignore`.
3. Make the HDFS replace atomic — upload to a temp path, then swap.
4. Strengthen `validate_market_tables` with a freshness check.
5. Add a `LICENSE`.
6. Add CI that runs `python -m unittest` and `docker compose config --quiet`.
7. Partition `market.prices` by date so runs can append instead of replace.
8. Delete the unused root `dags/` directory.

---

*This project is for learning. Nothing in it is financial or investment advice.*
