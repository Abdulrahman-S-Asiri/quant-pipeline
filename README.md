# Quant Pipeline

Quant Pipeline is a local data engineering project for learning. It gets daily stock prices from Alpha Vantage, cleans the data with Python, stores it in Hadoop HDFS, and makes it ready for SQL queries in Hive. Airflow runs each step in the right order. The pipeline checks that every tracked stock has price data in Hive. The check requires at least one price row per tracked symbol. It does not verify coverage of every trading day.

The project tracks four stocks by default: `IBM`, `GOOGL`, `TSLA`, and `NVDA`.

> This project is for local learning. It is not ready for production use or the public internet.

## What the project does

- Gets daily stock-price data from the Alpha Vantage API.
- Checks and cleans open, high, low, close, and volume values.
- Builds `symbols` and `prices` Parquet files.
- Uploads the files to Hadoop HDFS.
- Creates two Hive tables over the HDFS files.
- Checks that every stock has price rows.
- Runs the full workflow in Airflow every day.
- Lets you query Hive or build a local price chart.

There is no custom web app in this project. You use the built-in Airflow and Hadoop screens, command-line SQL, and a local Matplotlib chart.

## How the data moves

```mermaid
flowchart TD
    USER["User"] --> UI["Airflow UI<br/>Start and watch the workflow"]
    UI --> AF["Airflow workflow<br/>market_daily_prices"]

    API["Alpha Vantage API"] --> PY["Python and pandas<br/>Get, check, and clean data"]
    PY --> PQ["Local Parquet files<br/>Short temporary step"]
    PQ --> HDFS["Hadoop HDFS<br/>Store market data"]
    HDFS --> HIVE["Hive tables<br/>SQL over HDFS files"]
    HIVE --> USE["Beeline, Python query,<br/>and local price chart"]

    AF -. runs .-> PY
    AF -. uploads .-> HDFS
    AF -. creates and checks .-> HIVE

    APG["Airflow PostgreSQL<br/>Airflow state only"] -. supports .-> AF
    HPG["Hive PostgreSQL<br/>Table details only"] -. supports .-> HIVE
```

PostgreSQL does not store stock prices. One PostgreSQL service stores Airflow state. The other stores Hive table details. The stock data stays in Parquet files in HDFS.

## Main tools

| Tool | Job in this project |
| --- | --- |
| Python and pandas | Get and clean market data |
| Parquet | Save clean data in a format made for analysis |
| Hadoop HDFS | Store the Parquet files |
| Hive | Add SQL tables over the HDFS files |
| Airflow | Run, schedule, retry, and show each task |
| PostgreSQL | Store Airflow and Hive service data only |
| Docker Compose | Run the full stack on one computer |
| Matplotlib | Build a local closing-price chart |

## Data output

The pipeline creates these Hive tables:

| Table | Columns | HDFS folder |
| --- | --- | --- |
| `market.symbols` | `symbol STRING`, `company_name STRING`, `sector STRING` | `/warehouse/market/symbols` |
| `market.prices` | `symbol STRING`, `price_date STRING`, `open DOUBLE`, `high DOUBLE`, `low DOUBLE`, `close DOUBLE`, `volume BIGINT` | `/warehouse/market/prices` |

`price_date` is stored as text in `YYYY-MM-DD` form. Price values are stored as numbers, and `volume` is stored as a whole number.

Each run makes a new full copy. It replaces the old local Parquet folder and the two HDFS data folders. It also drops and creates the Hive tables again. It does not add only the newest rows.

## Settings

The main local settings are in `.env`:

| Name | Default | Use |
| --- | --- | --- |
| `ALPHAVANTAGE_API_KEY` | No working default | Required for daily stock-price data |
| `AIRFLOW_UID` | `50000` | User number for the Airflow containers |
| `HDFS_USER` | `airflow` | User name for WebHDFS requests |

The Python code also supports these settings:

| Name | Local default | Use |
| --- | --- | --- |
| `MARKET_LOCAL_WAREHOUSE_DIR` | `data/warehouse/latest` | Local Parquet folder |
| `HDFS_WEBHDFS_URL` | `http://localhost:9870/webhdfs/v1` | WebHDFS address |
| `HIVE_HOST` | `localhost` | HiveServer2 host |
| `HIVE_PORT` | `10000` | HiveServer2 SQL port |
| `HIVE_USERNAME` | `airflow` | Hive user name |
| `HIVE_AUTH` | `NOSASL` | Hive login mode |
| `HIVE_MARKET_HDFS_URI` | `hdfs://namenode:8020/warehouse/market` | HDFS folder used by the Hive tables |

Docker Compose sets the internal container addresses. Most users only need to edit the three values shown in `.env.example`.

## Before you start

You need:

| Requirement | Why it is needed |
| --- | --- |
| Docker Desktop with Linux containers | Runs Hadoop, Hive, Airflow, and PostgreSQL |
| Internet access | Downloads Docker images and gets daily stock-price data |
| Alpha Vantage API key | Allows the pipeline to get market data |
| Python 3.11 or 3.12 | Needed only for local scripts and tests |

Python 3.12 is the best match because the Airflow image uses it. The fixed PyArrow version does not support Python 3.13.

These local ports must be free:

| Port | Service |
| --- | --- |
| `8080` | Airflow web screen |
| `9870` | HDFS NameNode web screen and WebHDFS |
| `8020` | HDFS file service |
| `9083` | Hive Metastore |
| `10000` | Hive SQL service |
| `10002` | HiveServer2 status screen |

## Quick start

Run all commands from the project root.

### 1. Create the local settings file

Copy the safe example:

```powershell
Copy-Item .env.example .env
```

Open `.env` and replace the example API key:

```text
ALPHAVANTAGE_API_KEY=your_real_key_here
AIRFLOW_UID=50000
HDFS_USER=airflow
```

Keep `.env` on your computer. Git ignores it. Never add a real key to the code, README, logs, or a commit.

### 2. Start the full stack

Use this command on the first start or after a Docker or dependency change:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

Later, use the faster command:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

You can also use the Windows helper. It always runs with `--build`:

```powershell
.\scripts\start-stack.bat
```

The first build can take several minutes. It downloads the Docker images and a PostgreSQL driver for Hive.

### 3. Check the services

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps -a
```

Most services should show `Up`. It is normal for `hadoop-storage-init` and `airflow-init` to show `Exited (0)` after they finish their one-time setup.

### 4. Run the Airflow workflow

Open [http://localhost:8080](http://localhost:8080) and use the local login:

```text
Username: airflow
Password: airflow
```

Then:

1. Find `market_daily_prices`.
2. Turn it on if it is paused.
3. Select **Trigger DAG**.
4. Open **Grid** or **Graph** view.
5. Wait until all four tasks are green.

A DAG is an Airflow workflow. **Trigger DAG** starts one new workflow run.

The tasks run in this order:

```text
fetch_transform_write_parquet
  -> upload_parquet_to_hdfs
  -> create_hive_market_tables
  -> validate_hive_prices
```

The workflow has a daily schedule. It does not run old missed dates, and only one run can be active at a time. A failed task can retry two times with a two-minute wait.

## Check the result

First, list the files in HDFS:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec namenode hdfs dfs -ls -R /warehouse/market
```

You should see folders for `symbols` and `prices`.

Next, list the Hive tables:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SHOW TABLES IN market;"
```

Query a few price rows:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SELECT symbol, price_date, close FROM market.prices LIMIT 10;"
```

## Local screens and services

| Address | Use |
| --- | --- |
| [http://localhost:8080](http://localhost:8080) | Start and watch Airflow runs |
| [http://localhost:9870](http://localhost:9870) | Check HDFS and browse stored files |
| [http://localhost:10002](http://localhost:10002) | Check HiveServer2 status |
| `localhost:10000` | Connect to Hive with Beeline or PyHive |

The HiveServer2 web screen is a status page. It is not a SQL editor.

## Local Python setup

Python is optional for the Docker workflow. Install it when you want to run tests or helper scripts on your computer.

Create a Python 3.12 environment and install the fixed packages:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Run the unit tests:

```powershell
.\.venv\Scripts\python.exe -m unittest
```

Check the Docker Compose files:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml config --quiet
```

### Build Parquet files without Airflow

Set the API key for the current PowerShell window, then build the local files:

```powershell
$env:ALPHAVANTAGE_API_KEY = "your_real_key_here"
.\.venv\Scripts\python.exe -m market_pipeline.warehouse
```

This writes to `data/warehouse/latest/`. It does not upload the files to HDFS. The `data/` folder is ignored by Git.

### Query Hive with Python

After the Docker stack and pipeline are ready, run:

```powershell
.\.venv\Scripts\python.exe -m scripts.query_hive
```

The script prints the 10 newest TSLA rows. It does not have command-line options.

### Build the price chart

```powershell
.\.venv\Scripts\python.exe -m scripts.chart_prices
```

The script reads all rows in `market.prices`, opens a Matplotlib window, and saves this local file:

```text
artifacts/charts/all_symbols_close.png
```

The chart is ignored by Git, so it is not part of a new clone.

## Change the stock list

Edit `SYMBOLS` in [`market_pipeline/symbols_config.py`](market_pipeline/symbols_config.py). This is the one source for the stock list. Each item needs:

- `symbol`
- `company_name`
- `sector`

`TICKERS` is built from `SYMBOLS`, so do not keep a second list in another file. A successful new run will replace the old data with data for the new list.

The query helper uses `TSLA` by default. If you remove `TSLA`, also change the default in `scripts/query_hive.py` before you run that helper.

## Project structure

```text
.
|-- airflow/
|   |-- dags/                  Airflow workflow
|   `-- Dockerfile             Airflow 2.10.5 and Python packages
|-- docs/                      English guides and an Arabic run guide
|-- hadoop/config/             HDFS, Hive, and local MapReduce settings
|-- hive/                      Hive image with PostgreSQL driver
|-- market_pipeline/           Main Python pipeline code
|-- scripts/                   Query, chart, and Windows start helpers
|-- tests/                     Unit tests
|-- .env.example               Safe local settings example
|-- docker-compose.yml         Hadoop and Hive services
|-- docker-compose.airflow.yml Airflow services
|-- requirements.txt           Fixed Python packages
`-- README.md                  Main project guide
```

Important files:

| File | Purpose |
| --- | --- |
| `airflow/dags/market_prices_dag.py` | Defines the daily workflow and its four tasks |
| `market_pipeline/symbols_config.py` | Stores the stock list and company details |
| `market_pipeline/extract.py` | Gets and cleans Alpha Vantage data |
| `market_pipeline/warehouse.py` | Builds the two local Parquet files |
| `market_pipeline/hdfs_client.py` | Sends Parquet files to HDFS with WebHDFS |
| `market_pipeline/hive_client.py` | Creates and checks Hive tables |
| `scripts/query_hive.py` | Prints recent TSLA prices |
| `scripts/chart_prices.py` | Saves a four-stock closing-price chart |

## Stop or reset the project

Stop the services and keep all Docker data:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

Use this only when you want a full reset:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down -v
```

> `down -v` deletes the local HDFS data, Hive table details, Airflow history, and Airflow logs. You cannot get this Docker data back after the volumes are removed.

## Common problems

### Airflow says the API key is missing

Check that `.env` exists and has a real `ALPHAVANTAGE_API_KEY`. If you changed `.env` while the stack was running, stop and start the stack so Airflow gets the new value.

You can also create an Airflow Variable named `ALPHAVANTAGE_API_KEY`. This value is used before the value from `.env`.

### Alpha Vantage returns no price data

Open the failed task log in Airflow. API limits or a short API problem can cause this. The workflow waits 15 seconds between stocks. Wait, then try again. Do not start many runs in a short time.

### Hive has no rows

Check these items in order:

1. All four Airflow tasks are green.
2. HDFS has files under `/warehouse/market`.
3. Hive shows `market.symbols` and `market.prices`.
4. The failed Airflow task log does not show a connection or API error.

### A Docker port is already in use

Stop the other local service, or change the left side of the port setting in the Compose file. For example, change `8080:8080` to `8081:8080`, then open Airflow on port `8081`.

### Python package install fails on Python 3.13

Create the local environment with Python 3.11 or 3.12. The fixed PyArrow package is not made for Python 3.13.

## Limits and security

- This is a single-computer learning stack.
- It uses one HDFS DataNode and keeps only one copy of each HDFS block.
- HDFS file permissions are off.
- Hive uses `NOSASL` without secure user login.
- Airflow and both PostgreSQL services use simple local passwords.
- Do not open these services to the public internet.
- Each run replaces the old data folders. The upload is not an all-at-once change.
- The final check only confirms that each stock has at least one price row.
- There is no live stream, Spark, YARN cluster, cloud setup, or custom web app.
- Unit tests use local data and mocks. There is no full test with the real API and services.
- There is no GitHub Actions workflow in this repository. Run the checks locally.

## More guides

| Guide | Use it for |
| --- | --- |
| [Full project guide](README101.md) | Understand the whole project from the start, file by file |
| [الدليل الكامل بالعربية](README101.ar.md) | Same full guide, in Arabic |
| [Changelog](CHANGELOG.md) | See what changed in each version |
| [Hadoop, Hive, and Airflow](docs/hadoop-hive-airflow.md) | Learn the job of each main tool |
| [Runbook](docs/hadoop-hive-airflow-runbook.md) | Start, check, stop, reset, and fix the stack |
| [Project structure](docs/project-structure.md) | Find the right file or folder |
| [Arabic daily run guide](docs/arabic-startup-guide.md) | Follow the full daily steps in Arabic |

## License

No license file has been added to this project.
