# Quant Pipeline

> A local, learning-focused data engineering pipeline that turns daily stock-price data into queryable Hive tables.

`Quant Pipeline` uses Airflow to orchestrate a complete path from the Alpha Vantage API to Parquet files in HDFS, then exposes the result through Hive SQL. It is designed to make the role of each component visible and practical.

```mermaid
flowchart LR
    A[Alpha Vantage API] --> B[Python extraction & transformation]
    B --> C[Parquet warehouse]
    C --> D[HDFS]
    D --> E[Hive SQL]
    F[Airflow] -. orchestrates .-> B
    F -. orchestrates .-> D
    F -. orchestrates .-> E
```

## Highlights

- **End-to-end workflow** — fetch, normalize, write Parquet, upload to HDFS, create Hive tables, and validate results.
- **Airflow orchestration** — run and monitor the full workflow from a single DAG.
- **Local data platform** — Hadoop, Hive, PostgreSQL metadata services, and Airflow run with Docker Compose.
- **Clear verification path** — inspect HDFS files and query the resulting Hive tables.
- **Learning-first structure** — core code, infrastructure configuration, scripts, and documentation are deliberately separated.

## Architecture

| Layer | Responsibility | Main component |
| --- | --- | --- |
| Source | Provides daily stock prices | Alpha Vantage API |
| Processing | Fetches and cleans market data | `market_pipeline/` |
| File format | Stores clean analytical datasets | Parquet |
| Storage | Persists the datasets | HDFS |
| Query | Makes HDFS files available through SQL | Hive |
| Orchestration | Schedules, runs, and monitors every step | Airflow |

The final data locations are:

```text
Hive database:  market
Hive tables:    market.symbols, market.prices
HDFS paths:     /warehouse/market/symbols, /warehouse/market/prices
```

## Prerequisites

| Requirement | Notes |
| --- | --- |
| Docker Desktop | Required for the complete local platform. Use Linux containers. |
| Python 3.11 or 3.12 | Required for local scripts and tests; Python 3.12 matches the Airflow image. |
| Alpha Vantage API key | Required to fetch live market data. |

> Python 3.13 is not supported by the pinned PyArrow release.

## Quick start

### 1. Configure local secrets

Create a local environment file from the safe example:

```powershell
Copy-Item .env.example .env
```

Add your real Alpha Vantage key to `.env`:

```text
ALPHAVANTAGE_API_KEY=your_real_key_here
AIRFLOW_UID=50000
HDFS_USER=airflow
```

Keep `.env` local. It is ignored by Git and must never be committed.

### 2. Start the platform

Use the build command on the first run, or after changing Docker, Airflow, or dependency files:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

On later runs, the faster command is enough:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d
```

The first run can take several minutes while Docker downloads and initializes the Hadoop and Hive images.

Check service health:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml ps
```

`airflow-init` showing `Exited (0)` is expected: it completes its initialization work and then stops.

### 3. Run the Airflow workflow

Open Airflow at [http://localhost:8080](http://localhost:8080) and sign in with the local credentials:

```text
Username: airflow
Password: airflow
```

Then:

1. Find the `market_daily_prices` DAG.
2. Unpause it if needed.
3. Select **Trigger DAG**.
4. Follow the run in **Grid** or **Graph** view.

The DAG performs these tasks in order:

```text
fetch_transform_write_parquet
  -> upload_parquet_to_hdfs
  -> create_hive_market_tables
  -> validate_hive_prices
```

## Verify the result

When every Airflow task is green, verify the storage and query layers.

**List the HDFS warehouse:**

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec namenode hdfs dfs -ls -R /warehouse/market
```

**List the Hive tables:**

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SHOW TABLES IN market;"
```

**Query recent prices:**

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SELECT symbol, price_date, close FROM market.prices LIMIT 10;"
```

You can also use the local helper after installing Python dependencies:

```powershell
.\.venv\Scripts\python.exe -m scripts.query_hive
```

Generate the combined closing-price chart:

```powershell
.\.venv\Scripts\python.exe -m scripts.chart_prices
```

Generated images are stored under `artifacts/charts/` and remain local.

## Local development

Create a virtual environment and install the shared dependencies:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

Run the unit tests:

```powershell
.\.venv\Scripts\python.exe -m unittest
```

Validate the Docker Compose configuration before changing infrastructure:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml config --quiet
```

For direct Python extraction outside Docker, set the API key only in the current PowerShell session:

```powershell
$env:ALPHAVANTAGE_API_KEY = "your_real_key_here"
```

## Project structure

```text
.
├── airflow/
│   ├── dags/                 # Airflow DAG definitions
│   └── Dockerfile            # Airflow image
├── docs/                     # Guides, runbooks, and learning material
├── hadoop/config/            # Hadoop and Hive configuration
├── hive/                     # Hive image with the PostgreSQL JDBC driver
├── market_pipeline/          # Reusable extraction, HDFS, Hive, and warehouse code
├── scripts/                  # Query, chart, and Windows startup helpers
├── tests/                    # Unit tests
├── docker-compose.yml        # Hadoop and Hive services
├── docker-compose.airflow.yml # Airflow services
└── requirements.txt          # Local and Airflow Python dependencies
```

## Helpful documentation

| Document | Use it when you need to… |
| --- | --- |
| [Concept guide](docs/hadoop-hive-airflow.md) | Understand HDFS, Hive, and Airflow roles. |
| [Runbook](docs/hadoop-hive-airflow-runbook.md) | Start, run, verify, troubleshoot, stop, or reset the platform. |
| [Project structure](docs/project-structure.md) | Find the right folder or entry point. |
| [دليل التشغيل اليومي بالعربية](docs/arabic-startup-guide.md) | Follow the complete daily operating guide in Arabic. |

## Stop or reset

Stop all services while keeping local Docker volumes and pipeline state:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

Reset all local Docker volumes and start from an empty platform:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down -v
```

> `down -v` removes local HDFS data, Hive metadata, Airflow metadata, and Airflow logs. Use it only when a full reset is intended.

## Notes and limitations

- The pipeline is designed for local learning and experimentation, not production deployment.
- Alpha Vantage rate limits can delay or reject frequent requests; avoid triggering the DAG repeatedly in a short time.
- Airflow orchestrates the data flow but does not store market prices. The price data lives in Parquet files on HDFS and is queried through Hive.

---

Built to make a real data-engineering workflow easier to explore, run, and understand.
