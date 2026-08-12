# Changelog

All notable changes to this project are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> **Note on versions.** This repository carries no git tags. The version numbers below are documentation labels applied after the fact, so that related commits group into meaningful releases. Each entry lists the short commit SHA it came from.

---

## [Unreleased]

### Added

- `start.md` — a short Arabic end-to-end start guide covering the seven steps from launching Docker Desktop to reading price rows out of Hive, plus an optional local Python section, a command summary, and a troubleshooting table. It links to `docs/arabic-startup-guide.md` for the detailed daily procedure rather than repeating it.
- `README101.md` — a full project guide that explains the project from the start to its current state: the purpose, each tool and why it was chosen, a file-by-file walkthrough of the pipeline code, a configuration reference, contribution guidelines, and a glossary.
- `README101.ar.md` — the Arabic version of the full project guide, kept section-for-section identical to the English one, using explicit HTML anchors because Arabic headings do not generate them automatically.
- `explain_full.md` — a standalone guide that explains the project from zero for a reader who knows Python and SQL but no Hadoop, Hive, or Airflow: an architecture diagram, the data shape at every stage, a function-by-function walkthrough of all source files, an infrastructure and configuration reference, the reasoning behind each design decision, an honest status of what works and what does not, and a glossary.
- `explain_full.ar.md` — the Arabic version of the above, mirroring its sections, tables, and examples.
- `CHANGELOG.md` — this file.
- `.gitignore` entries for editor and IDE folders (`.vscode/`, `.idea/`, `*.swp`), OS metadata files (`Thumbs.db`, `desktop.ini`, `.DS_Store`), and Python tooling caches and build output (`.pytest_cache/`, `.mypy_cache/`, `.ruff_cache/`, `*.egg-info/`, `build/`, `dist/`).

### Changed

- `.gitignore` now excludes `.claude/` alongside the other local agent and editor metadata folders, so tool-local settings files cannot carry a credential into a commit on a machine without a matching global ignore rule.

---

## [0.2.0] — 2026-07-22

Documentation release. No pipeline behavior changed.

### Changed

- Rewrote `README.md` as a complete setup and architecture guide (`c98dab1`, merged as `4cf1359` via pull request #1). The rewrite added:
  - A Mermaid diagram of the data flow, making clear that PostgreSQL stores only Airflow and Hive metadata, never market data.
  - A tool table explaining each component's job.
  - Output schemas for `market.symbols` and `market.prices`, and an explicit statement that every run is a full replace rather than an append.
  - Two settings tables covering `.env` values and the environment variables read by the Python code.
  - A prerequisites section, including the Python 3.11/3.12 requirement caused by the pinned PyArrow build.
  - A required-ports table (`8080`, `9870`, `8020`, `9083`, `10000`, `10002`).
  - Verification commands for HDFS and Hive, a local Python setup section, and instructions for changing the tracked stock list.
  - Five troubleshooting sections and a "Limits and security" section.

---

## [0.1.1] — 2026-07-20

Fixes for stack startup and chart output, found while running the pipeline end to end (`635b695`, `47a60fc`).

### Added

- `hadoop-storage-init`, a one-shot Compose service that sets ownership of the Hadoop named-volume mount roots to `1001:100` before the Hadoop daemons start. Docker creates those mount roots as `root`, which blocked startup. This keeps the long-running Hadoop daemons non-root.
- A custom Hive metastore image built from `hive/Dockerfile` and tagged `quant-pipeline-hive-metastore:4.2.0-postgresql-42.7.8`. It adds the PostgreSQL JDBC driver `42.7.8` that the metastore needs, downloaded from Maven Central and verified against a pinned SHA-256 checksum.
- `hive.server2.authentication=NOSASL` set explicitly in `hadoop/config/hive-site.xml`, matching the `HIVE_AUTH` value the Python client already used.
- `artifacts/` added to `.gitignore`.
- Test coverage for the new chart output path and the reworked Hive query helper.

### Changed

- `scripts/chart_prices.py` now writes to `artifacts/charts/all_symbols_close.png` instead of dropping `all_symbols_close.png` in the working directory, and creates the parent folders if they do not exist.
- `scripts/query_hive.py` replaced a single Hive `JOIN` with `ORDER BY` by two simple queries plus Python-side sorting, which is faster and more reliable on this local single-node setup. It also validates that `limit` is a positive integer and raises a clear error when a symbol has no metadata row in `market.symbols`.
- Improved `README.md` and the `docs/` guides to match the changes above (`635b695`, `47a60fc`).

---

## [0.1.0] — 2026-07-20

Initial project (`2ff4b86`). A complete local pipeline: Alpha Vantage → Python → Parquet → HDFS → Hive, orchestrated by Airflow on Docker Compose.

### Added

**Pipeline code (`market_pipeline/`)**

- `symbols_config.py` — the single source of truth for tracked stocks (`IBM`, `GOOGL`, `TSLA`, `NVDA`), with `TICKERS` derived from `SYMBOLS` so no second list can drift.
- `symbols_dataset.py` — builds the symbols DataFrame and fails loudly when a requested ticker has no metadata.
- `extract.py` — fetches Alpha Vantage `TIME_SERIES_DAILY` data, renames the raw API fields to `open`/`high`/`low`/`close`/`volume`, rejects responses with missing price fields, casts prices to `float` and volume to `int64`, sorts by date, and stores `price_date` as a `YYYY-MM-DD` string.
- `warehouse.py` — joins symbol metadata with prices and writes `symbols.parquet` and `prices.parquet`, rebuilding the output folder from scratch on every run.
- `hdfs_client.py` — a WebHDFS REST client (`MKDIRS`, recursive `DELETE`, and the two-step `CREATE` + `307` redirect upload), so no Hadoop client library or `hdfs` binary is required locally.
- `hive_client.py` — connects with PyHive over Thrift, creates the `market` database and two `EXTERNAL` Parquet-backed tables, and validates that every tracked ticker has price rows.

**Orchestration**

- `airflow/dags/market_prices_dag.py` — the `market_daily_prices` DAG, built with the TaskFlow API. Four linear tasks: `fetch_transform_write_parquet` → `upload_parquet_to_hdfs` → `create_hive_market_tables` → `validate_hive_prices`. Scheduled `@daily` with `catchup=False`, `max_active_runs=1`, and two retries two minutes apart. Reads the API key from an Airflow Variable first, falling back to the environment, and runs stricter than the library defaults (`sleep_seconds=15`, `fail_on_missing=True`).
- `airflow/Dockerfile` — Airflow `2.10.5-python3.12` with the project's Python packages.

**Infrastructure**

- `docker-compose.yml` — Hadoop `3.5.0` NameNode and DataNode, Hive `4.2.0` Metastore and HiveServer2, and a PostgreSQL `16` metastore database.
- `docker-compose.airflow.yml` — Airflow webserver and scheduler on `LocalExecutor`, with a separate PostgreSQL `16` metadata database. Bind-mounts the repository at `/opt/airflow/project` and overrides the service hostnames for in-container networking.
- `hadoop/config/` — `core-site.xml`, `hdfs-site.xml`, `mapred-site.xml`, and `hive-site.xml`, configured for single-node local use: replication factor 1, HDFS permissions off, and `mapreduce.framework.name=local` so no YARN is required.
- `scripts/start-stack.bat` — Windows helper that starts the full stack with `--build`.

**Helper scripts**

- `scripts/query_hive.py` — prints recent prices for one symbol.
- `scripts/chart_prices.py` — renders a closing-price chart per ticker with Matplotlib.

**Tests and configuration**

- `tests/test_market_transform.py` — unit tests using the standard library `unittest`, covering column normalization and sorting, API-key resolution, empty-ticker handling, warehouse rebuild behavior, WebHDFS call ordering, Hive validation errors, and chart rendering. All tests use mocks and temporary directories, so none require network access or a running stack.
- `requirements.txt` — fully pinned dependencies: `matplotlib==3.10.9`, `pandas==2.1.4`, `pyarrow==16.1.0`, `PyHive==0.7.0`, `requests==2.34.2`, `thrift==0.20.0`.
- `.env.example` — safe settings template with no real credentials.
- `.gitignore` — excludes `.env`, virtual environments, Python caches, generated Parquet and chart output, and local editor metadata.

**Documentation**

- `docs/hadoop-hive-airflow.md` — concept guide explaining what each tool does and why PostgreSQL is not the data warehouse.
- `docs/hadoop-hive-airflow-runbook.md` — start, verify, stop, reset, and troubleshoot.
- `docs/project-structure.md` — folder map and where new files belong.
- `docs/arabic-startup-guide.md` — the full daily run procedure in Arabic.
- `README.md` — initial project guide.

---

## Before the first commit

Not represented in git history, but recorded in [`docs/hadoop-hive-airflow.md`](docs/hadoop-hive-airflow.md): the project's storage layer was redesigned before the repository was created.

```text
Old:  Alpha Vantage API -> Python -> PostgreSQL
New:  Alpha Vantage API -> Python -> Parquet files -> Hadoop HDFS -> Hive SQL
```

PostgreSQL remained in the stack, but only as a metadata store for Airflow and for the Hive metastore. The first commit already contains the new design, so the PostgreSQL warehouse version cannot be found in this repository.
