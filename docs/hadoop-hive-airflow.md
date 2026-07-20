# Hadoop, Hive, and Airflow in This Project

This project is a small data engineering pipeline. It downloads stock prices,
cleans them with Python, stores them in Hadoop HDFS, and exposes them as Hive
tables that can be queried with SQL. Airflow runs the steps in order.

## The Simple Picture

Old version:

```text
Alpha Vantage API -> Python -> PostgreSQL
```

New version:

```text
Alpha Vantage API -> Python -> Parquet files -> Hadoop HDFS -> Hive SQL
```

Airflow sits above the flow:

```text
Airflow DAG
  1. Fetch stock prices
  2. Transform the API response into clean tables
  3. Write Parquet files
  4. Upload those files to HDFS
  5. Create Hive tables over the HDFS files
  6. Validate that Hive can query the data
```

## What Each Tool Does

### Hadoop HDFS

HDFS is the storage layer. In this project it stores the actual market data
files.

The important paths are:

```text
/warehouse/market/symbols
/warehouse/market/prices
```

Each path contains Parquet files.

### Parquet

Parquet is a column-based file format used for analytics. It is better than CSV
for this project because Hive can read it efficiently and keep the schema clear.

### Hive

Hive gives SQL tables on top of files in HDFS. The data is still stored as
Parquet files, but you can query it like this:

```sql
SELECT symbol, price_date, close
FROM market.prices
ORDER BY price_date DESC
LIMIT 10;
```

The project creates two Hive tables:

```text
market.symbols
market.prices
```

### Airflow

Airflow is the orchestrator. It does not store the market data. It runs the
pipeline tasks and shows success or failure in the browser.

The DAG name is:

```text
market_daily_prices
```

Its workflow file is `airflow/dags/market_prices_dag.py`. The Airflow image is
built from `airflow/Dockerfile`, and the Hadoop and Hive container settings are
kept in `hadoop/config/`.

## Why PostgreSQL Still Exists

PostgreSQL is no longer the market-data database.

Two metadata databases may still run in Docker:

```text
airflow-postgres      stores Airflow metadata
hive-metastore-db     stores Hive table metadata
```

These databases store service metadata, not stock prices.

## Local URLs

```text
Airflow:           http://localhost:8080
HDFS NameNode UI:  http://localhost:9870
HiveServer2 UI:    http://localhost:10002
HiveServer2 SQL:   localhost:10000
```

## Main Commands

Start the full stack:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

Open Airflow:

```text
http://localhost:8080
```

Then trigger the DAG:

```text
market_daily_prices
```

Query Hive with Beeline:

```powershell
docker compose exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SELECT * FROM market.prices LIMIT 10;"
```

Check files in HDFS:

```powershell
docker compose exec namenode hdfs dfs -ls -R /warehouse/market
```

Stop the stack while keeping Docker volumes:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

## Common Problems

If the DAG says the Alpha Vantage key is missing, check `.env`:

```text
ALPHAVANTAGE_API_KEY=your_real_key_here
```

If Hive returns no rows, check these in order:

```text
1. Did the Airflow DAG finish successfully?
2. Do files exist under /warehouse/market in HDFS?
3. Do the Hive tables exist?
```

If Docker ports are already used, change the left side of the port mapping in
the compose files. For example, change `8080:8080` to `8081:8080`.

## What This Version Does Not Include Yet

This first Hadoop version intentionally avoids extra moving parts:

```text
No Spark
No YARN
No cloud services
No production security setup
```

That keeps the project focused on the core learning goal:

```text
Airflow runs the pipeline.
Hadoop HDFS stores the files.
Hive queries the files with SQL.
```
