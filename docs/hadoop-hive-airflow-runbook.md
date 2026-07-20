# Hadoop, Hive, and Airflow Runbook

Use this guide to start the project, run the pipeline, verify the result, stop
or reset the local stack, and troubleshoot common problems. For the concepts
behind the stack, read [hadoop-hive-airflow.md](hadoop-hive-airflow.md).

For the folder layout, read [project-structure.md](project-structure.md).

## 1. Before You Start

You need:

```text
Docker Desktop
Alpha Vantage API key
Project .env file
```

For manual Python commands, use Python 3.11 or 3.12. Python 3.12 matches the
Airflow image; Python 3.13 is not supported by the pinned PyArrow version.

Create `.env` from the example:

```powershell
Copy-Item .env.example .env
```

Edit `.env`:

```text
ALPHAVANTAGE_API_KEY=your_real_key_here
AIRFLOW_UID=50000
HDFS_USER=airflow
```

Important:

```text
Do not commit .env.
Do not put the real API key in README or docs.
```

Docker Compose reads `.env` and passes the key to Airflow. If you run Python
extraction code directly from PowerShell, set the key for that session instead:

```powershell
$env:ALPHAVANTAGE_API_KEY = "your_real_key_here"
```

## 2. Start Everything

Run this from the project folder:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d --build
```

On Windows, this helper runs the same command from the project root:

```powershell
.\scripts\start-stack.bat
```

This starts:

```text
namenode              Hadoop HDFS master
datanode              Hadoop HDFS storage worker
hive-metastore-db     metadata database for Hive
hive-metastore        Hive table metadata service
hiveserver2           SQL server for Hive queries
airflow-postgres      metadata database for Airflow
airflow-webserver     Airflow browser UI
airflow-scheduler     Airflow task runner
```

Market data is not stored in PostgreSQL. Market data is stored as Parquet files
inside HDFS.

## 3. Open the Main Screens

Airflow:

```text
http://localhost:8080
```

Login:

```text
username: airflow
password: airflow
```

HDFS NameNode UI:

```text
http://localhost:9870
```

HiveServer2 UI:

```text
http://localhost:10002
```

## 4. Run the Pipeline

In Airflow:

```text
1. Open DAGs.
2. Find market_daily_prices.
3. Enable the DAG if it is paused.
4. Click Trigger DAG.
5. Open Grid or Graph view.
6. Wait until all tasks are green.
```

The DAG tasks mean:

```text
fetch_transform_write_parquet  Fetch API data and write local Parquet files
upload_parquet_to_hdfs         Upload Parquet files to Hadoop HDFS
create_hive_market_tables      Create Hive SQL tables over HDFS files
validate_hive_prices           Check Hive has rows for every ticker
```

## 5. Verify That It Worked

Check files in HDFS:

```powershell
docker compose exec namenode hdfs dfs -ls -R /warehouse/market
```

Expected folders:

```text
/warehouse/market/symbols
/warehouse/market/prices
```

Query Hive:

```powershell
docker compose exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SELECT symbol, price_date, close FROM market.prices LIMIT 10;"
```

Check table names:

```powershell
docker compose exec hiveserver2 beeline -u "jdbc:hive2://localhost:10000" -e "SHOW TABLES IN market;"
```

Run the Python helper:

```powershell
.\.venv\Scripts\python.exe -m scripts.query_hive
```

Build the chart:

```powershell
.\.venv\Scripts\python.exe -m scripts.chart_prices
```

The generated chart is saved to:

```text
artifacts/charts/all_symbols_close.png
```

## 6. Stop Everything

Stop containers but keep data:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down
```

Use this for normal daily stopping.

## 7. Reset Everything

Only use this when you want to delete local Docker state and start fresh:

```powershell
docker compose -f docker-compose.yml -f docker-compose.airflow.yml down -v
```

This removes Docker volumes for:

```text
HDFS data
Hive metastore metadata
Airflow metadata
Airflow logs
```

After this, you must start the stack again and rerun the DAG.

## 8. What To Understand

The most important idea:

```text
Airflow runs the work.
Hadoop HDFS stores the files.
Hive lets us query those files with SQL.
```

The data path:

```text
Alpha Vantage API
  -> market_pipeline/extract.py
  -> market_pipeline/warehouse.py
  -> local Parquet files
  -> market_pipeline/hdfs_client.py
  -> HDFS /warehouse/market
  -> market_pipeline/hive_client.py
  -> Hive tables market.symbols and market.prices
```

The Airflow DAG is the project entry point for production-style running:

```text
airflow/dags/market_prices_dag.py
```

The Docker files are the local infrastructure:

```text
docker-compose.yml          Hadoop and Hive
docker-compose.airflow.yml  Airflow
airflow/Dockerfile          Airflow image
hadoop/config/              Hadoop and Hive configuration
```

## 9. What To Commit

Safe to commit:

```text
Python source files
DAG files
Docker Compose files
Hadoop config files
README.md
docs/
requirements files
.env.example with placeholders only
tests/
```

Do not commit:

```text
.env
real API keys
data/
*.parquet
*.png generated charts
Docker volumes
__pycache__/
.venv/
temporary notes
```

Before making a commit, run:

```powershell
git status
git diff
.\.venv\Scripts\python.exe -m unittest
docker compose -f docker-compose.yml -f docker-compose.airflow.yml config
```

Suggested commit message:

```text
Add Hadoop Hive Airflow pipeline
```

## 10. Common Problems

If Airflow says the API key is missing:

```text
Check .env and restart the Airflow services.
```

If Hive has no rows:

```text
1. Check the Airflow DAG is green.
2. Check HDFS has files under /warehouse/market.
3. Check Hive tables exist with SHOW TABLES IN market.
```

If Docker says a port is already used:

```text
Change the left side of the port mapping.
Example: change 8080:8080 to 8081:8080.
```

If Alpha Vantage rate limits the request:

```text
Wait and rerun the DAG later.
The DAG already waits between ticker requests.
```
