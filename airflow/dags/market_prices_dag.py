import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from airflow.models import Variable

PROJECT_ROOT = Path("/opt/airflow/project")
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from market_pipeline.hdfs_client import upload_market_warehouse
from market_pipeline.hive_client import create_market_tables, validate_market_tables
from market_pipeline.symbols_config import TICKERS
from market_pipeline.warehouse import build_and_write_local_warehouse


def get_alpha_vantage_key():
    # Airflow Variables can override .env, but local .env is enough for this project.
    api_key = Variable.get(
        "ALPHAVANTAGE_API_KEY",
        default_var=os.getenv("ALPHAVANTAGE_API_KEY"),
    )
    if not api_key:
        raise RuntimeError(
            "Set ALPHAVANTAGE_API_KEY in .env or as an Airflow Variable."
        )
    return api_key


@dag(
    dag_id="market_daily_prices",
    description="Load daily stock prices into HDFS and expose them through Hive.",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["market", "hadoop", "hive"],
)
def market_daily_prices():
    @task
    def fetch_transform_write_parquet():
        # This creates clean analytics files before anything is sent to Hadoop.
        local_paths = build_and_write_local_warehouse(
            api_key=get_alpha_vantage_key(),
            tickers=TICKERS,
            sleep_seconds=15,
            fail_on_missing=True,
        )
        print(f"Local warehouse files: {local_paths}")
        return local_paths

    @task
    def upload_parquet_to_hdfs(local_paths):
        # HDFS becomes the market-data storage layer after this task.
        hdfs_paths = upload_market_warehouse(local_paths)
        print(f"HDFS warehouse paths: {hdfs_paths}")
        return hdfs_paths

    @task
    def create_hive_market_tables(_hdfs_paths):
        # Hive stores table metadata and points SQL queries at the HDFS files.
        create_market_tables()
        print("Hive database and market tables are ready.")

    @task
    def validate_hive_prices():
        counts = validate_market_tables(TICKERS)
        print("Validated Hive price rows:")
        for symbol in TICKERS:
            print(f"{symbol}: {counts[symbol]} rows")
        return counts

    local_paths = fetch_transform_write_parquet()
    hdfs_paths = upload_parquet_to_hdfs(local_paths)
    tables_ready = create_hive_market_tables(hdfs_paths)
    tables_ready >> validate_hive_prices()


market_daily_prices()
