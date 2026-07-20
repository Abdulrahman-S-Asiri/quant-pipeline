import os

from market_pipeline.symbols_config import TICKERS


DEFAULT_HIVE_HOST = "localhost"
DEFAULT_HIVE_PORT = 10000
DEFAULT_HIVE_USER = "airflow"
DEFAULT_HIVE_AUTH = "NOSASL"
DEFAULT_MARKET_HDFS_URI = "hdfs://namenode:8020/warehouse/market"


def get_hive_connection(host=None, port=None, username=None, auth=None):
    from pyhive import hive

    return hive.Connection(
        host=host or os.getenv("HIVE_HOST", DEFAULT_HIVE_HOST),
        port=int(port or os.getenv("HIVE_PORT", DEFAULT_HIVE_PORT)),
        username=username or os.getenv("HIVE_USERNAME", DEFAULT_HIVE_USER),
        auth=auth or os.getenv("HIVE_AUTH", DEFAULT_HIVE_AUTH),
    )


def execute_statements(statements):
    conn = get_hive_connection()
    cur = conn.cursor()
    try:
        for statement in statements:
            cur.execute(statement)
    finally:
        conn.close()


def create_market_tables():
    market_hdfs_uri = os.getenv("HIVE_MARKET_HDFS_URI", DEFAULT_MARKET_HDFS_URI).rstrip("/")
    execute_statements(
        [
            "CREATE DATABASE IF NOT EXISTS market",
            "DROP TABLE IF EXISTS market.symbols",
            f"""
            CREATE EXTERNAL TABLE market.symbols (
                symbol STRING,
                company_name STRING,
                sector STRING
            )
            STORED AS PARQUET
            LOCATION '{market_hdfs_uri}/symbols'
            """,
            "DROP TABLE IF EXISTS market.prices",
            f"""
            CREATE EXTERNAL TABLE market.prices (
                symbol STRING,
                price_date STRING,
                open DOUBLE,
                high DOUBLE,
                low DOUBLE,
                close DOUBLE,
                volume BIGINT
            )
            STORED AS PARQUET
            LOCATION '{market_hdfs_uri}/prices'
            """,
        ]
    )


def validate_market_tables(tickers=None):
    expected = list(TICKERS if tickers is None else tickers)
    if not expected:
        return {}

    conn = get_hive_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            SELECT symbol, COUNT(*)
            FROM market.prices
            GROUP BY symbol
            ORDER BY symbol
        """)
        counts = {symbol: int(count) for symbol, count in cur.fetchall()}
    finally:
        conn.close()

    missing = [symbol for symbol in expected if counts.get(symbol, 0) == 0]
    if missing:
        raise RuntimeError(f"Missing Hive prices for: {', '.join(missing)}")

    return counts
