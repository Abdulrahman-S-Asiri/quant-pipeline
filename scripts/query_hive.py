from market_pipeline.hive_client import get_hive_connection
from market_pipeline.symbols_config import TICKERS


def fetch_recent_prices(symbol="TSLA", limit=10):
    if symbol not in TICKERS:
        raise ValueError(f"Unknown symbol: {symbol}")

    limit = int(limit)
    if limit <= 0:
        raise ValueError("limit must be greater than zero")

    conn = get_hive_connection()
    cur = conn.cursor()
    try:
        cur.execute(
            f"""
            SELECT company_name
            FROM market.symbols
            WHERE symbol = '{symbol}'
            LIMIT 1
            """
        )
        company_row = cur.fetchone()
        if company_row is None:
            raise RuntimeError(f"Missing Hive symbol metadata for: {symbol}")

        cur.execute(
            f"""
            SELECT price_date, close
            FROM market.prices
            WHERE symbol = '{symbol}'
            """
        )
        price_rows = sorted(cur.fetchall(), key=lambda row: row[0], reverse=True)
        company_name = company_row[0]
        return [
            (price_date, company_name, close)
            for price_date, close in price_rows[:limit]
        ]
    finally:
        conn.close()


if __name__ == "__main__":
    for price_date, company, close in fetch_recent_prices():
        print(f"{price_date}  {company}  {close}")
