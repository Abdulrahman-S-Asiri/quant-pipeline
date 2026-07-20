from market_pipeline.hive_client import get_hive_connection
from market_pipeline.symbols_config import TICKERS


def fetch_recent_prices(symbol="TSLA", limit=10):
    if symbol not in TICKERS:
        raise ValueError(f"Unknown symbol: {symbol}")

    conn = get_hive_connection()
    cur = conn.cursor()
    try:
        cur.execute(
            f"""
            SELECT p.price_date, s.company_name, p.close
            FROM market.prices p
            JOIN market.symbols s ON p.symbol = s.symbol
            WHERE p.symbol = '{symbol}'
            ORDER BY p.price_date DESC
            LIMIT {int(limit)}
            """
        )
        return cur.fetchall()
    finally:
        conn.close()


if __name__ == "__main__":
    for price_date, company, close in fetch_recent_prices():
        print(f"{price_date}  {company}  {close}")
