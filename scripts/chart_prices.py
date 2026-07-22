from pathlib import Path

import pandas as pd
import matplotlib.pyplot as plt

from market_pipeline.hive_client import get_hive_connection
from market_pipeline.symbols_config import TICKERS

DEFAULT_CHART_OUTPUT = Path("artifacts/charts/all_symbols_close.png")


def load_prices():
    conn = get_hive_connection()
    cur = conn.cursor()
    try:
        cur.execute("""
            SELECT symbol, price_date, close
            FROM market.prices
            ORDER BY symbol, price_date
        """)
        rows = cur.fetchall()
    finally:
        conn.close()

    return pd.DataFrame(rows, columns=["symbol", "price_date", "close"])


def build_chart(output_file=DEFAULT_CHART_OUTPUT):
    df = load_prices()
    if df.empty:
        raise RuntimeError("Hive table market.prices has no rows.")

    df["price_date"] = pd.to_datetime(df["price_date"])
    rows = 2
    cols = max(2, (len(TICKERS) + 1) // 2)
    fig, axes = plt.subplots(rows, cols, figsize=(12, 8))
    axes = axes.flatten()

    for index, symbol in enumerate(TICKERS):
        symbol_df = df[df["symbol"] == symbol]
        ax = axes[index]
        ax.plot(symbol_df["price_date"], symbol_df["close"])
        ax.set_title(f"{symbol} Closing Price")
        ax.set_xlabel("Date")
        ax.set_ylabel("Close ($)")
        ax.grid(True)
        ax.tick_params(axis="x", rotation=45)

    for ax in axes[len(TICKERS):]:
        ax.axis("off")

    output_path = Path(output_file)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    plt.tight_layout()
    plt.savefig(output_path)
    plt.show()


if __name__ == "__main__":
    build_chart()
