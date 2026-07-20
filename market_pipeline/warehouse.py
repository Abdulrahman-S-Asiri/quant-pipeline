import os
import shutil
from pathlib import Path

from market_pipeline.extract import fetch_prices_for_tickers
from market_pipeline.symbols_config import SYMBOLS, TICKERS
from market_pipeline.symbols_dataset import get_symbols_dataframe


DEFAULT_LOCAL_WAREHOUSE_DIR = "data/warehouse/latest"


def write_local_warehouse(symbols_df, prices_df, output_dir=None):
    output_dir = Path(
        output_dir or os.getenv("MARKET_LOCAL_WAREHOUSE_DIR", DEFAULT_LOCAL_WAREHOUSE_DIR)
    )
    if output_dir.exists():
        shutil.rmtree(output_dir)

    symbols_dir = output_dir / "symbols"
    prices_dir = output_dir / "prices"
    symbols_dir.mkdir(parents=True, exist_ok=True)
    prices_dir.mkdir(parents=True, exist_ok=True)

    symbols_file = symbols_dir / "symbols.parquet"
    prices_file = prices_dir / "prices.parquet"

    symbols_df.to_parquet(symbols_file, index=False)
    prices_df.to_parquet(prices_file, index=False)

    return {
        "base_dir": str(output_dir),
        "symbols_file": str(symbols_file),
        "prices_file": str(prices_file),
    }


def build_market_datasets(
    symbols=None,
    tickers=None,
    api_key=None,
    sleep_seconds=2,
    fail_on_missing=False,
):
    symbol_rows = list(SYMBOLS if symbols is None else symbols)

    symbols_df = get_symbols_dataframe(symbols=symbol_rows, tickers=tickers)
    ticker_list = (
        symbols_df["symbol"].tolist()
        if tickers is None and symbols is not None
        else list(TICKERS if tickers is None else tickers)
    )
    prices_df = fetch_prices_for_tickers(
        tickers=ticker_list,
        api_key=api_key,
        sleep_seconds=sleep_seconds,
        fail_on_missing=fail_on_missing,
    )
    prices_df = prices_df.sort_values(["symbol", "price_date"]).reset_index(drop=True)

    return symbols_df, prices_df


def build_and_write_local_warehouse(output_dir=None, **kwargs):
    symbols_df, prices_df = build_market_datasets(**kwargs)
    return write_local_warehouse(symbols_df, prices_df, output_dir=output_dir)


if __name__ == "__main__":
    paths = build_and_write_local_warehouse()
    print("Wrote local Parquet files:")
    print(f"  symbols: {paths['symbols_file']}")
    print(f"  prices:  {paths['prices_file']}")
