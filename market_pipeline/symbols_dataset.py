import pandas as pd

from market_pipeline.symbols_config import SYMBOLS, TICKERS


SYMBOL_COLUMNS = ["symbol", "company_name", "sector"]


def get_symbols_dataframe(symbols=None, tickers=None):
    symbol_rows = list(SYMBOLS if symbols is None else symbols)
    df = pd.DataFrame(symbol_rows, columns=SYMBOL_COLUMNS)
    ticker_list = (
        list(TICKERS if symbols is None else df["symbol"])
        if tickers is None
        else list(tickers)
    )

    available_symbols = set(df["symbol"])
    missing = [symbol for symbol in ticker_list if symbol not in available_symbols]
    if missing:
        raise ValueError(
            "Missing symbol metadata for requested tickers: "
            f"{', '.join(missing)}"
        )

    return df[df["symbol"].isin(ticker_list)].sort_values("symbol").reset_index(
        drop=True
    )


def setup_symbols(symbols=None, tickers=None):
    df = get_symbols_dataframe(symbols=symbols, tickers=tickers)
    print("symbols dataset:")
    for row in df.itertuples(index=False):
        print(f"  {row.symbol:6} {row.company_name:35} {row.sector}")
    return df


if __name__ == "__main__":
    setup_symbols()
