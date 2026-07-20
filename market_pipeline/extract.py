import os
import time

import pandas as pd
import requests

from market_pipeline.symbols_config import TICKERS


DAILY_SERIES_KEY = "Time Series (Daily)"
PRICE_COLUMNS = ["symbol", "price_date", "open", "high", "low", "close", "volume"]


def get_api_key(api_key=None):
    if api_key:
        return api_key

    env_api_key = os.getenv("ALPHAVANTAGE_API_KEY")
    if env_api_key:
        return env_api_key

    raise RuntimeError("Set ALPHAVANTAGE_API_KEY in the environment.")


def empty_prices_frame():
    return pd.DataFrame(columns=PRICE_COLUMNS)


def normalize_daily_prices(symbol, daily):
    if not daily:
        return empty_prices_frame()

    df = pd.DataFrame.from_dict(daily, orient="index")
    df = df.rename(
        columns={
            "1. open": "open",
            "2. high": "high",
            "3. low": "low",
            "4. close": "close",
            "5. volume": "volume",
        }
    )

    missing = {"open", "high", "low", "close", "volume"} - set(df.columns)
    if missing:
        raise RuntimeError(f"[{symbol}] missing price fields: {sorted(missing)}")

    df = df[["open", "high", "low", "close", "volume"]]
    df = df.astype(
        {"open": float, "high": float, "low": float, "close": float, "volume": "int64"}
    )
    df.index = pd.to_datetime(df.index)
    df = df.sort_index()

    df["symbol"] = symbol
    df["price_date"] = df.index.strftime("%Y-%m-%d")
    return df[PRICE_COLUMNS].reset_index(drop=True)


def fetch_daily_prices(symbol, api_key=None, fail_on_missing=False):
    url = "https://www.alphavantage.co/query"
    params = {
        "function": "TIME_SERIES_DAILY",
        "symbol": symbol,
        "apikey": get_api_key(api_key),
    }

    response = requests.get(url, params=params, timeout=10)
    response.raise_for_status()
    data = response.json()

    if DAILY_SERIES_KEY not in data:
        message = f"[{symbol}] received no daily data: {data}"
        if fail_on_missing:
            raise RuntimeError(message)
        print(message)
        return empty_prices_frame()

    df = normalize_daily_prices(symbol, data[DAILY_SERIES_KEY])
    print(f"[{symbol}] fetched {len(df)} rows")
    return df


def fetch_prices_for_tickers(
    tickers=None,
    api_key=None,
    sleep_seconds=2,
    fail_on_missing=False,
):
    ticker_list = list(TICKERS if tickers is None else tickers)
    frames = []

    for index, symbol in enumerate(ticker_list):
        frames.append(
            fetch_daily_prices(
                symbol,
                api_key=api_key,
                fail_on_missing=fail_on_missing,
            )
        )
        if sleep_seconds and index < len(ticker_list) - 1:
            time.sleep(sleep_seconds)

    if not frames:
        return empty_prices_frame()

    return pd.concat(frames, ignore_index=True)


def run_extract(
    tickers=None,
    api_key=None,
    sleep_seconds=2,
    fail_on_missing=False,
):
    df = fetch_prices_for_tickers(
        tickers=tickers,
        api_key=api_key,
        sleep_seconds=sleep_seconds,
        fail_on_missing=fail_on_missing,
    )
    print(f"Total fetched price rows: {len(df)}")
    return df


if __name__ == "__main__":
    prices = run_extract()
    print(prices.tail(10).to_string(index=False))
