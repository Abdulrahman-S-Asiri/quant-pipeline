import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import Mock, call, patch

os.environ.setdefault("MPLBACKEND", "Agg")

import pandas as pd

from market_pipeline import extract, hive_client, warehouse
from market_pipeline.extract import PRICE_COLUMNS, normalize_daily_prices
from market_pipeline.hdfs_client import MARKET_HDFS_ROOT, WebHdfsClient, upload_market_warehouse
from market_pipeline.symbols_dataset import SYMBOL_COLUMNS, get_symbols_dataframe
from scripts import chart_prices, query_hive


class MarketTransformTests(unittest.TestCase):
    def test_normalize_daily_prices_sorts_and_renames_columns(self):
        daily = {
            "2026-01-03": {
                "1. open": "12.0",
                "2. high": "13.5",
                "3. low": "11.5",
                "4. close": "13.0",
                "5. volume": "1000",
            },
            "2026-01-02": {
                "1. open": "10.0",
                "2. high": "11.0",
                "3. low": "9.5",
                "4. close": "10.5",
                "5. volume": "900",
            },
        }

        df = normalize_daily_prices("IBM", daily)

        self.assertEqual(
            list(df.columns),
            ["symbol", "price_date", "open", "high", "low", "close", "volume"],
        )
        self.assertEqual(df["price_date"].tolist(), ["2026-01-02", "2026-01-03"])
        self.assertEqual(df["symbol"].tolist(), ["IBM", "IBM"])
        self.assertEqual(df["volume"].tolist(), [900, 1000])

    def test_get_symbols_dataframe_filters_and_sorts(self):
        symbols = [
            {"symbol": "TSLA", "company_name": "Tesla", "sector": "Auto"},
            {"symbol": "IBM", "company_name": "IBM", "sector": "Technology"},
        ]

        df = get_symbols_dataframe(symbols=symbols, tickers=["IBM"])

        self.assertEqual(df["symbol"].tolist(), ["IBM"])
        self.assertEqual(df["sector"].tolist(), ["Technology"])

    def test_webhdfs_url_encodes_query_and_path(self):
        client = WebHdfsClient(base_url="http://namenode:9870/webhdfs/v1", user="airflow")

        url = client._url("/warehouse/market/prices", {"op": "MKDIRS"})

        self.assertEqual(
            url,
            "http://namenode:9870/webhdfs/v1/warehouse/market/prices?user.name=airflow&op=MKDIRS",
        )


class ApiKeyResolutionTests(unittest.TestCase):
    def test_get_api_key_prefers_explicit_value_over_environment(self):
        with patch.dict(os.environ, {"ALPHAVANTAGE_API_KEY": "environment-key"}, clear=True):
            self.assertEqual(extract.get_api_key("explicit-key"), "explicit-key")

    def test_get_api_key_uses_environment_value(self):
        with patch.dict(os.environ, {"ALPHAVANTAGE_API_KEY": "environment-key"}, clear=True):
            self.assertEqual(extract.get_api_key(), "environment-key")

    def test_get_api_key_does_not_fall_back_to_local_config(self):
        legacy_config = types.ModuleType("config")
        legacy_config.API_KEY = "legacy-key"

        with (
            patch.dict(os.environ, {}, clear=True),
            patch.dict(sys.modules, {"config": legacy_config}),
            self.assertRaisesRegex(RuntimeError, "ALPHAVANTAGE_API_KEY"),
        ):
            extract.get_api_key()


class TickerSemanticsTests(unittest.TestCase):
    @staticmethod
    def _price_frame(symbol):
        return pd.DataFrame(
            [
                {
                    "symbol": symbol,
                    "price_date": "2026-01-02",
                    "open": 10.0,
                    "high": 11.0,
                    "low": 9.0,
                    "close": 10.5,
                    "volume": 100,
                }
            ],
            columns=PRICE_COLUMNS,
        )

    def test_fetch_prices_uses_defaults_only_when_tickers_is_none(self):
        default_tickers = ["IBM", "TSLA"]
        with (
            patch.object(extract, "TICKERS", default_tickers),
            patch.object(
                extract,
                "fetch_daily_prices",
                side_effect=[self._price_frame("IBM"), self._price_frame("TSLA")],
            ) as fetch_daily_prices,
        ):
            result = extract.fetch_prices_for_tickers(
                tickers=None,
                api_key="test-key",
                sleep_seconds=0,
            )

        self.assertEqual(result["symbol"].tolist(), default_tickers)
        self.assertEqual(
            fetch_daily_prices.call_args_list,
            [
                call("IBM", api_key="test-key", fail_on_missing=False),
                call("TSLA", api_key="test-key", fail_on_missing=False),
            ],
        )

    def test_empty_tickers_skip_price_requests_and_return_empty_frame(self):
        with patch.object(extract, "fetch_daily_prices") as fetch_daily_prices:
            result = extract.fetch_prices_for_tickers(
                tickers=[],
                api_key="test-key",
                sleep_seconds=0,
            )

        fetch_daily_prices.assert_not_called()
        self.assertTrue(result.empty)
        self.assertEqual(list(result.columns), PRICE_COLUMNS)

    def test_empty_tickers_return_empty_symbols_frame(self):
        symbols = [
            {"symbol": "IBM", "company_name": "IBM", "sector": "Technology"},
        ]

        result = get_symbols_dataframe(symbols=symbols, tickers=[])

        self.assertTrue(result.empty)
        self.assertEqual(list(result.columns), SYMBOL_COLUMNS)

    def test_requested_ticker_requires_matching_symbol_metadata(self):
        symbols = [
            {"symbol": "IBM", "company_name": "IBM", "sector": "Technology"},
        ]

        with self.assertRaisesRegex(
            ValueError,
            "Missing symbol metadata for requested tickers: AAPL",
        ):
            get_symbols_dataframe(symbols=symbols, tickers=["IBM", "AAPL"])

    def test_custom_symbols_are_used_when_tickers_are_omitted(self):
        symbols = [
            {"symbol": "AAPL", "company_name": "Apple", "sector": "Technology"},
            {"symbol": "MSFT", "company_name": "Microsoft", "sector": "Technology"},
        ]
        with patch.object(
            warehouse,
            "fetch_prices_for_tickers",
            return_value=extract.empty_prices_frame(),
        ) as fetch_prices:
            symbols_df, prices_df = warehouse.build_market_datasets(
                symbols=symbols,
                tickers=None,
                api_key="test-key",
                sleep_seconds=0,
            )

        self.assertEqual(symbols_df["symbol"].tolist(), ["AAPL", "MSFT"])
        self.assertTrue(prices_df.empty)
        fetch_prices.assert_called_once_with(
            tickers=["AAPL", "MSFT"],
            api_key="test-key",
            sleep_seconds=0,
            fail_on_missing=False,
        )

    def test_build_market_datasets_treats_empty_tickers_as_no_work(self):
        symbols = [
            {"symbol": "IBM", "company_name": "IBM", "sector": "Technology"},
        ]
        with patch.object(
            warehouse,
            "fetch_prices_for_tickers",
            return_value=extract.empty_prices_frame(),
        ) as fetch_prices:
            symbols_df, prices_df = warehouse.build_market_datasets(
                symbols=symbols,
                tickers=[],
                api_key="test-key",
                sleep_seconds=0,
            )

        self.assertTrue(symbols_df.empty)
        self.assertTrue(prices_df.empty)
        fetch_prices.assert_called_once_with(
            tickers=[],
            api_key="test-key",
            sleep_seconds=0,
            fail_on_missing=False,
        )


class WarehouseAndHiveTests(unittest.TestCase):
    def test_write_local_warehouse_replaces_stale_output_and_writes_parquet_paths(self):
        symbols_df = Mock(name="symbols_df")
        prices_df = Mock(name="prices_df")

        with tempfile.TemporaryDirectory() as temp_dir:
            output_dir = Path(temp_dir) / "warehouse"
            output_dir.mkdir()
            stale_file = output_dir / "stale.txt"
            stale_file.write_text("stale", encoding="utf-8")

            paths = warehouse.write_local_warehouse(
                symbols_df,
                prices_df,
                output_dir=output_dir,
            )

            expected_symbols_file = output_dir / "symbols" / "symbols.parquet"
            expected_prices_file = output_dir / "prices" / "prices.parquet"
            self.assertFalse(stale_file.exists())
            self.assertTrue(expected_symbols_file.parent.is_dir())
            self.assertTrue(expected_prices_file.parent.is_dir())
            self.assertEqual(
                paths,
                {
                    "base_dir": str(output_dir),
                    "symbols_file": str(expected_symbols_file),
                    "prices_file": str(expected_prices_file),
                },
            )
            symbols_df.to_parquet.assert_called_once_with(expected_symbols_file, index=False)
            prices_df.to_parquet.assert_called_once_with(expected_prices_file, index=False)

    def test_validate_market_tables_skips_hive_for_empty_tickers(self):
        with patch.object(hive_client, "get_hive_connection") as get_hive_connection:
            counts = hive_client.validate_market_tables(tickers=[])

        self.assertEqual(counts, {})
        get_hive_connection.assert_not_called()

    def test_upload_market_warehouse_replaces_each_dataset(self):
        client = Mock()
        local_paths = {
            "symbols_file": "C:/tmp/symbols.parquet",
            "prices_file": "C:/tmp/prices.parquet",
        }

        hdfs_paths = upload_market_warehouse(local_paths, client=client)

        self.assertEqual(
            hdfs_paths,
            {
                "symbols": f"{MARKET_HDFS_ROOT}/symbols",
                "prices": f"{MARKET_HDFS_ROOT}/prices",
            },
        )
        self.assertEqual(
            client.mkdirs.call_args_list,
            [
                call(MARKET_HDFS_ROOT),
                call(f"{MARKET_HDFS_ROOT}/symbols"),
                call(f"{MARKET_HDFS_ROOT}/prices"),
            ],
        )
        self.assertEqual(
            client.delete.call_args_list,
            [
                call(f"{MARKET_HDFS_ROOT}/symbols", recursive=True, missing_ok=True),
                call(f"{MARKET_HDFS_ROOT}/prices", recursive=True, missing_ok=True),
            ],
        )
        self.assertEqual(
            client.upload_file.call_args_list,
            [
                call("C:/tmp/symbols.parquet", f"{MARKET_HDFS_ROOT}/symbols/symbols.parquet"),
                call("C:/tmp/prices.parquet", f"{MARKET_HDFS_ROOT}/prices/prices.parquet"),
            ],
        )

    def test_validate_market_tables_reports_missing_ticker(self):
        cursor = Mock()
        cursor.fetchall.return_value = [("IBM", 3)]
        connection = Mock()
        connection.cursor.return_value = cursor

        with patch.object(hive_client, "get_hive_connection", return_value=connection):
            with self.assertRaisesRegex(RuntimeError, "Missing Hive prices for: TSLA"):
                hive_client.validate_market_tables(tickers=["IBM", "TSLA"])

        connection.close.assert_called_once_with()


class ChartTests(unittest.TestCase):
    def tearDown(self):
        chart_prices.plt.close("all")

    def test_build_chart_uses_default_artifacts_directory_and_creates_parents(self):
        prices = pd.DataFrame(
            [
                {"symbol": "IBM", "price_date": "2026-01-02", "close": 10.5},
            ]
        )

        with tempfile.TemporaryDirectory() as temp_dir:
            original_cwd = Path.cwd()
            try:
                os.chdir(temp_dir)
                with (
                    patch.object(chart_prices, "TICKERS", ["IBM"]),
                    patch.object(chart_prices, "load_prices", return_value=prices),
                    patch.object(chart_prices.plt, "show"),
                ):
                    chart_prices.build_chart()
            finally:
                os.chdir(original_cwd)

            output_file = Path(temp_dir) / chart_prices.DEFAULT_CHART_OUTPUT
            self.assertEqual(
                chart_prices.DEFAULT_CHART_OUTPUT.parent,
                Path("artifacts/charts"),
            )
            self.assertTrue(output_file.parent.is_dir())
            self.assertTrue(output_file.is_file())

    def test_build_chart_writes_a_chart_with_a_headless_backend(self):
        prices = pd.DataFrame(
            [
                {"symbol": "IBM", "price_date": "2026-01-02", "close": 10.5},
                {"symbol": "IBM", "price_date": "2026-01-03", "close": 11.0},
            ]
        )

        with tempfile.TemporaryDirectory() as temp_dir:
            output_file = Path(temp_dir) / "prices.png"
            with (
                patch.object(chart_prices, "TICKERS", ["IBM"]),
                patch.object(chart_prices, "load_prices", return_value=prices),
                patch.object(chart_prices.plt, "show") as show,
            ):
                chart_prices.build_chart(output_file=output_file)

            self.assertTrue(output_file.is_file())
            show.assert_called_once_with()

    def test_build_chart_rejects_empty_hive_results(self):
        empty_prices = pd.DataFrame(columns=["symbol", "price_date", "close"])

        with patch.object(chart_prices, "load_prices", return_value=empty_prices):
            with self.assertRaisesRegex(RuntimeError, "has no rows"):
                chart_prices.build_chart(output_file="unused.png")


class QueryHiveTests(unittest.TestCase):
    def test_fetch_recent_prices_combines_metadata_and_sorts_in_python(self):
        cursor = Mock()
        cursor.fetchone.return_value = ("Tesla, Inc.",)
        cursor.fetchall.return_value = [
            ("2026-01-02", 10.5),
            ("2026-01-04", 12.0),
            ("2026-01-03", 11.0),
        ]
        connection = Mock()
        connection.cursor.return_value = cursor

        with patch.object(query_hive, "get_hive_connection", return_value=connection):
            rows = query_hive.fetch_recent_prices(symbol="TSLA", limit=2)

        self.assertEqual(
            rows,
            [
                ("2026-01-04", "Tesla, Inc.", 12.0),
                ("2026-01-03", "Tesla, Inc.", 11.0),
            ],
        )
        self.assertEqual(cursor.execute.call_count, 2)
        self.assertNotIn(
            "JOIN",
            " ".join(call.args[0] for call in cursor.execute.call_args_list),
        )
        connection.close.assert_called_once_with()

    def test_fetch_recent_prices_rejects_non_positive_limit(self):
        with self.assertRaisesRegex(ValueError, "greater than zero"):
            query_hive.fetch_recent_prices(limit=0)


if __name__ == "__main__":
    unittest.main()
