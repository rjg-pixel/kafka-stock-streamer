"""
test_fetcher.py
---------------
Unit tests for the stock price fetcher module.
Uses mocking so no real Yahoo Finance API calls are made.
"""

import pytest
from unittest.mock import MagicMock, patch
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).parent.parent / "producer"))

from fetcher import fetch_tick, fetch_all


def make_mock_fast_info(price=150.25, volume=1000000, currency="USD"):
    """Return a mock yfinance fast_info object."""
    info = MagicMock()
    info.last_price = price
    info.last_volume = volume
    info.currency = currency
    return info


class TestFetchTick:

    def test_returns_correct_ticker(self):
        with patch("fetcher.yf.Ticker") as mock_ticker:
            mock_ticker.return_value.fast_info = make_mock_fast_info(price=220.5)
            result = fetch_tick("AAPL")
        assert result["ticker"] == "AAPL"

    def test_ticker_is_uppercased(self):
        with patch("fetcher.yf.Ticker") as mock_ticker:
            mock_ticker.return_value.fast_info = make_mock_fast_info()
            result = fetch_tick("aapl")
        assert result["ticker"] == "AAPL"

    def test_returns_correct_price(self):
        with patch("fetcher.yf.Ticker") as mock_ticker:
            mock_ticker.return_value.fast_info = make_mock_fast_info(price=175.83)
            result = fetch_tick("GOOGL")
        assert result["price"] == 175.83

    def test_price_is_rounded_to_4_decimals(self):
        with patch("fetcher.yf.Ticker") as mock_ticker:
            mock_ticker.return_value.fast_info = make_mock_fast_info(price=100.123456789)
            result = fetch_tick("MSFT")
        assert result["price"] == round(100.123456789, 4)

    def test_returns_none_when_price_is_none(self):
        with patch("fetcher.yf.Ticker") as mock_ticker:
            mock_ticker.return_value.fast_info = make_mock_fast_info(price=None)
            result = fetch_tick("INVALID")
        assert result is None

    def test_returns_none_on_exception(self):
        with patch("fetcher.yf.Ticker", side_effect=Exception("API error")):
            result = fetch_tick("AAPL")
        assert result is None

    def test_result_has_required_fields(self):
        with patch("fetcher.yf.Ticker") as mock_ticker:
            mock_ticker.return_value.fast_info = make_mock_fast_info()
            result = fetch_tick("TSLA")
        assert result is not None
        for field in ["ticker", "price", "volume", "timestamp", "currency"]:
            assert field in result

    def test_volume_is_integer(self):
        with patch("fetcher.yf.Ticker") as mock_ticker:
            mock_ticker.return_value.fast_info = make_mock_fast_info(volume=5432100)
            result = fetch_tick("AMZN")
        assert isinstance(result["volume"], int)

    def test_zero_volume_when_none(self):
        with patch("fetcher.yf.Ticker") as mock_ticker:
            info = make_mock_fast_info()
            info.last_volume = None
            mock_ticker.return_value.fast_info = info
            result = fetch_tick("AAPL")
        assert result["volume"] == 0


class TestFetchAll:

    def test_returns_results_for_all_valid_tickers(self):
        with patch("fetcher.yf.Ticker") as mock_ticker:
            mock_ticker.return_value.fast_info = make_mock_fast_info()
            results = fetch_all(["AAPL", "GOOGL", "MSFT"])
        assert len(results) == 3

    def test_skips_failed_tickers(self):
        def side_effect(ticker):
            if ticker == "BROKEN":
                raise Exception("API error")
            mock = MagicMock()
            mock.fast_info = make_mock_fast_info()
            return mock

        with patch("fetcher.yf.Ticker", side_effect=side_effect):
            results = fetch_all(["AAPL", "BROKEN", "MSFT"])
        assert len(results) == 2
        tickers = [r["ticker"] for r in results]
        assert "BROKEN" not in tickers

    def test_empty_list_returns_empty(self):
        results = fetch_all([])
        assert results == []
