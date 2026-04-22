"""
fetcher.py
----------
Fetches the latest stock price and volume for a list of ticker symbols
using the yfinance library (Yahoo Finance — no API key required).

Returns a list of price tick dictionaries ready to be published to Kafka.
"""

import logging
from datetime import datetime, timezone

import yfinance as yf

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
logger = logging.getLogger(__name__)


def fetch_tick(ticker: str) -> dict | None:
    """
    Fetch the latest price tick for a single ticker symbol.
    Returns a dict with price data, or None if the fetch fails.
    """
    try:
        stock = yf.Ticker(ticker)
        info = stock.fast_info

        price = info.last_price
        volume = info.last_volume

        if price is None:
            logger.warning(f"No price data returned for {ticker}")
            return None

        tick = {
            "ticker": ticker.upper(),
            "price": round(float(price), 4),
            "volume": int(volume) if volume else 0,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "currency": getattr(info, "currency", "USD"),
        }
        logger.info(f"{ticker}: ${tick['price']} | vol: {tick['volume']}")
        return tick

    except Exception as e:
        logger.error(f"Failed to fetch data for {ticker}: {e}")
        return None


def fetch_all(tickers: list[str]) -> list[dict]:
    """
    Fetch the latest price tick for each ticker in the list.
    Skips any tickers that fail silently.
    """
    results = []
    for ticker in tickers:
        tick = fetch_tick(ticker)
        if tick:
            results.append(tick)
    logger.info(f"Fetched {len(results)}/{len(tickers)} tickers successfully.")
    return results
