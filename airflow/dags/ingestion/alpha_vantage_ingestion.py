"""
ingestion/alpha_vantage_ingestion.py

Daily incremental ingestion from Alpha Vantage API.
Also fetches technical indicators: RSI, MACD, Bollinger Bands.

Free tier limits: 25 requests/day
Strategy: rotate through tickers across days — on any given day,
fetch the most important tickers (by market cap proxy = index order).

This module is designed to be called by Airflow DAG 2 daily.
"""
import time
import requests
import pandas as pd
from datetime import datetime, date
from typing import Optional
from tenacity import retry, stop_after_attempt, wait_exponential

from config.settings import settings
from utils.logger import logger
from utils.schemas import OHLCVRecord, IngestionResult
from utils.storage import write_ohlcv_to_bronze

BASE_URL = "https://www.alphavantage.co/query"


class AlphaVantageClient:
    """
    Thin wrapper around the Alpha Vantage REST API.
    Handles rate limiting, retries, and response parsing.
    """

    def __init__(self, api_key: Optional[str] = None):
        self.api_key = api_key or settings.alpha_vantage_api_key
        if not self.api_key:
            raise ValueError(
                "Alpha Vantage API key not set. "
                "Get a free key at alphavantage.co and add ALPHA_VANTAGE_API_KEY to .env"
            )
        self._calls_today = 0
        self._daily_limit = 25  # free tier

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=5, max=60),
        reraise=True,
    )
    def _get(self, params: dict) -> dict:
        """Make a GET request with retry logic."""
        params["apikey"] = self.api_key
        response = requests.get(BASE_URL, params=params, timeout=15)
        response.raise_for_status()
        data = response.json()

        # Alpha Vantage returns errors as JSON keys, not HTTP status codes
        if "Error Message" in data:
            raise ValueError(f"API error: {data['Error Message']}")
        if "Note" in data:
            raise RuntimeError(f"Rate limit hit: {data['Note']}")
        if "Information" in data:
            raise RuntimeError(f"API limit: {data['Information']}")

        self._calls_today += 1
        return data

    def get_daily_ohlcv(self, ticker: str, full_history: bool = False) -> pd.DataFrame:
        """
        Fetch daily OHLCV data for a ticker.

        Args:
            ticker:       Stock ticker symbol.
            full_history: If True, fetch 20 years. If False (default), fetch last 100 days.
        """
        logger.debug(f"Fetching OHLCV for {ticker} (calls today: {self._calls_today}/{self._daily_limit})")

        params = {
            "function":   "TIME_SERIES_DAILY_ADJUSTED",
            "symbol":     ticker,
            "outputsize": "full" if full_history else "compact",  # compact = last 100 days
            "datatype":   "json",
        }

        data = self._get(params)
        time_series = data.get("Time Series (Daily)", {})

        if not time_series:
            logger.warning(f"No time series data returned for {ticker}")
            return pd.DataFrame()

        rows = []
        for date_str, values in time_series.items():
            rows.append({
                "ticker":    ticker,
                "date":      date_str,
                "open":      float(values["1. open"]),
                "high":      float(values["2. high"]),
                "low":       float(values["3. low"]),
                "close":     float(values["4. close"]),
                "adj_close": float(values["5. adjusted close"]),
                "volume":    int(values["6. volume"]),
            })

        df = pd.DataFrame(rows)
        df["date"] = pd.to_datetime(df["date"])
        df = df.sort_values("date").reset_index(drop=True)
        return df

    def get_rsi(self, ticker: str, period: int = 14) -> pd.DataFrame:
        """Fetch RSI (Relative Strength Index) for a ticker."""
        params = {
            "function":   "RSI",
            "symbol":     ticker,
            "interval":   "daily",
            "time_period": period,
            "series_type": "close",
        }
        data = self._get(params)
        technical = data.get("Technical Analysis: RSI", {})

        rows = [{"date": d, "rsi": float(v["RSI"])} for d, v in technical.items()]
        df = pd.DataFrame(rows)
        df["date"] = pd.to_datetime(df["date"])
        df["ticker"] = ticker
        return df.sort_values("date").reset_index(drop=True)

    def get_macd(self, ticker: str) -> pd.DataFrame:
        """Fetch MACD (Moving Average Convergence Divergence) for a ticker."""
        params = {
            "function":    "MACD",
            "symbol":      ticker,
            "interval":    "daily",
            "series_type": "close",
        }
        data = self._get(params)
        technical = data.get("Technical Analysis: MACD", {})

        rows = [{
            "date":          d,
            "macd":          float(v["MACD"]),
            "macd_signal":   float(v["MACD_Signal"]),
            "macd_hist":     float(v["MACD_Hist"]),
        } for d, v in technical.items()]

        df = pd.DataFrame(rows)
        df["date"] = pd.to_datetime(df["date"])
        df["ticker"] = ticker
        return df.sort_values("date").reset_index(drop=True)

    def get_bbands(self, ticker: str, period: int = 20) -> pd.DataFrame:
        """Fetch Bollinger Bands for a ticker."""
        params = {
            "function":    "BBANDS",
            "symbol":      ticker,
            "interval":    "daily",
            "time_period": period,
            "series_type": "close",
        }
        data = self._get(params)
        technical = data.get("Technical Analysis: BBANDS", {})

        rows = [{
            "date":          d,
            "bb_upper":      float(v["Real Upper Band"]),
            "bb_middle":     float(v["Real Middle Band"]),
            "bb_lower":      float(v["Real Lower Band"]),
        } for d, v in technical.items()]

        df = pd.DataFrame(rows)
        df["date"] = pd.to_datetime(df["date"])
        df["ticker"] = ticker
        return df.sort_values("date").reset_index(drop=True)

    @property
    def calls_remaining_today(self) -> int:
        return max(0, self._daily_limit - self._calls_today)


def run_daily_update(tickers: list[str]) -> list[IngestionResult]:
    """
    Fetch yesterday's OHLCV for a list of tickers and append to Bronze layer.
    Designed to be called daily by Airflow after market close (6pm EST).

    With 25 free API calls/day, this handles 25 tickers per day.
    Rotate through S&P 500 over ~20 days for full coverage.
    """
    client = AlphaVantageClient()
    results = []

    logger.info(f"Starting daily update for {len(tickers)} tickers")

    for ticker in tickers:
        if client.calls_remaining_today == 0:
            logger.warning("Alpha Vantage daily limit reached. Stopping.")
            break

        try:
            df = client.get_daily_ohlcv(ticker, full_history=False)

            if df.empty:
                results.append(IngestionResult(
                    ticker=ticker, records_fetched=0, records_valid=0,
                    records_invalid=0, error="Empty response"
                ))
                continue

            # Validate
            valid_rows, errors = [], []
            for _, row in df.iterrows():
                try:
                    record = OHLCVRecord(**row.to_dict())
                    valid_rows.append(record.model_dump())
                except Exception as e:
                    errors.append(str(e))

            valid_df = pd.DataFrame(valid_rows)

            if not valid_df.empty:
                path = write_ohlcv_to_bronze(valid_df, ticker)
                logger.info(f"Updated {ticker}: {len(valid_df)} rows")

            results.append(IngestionResult(
                ticker          = ticker,
                records_fetched = len(df),
                records_valid   = len(valid_df),
                records_invalid = len(errors),
                date_from       = valid_df["date"].min() if not valid_df.empty else None,
                date_to         = valid_df["date"].max() if not valid_df.empty else None,
            ))

            # Alpha Vantage free tier: 5 calls/min → sleep between tickers
            time.sleep(13)  # ~4.5 calls/min to stay safely under limit

        except Exception as e:
            logger.error(f"Failed to update {ticker}: {e}")
            results.append(IngestionResult(
                ticker=ticker, records_fetched=0, records_valid=0,
                records_invalid=0, error=str(e)
            ))

    return results
