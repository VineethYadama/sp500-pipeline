"""
ingestion/fred_ingestion.py

Weekly macro enrichment from the Federal Reserve Economic Data (FRED) API.
Fetches key macro indicators that provide context for stock price movements.

Designed to be called by Airflow DAG 3 every Monday.
Free FRED API: fred.stlouisfed.org/docs/api/api_key.html
"""
import requests
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from datetime import datetime, timedelta
from typing import Optional
from tenacity import retry, stop_after_attempt, wait_exponential

from config.settings import settings
from utils.logger import logger

BASE_URL = "https://api.stlouisfed.org/fred/series/observations"

# Key macro series to track — each has a FRED series ID
MACRO_SERIES = {
    "fed_funds_rate":    "FEDFUNDS",      # Federal Funds Rate (monthly)
    "cpi_all_items":     "CPIAUCSL",      # Consumer Price Index (monthly)
    "unemployment_rate": "UNRATE",        # Unemployment Rate (monthly)
    "gdp_growth":        "A191RL1Q225SBEA", # Real GDP growth rate (quarterly)
    "10yr_treasury":     "GS10",          # 10-Year Treasury Yield (monthly)
    "vix":               "VIXCLS",        # CBOE Volatility Index (daily)
    "sp500_pe_ratio":    "CAPE",          # Shiller P/E Ratio (monthly)
    "m2_money_supply":   "M2SL",          # M2 Money Stock (weekly)
}


class FREDClient:
    def __init__(self, api_key: Optional[str] = None):
        self.api_key = api_key or settings.fred_api_key
        if not self.api_key:
            raise ValueError(
                "FRED API key not set. "
                "Get a free key at fred.stlouisfed.org and add FRED_API_KEY to .env"
            )

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=15),
        reraise=True,
    )
    def get_series(
        self,
        series_id: str,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
    ) -> pd.DataFrame:
        """
        Fetch observations for a FRED series.

        Args:
            series_id:  FRED series identifier (e.g. 'FEDFUNDS').
            start_date: 'YYYY-MM-DD' format. Defaults to 5 years ago.
            end_date:   'YYYY-MM-DD' format. Defaults to today.
        """
        if start_date is None:
            start_date = (datetime.now() - timedelta(days=5 * 365)).strftime("%Y-%m-%d")
        if end_date is None:
            end_date = datetime.now().strftime("%Y-%m-%d")

        params = {
            "series_id":        series_id,
            "api_key":          self.api_key,
            "file_type":        "json",
            "observation_start": start_date,
            "observation_end":  end_date,
        }

        response = requests.get(BASE_URL, params=params, timeout=15)
        response.raise_for_status()
        data = response.json()

        observations = data.get("observations", [])
        if not observations:
            logger.warning(f"No observations returned for series {series_id}")
            return pd.DataFrame()

        df = pd.DataFrame(observations)[["date", "value"]]
        df["date"] = pd.to_datetime(df["date"])

        # FRED uses "." for missing values
        df = df[df["value"] != "."].copy()
        df["value"] = df["value"].astype(float)
        df = df.rename(columns={"value": series_id.lower()})

        logger.debug(f"Fetched {len(df)} observations for {series_id}")
        return df.sort_values("date").reset_index(drop=True)


def run_macro_ingestion(start_date: Optional[str] = None) -> dict[str, int]:
    """
    Fetch all macro series and write to Bronze layer.
    Returns dict of {series_name: row_count}.
    """
    client = FREDClient()
    output_path = settings.bronze_dir / "macro"
    output_path.mkdir(parents=True, exist_ok=True)

    results = {}
    all_series = {}

    logger.info(f"Starting macro ingestion for {len(MACRO_SERIES)} series")

    for name, series_id in MACRO_SERIES.items():
        try:
            df = client.get_series(series_id, start_date=start_date)

            if df.empty:
                logger.warning(f"No data for {name} ({series_id})")
                results[name] = 0
                continue

            all_series[name] = df
            results[name] = len(df)
            logger.info(f"Fetched {name}: {len(df)} observations")

        except Exception as e:
            logger.error(f"Failed to fetch {name} ({series_id}): {e}")
            results[name] = 0

    # Write each series as its own Parquet file
    for name, df in all_series.items():
        file_path = output_path / f"{name}.parquet"
        table = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_table(table, file_path, compression="snappy")
        logger.debug(f"Wrote {name} → {file_path}")

    # Also write a combined wide table (joined on date) — useful for analysis
    if all_series:
        combined = None
        for name, df in all_series.items():
            if combined is None:
                combined = df
            else:
                combined = pd.merge(combined, df, on="date", how="outer")

        combined = combined.sort_values("date").reset_index(drop=True)
        combined_path = output_path / "macro_combined.parquet"
        pq.write_table(pa.Table.from_pandas(combined, preserve_index=False), combined_path)
        logger.info(f"Wrote combined macro table: {len(combined)} rows, {len(combined.columns)} columns")

    logger.info(f"Macro ingestion complete: {results}")
    return results
