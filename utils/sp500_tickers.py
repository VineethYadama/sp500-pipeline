"""
utils/sp500_tickers.py

Fetches the current S&P 500 constituent list from Wikipedia.
This is the standard approach used in production pipelines — it's always current
and requires no API key or subscription.

Usage:
    from utils.sp500_tickers import get_sp500_tickers
    tickers = get_sp500_tickers()
"""
import re
import json
import time
import requests
import pandas as pd
from pathlib import Path
from datetime import datetime, timedelta
from utils.logger import logger

WIKIPEDIA_URL = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
CACHE_FILE = Path("./data/sp500_tickers_cache.json")
CACHE_TTL_HOURS = 24  # refresh once a day


def _fetch_from_wikipedia() -> pd.DataFrame:
    """Scrape the S&P 500 table from Wikipedia."""
    logger.info("Fetching S&P 500 tickers from Wikipedia...")

    headers = {"User-Agent": "Mozilla/5.0 (sp500-pipeline-portfolio-project)"}
    response = requests.get(WIKIPEDIA_URL, headers=headers, timeout=15)
    response.raise_for_status()

    # Wikipedia has the constituents in the first table on the page
    tables = pd.read_html(response.text)
    df = tables[0]

    # Standardise column names (Wikipedia changes them occasionally)
    df.columns = [c.strip().lower().replace(" ", "_") for c in df.columns]

    # The ticker column is typically "symbol" — handle variations
    ticker_col = next((c for c in df.columns if "symbol" in c or "ticker" in c), df.columns[0])
    name_col   = next((c for c in df.columns if "security" in c or "name" in c or "company" in c), df.columns[1])
    sector_col = next((c for c in df.columns if "sector" in c), None)
    sub_sector_col = next((c for c in df.columns if "sub" in c and "sector" in c), None)

    result = pd.DataFrame({
        "ticker":     df[ticker_col].str.replace(".", "-", regex=False),  # BRK.B → BRK-B (yfinance format)
        "company":    df[name_col],
        "sector":     df[sector_col] if sector_col else "Unknown",
        "sub_sector": df[sub_sector_col] if sub_sector_col else "Unknown",
    })

    logger.info(f"Fetched {len(result)} tickers from Wikipedia")
    return result


def _load_cache() -> pd.DataFrame | None:
    """Return cached tickers if fresh, else None."""
    if not CACHE_FILE.exists():
        return None
    try:
        with open(CACHE_FILE) as f:
            cached = json.load(f)
        fetched_at = datetime.fromisoformat(cached["fetched_at"])
        if datetime.now() - fetched_at < timedelta(hours=CACHE_TTL_HOURS):
            logger.info(f"Using cached ticker list ({len(cached['tickers'])} tickers, fetched {fetched_at:%Y-%m-%d %H:%M})")
            return pd.DataFrame(cached["tickers"])
    except Exception as e:
        logger.warning(f"Cache read failed: {e}")
    return None


def _save_cache(df: pd.DataFrame) -> None:
    """Persist tickers to local cache file."""
    CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "fetched_at": datetime.now().isoformat(),
        "tickers": df.to_dict(orient="records"),
    }
    with open(CACHE_FILE, "w") as f:
        json.dump(payload, f, indent=2)
    logger.debug(f"Ticker cache saved to {CACHE_FILE}")


def get_sp500_tickers(use_cache: bool = True) -> pd.DataFrame:
    """
    Returns a DataFrame with columns: ticker, company, sector, sub_sector.

    Args:
        use_cache: Use cached list if < 24h old (avoids hammering Wikipedia).

    Returns:
        pd.DataFrame with S&P 500 constituents.
    """
    if use_cache:
        cached = _load_cache()
        if cached is not None:
            return cached

    df = _fetch_from_wikipedia()
    _save_cache(df)
    return df


def get_tickers_by_sector(sector: str) -> list[str]:
    """Convenience: return tickers for a specific GICS sector."""
    df = get_sp500_tickers()
    filtered = df[df["sector"].str.lower() == sector.lower()]
    return filtered["ticker"].tolist()


if __name__ == "__main__":
    df = get_sp500_tickers(use_cache=False)
    print(df.head(10).to_string())
    print(f"\nTotal: {len(df)} tickers")
    print(f"\nSectors:\n{df['sector'].value_counts().to_string()}")
