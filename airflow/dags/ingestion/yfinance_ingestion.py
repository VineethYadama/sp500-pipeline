"""
ingestion/yfinance_ingestion.py

Bulk historical backfill using yfinance.
Downloads 5 years of daily OHLCV data for S&P 500 tickers,
validates every record, and writes clean Parquet files to the Bronze layer.

Key engineering decisions:
- Batch downloads (50 tickers at once) — much faster than one-by-one
- Tenacity retry logic — handles transient network failures gracefully
- Pydantic validation — every record checked before storage
- Progress tracking — resumable: already-downloaded tickers are skipped
"""
import time
import pandas as pd
from datetime import datetime, timedelta
from typing import Optional
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type
from tqdm import tqdm
import yfinance as yf

from config.settings import settings
from utils.logger import logger
from utils.schemas import OHLCVRecord, IngestionResult
from utils.storage import write_ohlcv_to_bronze, get_bronze_stats
from utils.sp500_tickers import get_sp500_tickers


# ---------------------------------------------------------------------------
# Retry decorator — retries up to 3 times with exponential backoff
# This handles flaky network calls gracefully (very common in real pipelines)
# ---------------------------------------------------------------------------
@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=4, max=30),
    retry=retry_if_exception_type((Exception,)),
    reraise=True,
)
def _fetch_batch(tickers: list[str], start: str, end: str) -> pd.DataFrame:
    """
    Download OHLCV data for a batch of tickers using yfinance.
    Returns a multi-ticker DataFrame.
    """
    logger.debug(f"Fetching batch of {len(tickers)} tickers: {tickers[:5]}...")

    data = yf.download(
        tickers=tickers,
        start=start,
        end=end,
        auto_adjust=False,   # we want both Close and Adj Close explicitly
        progress=False,      # suppress yfinance's own progress bar
        threads=True,        # parallel downloads within the batch
        group_by="ticker",
    )
    return data


def _parse_batch_response(raw: pd.DataFrame, tickers: list[str]) -> dict[str, pd.DataFrame]:
    """
    yfinance returns a nested MultiIndex DataFrame for multi-ticker downloads.
    This unpacks it into a clean dict of {ticker: DataFrame}.
    """
    result = {}

    if len(tickers) == 1:
        # Single ticker — no MultiIndex
        ticker = tickers[0]
        df = raw.copy()
        df.columns = [c.lower().replace(" ", "_") for c in df.columns]
        df = df.reset_index().rename(columns={"index": "date", "Date": "date"})
        df["ticker"] = ticker
        result[ticker] = df
        return result

    # Multi-ticker — has MultiIndex columns like (AAPL, Open), (AAPL, Close), ...
    for ticker in tickers:
        try:
            if ticker not in raw.columns.get_level_values(0):
                logger.warning(f"Ticker {ticker} not found in batch response — possibly delisted")
                continue

            df = raw[ticker].copy()
            df.columns = [c.lower().replace(" ", "_") for c in df.columns]
            df = df.reset_index().rename(columns={"index": "date", "Date": "date"})
            df["ticker"] = ticker
            df = df.dropna(subset=["open", "close"])  # drop rows with no data

            if not df.empty:
                result[ticker] = df
        except Exception as e:
            logger.warning(f"Could not parse {ticker} from batch: {e}")

    return result


def _validate_ticker_df(df: pd.DataFrame, ticker: str) -> tuple[pd.DataFrame, list[dict]]:
    """
    Validate every row of a ticker DataFrame against the OHLCVRecord schema.
    Returns (valid_df, list_of_errors).
    """
    valid_rows = []
    errors = []

    for _, row in df.iterrows():
        try:
            record = OHLCVRecord(
                ticker    = ticker,
                date      = row["date"],
                open      = float(row.get("open", 0)),
                high      = float(row.get("high", 0)),
                low       = float(row.get("low", 0)),
                close     = float(row.get("close", 0)),
                adj_close = float(row.get("adj_close", row.get("close", 0))),
                volume    = int(row.get("volume", 0)),
            )
            valid_rows.append(record.model_dump())
        except Exception as e:
            errors.append({"ticker": ticker, "date": str(row.get("date")), "error": str(e)})

    valid_df = pd.DataFrame(valid_rows) if valid_rows else pd.DataFrame()
    return valid_df, errors


def _already_downloaded(ticker: str) -> bool:
    """Check if this ticker already has Bronze data — enables resume on restart."""
    path = settings.bronze_dir / "stocks" / f"ticker={ticker}" / "data.parquet"
    return path.exists()


# ---------------------------------------------------------------------------
# Main public function
# ---------------------------------------------------------------------------
def run_backfill(
    tickers: Optional[list[str]] = None,
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    skip_existing: bool = True,
) -> list[IngestionResult]:
    """
    Download full historical OHLCV data for S&P 500 tickers into the Bronze layer.

    Args:
        tickers:       List of tickers to backfill. Defaults to full S&P 500.
        start_date:    Start date as 'YYYY-MM-DD'. Defaults to 5 years ago.
        end_date:      End date as 'YYYY-MM-DD'. Defaults to today.
        skip_existing: Skip tickers already in Bronze (enables safe re-runs).

    Returns:
        List of IngestionResult objects — one per ticker.
    """
    # Defaults
    if start_date is None:
        start_date = (datetime.now() - timedelta(days=5 * 365)).strftime("%Y-%m-%d")
    if end_date is None:
        end_date = datetime.now().strftime("%Y-%m-%d")

    # Get full S&P 500 list if no specific tickers provided
    if tickers is None:
        sp500_df = get_sp500_tickers()
        tickers = sp500_df["ticker"].tolist()

    logger.info(f"Starting backfill: {len(tickers)} tickers | {start_date} → {end_date}")

    # Filter already-downloaded tickers
    if skip_existing:
        tickers_to_fetch = [t for t in tickers if not _already_downloaded(t)]
        skipped = len(tickers) - len(tickers_to_fetch)
        if skipped > 0:
            logger.info(f"Skipping {skipped} already-downloaded tickers. Fetching {len(tickers_to_fetch)} remaining.")
        tickers = tickers_to_fetch

    if not tickers:
        logger.info("All tickers already downloaded. Backfill complete.")
        return []

    # Split into batches
    batches = [
        tickers[i : i + settings.batch_size]
        for i in range(0, len(tickers), settings.batch_size)
    ]

    all_results: list[IngestionResult] = []
    all_errors: list[dict] = []

    with tqdm(total=len(tickers), desc="Backfill Progress", unit="ticker") as pbar:
        for batch_num, batch in enumerate(batches, 1):
            logger.info(f"Processing batch {batch_num}/{len(batches)} ({len(batch)} tickers)")

            try:
                # Fetch
                raw = _fetch_batch(batch, start_date, end_date)
                parsed = _parse_batch_response(raw, batch)

                # Validate + write each ticker
                for ticker, df in parsed.items():
                    valid_df, errors = _validate_ticker_df(df, ticker)
                    all_errors.extend(errors)

                    result = IngestionResult(
                        ticker          = ticker,
                        records_fetched = len(df),
                        records_valid   = len(valid_df),
                        records_invalid = len(errors),
                        date_from       = valid_df["date"].min() if not valid_df.empty else None,
                        date_to         = valid_df["date"].max() if not valid_df.empty else None,
                    )

                    if not valid_df.empty:
                        output_path = write_ohlcv_to_bronze(valid_df, ticker)
                        result.output_path = str(output_path)

                    if errors:
                        logger.warning(f"{ticker}: {len(errors)} invalid records skipped")

                    all_results.append(result)
                    pbar.update(1)

                # Handle tickers that got no data (delisted, etc.)
                missing = set(batch) - set(parsed.keys())
                for ticker in missing:
                    all_results.append(IngestionResult(
                        ticker=ticker, records_fetched=0, records_valid=0,
                        records_invalid=0, error="No data returned — possibly delisted"
                    ))
                    pbar.update(1)

            except Exception as e:
                logger.error(f"Batch {batch_num} failed after retries: {e}")
                for ticker in batch:
                    all_results.append(IngestionResult(
                        ticker=ticker, records_fetched=0, records_valid=0,
                        records_invalid=0, error=str(e)
                    ))
                    pbar.update(1)

            # Rate limit sleep between batches (be a good API citizen)
            if batch_num < len(batches):
                logger.debug(f"Sleeping {settings.sleep_between_batches}s between batches...")
                time.sleep(settings.sleep_between_batches)

    # Summary
    successful = [r for r in all_results if r.success]
    failed     = [r for r in all_results if not r.success]
    stats      = get_bronze_stats()

    logger.info("=" * 60)
    logger.info(f"BACKFILL COMPLETE")
    logger.info(f"  Successful tickers : {len(successful)}")
    logger.info(f"  Failed tickers     : {len(failed)}")
    logger.info(f"  Total records valid: {sum(r.records_valid for r in all_results):,}")
    logger.info(f"  Bronze layer size  : {stats['total_size_mb']} MB")
    logger.info("=" * 60)

    if failed:
        logger.warning(f"Failed tickers: {[r.ticker for r in failed]}")

    return all_results
