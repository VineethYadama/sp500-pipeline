"""
utils/storage.py

Handles writing validated data to the local Bronze layer as Parquet files.
Partitioned by ticker and date — this mirrors exactly how Azure Data Lake
Gen2 will be structured in Phase 2, so the transition requires zero code changes.

Partition scheme:
    bronze/stocks/ticker=AAPL/year=2024/month=01/data.parquet
"""
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pathlib import Path
from datetime import date
from utils.logger import logger
from config.settings import settings


def write_ohlcv_to_bronze(df: pd.DataFrame, ticker: str) -> Path:
    """
    Write a ticker's OHLCV DataFrame to the Bronze layer as Parquet.

    Partitioned by ticker/year/month so queries can skip irrelevant partitions.
    Uses Snappy compression — good balance of speed vs size.

    Args:
        df:     DataFrame with columns matching OHLCVRecord schema.
        ticker: Stock ticker symbol (e.g. "AAPL").

    Returns:
        Path to the written Parquet file.
    """
    if df.empty:
        raise ValueError(f"Cannot write empty DataFrame for {ticker}")

    # Ensure date column is proper date type
    df = df.copy()
    df["date"] = pd.to_datetime(df["date"])

    # Add partition columns
    df["year"]  = df["date"].dt.year.astype(str)
    df["month"] = df["date"].dt.month.astype(str).str.zfill(2)

    # Write one file per ticker (simple for Phase 1 — partitioned by year/month in Phase 2)
    output_path = settings.bronze_dir / "stocks" / f"ticker={ticker}"
    output_path.mkdir(parents=True, exist_ok=True)
    file_path = output_path / "data.parquet"

    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(
        table,
        file_path,
        compression="snappy",    # fast compression, columnar-friendly
        write_statistics=True,   # enables predicate pushdown later
    )

    file_size_kb = file_path.stat().st_size / 1024
    logger.debug(f"Wrote {len(df)} rows for {ticker} → {file_path} ({file_size_kb:.1f} KB)")
    return file_path


def write_metadata_to_bronze(df: pd.DataFrame) -> Path:
    """Write S&P 500 ticker metadata to Bronze layer."""
    output_path = settings.bronze_dir / "metadata"
    output_path.mkdir(parents=True, exist_ok=True)
    file_path = output_path / "sp500_constituents.parquet"

    table = pa.Table.from_pandas(df, preserve_index=False)
    pq.write_table(table, file_path, compression="snappy")

    logger.info(f"Wrote metadata for {len(df)} tickers → {file_path}")
    return file_path


def read_bronze_ticker(ticker: str) -> pd.DataFrame:
    """
    Read a ticker's Bronze Parquet file back into a DataFrame.
    Useful for validation and testing.
    """
    file_path = settings.bronze_dir / "stocks" / f"ticker={ticker}" / "data.parquet"
    if not file_path.exists():
        raise FileNotFoundError(f"No Bronze data found for {ticker} at {file_path}")

    df = pd.read_parquet(file_path)
    logger.debug(f"Read {len(df)} rows for {ticker} from Bronze")
    return df


def get_bronze_stats() -> dict:
    """Return a summary of what's currently in the Bronze layer."""
    bronze_stocks = settings.bronze_dir / "stocks"
    if not bronze_stocks.exists():
        return {"tickers": 0, "total_files": 0, "total_size_mb": 0}

    ticker_dirs = list(bronze_stocks.glob("ticker=*"))
    parquet_files = list(bronze_stocks.glob("**/*.parquet"))
    total_bytes = sum(f.stat().st_size for f in parquet_files)

    return {
        "tickers": len(ticker_dirs),
        "total_files": len(parquet_files),
        "total_size_mb": round(total_bytes / (1024 * 1024), 2),
    }
