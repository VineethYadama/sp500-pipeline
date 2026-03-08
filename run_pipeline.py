"""
run_pipeline.py

CLI entrypoint for Phase 1 — run this to kick off the pipeline locally.

Usage:
    # Full S&P 500 backfill (run once)
    python run_pipeline.py backfill

    # Backfill specific tickers only
    python run_pipeline.py backfill --tickers AAPL MSFT GOOGL AMZN NVDA

    # Test with just 5 tickers (good for first run)
    python run_pipeline.py backfill --test

    # Fetch macro data from FRED
    python run_pipeline.py macro

    # Show what's currently in the Bronze layer
    python run_pipeline.py status
"""
import argparse
import sys
import json
from pathlib import Path

from utils.logger import logger
from utils.storage import get_bronze_stats


def cmd_backfill(args):
    from ingestion.yfinance_ingestion import run_backfill

    tickers = None

    if args.test:
        tickers = ["AAPL", "MSFT", "GOOGL", "AMZN", "NVDA"]
        logger.info(f"Test mode: fetching {len(tickers)} tickers only")
    elif args.tickers:
        tickers = [t.upper() for t in args.tickers]
        logger.info(f"Fetching {len(tickers)} specified tickers")

    results = run_backfill(
        tickers=tickers,
        start_date=args.start_date,
        end_date=args.end_date,
        skip_existing=not args.force,
    )

    # Print summary table
    print("\n" + "=" * 70)
    print(f"{'TICKER':<10} {'RECORDS':>10} {'VALID':>8} {'INVALID':>8} {'STATUS':>10}")
    print("-" * 70)
    for r in results:
        status = "✓ OK" if r.success else f"✗ {r.error[:20] if r.error else 'failed'}"
        print(f"{r.ticker:<10} {r.records_fetched:>10,} {r.records_valid:>8,} {r.records_invalid:>8,} {status:>10}")
    print("=" * 70)

    stats = get_bronze_stats()
    print(f"\nBronze Layer: {stats['tickers']} tickers | {stats['total_size_mb']} MB total")


def cmd_macro(args):
    from ingestion.fred_ingestion import run_macro_ingestion
    results = run_macro_ingestion(start_date=args.start_date)
    print("\nMacro ingestion results:")
    for name, count in results.items():
        print(f"  {name:<25} {count:>6} observations")


def cmd_status(args):
    stats = get_bronze_stats()
    print("\n📊 Bronze Layer Status")
    print("=" * 40)
    print(f"  Tickers ingested : {stats['tickers']}")
    print(f"  Parquet files    : {stats['total_files']}")
    print(f"  Total size       : {stats['total_size_mb']} MB")

    # List tickers if verbose
    bronze_stocks = Path("./data/bronze/stocks")
    if bronze_stocks.exists() and args.verbose:
        tickers = sorted([d.name.replace("ticker=", "") for d in bronze_stocks.glob("ticker=*")])
        print(f"\n  Tickers ({len(tickers)}):")
        for i, t in enumerate(tickers):
            print(f"    {t}", end="\n" if (i + 1) % 8 == 0 else "  ")
        print()


def main():
    parser = argparse.ArgumentParser(
        description="SP500 Data Pipeline — Phase 1 Local Ingestion",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=__doc__,
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # --- backfill ---
    backfill_parser = subparsers.add_parser("backfill", help="Run historical backfill via yfinance")
    backfill_parser.add_argument("--tickers", nargs="+", help="Specific tickers (default: full S&P 500)")
    backfill_parser.add_argument("--start-date", default=None, help="Start date YYYY-MM-DD (default: 5 years ago)")
    backfill_parser.add_argument("--end-date",   default=None, help="End date YYYY-MM-DD (default: today)")
    backfill_parser.add_argument("--test",  action="store_true", help="Quick test with 5 tickers")
    backfill_parser.add_argument("--force", action="store_true", help="Re-download even if already in Bronze")

    # --- macro ---
    macro_parser = subparsers.add_parser("macro", help="Fetch macro data from FRED")
    macro_parser.add_argument("--start-date", default=None, help="Start date YYYY-MM-DD")

    # --- status ---
    status_parser = subparsers.add_parser("status", help="Show Bronze layer contents")
    status_parser.add_argument("--verbose", "-v", action="store_true", help="List all tickers")

    args = parser.parse_args()

    if args.command == "backfill":
        cmd_backfill(args)
    elif args.command == "macro":
        cmd_macro(args)
    elif args.command == "status":
        cmd_status(args)


if __name__ == "__main__":
    main()
