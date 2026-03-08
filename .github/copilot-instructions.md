# AI Coding Agent Instructions — SP500 Data Pipeline

## Project Overview
Financial data ingestion pipeline for S&P 500 stock prices and macroeconomic indicators. **Phase 1 is local-only**; Phase 2 will migrate to Azure. This is why storage.py partitions data as `bronze/stocks/ticker=AAPL/data.parquet` — mimics Azure Data Lake Gen2 structure exactly, zero code changes needed in Phase 2.

## Architecture: Medallion Pattern (Bronze → Silver → Gold)

- **Bronze Layer** (`data/bronze/`) — Raw, validated data from APIs. Immutable. Currently local Parquet files partitioned by `ticker=` and `year=/month=` (Phase 1 scope). Will become Azure ADLS Gen2 in Phase 2.
- **Silver Layer** (`data/silver/`) — Cleaned/deduplicated data. Not implemented yet (Phase 4 prep).
- **Gold Layer** (`data/gold/`) — Business-ready aggregates/marts. Not implemented yet (Phase 4 prep).

**Key decision**: Data is validated **at ingestion time** (every record checked against Pydantic schemas), not lazily. This catches bugs early and ensures Bronze layer integrity.

## Data Flow

```
yfinance API (OHLCV)
  └─ _fetch_batch(50 tickers/batch)
       └─ _parse_batch_response() (unpacks MultiIndex)
            └─ _validate_ticker_df() (Pydantic OHLCVRecord schema)
                 └─ write_ohlcv_to_bronze() (Snappy Parquet)
                      └─ bronze/stocks/ticker=AAPL/data.parquet
```

Similar flow for FRED macro data and S&P 500 metadata. All ingestion modules follow this pattern.

## Critical Patterns & Conventions

### Error Handling: Retry Logic (Tenacity)
```python
@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=4, max=30),
    retry=retry_if_exception_type((Exception,)),
    reraise=True,
)
def _fetch_batch(tickers, start, end):
    ...
```
- **All external API calls use this pattern** — handles transient timeouts gracefully.
- Exponential backoff respects rate limits (sleep 4s → 8s → 16s → max 30s before fail).
- See: `yfinance_ingestion.py:30-45`, `fred_ingestion.py:45-52`.

### Data Validation: Pydantic at Ingest Time
Every record validated against a schema *before* it touches Bronze:
- `OHLCVRecord` — validates OHLCV bars (ticker normalization, price >= 0, high >= low, etc.).
- `TickerMetadata` — validates S&P 500 constituent metadata.
- `IngestionResult` — models ingestion summaries for observability.

See `utils/schemas.py`. **If you're adding a new data source, write a schema first.**

### Logging: Loguru (Structured)
```python
from utils.logger import logger

logger.info(f"Fetched {len(df)} rows for {ticker}")
logger.debug("Cache hit — skipping download")
logger.warning(f"Ticker {ticker} delisted")
```
- Console output: human-readable colored logs.
- File output: daily rotated logs to `logs/pipeline_YYYY-MM-DD.log` (kept 30 days, zipped).
- Log level controlled via `.env` (`LOG_LEVEL=DEBUG` or `INFO`).

### Settings & Configuration
**Single source of truth**: `config/settings.py` — loads `.env` once on import, used everywhere.
```python
from config.settings import settings
path = settings.bronze_dir / "stocks" / f"ticker={ticker}"  # auto-creates dirs
```
- **Paths are `pathlib.Path` objects**, not strings. Always use `.mkdir(parents=True, exist_ok=True)` before writing.
- API keys (`ALPHA_VANTAGE_API_KEY`, `FRED_API_KEY`) loaded from `.env`. See `.env.example`.

### Resumability & Idempotency
- `_already_downloaded(ticker)` checks if Parquet exists → skips re-download if `skip_existing=True` (default).
- Safe to restart pipeline mid-run without data duplication.
- Ticker list cached for 24h to avoid hammering Wikipedia.

## File Structure & Responsibilities

| File/Dir | Purpose |
|----------|---------|
| `run_pipeline.py` | CLI entrypoint — subcommands: `backfill`, `macro`, `status`. |
| `ingestion/yfinance_ingestion.py` | ~5 years OHLCV for S&P 500 tickers (batch fetch, retry logic). ~258 lines, core pattern. |
| `ingestion/fred_ingestion.py` | Weekly macro economic indicators (8 series: fed funds, CPI, VIX, etc.). |
| `ingestion/alpha_vantage_ingestion.py` | Daily incremental + technical indicators (Phase 4 scope). |
| `utils/storage.py` | Parquet read/write to Bronze layer. Partition scheme mimics ADLS Gen2. |
| `utils/schemas.py` | Pydantic models for validation. **Add schemas here for new data sources.** |
| `utils/logger.py` | Loguru setup (console + daily file rotation). Import globally. |
| `utils/sp500_tickers.py` | Fetch S&P 500 constituents from Wikipedia, cache 24h. |
| `config/settings.py` | Environment config loaded from `.env` (single instance, imported everywhere). |
| `tests/test_phase1.py` | Unit tests for schemas, storage, tickers. Run: `pytest tests/ -v`. |

## Workflow Commands

```bash
# First run — fetch 5 tickers for testing (30 sec)
python run_pipeline.py backfill --test

# Check what landed in Bronze layer
python run_pipeline.py status --verbose

# Full S&P 500 backfill (15-20 min)
python run_pipeline.py backfill

# Macro indicators
python run_pipeline.py macro

# Run tests
pytest tests/ -v
```

See `run_pipeline.py` for full CLI docs.

## External Dependencies & Rate Limits

| API | Rate Limit | Notes |
|-----|-----------|-------|
| yfinance | ~5 req/min per ticker | Mitigated by 50-ticker batches + 12sec sleep between batches. See `settings.batch_size`, `settings.sleep_between_batches`. |
| FRED | 120 req/min | Free, no key required but recommended. Rate limiting handled by tenacity + exponential backoff. |
| Alpha Vantage | 5 req/min (free tier) | Not yet implemented (Phase 4). Will need batch coalescing or queue system. |

## Common Tasks for Agents

### Adding a New Data Source
1. Write a `DataRecord` schema in `utils/schemas.py` with validators.
2. Create `ingestion/my_source_ingestion.py` with `run_ingestion()` as main public function.
3. Add CLI subcommand to `run_pipeline.py` (subparsers pattern).
4. Write tests in `tests/test_phase1.py` (follow existing patterns).

### Fixing a Failed Ingestion
1. Check logs in `logs/pipeline_*.log` — look for schema validation errors.
2. Review error-causing record in test: does it violate a validator? (e.g., negative price)
3. Update schema if business logic changed, or fix data source if it's malformed.
4. Re-run: pipeline automatically resumes if `skip_existing=True`.

### Querying Bronze Data
```python
from utils.storage import read_bronze_ticker
df = read_bronze_ticker("AAPL")  # Load Bronze Parquet into DataFrame
```

### Adding Tests
Follow `tests/test_phase1.py` structure:
- **Schema tests**: valid + invalid records, edge cases (zero volume OK, negative price not).
- **Storage tests**: round-trip (write_ohlcv_to_bronze → read_bronze_ticker).
- **Integration tests**: full ingest pipeline for a test ticker.

## Phase Roadmap (FYI)
- **Phase 1** (current): Local ingestion, validation, Bronze Parquet. ✓
- **Phase 2**: Migrate Bronze layer to Azure Data Lake Gen2. (`azure_storage.py` skeleton exists.)
- **Phase 3**: Add Silver layer cleaning (deduplication, null handling, aggregation prep).
- **Phase 4**: Gold layer (business marts) + Alpha Vantage daily incremental + more indicators.

Storage partition scheme designed to transition to ADLS Gen2 with zero code changes in Phase 2.

## Testing & Validation

Run tests with: `pytest tests/ -v`

Tests cover:
- Schema validation (edge cases: negative prices, high < low, zero volume).
- Ingestion result logic (success/failure flags, invalid rate).
- Storage round-trips (write → read fidelity).
- S&P 500 ticker fetching + caching.

**Key principle**: Fail fast in tests, catch bugs before Bronze layer.
