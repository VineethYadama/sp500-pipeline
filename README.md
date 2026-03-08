# SP500 Data Pipeline — Phase 1: Local Ingestion

End-to-end financial data pipeline project. Phase 1 builds the local
ingestion layer before we move everything to Azure in Phase 2.

## Project Structure

```
sp500_pipeline/
├── config/
│   └── settings.py          # Centralised config, loaded from .env
├── ingestion/
│   ├── yfinance_ingestion.py  # Bulk historical backfill (S&P 500 OHLCV)
│   ├── alpha_vantage_ingestion.py  # Daily incremental + indicators
│   └── fred_ingestion.py    # Weekly macro enrichment
├── utils/
│   ├── logger.py            # Structured logging (console + file)
│   ├── schemas.py           # Pydantic validation models
│   ├── sp500_tickers.py     # Fetch S&P 500 constituent list
│   └── storage.py           # Parquet read/write to Bronze layer
├── tests/
│   └── test_phase1.py       # Unit + integration tests
├── data/
│   ├── bronze/              # Raw validated data (Parquet)
│   ├── silver/              # Cleaned data (Phase 4)
│   └── gold/                # Aggregated marts (Phase 4)
├── logs/                    # Pipeline logs (auto-created)
├── run_pipeline.py          # CLI entrypoint
├── requirements.txt
└── .env.example             # Copy this to .env and fill in API keys
```

## Quick Start

### 1. Clone and install dependencies

```bash
git clone <your-repo>
cd sp500_pipeline
python -m venv venv
source venv/bin/activate   # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Set up API keys

```bash
cp .env.example .env
# Edit .env and add your free API keys:
# - Alpha Vantage: https://alphavantage.co (free, instant)
# - FRED: https://fred.stlouisfed.org/docs/api/api_key.html (free, instant)
```

### 3. Run the test backfill (5 tickers — takes ~30 seconds)

```bash
python run_pipeline.py backfill --test
```

### 4. Check what landed in the Bronze layer

```bash
python run_pipeline.py status --verbose
```

### 5. Run the full S&P 500 backfill (takes ~15-20 minutes)

```bash
python run_pipeline.py backfill
```

### 6. Fetch macro data

```bash
python run_pipeline.py macro
```

### 7. Run tests

```bash
pytest tests/ -v
```

---

## Data Flow

```
yfinance API  ──► _fetch_batch()  ──► _validate_ticker_df()  ──► Bronze Parquet
                   (50 tickers        (Pydantic schema            /data/bronze/
                    per batch)         validation)                 stocks/ticker=AAPL/
                                                                   data.parquet
```

## Bronze Layer Layout

```
data/bronze/
├── stocks/
│   ├── ticker=AAPL/data.parquet      # ~200KB per ticker, 5 years
│   ├── ticker=MSFT/data.parquet
│   └── ... (500 tickers total)
├── macro/
│   ├── fed_funds_rate.parquet
│   ├── vix.parquet
│   └── macro_combined.parquet
└── metadata/
    └── sp500_constituents.parquet
```

## Key Engineering Decisions

| Decision | Rationale |
|---|---|
| Parquet format | Columnar, compressed, 10x smaller than CSV, industry standard |
| Pydantic validation | Catches bad data at ingestion — not buried in analysis |
| Retry with backoff | Handles flaky network calls gracefully |
| Batch downloads | 50 tickers at once vs 1 = 50x faster for yfinance |
| Skip existing | Safe to re-run pipeline without double-writing |
| Structured logging | JSON logs enable later monitoring/alerting |

## Phases

- **Phase 1** ← You are here (local ingestion to Parquet)
- **Phase 2** → Azure Data Lake Gen2 (replace local paths with ADLS)
- **Phase 3** → Apache Airflow (automate all 3 DAGs)
- **Phase 4** → dbt transformations (Bronze → Silver → Gold)
- **Phase 5** → Azure Synapse Serverless (SQL warehouse)
- **Phase 6** → Great Expectations (data quality)
- **Phase 7** → Apache Superset (dashboards)
- **Phase 8** → GitHub Actions CI/CD
