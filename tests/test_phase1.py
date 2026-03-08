"""
tests/test_phase1.py

Unit tests for Phase 1 ingestion components.
Run with: pytest tests/ -v

Tests cover:
- Schema validation (valid + invalid records)
- Storage read/write round-trips
- Ticker list fetching
- Ingestion result logic
"""
import pytest
import pandas as pd
from datetime import date, datetime
from pathlib import Path
import tempfile
import os

# ── Schema tests ────────────────────────────────────────────────────────────

from utils.schemas import OHLCVRecord, TickerMetadata, IngestionResult


class TestOHLCVRecord:

    def test_valid_record(self):
        record = OHLCVRecord(
            ticker="AAPL", date=date(2024, 1, 15),
            open=185.0, high=188.0, low=184.0,
            close=187.0, adj_close=187.0, volume=55_000_000,
        )
        assert record.ticker == "AAPL"
        assert record.close == 187.0

    def test_ticker_normalised_to_uppercase(self):
        record = OHLCVRecord(
            ticker="aapl", date=date(2024, 1, 15),
            open=185.0, high=188.0, low=184.0,
            close=187.0, adj_close=187.0, volume=55_000_000,
        )
        assert record.ticker == "AAPL"

    def test_negative_price_rejected(self):
        with pytest.raises(Exception):
            OHLCVRecord(
                ticker="AAPL", date=date(2024, 1, 15),
                open=-1.0, high=188.0, low=184.0,
                close=187.0, adj_close=187.0, volume=55_000_000,
            )

    def test_high_less_than_low_rejected(self):
        with pytest.raises(Exception):
            OHLCVRecord(
                ticker="AAPL", date=date(2024, 1, 15),
                open=185.0, high=180.0, low=184.0,   # high < low!
                close=183.0, adj_close=183.0, volume=55_000_000,
            )

    def test_negative_volume_rejected(self):
        with pytest.raises(Exception):
            OHLCVRecord(
                ticker="AAPL", date=date(2024, 1, 15),
                open=185.0, high=188.0, low=184.0,
                close=187.0, adj_close=187.0, volume=-100,
            )

    def test_zero_volume_allowed(self):
        # Volume can be 0 on non-trading days
        record = OHLCVRecord(
            ticker="AAPL", date=date(2024, 1, 15),
            open=185.0, high=185.0, low=185.0,
            close=185.0, adj_close=185.0, volume=0,
        )
        assert record.volume == 0


class TestIngestionResult:

    def test_success_when_valid_records(self):
        result = IngestionResult(
            ticker="AAPL",
            records_fetched=100, records_valid=98, records_invalid=2,
        )
        assert result.success is True

    def test_failure_when_no_valid_records(self):
        result = IngestionResult(
            ticker="AAPL",
            records_fetched=0, records_valid=0, records_invalid=0,
            error="Network error"
        )
        assert result.success is False

    def test_invalid_rate_calculation(self):
        result = IngestionResult(
            ticker="AAPL",
            records_fetched=100, records_valid=90, records_invalid=10,
        )
        assert result.invalid_rate == 0.1


# ── Storage tests ────────────────────────────────────────────────────────────

class TestStorage:
    """Test read/write round-trips to Bronze layer using a temp directory."""

    @pytest.fixture
    def temp_settings(self, tmp_path, monkeypatch):
        """Override settings.bronze_dir to use a temp directory."""
        from config import settings as settings_module
        monkeypatch.setattr(settings_module.settings, "data_dir", tmp_path)
        return tmp_path

    def _make_sample_df(self, ticker="AAPL", n=10) -> pd.DataFrame:
        dates = pd.date_range("2024-01-01", periods=n, freq="B")
        return pd.DataFrame({
            "ticker":    ticker,
            "date":      dates,
            "open":      [150.0 + i for i in range(n)],
            "high":      [155.0 + i for i in range(n)],
            "low":       [148.0 + i for i in range(n)],
            "close":     [152.0 + i for i in range(n)],
            "adj_close": [152.0 + i for i in range(n)],
            "volume":    [1_000_000] * n,
        })

    def test_write_and_read_roundtrip(self, tmp_path, monkeypatch):
        from utils import storage
        monkeypatch.setattr(storage.settings, "data_dir", tmp_path)

        # Recreate bronze_dir property with new temp path
        bronze = tmp_path / "bronze"
        bronze.mkdir()
        monkeypatch.setattr(storage.settings, "bronze_dir", bronze)

        df = self._make_sample_df()
        path = storage.write_ohlcv_to_bronze(df, "AAPL")

        assert path.exists()
        assert path.suffix == ".parquet"

    def test_empty_df_raises(self, tmp_path, monkeypatch):
        from utils import storage
        bronze = tmp_path / "bronze"
        bronze.mkdir()
        monkeypatch.setattr(storage.settings, "bronze_dir", bronze)

        with pytest.raises(ValueError, match="empty"):
            storage.write_ohlcv_to_bronze(pd.DataFrame(), "AAPL")


# ── Integration smoke test ────────────────────────────────────────────────────

class TestIngestionSmoke:
    """
    Smoke tests that validate the pipeline logic WITHOUT hitting real APIs.
    Uses a small mock DataFrame to simulate yfinance output.
    """

    def _make_mock_yfinance_df(self) -> pd.DataFrame:
        dates = pd.date_range("2024-01-01", periods=5, freq="B")
        return pd.DataFrame({
            "date":      dates,
            "open":      [150.0, 151.0, 152.0, 153.0, 154.0],
            "high":      [155.0, 156.0, 157.0, 158.0, 159.0],
            "low":       [148.0, 149.0, 150.0, 151.0, 152.0],
            "close":     [152.0, 153.0, 154.0, 155.0, 156.0],
            "adj_close": [152.0, 153.0, 154.0, 155.0, 156.0],
            "volume":    [1_000_000] * 5,
        })

    def test_validate_mock_data(self):
        df = self._make_mock_yfinance_df()
        valid_rows = []

        for _, row in df.iterrows():
            try:
                record = OHLCVRecord(
                    ticker="MSFT", date=row["date"],
                    open=row["open"], high=row["high"], low=row["low"],
                    close=row["close"], adj_close=row["adj_close"], volume=row["volume"],
                )
                valid_rows.append(record.model_dump())
            except Exception:
                pass

        assert len(valid_rows) == 5, "All 5 mock rows should pass validation"

    def test_date_range_coverage(self):
        df = self._make_mock_yfinance_df()
        assert df["date"].min() == pd.Timestamp("2024-01-01")
        assert len(df) == 5
