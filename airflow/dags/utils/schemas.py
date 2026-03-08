"""
utils/schemas.py

Pydantic models for data validation at ingestion time.
Every record is validated before it hits the Bronze layer.
This is what separates a toy script from a real pipeline.
"""
from pydantic import BaseModel, field_validator, model_validator
from datetime import date
from typing import Optional


class OHLCVRecord(BaseModel):
    """
    Validates a single daily OHLCV bar for one ticker.
    OHLCV = Open, High, Low, Close, Volume
    """
    ticker:     str
    date:       date
    open:       float
    high:       float
    low:        float
    close:      float
    volume:     int
    adj_close:  float

    @field_validator("ticker")
    @classmethod
    def ticker_must_be_uppercase(cls, v: str) -> str:
        v = v.strip().upper()
        if not v:
            raise ValueError("Ticker cannot be empty")
        return v

    @field_validator("open", "high", "low", "close", "adj_close")
    @classmethod
    def price_must_be_positive(cls, v: float) -> float:
        if v <= 0:
            raise ValueError(f"Price must be positive, got {v}")
        return round(v, 6)

    @field_validator("volume")
    @classmethod
    def volume_must_be_non_negative(cls, v: int) -> int:
        if v < 0:
            raise ValueError(f"Volume cannot be negative, got {v}")
        return v

    @model_validator(mode="after")
    def high_gte_low(self) -> "OHLCVRecord":
        if self.high < self.low:
            raise ValueError(f"High ({self.high}) cannot be less than Low ({self.low})")
        if self.high < self.open or self.high < self.close:
            raise ValueError(f"High ({self.high}) must be >= Open ({self.open}) and Close ({self.close})")
        if self.low > self.open or self.low > self.close:
            raise ValueError(f"Low ({self.low}) must be <= Open ({self.open}) and Close ({self.close})")
        return self


class TickerMetadata(BaseModel):
    """Validates ticker metadata from the S&P 500 constituent list."""
    ticker:     str
    company:    str
    sector:     str
    sub_sector: Optional[str] = None

    @field_validator("ticker")
    @classmethod
    def clean_ticker(cls, v: str) -> str:
        return v.strip().upper()

    @field_validator("company", "sector")
    @classmethod
    def must_not_be_empty(cls, v: str) -> str:
        if not v or not v.strip():
            raise ValueError("Field cannot be empty")
        return v.strip()


class IngestionResult(BaseModel):
    """Summary of an ingestion run — logged and stored for monitoring."""
    ticker:          str
    records_fetched: int
    records_valid:   int
    records_invalid: int
    date_from:       Optional[date] = None
    date_to:         Optional[date] = None
    output_path:     Optional[str] = None
    error:           Optional[str] = None

    @property
    def success(self) -> bool:
        return self.error is None and self.records_valid > 0

    @property
    def invalid_rate(self) -> float:
        if self.records_fetched == 0:
            return 0.0
        return self.records_invalid / self.records_fetched
