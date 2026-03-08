"""
config/settings.py
Centralised config — all settings loaded from .env once, used everywhere.
"""
from pydantic import field_validator
from pydantic_settings import BaseSettings
from pathlib import Path


class Settings(BaseSettings):
    # API Keys
    alpha_vantage_api_key: str = ""
    fred_api_key: str = ""

    # Paths
    data_dir: Path = Path("./data")

    # Pipeline behaviour
        # Azure
    azure_storage_account_name: str = ""
    azure_storage_account_key: str = ""
    azure_container_bronze: str = "bronze"
    log_level: str = "INFO"
    batch_size: int = 50          # tickers per batch for yfinance
    sleep_between_batches: int = 12   # seconds — respects rate limits

    @field_validator("data_dir", mode="before")
    @classmethod
    def make_path(cls, v):
        path = Path(v)
        path.mkdir(parents=True, exist_ok=True)
        return path

    model_config = {"env_file": ".env", "env_file_encoding": "utf-8"}

    @property
    def bronze_dir(self) -> Path:
        p = self.data_dir / "bronze"
        p.mkdir(parents=True, exist_ok=True)
        return p

    @property
    def silver_dir(self) -> Path:
        p = self.data_dir / "silver"
        p.mkdir(parents=True, exist_ok=True)
        return p

    @property
    def gold_dir(self) -> Path:
        p = self.data_dir / "gold"
        p.mkdir(parents=True, exist_ok=True)
        return p


# Single instance imported everywhere
settings = Settings()
