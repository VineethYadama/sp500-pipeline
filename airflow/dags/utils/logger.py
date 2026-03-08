"""
utils/logger.py
Structured logger using loguru. Import `logger` anywhere in the project.
"""
import sys
from pathlib import Path
from loguru import logger
from config.settings import settings

# Remove default handler
logger.remove()

# Console handler — human readable
logger.add(
    sys.stdout,
    format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan>:<cyan>{line}</cyan> — <level>{message}</level>",
    level=settings.log_level,
    colorize=True,
)

# File handler — machine readable JSON for later analysis
log_dir = Path("./logs")
log_dir.mkdir(exist_ok=True)

logger.add(
    log_dir / "pipeline_{time:YYYY-MM-DD}.log",
    format="{time:YYYY-MM-DD HH:mm:ss} | {level} | {name}:{line} — {message}",
    level="DEBUG",
    rotation="1 day",      # new file each day
    retention="30 days",   # keep 30 days of logs
    compression="zip",
)

__all__ = ["logger"]
