"""
FreshMart Enterprise Retail Data Warehouse
Shared I/O, logging, and standardization utilities.
"""

from __future__ import annotations

import logging
import re
import sys
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DATA_DIR = PROJECT_ROOT / "data" / "processed"
REJECTED_DATA_DIR = PROJECT_ROOT / "data" / "rejected"
DOCS_DIR = PROJECT_ROOT / "docs"
LOGS_DIR = PROJECT_ROOT / "logs"

SENTINEL_VALUES = {"", "null", "none", "n/a", "na", "nan", "-"}


def get_logger(name: str, log_filename: str) -> logging.Logger:
    """Create a configured console + file logger under ``logs/``."""
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    log_path = LOGS_DIR / log_filename

    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    logger.handlers.clear()

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    fh = logging.FileHandler(log_path, mode="w", encoding="utf-8")
    fh.setFormatter(formatter)
    logger.addHandler(fh)

    ch = logging.StreamHandler(sys.stdout)
    ch.setFormatter(formatter)
    logger.addHandler(ch)

    return logger


def standardize_column_name(col: str) -> str:
    """Convert an arbitrary column header to clean ``snake_case``."""
    cleaned = col.strip().lower()
    cleaned = re.sub(r"[^a-z0-9]+", "_", cleaned)
    cleaned = re.sub(r"_+", "_", cleaned).strip("_")
    return cleaned


def standardize_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Return a copy of ``df`` with standardized snake_case column names."""
    out = df.copy()
    out.columns = [standardize_column_name(c) for c in out.columns]
    return out


def clean_text_series(
    series: pd.Series,
    *,
    case: str | None = None,
    sentinels_to_null: bool = True,
) -> pd.Series:
    """
    Standardize a string/object Series:
    - strip leading/trailing whitespace
    - collapse repeated internal whitespace
    - convert blank / sentinel placeholders to ``pd.NA``
    - optionally apply casing ('lower', 'upper', 'title')
    """
    s = series.astype("string")
    s = s.str.replace(r"\s+", " ", regex=True).str.strip()

    if sentinels_to_null:
        mask = s.str.lower().isin(SENTINEL_VALUES)
        s = s.mask(mask, pd.NA)

    if case == "lower":
        s = s.str.lower()
    elif case == "upper":
        s = s.str.upper()
    elif case == "title":
        s = s.str.title()

    return s


def ensure_dir(path: Path) -> Path:
    """Ensure a directory exists and return it."""
    path.mkdir(parents=True, exist_ok=True)
    return path
