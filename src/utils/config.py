"""
FreshMart Enterprise Retail Data Warehouse
Central configuration loader using environment variables (.env).

Never hardcodes database credentials. Reads from project root ``.env`` if
present (or environment variables directly), and supports both:
- PostgreSQL (default production target via SQLAlchemy + psycopg v3)
- SQLite (optional offline local verification via ``DATABASE_URL=sqlite:///...``)
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")


@dataclass(frozen=True)
class DatabaseConfig:
    backend: str
    url: str
    host: str
    port: str
    name: str
    user: str
    schema_staging: str = "staging"
    schema_dq: str = "dq"
    schema_dw: str = "dw"
    schema_marts: str = "marts"


def get_database_config() -> DatabaseConfig:
    """Resolve database connection settings from environment variables."""
    explicit_url = os.getenv("DATABASE_URL", "").strip()
    if explicit_url:
        backend = "sqlite" if explicit_url.startswith("sqlite") else "postgresql"
        return DatabaseConfig(
            backend=backend,
            url=explicit_url,
            host=os.getenv("DB_HOST", "localhost"),
            port=os.getenv("DB_PORT", "5432"),
            name=os.getenv("DB_NAME", "freshmart_dw"),
            user=os.getenv("DB_USER", ""),
        )

    host = os.getenv("DB_HOST", "localhost")
    port = os.getenv("DB_PORT", "5432")
    name = os.getenv("DB_NAME", "freshmart_dw")
    user = os.getenv("DB_USER", "postgres")
    password = os.getenv("DB_PASSWORD", "")

    if password:
        from urllib.parse import quote_plus

        encoded_pwd = quote_plus(password)
        url = f"postgresql+psycopg://{user}:{encoded_pwd}@{host}:{port}/{name}"
    else:
        url = f"postgresql+psycopg://{user}@{host}:{port}/{name}"

    return DatabaseConfig(
        backend="postgresql",
        url=url,
        host=host,
        port=port,
        name=name,
        user=user,
    )
