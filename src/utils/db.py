"""
FreshMart Enterprise Retail Data Warehouse
SQLAlchemy engine, schema management, and transaction helpers.
"""

from __future__ import annotations

from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from src.utils.config import DatabaseConfig, get_database_config


def create_db_engine(config: DatabaseConfig | None = None) -> Engine:
    """Create a SQLAlchemy 2.0 Engine for PostgreSQL or SQLite."""
    cfg = config or get_database_config()
    if cfg.backend == "sqlite":
        return create_engine(cfg.url, future=True)
    return create_engine(cfg.url, pool_pre_ping=True, future=True)


def table_name(schema: str, table: str, backend: str) -> str:
    """
    Return schema-qualified table identifier for PostgreSQL or flat prefixed
    identifier for SQLite (so offline tests mirror the exact 4-schema layout).
    """
    if backend == "sqlite":
        return f"{schema}__{table}"
    return f"{schema}.{table}"


def ensure_schemas(engine: Engine, backend: str) -> None:
    """Create the four logical warehouse schemas in PostgreSQL."""
    if backend != "postgresql":
        return
    with engine.begin() as conn:
        for schema in ("staging", "dq", "dw", "marts"):
            conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema};"))


def execute_sql_file(engine: Engine, sql_path: Path) -> None:
    """Execute a PostgreSQL SQL script inside a transaction."""
    sql_text = sql_path.read_text(encoding="utf-8")
    with engine.begin() as conn:
        conn.exec_driver_sql(sql_text)


def test_connection(engine: Engine) -> tuple[bool, str]:
    """Quick connectivity check returning (ok, message)."""
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        return True, "Connected successfully."
    except Exception as exc:  # noqa: BLE001
        return False, str(exc)
