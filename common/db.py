"""Warehouse (Postgres) access helpers.

Maps to RDS in production -- only the connection env vars change.
"""
from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator

import pandas as pd
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine

from config import settings

_engine: Engine | None = None


def get_engine() -> Engine:
    global _engine
    if _engine is None:
        _engine = create_engine(
            settings.WAREHOUSE.sqlalchemy_url,
            pool_pre_ping=True,
        )
    return _engine


@contextmanager
def connection() -> Iterator:
    eng = get_engine()
    with eng.begin() as conn:
        yield conn


def execute(sql: str, **params) -> None:
    with connection() as conn:
        conn.execute(text(sql), params)


def execute_script(sql: str) -> None:
    """Run a multi-statement SQL script (DDL)."""
    eng = get_engine()
    with eng.begin() as conn:
        for stmt in _split_statements(sql):
            if stmt.strip():
                conn.execute(text(stmt))


def _split_statements(sql: str):
    # Simple splitter: good enough for our DDL (no procedural bodies with ';').
    return [s for s in sql.split(";") if s.strip()]


def read_sql(sql: str, **params) -> pd.DataFrame:
    eng = get_engine()
    return pd.read_sql(text(sql), eng, params=params)


def write_df(df: pd.DataFrame, table: str, schema: str | None = None,
             if_exists: str = "replace") -> int:
    """Write a pandas DataFrame to a warehouse table. Returns row count."""
    eng = get_engine()
    df.to_sql(table, eng, schema=schema, if_exists=if_exists, index=False,
              method="multi", chunksize=5000)
    return len(df)


def table_count(table: str) -> int:
    df = read_sql(f"SELECT COUNT(*) AS n FROM {table}")
    return int(df["n"].iloc[0])
