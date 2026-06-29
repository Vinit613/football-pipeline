"""Warehouse bootstrap + observability/control-table helpers.

`bootstrap()` applies the idempotent DDL. The rest record lineage (ingest /
transform logs) and per-run metrics that map directly to CloudWatch metrics in
production (see docs/aws_deployment.md).
"""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from sqlalchemy import text

from common import db

_DDL_PATH = Path(__file__).resolve().parent.parent / "sql" / "warehouse_ddl.sql"


def bootstrap() -> None:
    """Create all schemas/tables if they don't exist. Safe to call repeatedly."""
    db.execute_script(_DDL_PATH.read_text())


# ─────────────────────────── lineage / control ──────────────────────────
def record_ingest(competition_id: int, season_id: int, match_id: int,
                  raw_key: str, status: str, run_id: str) -> None:
    with db.connection() as conn:
        conn.execute(
            text(
                """
                INSERT INTO meta.ingest_log
                    (competition_id, season_id, match_id, raw_key, status, run_id, ingested_at)
                VALUES (:c, :s, :m, :k, :st, :r, now())
                ON CONFLICT (match_id) DO UPDATE SET
                    raw_key = EXCLUDED.raw_key,
                    status = EXCLUDED.status,
                    run_id = EXCLUDED.run_id,
                    ingested_at = now()
                """
            ),
            dict(c=competition_id, s=season_id, m=match_id, k=raw_key, st=status, r=run_id),
        )


def record_transform(match_id: int, competition_id: int, season_id: int,
                     run_id: str, n_events: int) -> None:
    with db.connection() as conn:
        conn.execute(
            text(
                """
                INSERT INTO meta.transform_log
                    (match_id, competition_id, season_id, run_id, n_events, transformed_at)
                VALUES (:m, :c, :s, :r, :n, now())
                ON CONFLICT (match_id) DO UPDATE SET
                    run_id = EXCLUDED.run_id,
                    n_events = EXCLUDED.n_events,
                    transformed_at = now()
                """
            ),
            dict(m=match_id, c=competition_id, s=season_id, r=run_id, n=n_events),
        )


def ingested_match_ids(competition_id: int, season_id: int) -> set[int]:
    df = db.read_sql(
        "SELECT match_id FROM meta.ingest_log WHERE competition_id=:c AND season_id=:s",
        c=competition_id, s=season_id,
    )
    return set(int(m) for m in df["match_id"]) if not df.empty else set()


def transformed_match_ids() -> set[int]:
    df = db.read_sql("SELECT match_id FROM meta.transform_log")
    return set(int(m) for m in df["match_id"]) if not df.empty else set()


# ─────────────────────────── run metrics ────────────────────────────────
def record_run_metric(run_id: str, stage: str, status: str,
                      rows_in: Optional[int], rows_out: Optional[int],
                      duration_sec: float, started_at: datetime,
                      ended_at: datetime, detail: Optional[dict] = None) -> None:
    with db.connection() as conn:
        conn.execute(
            text(
                """
                INSERT INTO meta.run_metrics
                    (run_id, stage, status, rows_in, rows_out, duration_sec,
                     started_at, ended_at, detail)
                VALUES (:r, :st, :status, :ri, :ro, :d, :sa, :ea, CAST(:detail AS JSONB))
                ON CONFLICT (run_id, stage) DO UPDATE SET
                    status = EXCLUDED.status, rows_in = EXCLUDED.rows_in,
                    rows_out = EXCLUDED.rows_out, duration_sec = EXCLUDED.duration_sec,
                    started_at = EXCLUDED.started_at, ended_at = EXCLUDED.ended_at,
                    detail = EXCLUDED.detail
                """
            ),
            dict(r=run_id, st=stage, status=status, ri=rows_in, ro=rows_out,
                 d=duration_sec, sa=started_at, ea=ended_at,
                 detail=json.dumps(detail or {})),
        )


class stage_metrics:
    """Context manager that times a stage and writes a meta.run_metrics row.

    Usage:
        with stage_metrics(run_id, "ingest") as m:
            ...
            m.rows_out = n
    """

    def __init__(self, run_id: str, stage: str):
        self.run_id = run_id
        self.stage = stage
        self.rows_in: Optional[int] = None
        self.rows_out: Optional[int] = None
        self.detail: dict = {}
        self.started_at: datetime | None = None

    def __enter__(self) -> "stage_metrics":
        self.started_at = datetime.now(timezone.utc)
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        ended = datetime.now(timezone.utc)
        status = "success" if exc_type is None else "failed"
        if exc is not None:
            self.detail["error"] = repr(exc)
        try:
            record_run_metric(
                self.run_id, self.stage, status, self.rows_in, self.rows_out,
                (ended - self.started_at).total_seconds(), self.started_at, ended,
                self.detail,
            )
        except Exception:
            # Never let metrics recording mask the real error / fail a stage.
            pass
        return False  # do not suppress exceptions
