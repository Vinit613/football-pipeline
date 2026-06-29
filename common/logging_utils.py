"""Structured JSON logging with a run-id stamped on every record.

Every stage of the pipeline calls ``get_logger(stage, run_id)`` and emits
machine-parseable JSON lines. The same run_id flows ingest -> transform ->
curate so a single run can be traced end to end (locally in container logs,
or in CloudWatch Logs once deployed -- see docs/aws_deployment.md).
"""
from __future__ import annotations

import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone


def new_run_id() -> str:
    """A short, sortable run id: <utc-timestamp>-<rand>."""
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}-{uuid.uuid4().hex[:8]}"


class _JsonFormatter(logging.Formatter):
    def __init__(self, stage: str, run_id: str):
        super().__init__()
        self.stage = stage
        self.run_id = run_id

    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "level": record.levelname,
            "stage": self.stage,
            "run_id": self.run_id,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        # Attach structured extras passed via logger.info(..., extra={"extra_fields": {...}})
        extra = getattr(record, "extra_fields", None)
        if isinstance(extra, dict):
            payload.update(extra)
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def get_logger(stage: str, run_id: str | None = None) -> logging.Logger:
    """Return a logger that emits JSON lines tagged with stage + run_id."""
    run_id = run_id or os.environ.get("PIPELINE_RUN_ID") or new_run_id()
    logger = logging.getLogger(f"footballpipe.{stage}")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    # Reset handlers so repeated calls (e.g. in tests) don't duplicate output.
    logger.handlers = []
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(_JsonFormatter(stage, run_id))
    logger.addHandler(handler)
    # Stash for downstream helpers that want the active run id.
    logger.run_id = run_id  # type: ignore[attr-defined]
    return logger


def log_event(logger: logging.Logger, msg: str, **fields) -> None:
    """Convenience: emit an INFO line with structured extra fields."""
    logger.info(msg, extra={"extra_fields": fields})
