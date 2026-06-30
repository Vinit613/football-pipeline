"""Data-quality suite for the structured layer.

``build_structured_report`` is pure (takes DataFrames, returns a report) so it
unit-tests with fixtures. ``run_structured_checks`` loads the live warehouse
tables, runs the suite, persists results to meta.dq_results, logs them, and
raises ``DataQualityError`` on any CRITICAL failure -- which fails the calling
DAG task.
"""
from __future__ import annotations

import argparse
from typing import Dict

import pandas as pd
from sqlalchemy import text

from common import db, warehouse
from common.logging_utils import get_logger, log_event, new_run_id
from quality.validation import (
    CRITICAL, WARNING, QualityReport,
    check_not_null, check_range, check_referential, check_row_count, check_unique,
)

STRUCTURED_TABLES = ["matches", "teams", "players", "events", "shots", "passes"]


def build_structured_report(tables: Dict[str, pd.DataFrame]) -> QualityReport:
    """Run the full structured-layer check suite over in-memory frames."""
    m, t, pl = tables["matches"], tables["teams"], tables["players"]
    ev, sh, pa = tables["events"], tables["shots"], tables["passes"]
    report = QualityReport(stage="structured_dq")

    # ---- row-count sanity bounds ----
    report.add(check_row_count(m, min_rows=1, label="matches"))
    report.add(check_row_count(t, min_rows=1, label="teams"))
    report.add(check_row_count(pl, min_rows=1, label="players"))
    report.add(check_row_count(ev, min_rows=1, label="events"))
    # there can't be more shots/passes than events
    report.add(check_row_count(sh, min_rows=0, max_rows=max(len(ev), 1), label="shots"))
    report.add(check_row_count(pa, min_rows=0, max_rows=max(len(ev), 1), label="passes"))

    # ---- null checks on critical fields ----
    report.add(check_not_null(ev, "event_id"))
    report.add(check_not_null(ev, "match_id"))
    report.add(check_not_null(ev, "type"))
    report.add(check_not_null(m, "match_id"))
    report.add(check_not_null(sh, "event_id"))
    report.add(check_not_null(pa, "event_id"))

    # ---- primary-key uniqueness ----
    report.add(check_unique(ev, "event_id"))
    report.add(check_unique(m, "match_id"))
    report.add(check_unique(sh, "event_id"))
    report.add(check_unique(pa, "event_id"))

    # ---- referential integrity ----
    report.add(check_referential(ev, "match_id", m, "match_id"))
    report.add(check_referential(sh, "match_id", m, "match_id"))
    report.add(check_referential(pa, "match_id", m, "match_id"))
    report.add(check_referential(sh, "event_id", ev, "event_id"))
    report.add(check_referential(pa, "event_id", ev, "event_id"))

    # ---- value-range checks (warnings: bad values are coerced, not fatal) ----
    report.add(check_range(sh, "statsbomb_xg", 0.0, 1.0, severity=WARNING))
    report.add(check_range(ev, "location_x", 0.0, 120.0, severity=WARNING))
    report.add(check_range(ev, "location_y", 0.0, 80.0, severity=WARNING))

    return report


def _persist(report: QualityReport, run_id: str) -> None:
    with db.connection() as conn:
        for r in report.results:
            conn.execute(text(
                """
                INSERT INTO meta.dq_results
                    (run_id, stage, check_name, severity, passed, observed, expected, detail, checked_at)
                VALUES (:r, :st, :cn, :sev, :p, :obs, :exp, :det, now())
                """
            ), dict(r=run_id, st=report.stage, cn=r.check_name, sev=r.severity,
                    p=r.passed, obs=r.observed, exp=r.expected, det=r.detail))


def run_structured_checks(run_id: str | None = None) -> QualityReport:
    run_id = run_id or new_run_id()
    log = get_logger("quality", run_id)
    warehouse.bootstrap()

    tables = {name: db.read_sql(f"SELECT * FROM structured.{name}")
              for name in STRUCTURED_TABLES}
    report = build_structured_report(tables)
    _persist(report, run_id)

    for r in report.results:
        log_event(log, f"dq check {'PASS' if r.passed else 'FAIL'}: {r.check_name}",
                  severity=r.severity, passed=r.passed, observed=r.observed,
                  expected=r.expected)
    n_fail = len(report.failed)
    n_crit = len(report.critical_failures)
    log_event(log, "data-quality summary", checks=len(report.results),
              failed=n_fail, critical_failed=n_crit, passed=report.passed)

    report.raise_if_failed()  # fails the task on CRITICAL failure
    return report


def main() -> None:
    ap = argparse.ArgumentParser(description="Run structured-layer data-quality checks.")
    ap.add_argument("--run-id", default=None)
    args = ap.parse_args()
    run_structured_checks(run_id=args.run_id)


if __name__ == "__main__":
    main()
