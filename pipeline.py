"""Standalone pipeline runner: ingest -> transform -> curate.

The same stage functions are invoked by the Airflow DAG (dags/), so this is a
no-Airflow path for local runs, CI, and the end-to-end test. A single run_id is
generated and threaded through every stage so one run is traceable end to end
in the logs and in meta.run_metrics.

Examples
--------
    python pipeline.py --all                 # ingest + transform + curate
    python pipeline.py --stage transform     # one stage
    python pipeline.py --all --full          # rebuild everything
    python pipeline.py --all --force         # re-download raw too
"""
from __future__ import annotations

import argparse
import sys

from common.logging_utils import get_logger, log_event, new_run_id


def run_ingest(run_id: str, force: bool) -> None:
    from ingestion.fetch import ingest
    ingest(force=force, run_id=run_id)


def run_transform(run_id: str, full: bool) -> None:
    from transform.build_structured import run as transform_run
    transform_run(full=full, run_id=run_id)


def run_curate(run_id: str) -> None:
    from curate import xg_model, pass_network, pressing
    xg_model.train_and_score(run_id=run_id)
    pass_network.build(run_id=run_id)
    pressing.build(run_id=run_id)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--all", action="store_true", help="Run ingest -> transform -> curate.")
    ap.add_argument("--stage", choices=["ingest", "transform", "curate"],
                    help="Run a single stage.")
    ap.add_argument("--full", action="store_true",
                    help="Transform: rebuild all matches (ignore transform_log).")
    ap.add_argument("--force", action="store_true",
                    help="Ingest: re-download raw even if it already exists.")
    ap.add_argument("--run-id", default=None)
    args = ap.parse_args()

    if not args.all and not args.stage:
        ap.error("specify --all or --stage {ingest,transform,curate}")

    run_id = args.run_id or new_run_id()
    log = get_logger("pipeline", run_id)
    log_event(log, "pipeline start", mode="all" if args.all else args.stage,
              full=args.full, force=args.force)

    try:
        if args.all or args.stage == "ingest":
            run_ingest(run_id, args.force)
        if args.all or args.stage == "transform":
            run_transform(run_id, args.full)
        if args.all or args.stage == "curate":
            run_curate(run_id)
    except Exception as exc:  # surface loudly; non-zero exit fails the caller
        log_event(log, "pipeline FAILED", error=repr(exc))
        raise

    log_event(log, "pipeline complete", run_id=run_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
