"""Ingestion: pull StatsBomb JSON and land it untouched in the object store.

Design notes
------------
* **Raw layer = untouched JSON.** We store exactly what the source returns,
  under a partitioned key layout (see config.settings.key_*), so the raw layer
  is a faithful, replayable record of the source.
* **Idempotent.** Before fetching a match we HEAD the target object; if it
  already exists we skip the download (unless ``force=True``). Re-running the
  fetcher therefore never duplicates or corrupts data.
* **Lineage.** Every match handled is recorded in ``meta.ingest_log`` so the
  transform stage can run incrementally (only new matches).
"""
from __future__ import annotations

import argparse
from typing import List, Tuple

from common import s3, warehouse
from common.logging_utils import get_logger, log_event, new_run_id
from common.warehouse import stage_metrics
from config import settings
from ingestion import source


def _select_matches(matches: List[dict], max_matches: int) -> List[dict]:
    # Deterministic ordering so capped/dev runs are reproducible.
    ordered = sorted(matches, key=lambda m: m.get("match_id", 0))
    if max_matches and max_matches > 0:
        return ordered[:max_matches]
    return ordered


def ingest(competitions: List[Tuple[int, int]] | None = None,
           force: bool = False, run_id: str | None = None) -> dict:
    """Fetch competitions/matches/events/lineups into the object store.

    Returns a summary dict with counts.
    """
    run_id = run_id or new_run_id()
    log = get_logger("ingest", run_id)
    competitions = competitions or settings.SOURCE.competitions
    max_matches = settings.SOURCE.max_matches

    warehouse.bootstrap()
    s3.ensure_bucket()

    summary = {"competitions": [], "matches_fetched": 0, "matches_skipped": 0,
               "events_files": 0, "lineups_files": 0, "bytes": 0}

    with stage_metrics(run_id, "ingest") as m:
        # 1) Competitions index (small; always refreshed).
        comps = source.fetch_competitions()
        nbytes = s3.put_json(settings.key_competitions(), comps)
        summary["bytes"] += nbytes
        log_event(log, "stored competitions index", key=settings.key_competitions(),
                  n_competitions=len(comps), bytes=nbytes)

        # name lookup for friendlier match metadata downstream
        comp_names = {
            (c["competition_id"], c["season_id"]): {
                "competition_name": c.get("competition_name"),
                "season_name": c.get("season_name"),
            }
            for c in comps
        }

        for competition_id, season_id in competitions:
            matches = source.fetch_matches(competition_id, season_id)
            mkey = settings.key_matches(competition_id, season_id)
            summary["bytes"] += s3.put_json(mkey, matches)
            selected = _select_matches(matches, max_matches)
            log_event(log, "stored matches index", competition_id=competition_id,
                      season_id=season_id, n_matches=len(matches),
                      n_selected=len(selected), key=mkey)

            comp_fetched = comp_skipped = 0
            for match in selected:
                match_id = match["match_id"]
                ekey = settings.key_events(competition_id, season_id, match_id)
                lkey = settings.key_lineups(competition_id, season_id, match_id)

                if not force and s3.object_exists(ekey) and s3.object_exists(lkey):
                    warehouse.record_ingest(competition_id, season_id, match_id,
                                            ekey, "skipped_exists", run_id)
                    comp_skipped += 1
                    summary["matches_skipped"] += 1
                    continue

                events = source.fetch_events(match_id)
                lineups = source.fetch_lineups(match_id)
                summary["bytes"] += s3.put_json(ekey, events)
                summary["bytes"] += s3.put_json(lkey, lineups)
                summary["events_files"] += 1
                summary["lineups_files"] += 1
                comp_fetched += 1
                summary["matches_fetched"] += 1
                warehouse.record_ingest(competition_id, season_id, match_id,
                                        ekey, "fetched", run_id)
                log_event(log, "fetched match", match_id=match_id,
                          competition_id=competition_id, season_id=season_id,
                          n_events=len(events))

            summary["competitions"].append({
                "competition_id": competition_id, "season_id": season_id,
                "name": comp_names.get((competition_id, season_id)),
                "fetched": comp_fetched, "skipped": comp_skipped,
            })

        m.rows_out = summary["matches_fetched"] + summary["matches_skipped"]
        m.detail = summary

    log_event(log, "ingestion complete", **{k: v for k, v in summary.items()
                                            if k != "competitions"})
    return summary


def main() -> None:
    ap = argparse.ArgumentParser(description="Ingest StatsBomb open data into the object store.")
    ap.add_argument("--force", action="store_true",
                    help="Re-download even if the raw object already exists.")
    ap.add_argument("--run-id", default=None)
    args = ap.parse_args()
    ingest(force=args.force, run_id=args.run_id)


if __name__ == "__main__":
    main()
