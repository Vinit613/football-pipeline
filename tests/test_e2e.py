"""End-to-end test: one real match through ingest -> transform -> DQ -> curate.

Marked ``e2e`` and skipped automatically when the warehouse isn't reachable, so
the pure unit tests still run anywhere. Inside the Docker stack (``make test``)
it exercises the whole pipeline on a single StatsBomb match.

Match 7525 = Russia 5-0 Saudi Arabia (2018 WC opener): plenty of goals, so the
xG model sees both outcome classes when trained on just this match.
"""
import pytest

pytestmark = pytest.mark.e2e

COMPETITION_ID, SEASON_ID, MATCH_ID = 43, 3, 7525


def _ensure_raw_present():
    """Self-contained: fetch this match's raw JSON into the store if missing."""
    from common import s3
    from config import settings
    from ingestion import source

    s3.ensure_bucket()
    if not s3.object_exists(settings.key_competitions()):
        s3.put_json(settings.key_competitions(), source.fetch_competitions())
    mkey = settings.key_matches(COMPETITION_ID, SEASON_ID)
    if not s3.object_exists(mkey):
        s3.put_json(mkey, source.fetch_matches(COMPETITION_ID, SEASON_ID))
    ekey = settings.key_events(COMPETITION_ID, SEASON_ID, MATCH_ID)
    lkey = settings.key_lineups(COMPETITION_ID, SEASON_ID, MATCH_ID)
    if not s3.object_exists(ekey):
        s3.put_json(ekey, source.fetch_events(MATCH_ID))
    if not s3.object_exists(lkey):
        s3.put_json(lkey, source.fetch_lineups(MATCH_ID))


def test_single_match_end_to_end(warehouse_available):
    from common import db, warehouse
    from transform.build_structured import run as transform_run
    from quality.checks import run_structured_checks
    from curate import xg_model, pass_network, pressing
    from curate.xg_model import MODEL_PATH

    warehouse.bootstrap()
    _ensure_raw_present()
    # Record the match as ingested so the incremental transform picks it up.
    warehouse.record_ingest(COMPETITION_ID, SEASON_ID, MATCH_ID,
                            "raw", "fetched", "e2e-test")

    # Force a clean reprocess of just this match.
    for tbl in ["structured.events", "structured.shots", "structured.passes",
                "structured.matches"]:
        db.execute(f"DELETE FROM {tbl} WHERE match_id = {MATCH_ID}")
    db.execute(f"DELETE FROM meta.transform_log WHERE match_id = {MATCH_ID}")

    # ---- transform ----
    transform_run(full=False, run_id="e2e-test")
    assert db.read_sql(
        "SELECT count(*) n FROM structured.matches WHERE match_id=:m", m=MATCH_ID
    ).iloc[0]["n"] == 1
    n_shots = db.read_sql(
        "SELECT count(*) n FROM structured.shots WHERE match_id=:m", m=MATCH_ID
    ).iloc[0]["n"]
    assert n_shots > 0

    # ---- data quality (must pass on the populated structured layer) ----
    report = run_structured_checks(run_id="e2e-test")
    assert report.passed

    # ---- curate ----
    xg_model.train_and_score(run_id="e2e-test")
    pass_network.build(run_id="e2e-test")
    pressing.build(run_id="e2e-test")

    assert MODEL_PATH.exists()
    assert db.read_sql(
        "SELECT count(*) n FROM curated.shots_xg WHERE match_id=:m", m=MATCH_ID
    ).iloc[0]["n"] == n_shots
    assert db.read_sql(
        "SELECT count(*) n FROM curated.pressing WHERE match_id=:m", m=MATCH_ID
    ).iloc[0]["n"] >= 1
    # Our xG must be a valid probability for every scored shot.
    bad = db.read_sql(
        "SELECT count(*) n FROM curated.shots_xg WHERE model_xg < 0 OR model_xg > 1"
    ).iloc[0]["n"]
    assert bad == 0
