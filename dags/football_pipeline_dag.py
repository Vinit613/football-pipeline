"""Airflow DAG: ingest -> verify -> transform -> data-quality -> curate.

Design points the brief asks for:
* **Ordered**: ingest -> transform -> curate, wired by task dependencies.
* **Incremental**: the transform task processes only ingested-but-not-yet-
  transformed matches (meta.ingest_log minus meta.transform_log). Re-running the
  DAG with no new matches is a cheap no-op for the structured layer.
* **Downstream only on confirmed-present upstream data**: explicit gate tasks
  assert the expected objects/rows exist in the object store / warehouse before
  the next stage runs (lightweight, provider-free alternative to S3KeySensor).
* **Loud data-quality failures**: the dq task raises on any CRITICAL check, so
  curate never runs on bad structured data.
* **Traceable**: the Airflow run_id is reused as the pipeline run_id, so every
  log line and meta.run_metrics row ties back to this DAG run.
"""
from __future__ import annotations

import pendulum
from airflow.decorators import task
from airflow.models.dag import DAG

DEFAULT_ARGS = {"owner": "football-pipeline", "retries": 1}


def _safe_run_id(context) -> str:
    raw = context["run_id"]
    return "".join(c if c.isalnum() or c in "-_" else "-" for c in raw)


with DAG(
    dag_id="football_pipeline",
    description="StatsBomb -> S3/MinIO -> Spark -> Postgres -> xG/metrics",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["football", "statsbomb", "etl"],
) as dag:

    @task
    def ingest(**context) -> dict:
        from ingestion.fetch import ingest as run_ingest
        return run_ingest(run_id=_safe_run_id(context))

    @task
    def verify_raw_present() -> int:
        """Confirm raw match indexes + event files exist before transforming."""
        from common import s3
        from config import settings
        missing, found = [], 0
        for comp, season in settings.SOURCE.competitions:
            if not s3.object_exists(settings.key_matches(comp, season)):
                missing.append(settings.key_matches(comp, season))
            for key in s3.list_keys(settings.events_glob(comp, season)):
                found += 1
        if missing:
            raise FileNotFoundError(f"Expected raw objects missing: {missing}")
        if found == 0:
            raise FileNotFoundError("No raw event files present in the object store.")
        return found

    @task
    def transform(**context) -> dict:
        from transform.build_structured import run as run_transform
        return run_transform(full=False, run_id=_safe_run_id(context))

    @task
    def data_quality(**context):
        """Raises DataQualityError on any CRITICAL failure -> fails this task."""
        from quality.checks import run_structured_checks
        report = run_structured_checks(run_id=_safe_run_id(context))
        return {"checks": len(report.results), "passed": report.passed}

    @task
    def curate_xg(**context) -> dict:
        from curate.xg_model import train_and_score
        meta = train_and_score(run_id=_safe_run_id(context))
        return {"n_shots": meta["n_shots"], "metrics": meta["holdout_metrics"]}

    @task
    def curate_pass_network(**context) -> dict:
        from curate.pass_network import build
        return build(run_id=_safe_run_id(context))

    @task
    def curate_pressing(**context) -> dict:
        from curate.pressing import build
        return build(run_id=_safe_run_id(context))

    ingested = ingest()
    raw_ok = verify_raw_present()
    transformed = transform()
    dq = data_quality()

    ingested >> raw_ok >> transformed >> dq
    dq >> [curate_xg(), curate_pass_network(), curate_pressing()]
