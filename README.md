# football-pipeline

A production-shaped football match-data pipeline. It ingests real
[StatsBomb open data](https://github.com/statsbomb/open-data), lands the raw
JSON in object storage, transforms it through a layered **raw → structured →
curated** architecture with PySpark, loads analysis-ready tables into Postgres,
computes football metrics (including an **xG model trained here**), runs on a
schedule via **Airflow**, and has **data-quality checks and monitoring**
throughout.

It runs **locally and for free** with Docker Compose, but is deliberately
**shaped like AWS**: MinIO stands in for S3 (accessed via `boto3`), Postgres for
RDS, a local Spark job for AWS Glue, and the Airflow DAG for MWAA. The only
thing separating local from cloud is environment variables — see
[`docs/aws_deployment.md`](docs/aws_deployment.md).

> **Honesty note.** Every number in this README comes from a real local run on
> the StatsBomb 2018 World Cup data (competition 43, season 3). Nothing is
> fabricated. This has not been deployed to a live AWS account; it runs locally
> with AWS-equivalent components, and the AWS mapping is documented as the
> intended (one-config-swap) deployment.

![Pass network example — Spain](docs/pass_network_example.png)

*(Spain's pass network for one match, produced by the example notebook straight
from the curated tables.)*

## Architecture

```
StatsBomb open data (HTTPS, third-party source)
        │  ingestion/  (boto3)
        ▼
┌─────────────────────────────────────────────┐
│ RAW layer        MinIO  (S3 API)             │  untouched JSON,
│  raw/events/competition_id=…/season_id=…/…   │  partitioned keys
└─────────────────────────────────────────────┘
        │  transform/  (PySpark, Glue-compatible; reads via s3a://)
        ▼
┌─────────────────────────────────────────────┐
│ STRUCTURED layer Postgres  schema=structured │  cleaned, typed, normalised:
│  matches, teams, players, events, shots,     │  matches/teams/players/
│  passes                                      │  events/shots/passes
└─────────────────────────────────────────────┘
        │  curate/  (sklearn + pandas)
        ▼
┌─────────────────────────────────────────────┐
│ CURATED layer    Postgres  schema=curated    │  small, denormalised,
│  shots_xg, player_xg_summary,                │  query-ready for a notebook
│  pass_network_edges/_nodes, pressing         │
└─────────────────────────────────────────────┘

control / observability   Postgres  schema=meta
  ingest_log, transform_log (lineage → incremental runs)
  run_metrics (rows in/out, duration, status per stage)
  dq_results  (every data-quality check, pass/fail)

orchestration   Airflow DAG  football_pipeline
  ingest → verify_raw → transform → data_quality → {xg, pass_network, pressing}
```

The three layer names are explicit in the **Postgres schemas**
(`structured`, `curated`, `meta`), in the **code directories**
(`ingestion/`, `transform/`, `curate/`), and in the **object-store key layout**.

## Quick start

**Prerequisites:** Docker Desktop (the build needs internet to pull images,
PySpark, and the S3A/JDBC jars).

```bash
git clone <this repo> && cd football-pipeline
cp .env.example .env

make build      # build the Airflow + Spark image (one-time, ~a few minutes)
make up         # start MinIO, Postgres, Airflow
```

- Airflow UI → http://localhost:8080 (login `airflow` / `airflow`)
- MinIO console → http://localhost:9001 (login `minioadmin` / `minioadmin`)

Then run the **full pipeline on a real competition** — either way works:

```bash
# Option A: one standalone command (no Airflow needed)
make pipeline

# Option B: trigger the Airflow DAG
#   In the UI unpause "football_pipeline" and hit ▶, or:
docker compose run --rm airflow-cli 'airflow dags unpause football_pipeline'
docker compose run --rm airflow-cli 'airflow dags trigger football_pipeline'
```

Explore the results:

```bash
make notebook   # JupyterLab at http://localhost:8888 → notebooks/explore_curated.ipynb
make test       # run the test suite (17 tests)
```

By default it ingests the **2018 World Cup** (`COMPETITIONS=43:3` in `.env`).
Point it at any free StatsBomb competition by editing `COMPETITIONS`
(`competition_id:season_id`, comma-separated). Set `MAX_MATCHES` for a fast
partial run.

## What it does

**Ingestion** (`ingestion/`) — a `boto3` fetcher pulls competitions, matches,
events, and lineups and writes the untouched JSON to MinIO under partitioned
keys. It is **idempotent**: it `HEAD`s the target object and skips what already
exists, and records every match in `meta.ingest_log`.

**Transform** (`transform/build_structured.py`) — a **standalone, Glue-compatible
PySpark job**. It reads raw JSON from the object store via `s3a://`, uses an
**explicit schema** (`transform/schemas.py`) to survive optional/missing/oddly-
typed fields, flattens the deeply nested events, and writes typed
`structured.*` tables to Postgres over JDBC. It **logs what it drops and
coerces** (e.g. events with no id/type are dropped; flags only present when true
are coerced to `false`) and runs **incrementally** (only matches in
`ingest_log` but not yet in `transform_log`).

**Curate** (`curate/`)
- **xG model** — an explainable **logistic regression** on shot features
  (distance, angle, header, under-pressure, first-time, follows-a-key-pass,
  penalty). It trains, evaluates on a held-out set, is **persisted**
  (`models/xg_model.joblib` + a metadata JSON of coefficients & metrics), and
  **scores every shot**, storing our xG **beside StatsBomb's own xG**.
- **Pass networks** — per match/team, player→player completed-pass counts
  (`pass_network_edges`) and average positions + volume (`pass_network_nodes`).
- **Pressing** — per team/match pressure counts, opponent-half share, and
  **PPDA** (passes allowed per defensive action; lower = more pressing).

**Data quality** (`quality/`) — a reusable validation layer of pure,
unit-tested checks: schema/null checks on critical fields, **referential
integrity** (every event's `match_id` exists), PK uniqueness, row-count bounds,
value ranges. Results are written to `meta.dq_results`; any **CRITICAL** failure
raises `DataQualityError`, which **fails the DAG task** (it does not pass
silently). Curate never runs on bad structured data.

**Orchestration** (`dags/`) — the `football_pipeline` DAG wires
`ingest → verify_raw → transform → data_quality → {xg, pass_network, pressing}`,
runs incrementally, and uses presence gates so downstream tasks only fire once
upstream data is confirmed.

**Observability** — every stage emits **structured JSON logs tagged with a
`run_id`** that flows end to end, and writes a row to **`meta.run_metrics`**
(rows in/out, duration, status). See `docs/aws_deployment.md` for the CloudWatch
mapping.

## Measured results (real run — 2018 World Cup, 64 matches)

All figures below are from an actual local run on competition 43 / season 3.

**Volumes**

| Layer | Table | Rows |
|---|---|---:|
| raw (MinIO) | JSON objects | 130 (~147 MB) |
| structured | matches | 64 |
| structured | teams | 32 |
| structured | players | 736 |
| structured | events | 227,825 |
| structured | shots | 1,706 |
| structured | passes | 62,881 |
| curated | shots_xg | 1,706 |
| curated | player_xg_summary | 411 |
| curated | pass_network_edges | 13,447 |
| curated | pass_network_nodes | 1,777 |
| curated | pressing | 128 |

**xG model** (1,706 shots, 183 goals; 25% held-out test = 427 shots)

| Metric | Value |
|---|---:|
| ROC-AUC (holdout) | 0.795 |
| Log loss (holdout) | 0.279 |
| Brier score (holdout) | 0.080 |
| Σ model xG vs actual goals | 183.0 vs 183 |
| Σ StatsBomb xG | 203.3 |
| Correlation with StatsBomb xG | 0.926 |

Learned coefficients (standardised; sign is the story): `distance −0.72`,
`angle +0.40`, `is_header −0.29`, `under_pressure −0.19`, `first_time −0.05`,
`follows_key_pass −0.08`, `is_penalty +0.44`, intercept `−2.62`. Closer + wider
angle + penalty raise xG; distance, headers, and being under pressure lower it —
all as expected. The model is **near-perfectly calibrated to total goals**
(183.0 vs 183) and tracks StatsBomb's far more complex model at r = 0.93.

**Sanity-check outputs** (recognisable, not fabricated):
- Top xG over-performers (goals − model xG, min 5 shots): Cheryshev (+3.3),
  **Harry Kane (+2.9; actual 2018 Golden Boot)**, Mbappé (+2.5), Lukaku (+2.2).
- Most aggressive pressing (lowest avg PPDA): **Germany 6.30**, Argentina 6.95,
  Mexico 8.10, Brazil 8.86.

**Runtimes** (Apple Silicon Mac, Docker Desktop @ 8 GB / 10 cores)

| Stage | Duration |
|---|---:|
| Ingest — cold (download 64 matches, 147 MB) | ~45 s |
| Ingest — warm (idempotent re-run, all skipped) | ~1 s |
| Transform (227,825 events, Spark `local[4]`) | ~10 s |
| Curate (xG + pass networks + pressing) | ~2 s |
| **Full pipeline, warm** (raw already in MinIO) | **~15 s** |
| Test suite (17 tests) | ~14 s |

## Testing

```bash
make test        # runs pytest inside the container (stack must be up for the e2e test)
```

17 tests: unit tests for the xG feature engineering, the data-quality framework
(including a fail-loud case), and the PySpark transform logic (using a small
fixed sample of events as a fixture), plus **one end-to-end test** that runs a
single real match through ingest → transform → data-quality → curate. The e2e
test auto-skips if the warehouse isn't reachable, so the unit tests run anywhere.

## Decisions

- **Separate repo** from the unrelated financial-data-platform project that
  shared the original working directory.
- **2018 World Cup as the default competition** — 64 matches is a real,
  non-trivial volume (227k events) that still runs end to end in ~15 s warm, and
  the outputs (top scorers, pressing sides) are recognisable enough to sanity-
  check honestly.
- **Spark reads via S3A, curate uses pandas/sklearn.** The transform is the part
  that must be Glue-compatible and handle scale, so it's PySpark reading
  `s3a://`. The curated metrics operate on small, already-reduced data, so
  pandas/sklearn keeps the xG model simple and explainable.
- **Flatten-once-then-cache in the transform.** Caching the full nested event
  DataFrame OOM'd a small Spark heap; flattening to an all-scalar projection
  first makes a full competition transform comfortably in 3 GB.
- **One Postgres instance, two databases** (`football` warehouse + `airflow`
  metadata) to stay lean on an 8 GB machine while keeping the warehouse and the
  orchestrator's state separate.
- **Idempotency at the storage layer** (object `HEAD` check) rather than relying
  on the warehouse, so re-ingesting never duplicates or corrupts raw data.
- **PPDA uses an explicit, documented zone** (Opta-style 40% line) rather than a
  subtly-wrong "real" version; pressure-event metrics are kept separate from it.

## Known limitations

- **Local, not cloud-deployed.** AWS mapping is documented and the code is
  AWS-ready, but no live AWS resources are provisioned.
- **xG is intentionally simple** (7 features, logistic regression). It is meant
  to be explainable, not to beat StatsBomb's model; it omits richer context
  (goalkeeper/defender positions, assist type, shot freeze-frames).
- **Curate is a full refresh** each run (it recomputes curated tables from the
  whole structured layer). Fine at this scale; for many seasons you'd make
  curate incremental too.
- **Spark runs in local mode** inside the Airflow image (mirrors Glue's logic,
  not its distributed execution). Memory is tuned for a single competition on an
  8 GB machine via `SPARK_DRIVER_MEMORY` / `SPARK_CORES` in `.env`.

## Repository layout

```
football-pipeline/
  docker-compose.yml      # MinIO + Postgres + Airflow + one-off CLI runner
  Dockerfile              # Airflow + Java 17 + PySpark + S3A/JDBC jars
  Makefile                # build / up / pipeline / test / notebook
  pipeline.py             # standalone ingest→transform→curate runner
  config/settings.py      # all env-driven config (the local↔AWS seam)
  common/                 # s3 (boto3), db (sqlalchemy), spark (s3a+jdbc), logging, warehouse
  ingestion/              # StatsBomb fetcher → MinIO (idempotent)
  transform/              # Glue-compatible PySpark job + explicit schemas
  curate/                 # xG model, pass networks, pressing
  quality/                # reusable data-quality validation framework
  dags/                   # Airflow DAG
  sql/warehouse_ddl.sql   # structured/curated/meta schema
  notebooks/              # explore_curated.ipynb
  tests/                  # unit + e2e (fixtures in tests/fixtures/)
  docs/aws_deployment.md  # how every component maps to AWS + CloudWatch
```
