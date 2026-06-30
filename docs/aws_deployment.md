# AWS deployment mapping

This project runs entirely locally and for free, but it is deliberately
**shaped like an AWS deployment**: every local component is a drop-in stand-in
for a managed AWS service, and the application code talks to those components
through the same APIs it would use in the cloud. This document explains exactly
how each piece maps and what would change on a real deployment.

> **Honesty note:** this has *not* been deployed to a live AWS account. The
> claims below describe the intended mapping, which the local architecture is
> built to make a one-to-one swap. Where something would genuinely need new
> code (not just config), it is called out.

## Component mapping

| Concern | Local (this repo) | AWS equivalent | What actually changes |
|---|---|---|---|
| Object store / **raw layer** | MinIO (S3 API) | **Amazon S3** | Set `S3_ENDPOINT_URL=""` and provide AWS creds/region. `boto3` then talks to real S3. No code change. |
| **Structured / curated warehouse** | Postgres 16 (container) | **Amazon RDS for PostgreSQL** | Point `WAREHOUSE_HOST` etc. at the RDS endpoint. No code change. |
| **Transform compute** | PySpark `local[*]` in a container | **AWS Glue** (Spark) job | Upload `transform/build_structured.py` as a Glue job; swap `s3a://` → `s3://`. Transform logic is unchanged. |
| **Orchestration** | Airflow (LocalExecutor) via Compose | **Amazon MWAA** (managed Airflow) or self-hosted Airflow on ECS/EKS | Upload `dags/` to the MWAA S3 DAGs bucket. DAG code is unchanged. |
| **Curate / xG model** | sklearn in a container | Glue Python-shell job, or a small **ECS/Lambda** task | Same script; reads/writes RDS + S3. |
| **Secrets / config** | `.env` file | **SSM Parameter Store / Secrets Manager** | `config/settings.py` reads env vars; inject them from SSM at task start. |
| **Logs & metrics** | structured JSON to stdout + `meta.run_metrics` | **CloudWatch Logs + Metrics** | See "Monitoring" below. |

## Why the swap is clean

The code isolates every cloud touch-point behind one small module each, so the
"AWS seam" is tiny:

- **Storage** — all object I/O goes through [`common/s3.py`](../common/s3.py),
  a thin `boto3` wrapper. The *only* thing that makes it "local" is
  `S3_ENDPOINT_URL`. Unset it and the identical calls hit AWS S3.
- **Spark ↔ S3** — [`common/spark.py`](../common/spark.py) configures the
  Hadoop **S3A** connector against the MinIO endpoint. On Glue you drop the
  custom endpoint and path-style settings and read `s3://…` directly; the
  `DataFrame` transformations in `transform/build_structured.py` don't change.
- **Warehouse** — all SQL goes through [`common/db.py`](../common/db.py)
  (SQLAlchemy). RDS is wire-compatible with local Postgres.

## Transform as a Glue job

`transform/build_structured.py` is a **standalone, `spark-submit`-able script**
(it has a `main()` and an argparse CLI) — which is exactly the shape Glue
expects. To run it on Glue:

1. Create a Glue Spark job pointing at the uploaded script.
2. Provide the same configuration via Glue job parameters / env
   (`COMPETITIONS`, warehouse connection, bucket).
3. Use a Glue **JDBC connection** to RDS for the writes (the code already
   writes via the Postgres JDBC driver — see `common/spark.write_jdbc`).
4. The S3A-specific Spark settings in `get_spark()` are skipped on Glue (Glue's
   S3 connector handles `s3://` natively); the read/transform/write logic is
   identical.

The schema-on-read approach (explicit `StructType`s in
`transform/schemas.py`) is the same technique you'd use in Glue for messy
semi-structured input, so behaviour is preserved.

## Orchestration on MWAA

The DAG in [`dags/football_pipeline_dag.py`](../dags/football_pipeline_dag.py)
uses only core Airflow (TaskFlow API) — no local-only operators — so it runs
unchanged on MWAA. The flow `ingest → verify_raw → transform → data_quality →
curate` and the incremental logic (process only `ingest_log` minus
`transform_log`) carry over directly. On MWAA the transform task would call the
Glue job (e.g. `GlueJobOperator`) instead of running Spark in-process.

## Monitoring → CloudWatch

The pipeline already emits everything CloudWatch needs:

- **Structured logs.** Every stage logs JSON lines tagged with `run_id` and
  `stage` (see [`common/logging_utils.py`](../common/logging_utils.py)). On AWS
  these land in **CloudWatch Logs**; the JSON is directly queryable with **Logs
  Insights** (e.g. filter by `run_id`, count `FAIL` lines).
- **Per-run metrics.** Each stage writes a row to `meta.run_metrics`
  (`rows_in`, `rows_out`, `duration_sec`, `status`). A tiny shipper (or an
  `EMF`-formatted log line) would publish these as **CloudWatch custom
  metrics**:

  | `meta.run_metrics` field | CloudWatch metric | Suggested alarm |
  |---|---|---|
  | `duration_sec` per stage | `Pipeline/StageDurationSeconds` | alarm if transform > 3× rolling avg |
  | `rows_out` per stage | `Pipeline/RowsOut` | alarm if `rows_out == 0` for transform/curate |
  | `status == 'failed'` | `Pipeline/StageFailures` | alarm if `>= 1` in 1h |

- **Data-quality results.** Each check writes to `meta.dq_results`. A CRITICAL
  failure raises `DataQualityError`, which **fails the Airflow task** — on MWAA
  that surfaces as a task failure and (via the Airflow→CloudWatch integration)
  a `TaskInstanceFailures` data point you can alarm on. The `dq_results` table
  also gives an auditable history of every check.

## What is intentionally *not* claimed

- No live AWS account, VPC, IAM, or Terraform is included — this is a local,
  free, reproducible build with AWS-equivalent components.
- Costs, autoscaling, and multi-AZ concerns are out of scope; the point is that
  the **code and data contracts** are AWS-ready, not that infra is provisioned.
