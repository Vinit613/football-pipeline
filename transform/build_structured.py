"""Glue-compatible PySpark job: raw StatsBomb JSON -> structured warehouse.

Reads untouched event/match/lineup JSON from the object store (``s3a://`` ->
MinIO locally, ``s3://`` on AWS Glue/EMR -- only the scheme + credentials
provider differ; the transform logic below is identical) and produces flat,
typed, normalised tables in Postgres:

    structured.matches, .teams, .players, .events, .shots, .passes

Messy-reality handling (all logged via structured logs + meta.run_metrics):
* optional/missing keys -> null via explicit schema (transform.schemas)
* boolean flags only present when true (under_pressure, out) -> coerced to false
* events with no id or no type -> dropped (cannot be keyed / classified)
* match_id is not in the event payload -> recovered from the source file path

Incremental: by default only processes matches that have been ingested but not
yet transformed (meta.ingest_log minus meta.transform_log). ``--full`` rebuilds
everything for the configured competitions.

Runnable standalone (``spark-submit transform/build_structured.py``) -- exactly
how it would run as a Glue job.
"""
from __future__ import annotations

import argparse
from typing import Dict, List, Tuple

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession

from common import db, s3, warehouse
from common.logging_utils import get_logger, log_event, new_run_id
from common.spark import get_spark, s3a_path, write_jdbc
from common.warehouse import stage_metrics
from config import settings
from transform import schemas

# Goal geometry on the StatsBomb 120x80 pitch (used for the location helpers).
GOAL_X = 120.0
GOAL_Y = 40.0


def _matches_to_process(competition_id: int, season_id: int, full: bool) -> List[int]:
    ingested = warehouse.ingested_match_ids(competition_id, season_id)
    if full:
        return sorted(ingested)
    todo = ingested - warehouse.transformed_match_ids()
    return sorted(todo)


def _location_cols(df: DataFrame, src: str = "location") -> DataFrame:
    """Safely pull x/y out of a [x, y] array that may be null or short."""
    arr = F.col(src)
    return (
        df.withColumn("location_x", F.when(F.size(arr) >= 1, arr.getItem(0)))
          .withColumn("location_y", F.when(F.size(arr) >= 2, arr.getItem(1)))
    )


def _match_id_from_path(df: DataFrame) -> DataFrame:
    """StatsBomb event/lineup payloads omit match_id; recover it from the key."""
    return df.withColumn(
        "match_id",
        F.regexp_extract(F.input_file_name(), r"match_id=(\d+)\.json", 1).cast("int"),
    )


def read_events(spark: SparkSession, competition_id: int, season_id: int,
                match_ids: List[int]) -> DataFrame:
    paths = [s3a_path(settings.key_events(competition_id, season_id, m)) for m in match_ids]
    df = (
        spark.read.schema(schemas.EVENT)
        .option("multiLine", "true")
        .json(paths)
    )
    df = _match_id_from_path(df)
    return df


def clean_events(df: DataFrame, log) -> Tuple[DataFrame, Dict[str, int]]:
    total = df.count()
    # Drop events that cannot be keyed or classified.
    keyed = df.filter(F.col("id").isNotNull() & F.col("type.name").isNotNull())
    dropped = total - keyed.count()

    # Count flags that are only present when true, before coercion (for logging).
    null_under_pressure = keyed.filter(F.col("under_pressure").isNull()).count()
    null_out = keyed.filter(F.col("out").isNull()).count()

    cleaned = (
        _location_cols(keyed)
        .withColumn("under_pressure", F.coalesce(F.col("under_pressure"), F.lit(False)))
        .withColumn("out", F.coalesce(F.col("out"), F.lit(False)))
    )
    stats = {
        "events_in": total,
        "events_dropped_no_id_or_type": dropped,
        "coerced_under_pressure_null_to_false": null_under_pressure,
        "coerced_out_null_to_false": null_out,
    }
    log_event(log, "cleaned events", **stats)
    return cleaned, stats


def build_events_table(cleaned: DataFrame) -> DataFrame:
    return cleaned.select(
        F.col("id").alias("event_id"),
        "match_id",
        F.col("index").cast("int").alias("event_index"),
        "period", "timestamp", "minute", "second",
        F.col("type.name").alias("type"),
        "possession",
        F.col("possession_team.id").alias("possession_team_id"),
        F.col("play_pattern.name").alias("play_pattern"),
        F.col("team.id").alias("team_id"),
        F.col("player.id").alias("player_id"),
        F.col("position.name").alias("position"),
        "location_x", "location_y", "duration", "under_pressure", "out",
    ).dropDuplicates(["event_id"])


def build_shots_table(cleaned: DataFrame) -> DataFrame:
    shots = cleaned.filter(F.col("type.name") == "Shot").withColumnRenamed("shot", "s")
    end = F.col("s.end_location")
    return shots.select(
        F.col("id").alias("event_id"),
        "match_id",
        F.col("team.id").alias("team_id"),
        F.col("player.id").alias("player_id"),
        "period", "minute", "second",
        F.col("location_x").alias("x"),
        F.col("location_y").alias("y"),
        F.when(F.size(end) >= 1, end.getItem(0)).alias("end_x"),
        F.when(F.size(end) >= 2, end.getItem(1)).alias("end_y"),
        F.when(F.size(end) >= 3, end.getItem(2)).alias("end_z"),
        F.col("s.statsbomb_xg").alias("statsbomb_xg"),
        F.col("s.body_part.name").alias("body_part"),
        F.col("s.technique.name").alias("technique"),
        F.col("s.type.name").alias("shot_type"),
        F.col("s.outcome.name").alias("outcome"),
        (F.col("s.outcome.name") == "Goal").alias("is_goal"),
        F.coalesce(F.col("s.first_time"), F.lit(False)).alias("first_time"),
        F.col("under_pressure"),
        F.coalesce(F.col("s.follows_dribble"), F.lit(False)).alias("follows_dribble"),
        F.col("s.key_pass_id").isNotNull().alias("follows_key_pass"),
        (F.col("s.type.name") == "Open Play").alias("open_play"),
        F.col("play_pattern.name").alias("play_pattern"),
    ).dropDuplicates(["event_id"])


def build_passes_table(cleaned: DataFrame) -> DataFrame:
    passes = cleaned.filter(F.col("type.name") == "Pass").withColumnRenamed("pass", "p")
    end = F.col("p.end_location")
    return passes.select(
        F.col("id").alias("event_id"),
        "match_id",
        F.col("team.id").alias("team_id"),
        F.col("player.id").alias("player_id"),
        F.col("p.recipient.id").alias("recipient_id"),
        "period", "minute", "second",
        F.col("location_x").alias("x"),
        F.col("location_y").alias("y"),
        F.when(F.size(end) >= 1, end.getItem(0)).alias("end_x"),
        F.when(F.size(end) >= 2, end.getItem(1)).alias("end_y"),
        F.col("p.length").alias("length"),
        F.col("p.angle").alias("angle"),
        F.col("p.height.name").alias("height"),
        F.col("p.body_part.name").alias("body_part"),
        F.col("p.type.name").alias("pass_type"),
        F.coalesce(F.col("p.outcome.name"), F.lit("Complete")).alias("outcome"),
        # In StatsBomb a pass with no outcome key is a completed pass.
        F.col("p.outcome.name").isNull().alias("is_completed"),
        F.col("under_pressure"),
    ).dropDuplicates(["event_id"])


def build_matches_table(spark: SparkSession, competition_id: int, season_id: int) -> DataFrame:
    path = s3a_path(settings.key_matches(competition_id, season_id))
    df = spark.read.schema(schemas.MATCH).option("multiLine", "true").json(path)
    return df.select(
        F.col("match_id").cast("int").alias("match_id"),
        F.col("competition.competition_id").alias("competition_id"),
        F.col("season.season_id").alias("season_id"),
        F.col("competition.competition_name").alias("competition_name"),
        F.col("season.season_name").alias("season_name"),
        F.to_date("match_date").alias("match_date"),
        F.col("kick_off").alias("kick_off"),
        F.col("home_team.home_team_id").alias("home_team_id"),
        F.col("home_team.home_team_name").alias("home_team"),
        F.col("away_team.away_team_id").alias("away_team_id"),
        F.col("away_team.away_team_name").alias("away_team"),
        "home_score", "away_score",
        F.col("stadium.name").alias("stadium"),
        F.col("referee.name").alias("referee"),
    ).dropDuplicates(["match_id"])


def build_players_table(spark: SparkSession, competition_id: int, season_id: int,
                        match_ids: List[int]) -> DataFrame:
    paths = [s3a_path(settings.key_lineups(competition_id, season_id, m)) for m in match_ids]
    raw = spark.read.schema(schemas.LINEUP).option("multiLine", "true").json(paths)
    players = (
        raw.select(F.explode("lineup").alias("p"))
        .select(
            F.col("p.player_id").alias("player_id"),
            F.coalesce(F.col("p.player_nickname"), F.col("p.player_name")).alias("player_name"),
            F.col("p.country.name").alias("country"),
        )
        .filter(F.col("player_id").isNotNull())
        .dropDuplicates(["player_id"])
    )
    return players


# ─────────────── warehouse write helpers (idempotent per match) ──────────
def _delete_for_matches(table: str, match_ids: List[int]) -> None:
    if not match_ids:
        return
    ids = ",".join(str(int(m)) for m in match_ids)
    db.execute(f"DELETE FROM {table} WHERE match_id IN ({ids})")


def _append_new_dim(df: DataFrame, table: str, key: str) -> int:
    """Append only rows whose key is not already present (for global dims)."""
    pdf = df.toPandas()
    if pdf.empty:
        return 0
    existing = db.read_sql(f"SELECT {key} FROM {table}")
    if not existing.empty:
        pdf = pdf[~pdf[key].isin(set(existing[key]))]
    if pdf.empty:
        return 0
    return db.write_df(pdf, table.split(".")[1], schema=table.split(".")[0], if_exists="append")


def run(full: bool = False, run_id: str | None = None) -> dict:
    run_id = run_id or new_run_id()
    log = get_logger("transform", run_id)
    warehouse.bootstrap()
    spark = get_spark("football-transform")

    summary = {"matches": 0, "events": 0, "shots": 0, "passes": 0,
               "teams_added": 0, "players_added": 0, "by_competition": []}

    with stage_metrics(run_id, "transform") as metric:
        for competition_id, season_id in settings.SOURCE.competitions:
            match_ids = _matches_to_process(competition_id, season_id, full)
            if not match_ids:
                log_event(log, "no new matches to transform",
                          competition_id=competition_id, season_id=season_id)
                continue

            log_event(log, "transforming", competition_id=competition_id,
                      season_id=season_id, n_matches=len(match_ids))

            events_raw = read_events(spark, competition_id, season_id, match_ids)
            cleaned, stats = clean_events(events_raw, log)
            cleaned = cleaned.cache()

            events_t = build_events_table(cleaned)
            shots_t = build_shots_table(cleaned)
            passes_t = build_passes_table(cleaned)
            matches_t = build_matches_table(spark, competition_id, season_id) \
                .filter(F.col("match_id").isin(match_ids))
            players_t = build_players_table(spark, competition_id, season_id, match_ids)

            teams_t = (
                events_t.select("team_id").join(cleaned.select(
                    F.col("team.id").alias("team_id"), F.col("team.name").alias("team_name")),
                    on="team_id", how="left")
                .select("team_id", "team_name").dropna(subset=["team_id"])
                .dropDuplicates(["team_id"])
            )

            n_events = events_t.count()
            n_shots = shots_t.count()
            n_passes = passes_t.count()

            # Idempotent fact writes: clear processed matches, then append.
            _delete_for_matches("structured.events", match_ids)
            _delete_for_matches("structured.shots", match_ids)
            _delete_for_matches("structured.passes", match_ids)
            _delete_for_matches("structured.matches", match_ids)

            write_jdbc(events_t, "structured.events", mode="append")
            write_jdbc(shots_t, "structured.shots", mode="append")
            write_jdbc(passes_t, "structured.passes", mode="append")
            write_jdbc(matches_t, "structured.matches", mode="append")

            teams_added = _append_new_dim(teams_t, "structured.teams", "team_id")
            players_added = _append_new_dim(players_t, "structured.players", "player_id")

            # Per-match transform lineage (drives incremental runs).
            per_match = events_t.groupBy("match_id").count().toPandas()
            for _, row in per_match.iterrows():
                warehouse.record_transform(int(row["match_id"]), competition_id,
                                           season_id, run_id, int(row["count"]))

            cleaned.unpersist()
            summary["matches"] += len(match_ids)
            summary["events"] += n_events
            summary["shots"] += n_shots
            summary["passes"] += n_passes
            summary["teams_added"] += teams_added
            summary["players_added"] += players_added
            summary["by_competition"].append({
                "competition_id": competition_id, "season_id": season_id,
                "matches": len(match_ids), "events": n_events,
                "shots": n_shots, "passes": n_passes, **stats,
            })
            log_event(log, "competition transformed", competition_id=competition_id,
                      season_id=season_id, events=n_events, shots=n_shots, passes=n_passes)

        metric.rows_out = summary["events"]
        metric.detail = summary

    spark.stop()
    log_event(log, "transform complete", **{k: v for k, v in summary.items()
                                            if k != "by_competition"})
    return summary


def main() -> None:
    ap = argparse.ArgumentParser(description="Transform raw StatsBomb JSON into structured tables.")
    ap.add_argument("--full", action="store_true",
                    help="Rebuild all configured competitions (ignore transform_log).")
    ap.add_argument("--run-id", default=None)
    args = ap.parse_args()
    run(full=args.full, run_id=args.run_id)


if __name__ == "__main__":
    main()
