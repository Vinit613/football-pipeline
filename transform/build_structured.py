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


def clean_and_flatten(df: DataFrame, log) -> Tuple[DataFrame, Dict[str, int]]:
    """Drop unusable events and flatten to an all-scalar DataFrame.

    Flattening *before* caching is the key to running the full competition in a
    small Spark heap: we extract every scalar we need (including the few nested
    shot/pass sub-fields) in one pass and drop the heavy nested structs and the
    ``related_events`` arrays, so the cached frame is small.
    """
    total = df.count()
    keyed = df.filter(F.col("id").isNotNull() & F.col("type.name").isNotNull())
    dropped = total - keyed.count()
    null_under_pressure = keyed.filter(F.col("under_pressure").isNull()).count()
    null_out = keyed.filter(F.col("out").isNull()).count()

    keyed = _location_cols(keyed)
    s_end, p_end = F.col("shot.end_location"), F.col("pass.end_location")
    flat = keyed.select(
        F.col("id").alias("event_id"),
        "match_id",
        F.col("index").cast("int").alias("event_index"),
        "period", "timestamp", "minute", "second",
        F.col("type.name").alias("type"),
        "possession",
        F.col("possession_team.id").alias("possession_team_id"),
        F.col("play_pattern.name").alias("play_pattern"),
        F.col("team.id").alias("team_id"),
        F.col("team.name").alias("team_name"),
        F.col("player.id").alias("player_id"),
        F.col("position.name").alias("position"),
        "location_x", "location_y", "duration",
        F.coalesce(F.col("under_pressure"), F.lit(False)).alias("under_pressure"),
        F.coalesce(F.col("out"), F.lit(False)).alias("out"),
        # shot sub-fields
        F.col("shot.statsbomb_xg").alias("shot_xg"),
        F.when(F.size(s_end) >= 1, s_end.getItem(0)).alias("shot_end_x"),
        F.when(F.size(s_end) >= 2, s_end.getItem(1)).alias("shot_end_y"),
        F.when(F.size(s_end) >= 3, s_end.getItem(2)).alias("shot_end_z"),
        F.col("shot.body_part.name").alias("shot_body_part"),
        F.col("shot.technique.name").alias("shot_technique"),
        F.col("shot.type.name").alias("shot_type"),
        F.col("shot.outcome.name").alias("shot_outcome"),
        F.coalesce(F.col("shot.first_time"), F.lit(False)).alias("shot_first_time"),
        F.coalesce(F.col("shot.follows_dribble"), F.lit(False)).alias("shot_follows_dribble"),
        F.col("shot.key_pass_id").isNotNull().alias("shot_follows_key_pass"),
        # pass sub-fields
        F.col("pass.recipient.id").alias("pass_recipient_id"),
        F.when(F.size(p_end) >= 1, p_end.getItem(0)).alias("pass_end_x"),
        F.when(F.size(p_end) >= 2, p_end.getItem(1)).alias("pass_end_y"),
        F.col("pass.length").alias("pass_length"),
        F.col("pass.angle").alias("pass_angle"),
        F.col("pass.height.name").alias("pass_height"),
        F.col("pass.body_part.name").alias("pass_body_part"),
        F.col("pass.type.name").alias("pass_type"),
        F.col("pass.outcome.name").alias("pass_outcome"),
    ).dropDuplicates(["event_id"])

    stats = {
        "events_in": total,
        "events_dropped_no_id_or_type": dropped,
        "coerced_under_pressure_null_to_false": null_under_pressure,
        "coerced_out_null_to_false": null_out,
    }
    log_event(log, "cleaned + flattened events", **stats)
    return flat, stats


def build_events_table(flat: DataFrame) -> DataFrame:
    return flat.select(
        "event_id", "match_id", "event_index", "period", "timestamp",
        "minute", "second", "type", "possession", "possession_team_id",
        "play_pattern", "team_id", "player_id", "position",
        "location_x", "location_y", "duration", "under_pressure", "out",
    )


def build_shots_table(flat: DataFrame) -> DataFrame:
    return flat.filter(F.col("type") == "Shot").select(
        "event_id", "match_id", "team_id", "player_id", "period", "minute", "second",
        F.col("location_x").alias("x"),
        F.col("location_y").alias("y"),
        F.col("shot_end_x").alias("end_x"),
        F.col("shot_end_y").alias("end_y"),
        F.col("shot_end_z").alias("end_z"),
        F.col("shot_xg").alias("statsbomb_xg"),
        F.col("shot_body_part").alias("body_part"),
        F.col("shot_technique").alias("technique"),
        F.col("shot_type").alias("shot_type"),
        F.col("shot_outcome").alias("outcome"),
        (F.col("shot_outcome") == "Goal").alias("is_goal"),
        F.col("shot_first_time").alias("first_time"),
        "under_pressure",
        F.col("shot_follows_dribble").alias("follows_dribble"),
        F.col("shot_follows_key_pass").alias("follows_key_pass"),
        (F.col("shot_type") == "Open Play").alias("open_play"),
        F.col("play_pattern").alias("play_pattern"),
    )


def build_passes_table(flat: DataFrame) -> DataFrame:
    return flat.filter(F.col("type") == "Pass").select(
        "event_id", "match_id", "team_id", "player_id",
        F.col("pass_recipient_id").alias("recipient_id"),
        "period", "minute", "second",
        F.col("location_x").alias("x"),
        F.col("location_y").alias("y"),
        F.col("pass_end_x").alias("end_x"),
        F.col("pass_end_y").alias("end_y"),
        F.col("pass_length").alias("length"),
        F.col("pass_angle").alias("angle"),
        F.col("pass_height").alias("height"),
        F.col("pass_body_part").alias("body_part"),
        F.col("pass_type").alias("pass_type"),
        F.coalesce(F.col("pass_outcome"), F.lit("Complete")).alias("outcome"),
        # In StatsBomb a pass with no outcome key is a completed pass.
        F.col("pass_outcome").isNull().alias("is_completed"),
        "under_pressure",
    )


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
            flat, stats = clean_and_flatten(events_raw, log)
            flat = flat.cache()

            events_t = build_events_table(flat)
            shots_t = build_shots_table(flat)
            passes_t = build_passes_table(flat)
            matches_t = build_matches_table(spark, competition_id, season_id) \
                .filter(F.col("match_id").isin(match_ids))
            players_t = build_players_table(spark, competition_id, season_id, match_ids)

            teams_t = (
                flat.select("team_id", "team_name")
                .dropna(subset=["team_id"]).dropDuplicates(["team_id"])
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

            flat.unpersist()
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
