"""Explicit Spark schemas for the StatsBomb raw JSON.

We define schemas explicitly rather than letting Spark infer them. StatsBomb
events are deeply nested with many optional keys and occasionally inconsistent
numeric types; an explicit schema makes reads cheap, deterministic, and robust
to missing fields (absent keys simply become null). This is the same approach
you'd take in an AWS Glue job for messy semi-structured input.
"""
from __future__ import annotations

from pyspark.sql.types import (
    ArrayType, BooleanType, DoubleType, IntegerType, LongType, StringType,
    StructField, StructType,
)


def _id_name() -> StructType:
    return StructType([
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
    ])


SHOT = StructType([
    StructField("statsbomb_xg", DoubleType(), True),
    StructField("end_location", ArrayType(DoubleType()), True),
    StructField("key_pass_id", StringType(), True),
    StructField("follows_dribble", BooleanType(), True),
    StructField("first_time", BooleanType(), True),
    StructField("one_on_one", BooleanType(), True),
    StructField("open_goal", BooleanType(), True),
    StructField("deflected", BooleanType(), True),
    StructField("body_part", _id_name(), True),
    StructField("technique", _id_name(), True),
    StructField("type", _id_name(), True),
    StructField("outcome", _id_name(), True),
])

PASS = StructType([
    StructField("recipient", _id_name(), True),
    StructField("length", DoubleType(), True),
    StructField("angle", DoubleType(), True),
    StructField("end_location", ArrayType(DoubleType()), True),
    StructField("height", _id_name(), True),
    StructField("body_part", _id_name(), True),
    StructField("type", _id_name(), True),
    StructField("outcome", _id_name(), True),
    StructField("cross", BooleanType(), True),
    StructField("switch", BooleanType(), True),
    StructField("through_ball", BooleanType(), True),
    StructField("shot_assist", BooleanType(), True),
    StructField("goal_assist", BooleanType(), True),
])

EVENT = StructType([
    StructField("id", StringType(), True),
    StructField("index", LongType(), True),
    StructField("period", IntegerType(), True),
    StructField("timestamp", StringType(), True),
    StructField("minute", IntegerType(), True),
    StructField("second", IntegerType(), True),
    StructField("type", _id_name(), True),
    StructField("possession", IntegerType(), True),
    StructField("possession_team", _id_name(), True),
    StructField("play_pattern", _id_name(), True),
    StructField("team", _id_name(), True),
    StructField("player", _id_name(), True),
    StructField("position", _id_name(), True),
    StructField("location", ArrayType(DoubleType()), True),
    StructField("duration", DoubleType(), True),
    StructField("under_pressure", BooleanType(), True),
    StructField("out", BooleanType(), True),
    StructField("related_events", ArrayType(StringType()), True),
    StructField("shot", SHOT, True),
    StructField("pass", PASS, True),
])

MATCH = StructType([
    StructField("match_id", LongType(), True),
    StructField("match_date", StringType(), True),
    StructField("kick_off", StringType(), True),
    StructField("competition", StructType([
        StructField("competition_id", IntegerType(), True),
        StructField("competition_name", StringType(), True),
    ]), True),
    StructField("season", StructType([
        StructField("season_id", IntegerType(), True),
        StructField("season_name", StringType(), True),
    ]), True),
    StructField("home_team", StructType([
        StructField("home_team_id", IntegerType(), True),
        StructField("home_team_name", StringType(), True),
    ]), True),
    StructField("away_team", StructType([
        StructField("away_team_id", IntegerType(), True),
        StructField("away_team_name", StringType(), True),
    ]), True),
    StructField("home_score", IntegerType(), True),
    StructField("away_score", IntegerType(), True),
    StructField("stadium", _id_name(), True),
    StructField("referee", _id_name(), True),
])

LINEUP = StructType([
    StructField("team_id", IntegerType(), True),
    StructField("team_name", StringType(), True),
    StructField("lineup", ArrayType(StructType([
        StructField("player_id", IntegerType(), True),
        StructField("player_name", StringType(), True),
        StructField("player_nickname", StringType(), True),
        StructField("jersey_number", IntegerType(), True),
        StructField("country", _id_name(), True),
    ])), True),
])
