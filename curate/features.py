"""Shot feature engineering for the xG model.

Pure functions over the StatsBomb 120x80 pitch so they are trivially
unit-testable. Coordinates are in StatsBomb pitch units (yards); the goal is
at x=120 and spans y in [36, 44] (an 8-yard mouth) centred on y=40.
"""
from __future__ import annotations

import math
from typing import Optional

import numpy as np
import pandas as pd

GOAL_X = 120.0
GOAL_CENTER_Y = 40.0
POST_LEFT_Y = 36.0
POST_RIGHT_Y = 44.0

# Order matters: this is the model's feature vector definition.
FEATURE_COLUMNS = [
    "distance",
    "angle",
    "is_header",
    "under_pressure",
    "first_time",
    "follows_key_pass",
    "is_penalty",
]


def distance_to_goal(x: float, y: float) -> float:
    """Euclidean distance from (x, y) to the goal centre (120, 40)."""
    return math.hypot(GOAL_X - x, GOAL_CENTER_Y - y)


def goal_angle(x: float, y: float) -> float:
    """Angle (radians) subtended by the goal mouth as seen from (x, y).

    Wider angle (more open goal mouth) -> easier chance. Returns 0 when the
    shot is on the goal line beyond the posts (degenerate geometry).
    """
    v1x, v1y = GOAL_X - x, POST_LEFT_Y - y
    v2x, v2y = GOAL_X - x, POST_RIGHT_Y - y
    dot = v1x * v2x + v1y * v2y
    cross = v1x * v2y - v1y * v2x
    angle = abs(math.atan2(cross, dot))
    if math.isnan(angle):
        return 0.0
    return angle


def build_shot_features(shots: pd.DataFrame) -> pd.DataFrame:
    """Given the structured.shots frame, return a frame with model features.

    Expects columns: x, y, body_part, under_pressure, first_time,
    follows_key_pass, shot_type. Rows with no location are dropped (a shot
    with no location can't be scored geometrically); the caller logs the count.
    """
    df = shots.copy()
    df = df[df["x"].notna() & df["y"].notna()].copy()

    df["distance"] = df.apply(lambda r: distance_to_goal(r["x"], r["y"]), axis=1)
    df["angle"] = df.apply(lambda r: goal_angle(r["x"], r["y"]), axis=1)
    df["is_header"] = (df["body_part"] == "Head").astype(int)
    df["under_pressure"] = df["under_pressure"].fillna(False).astype(int)
    df["first_time"] = df["first_time"].fillna(False).astype(int)
    df["follows_key_pass"] = df["follows_key_pass"].fillna(False).astype(int)
    df["is_penalty"] = (df["shot_type"] == "Penalty").astype(int)
    return df
