"""Unit tests for the xG shot-feature engineering (pure, no Spark/DB)."""
import math

import pandas as pd

from curate.features import (
    FEATURE_COLUMNS, build_shot_features, distance_to_goal, goal_angle,
)


def test_distance_to_goal_centre_is_along_x():
    # On the goal-centre line, distance is just the x gap.
    assert distance_to_goal(108.0, 40.0) == 12.0
    assert distance_to_goal(120.0, 40.0) == 0.0


def test_distance_increases_with_offset():
    assert distance_to_goal(100.0, 20.0) > distance_to_goal(100.0, 40.0)


def test_goal_angle_widens_closer_and_central():
    central_close = goal_angle(114.0, 40.0)
    central_far = goal_angle(80.0, 40.0)
    wide_off = goal_angle(114.0, 5.0)
    assert central_close > central_far          # closer => wider angle
    assert central_close > wide_off             # central => wider than tight angle
    assert central_close > 0


def test_goal_angle_handles_post_line():
    # Degenerate geometry must not blow up.
    assert goal_angle(120.0, 40.0) >= 0.0


def test_build_shot_features_columns_and_values():
    shots = pd.DataFrame({
        "x": [110.0, 90.0, None],
        "y": [40.0, 20.0, 40.0],
        "body_part": ["Right Foot", "Head", "Left Foot"],
        "under_pressure": [True, None, False],
        "first_time": [True, False, None],
        "follows_key_pass": [True, False, False],
        "shot_type": ["Open Play", "Penalty", "Open Play"],
    })
    feats = build_shot_features(shots)
    # Row with no location is dropped.
    assert len(feats) == 2
    for col in FEATURE_COLUMNS:
        assert col in feats.columns
    first = feats.iloc[0]
    assert first["is_header"] == 0
    assert first["under_pressure"] == 1
    assert first["is_penalty"] == 0
    second = feats.iloc[1]
    assert second["is_header"] == 1
    assert second["is_penalty"] == 1
    assert second["under_pressure"] == 0  # null coerced to 0
