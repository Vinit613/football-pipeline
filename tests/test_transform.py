"""Unit tests for the PySpark transform logic, using the fixture events.

Exercises the messy-reality handling: dropping unkeyable events, coercing
flags that are only present when true, and classifying shots/passes.
"""
import pytest

from transform.build_structured import (
    build_passes_table, build_shots_table, clean_and_flatten,
)


@pytest.fixture()
def flat(sample_events_df):
    flat_df, stats = clean_and_flatten(sample_events_df, _NullLogger())
    return flat_df, stats


class _NullLogger:
    def info(self, *a, **k):
        pass


def test_clean_drops_unkeyable_events(flat):
    flat_df, stats = flat
    # 7 events in fixture; 2 are unusable (null id, null type) -> 5 remain.
    assert stats["events_in"] == 7
    assert stats["events_dropped_no_id_or_type"] == 2
    assert flat_df.count() == 5


def test_under_pressure_coerced_to_false(flat):
    flat_df, _ = flat
    row = flat_df.filter(flat_df.event_id == "p1").collect()[0]
    # p1 has no under_pressure key -> coerced to False, not null.
    assert row["under_pressure"] is False


def test_shots_table_classification(flat):
    flat_df, _ = flat
    shots = {r["event_id"]: r for r in build_shots_table(flat_df).collect()}
    assert set(shots) == {"s1", "s2"}

    s1 = shots["s1"]
    assert s1["is_goal"] is True
    assert s1["follows_key_pass"] is True      # has key_pass_id = "p1"
    assert s1["open_play"] is True
    assert s1["under_pressure"] is True
    assert s1["statsbomb_xg"] == pytest.approx(0.45)
    assert s1["end_z"] == pytest.approx(0.5)   # 3-element end_location parsed

    s2 = shots["s2"]
    assert s2["is_goal"] is False
    assert s2["body_part"] == "Head"
    assert s2["follows_key_pass"] is False


def test_passes_table_completion_logic(flat):
    flat_df, _ = flat
    passes = {r["event_id"]: r for r in build_passes_table(flat_df).collect()}
    assert set(passes) == {"p1", "p2"}
    # p1 has no outcome key -> completed; p2 has outcome "Incomplete".
    assert passes["p1"]["is_completed"] is True
    assert passes["p1"]["recipient_id"] == 11
    assert passes["p2"]["is_completed"] is False
    assert passes["p2"]["outcome"] == "Incomplete"
