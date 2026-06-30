"""Unit tests for the data-quality framework (pure, no Spark/DB)."""
import pandas as pd
import pytest

from quality.validation import (
    CRITICAL, WARNING, DataQualityError,
    check_not_null, check_range, check_referential, check_row_count, check_unique,
)
from quality.checks import build_structured_report


def test_check_not_null():
    df = pd.DataFrame({"a": [1, None, 3]})
    assert not check_not_null(df, "a").passed
    assert check_not_null(pd.DataFrame({"a": [1, 2]}), "a").passed
    # Missing column fails (and is flagged, not crashed).
    assert not check_not_null(df, "missing").passed


def test_check_unique():
    assert not check_unique(pd.DataFrame({"k": [1, 1, 2]}), "k").passed
    assert check_unique(pd.DataFrame({"k": [1, 2, 3]}), "k").passed


def test_check_referential_detects_orphans():
    child = pd.DataFrame({"fk": [1, 2, 99]})
    parent = pd.DataFrame({"pk": [1, 2, 3]})
    res = check_referential(child, "fk", parent, "pk")
    assert not res.passed
    assert res.observed == 1
    assert check_referential(pd.DataFrame({"fk": [1, 2]}), "fk", parent, "pk").passed


def test_check_row_count_bounds():
    df = pd.DataFrame({"a": range(5)})
    assert check_row_count(df, min_rows=1).passed
    assert not check_row_count(df, min_rows=10).passed
    assert not check_row_count(df, min_rows=1, max_rows=3).passed


def test_check_range():
    df = pd.DataFrame({"xg": [0.1, 0.9, 1.5]})
    assert not check_range(df, "xg", 0.0, 1.0).passed
    assert check_range(pd.DataFrame({"xg": [0.1, 0.9]}), "xg", 0.0, 1.0).passed


def _good_tables():
    return dict(
        matches=pd.DataFrame({"match_id": [1]}),
        teams=pd.DataFrame({"team_id": [10]}),
        players=pd.DataFrame({"player_id": [100]}),
        events=pd.DataFrame({"event_id": ["a", "b"], "match_id": [1, 1],
                             "type": ["Pass", "Shot"], "location_x": [50.0, 110.0],
                             "location_y": [40.0, 40.0]}),
        shots=pd.DataFrame({"event_id": ["b"], "match_id": [1], "statsbomb_xg": [0.2]}),
        passes=pd.DataFrame({"event_id": ["a"], "match_id": [1]}),
    )


def test_structured_report_passes_on_good_data():
    report = build_structured_report(_good_tables())
    assert report.passed
    assert report.critical_failures == []
    report.raise_if_failed()  # must not raise


def test_structured_report_fails_loudly_on_bad_data():
    tables = _good_tables()
    tables["events"] = pd.DataFrame({
        "event_id": ["a", "a", "c"],     # duplicate + ...
        "match_id": [1, 99, None],       # orphan (99) + null
        "type": ["Pass", "Shot", None],  # null type
        "location_x": [50.0, 110.0, 60.0],
        "location_y": [40.0, 40.0, 40.0],
    })
    report = build_structured_report(tables)
    assert not report.passed
    names = {r.check_name for r in report.critical_failures}
    assert "not_null[match_id]" in names
    assert "unique[event_id]" in names
    assert any(n.startswith("referential[match_id") for n in names)
    with pytest.raises(DataQualityError):
        report.raise_if_failed()
