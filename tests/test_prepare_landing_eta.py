"""Unit tests for ml.prepare_landing_eta.split (no AWS).

Run from repository root:
    PYTHONPATH=src pytest -q tests/test_prepare_landing_eta.py
"""
import pandas as pd

from ml.prepare_landing_eta import days, split


def rows(flight_id, times, y_land=1.0):
    return [{"flight_id": flight_id, "event_time": pd.Timestamp(t), "y_land": y_land} for t in times]


DF = pd.DataFrame(
    rows("a", ["2026-12-08 10:00"])
    + rows("midnight", ["2026-12-08 23:50", "2026-12-09 00:10"])  # starts in train, ends in validation
    + rows("b", ["2026-12-10 12:00"], y_land=0.0)
    + rows("c", ["2026-12-12 08:00", "2026-12-12 08:01"])
    + rows("unknown", ["2026-12-12 09:00"], y_land=None)
)


def test_flight_stays_in_one_split_by_first_record():
    parts = split(DF, "2026-12-08", "2026-12-11")
    ids = {name: set(df["flight_id"]) for name, df in parts.items()}
    assert ids == {"train": {"a", "midnight"}, "validation": {"b"}, "test": {"c"}}
    assert len(parts["train"]) == 3  # both midnight rows went to train


def test_null_label_rows_dropped():
    parts = split(DF, "2026-12-08", "2026-12-11")
    assert all(df["y_land"].notna().all() for df in parts.values())
    assert "unknown" not in set(pd.concat(parts.values())["flight_id"])


def test_days_inclusive():
    assert list(days("2026-12-14", "2026-12-15")) == ["2026-12-14", "2026-12-15"]
