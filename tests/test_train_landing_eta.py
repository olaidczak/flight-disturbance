"""Unit tests for ml.train_landing_eta on synthetic data (no AWS).

Run from repository root:
    PYTHONPATH=src pytest -q tests/test_train_landing_eta.py
"""
import json
import sys

import numpy as np
import pandas as pd

from ml import train_landing_eta as t


def gold(n, seed):
    rng = np.random.default_rng(seed)
    dist = rng.uniform(5, 100, n)
    y_land = (rng.uniform(size=n) < 0.3).astype(float)
    return pd.DataFrame({
        "event_id": [f"e{i}" for i in range(n)],
        "event_time": pd.Timestamp("2026-12-01") + pd.to_timedelta(np.arange(n), unit="s"),
        "icao24": "abc123", "flight_id": [f"f{i // 10}" for i in range(n)],
        "airport": rng.choice(["EPWA", "EPKK"], n),
        "dist_km": dist,
        "naive_eta_min": np.where(np.arange(n) % 7 == 0, np.inf, dist / 4),
        "callsign_prefix": rng.choice(["LOT", "RYR", "XYZ"], n, p=[0.6, 0.39, 0.01]),
        "weather_code": rng.choice([1000, 1100], n).astype("int32"),
        "visibility": np.where(np.arange(n) % 5 == 0, np.nan, 10.0),
        "y_land": y_land,
        "eta_min": np.where(y_land == 1, dist / 5 + rng.normal(0, 1, n), np.nan),
        "touchdown_estimated": np.where(y_land == 1, False, None),
    })


def test_features_drop_keys_and_labels_and_group_rare_prefixes():
    train = gold(5000, 0)
    enc = t.fit_encoding(train)
    X = t.features(train, enc)
    assert not set(t.KEYS + t.LABELS) & set(X.columns)
    assert enc["prefixes"] == ["LOT", "RYR"]  # XYZ has < MIN_PREFIX_ROWS rows
    assert set(X["callsign_prefix"].cat.categories) == {"LOT", "RYR", "OTHER"}
    assert not np.isinf(X["naive_eta_min"]).any()


def test_unseen_category_becomes_missing():
    enc = t.fit_encoding(gold(5000, 0))
    other = gold(10, 1).assign(airport="EPGD")
    assert t.features(other, enc)["airport"].isna().all()


def test_candidates_are_deterministic_and_from_grid():
    assert t.candidates(8) == t.candidates(8)
    assert len(t.candidates(100)) == 24
    assert all(c["num_leaves"] in t.GRID["num_leaves"] for c in t.candidates(8))


def test_best_threshold_maximizes_balanced_accuracy():
    y = np.array([0, 0, 0, 0, 1, 1])
    p = np.array([0.1, 0.2, 0.3, 0.6, 0.7, 0.9])
    assert t.best_threshold(y, p) == 0.7  # separates classes perfectly


def test_main_writes_model_and_metrics(tmp_path, monkeypatch):
    for name, seed in (("train", 0), ("validation", 1), ("test", 2)):
        (tmp_path / name).mkdir()
        gold(3000, seed).to_parquet(tmp_path / name / "part-0.parquet")
    model_dir = tmp_path / "model"
    monkeypatch.setattr(sys, "argv", ["train", "--train", str(tmp_path / "train"),
                                      "--validation", str(tmp_path / "validation"),
                                      "--test", str(tmp_path / "test"),
                                      "--model-dir", str(model_dir), "--n-trials", "2"])
    t.main()
    out = json.loads((model_dir / "metrics.json").read_text())
    assert len(out["land_trials"]) == 2 and len(out["eta_trials"]) == 2
    m = out["metrics"]
    assert m["eta_test_mae"] < m["eta_test_naive_mae"]  # signal: eta = dist/5, naive = dist/4
    for k in ("land_test_acc", "land_test_bal_acc", "land_test_precision", "land_test_recall", "land_test_f1",
              "eta_test_median_ae", "eta_test_p90_ae", "eta_test_r2"):
        assert k in m
    assert (model_dir / "model.joblib").exists()
