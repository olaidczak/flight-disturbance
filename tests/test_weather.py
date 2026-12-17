"""Unit tests for ML tasks 2 and 3 (airport_weather_t60): split, training, serving, registry rules (no AWS).

Run from repository root:
    PYTHONPATH=src pytest -q tests/test_weather.py
"""
import io
import json
import sys

import numpy as np
import pandas as pd
import pytest

from ml import inference_weather, prepare_weather
from ml import train_weather as t
from ml.register_weather import decide, evaluate


def gold(n, seed, start="2026-12-01"):
    """Synthetic rows every 15 min; low visibility now tends to stay low (signal for y_vis)."""
    rng = np.random.default_rng(seed)
    vis = rng.choice([1.0, 2.0, 10.0, 16.0], n, p=[0.1, 0.1, 0.4, 0.4])
    ceiling = np.where(rng.uniform(size=n) < 0.2, np.nan, rng.uniform(0.1, 3.0, n))
    y_vis = np.where(rng.uniform(size=n) < 0.85, vis < 3, rng.uniform(size=n) < 0.5).astype(float)
    return pd.DataFrame({
        "event_id": [f"e{i}" for i in range(n)],
        "event_time": pd.Timestamp(start) + pd.to_timedelta(15 * np.arange(n), unit="min"),
        "station": rng.choice(["EPWA", "EPKK"], n),
        "visibility": vis, "cloud_ceiling": ceiling,
        "humidity": rng.uniform(50, 100, n),
        "weather_code": rng.choice([1000, 2100], n).astype("int32"),
        "visibility_change_30min": np.where(np.arange(n) % 9 == 0, np.inf, rng.normal(0, 1, n)),
        "y_vis": y_vis,
        "y_ceil": np.where(np.isnan(ceiling), np.nan, (ceiling < 0.5).astype(float)),
    })


def test_split_by_day_with_60_min_gap_before_each_boundary():
    df = gold(96 * 3, 0)  # 2026-12-01 .. 12-03, every 15 min
    parts = prepare_weather.split(df, "2026-12-01", "2026-12-02")
    train_last, val_last = parts["train"]["event_time"].max(), parts["validation"]["event_time"].max()
    assert train_last == pd.Timestamp("2026-12-01 22:45")  # 23:00 and later would label from 12-02
    assert val_last == pd.Timestamp("2026-12-02 22:45")
    assert parts["test"]["event_time"].min() == pd.Timestamp("2026-12-03 00:00")
    assert parts["validation"]["event_time"].min() == pd.Timestamp("2026-12-02 00:00")


def test_persistence_treats_no_ceiling_as_not_low():
    df = pd.DataFrame({"visibility": [1.0, 5.0, np.nan], "cloud_ceiling": [0.2, np.nan, 1.0]})
    assert list(t.persistence(df, "y_vis")) == [True, False, False]
    assert list(t.persistence(df, "y_ceil")) == [True, False, False]


@pytest.fixture(scope="module", params=["y_vis", "y_ceil"])
def trained(request, tmp_path_factory):
    d = tmp_path_factory.mktemp(request.param)
    for name, seed in (("train", 0), ("validation", 1), ("test", 2)):
        (d / name).mkdir()
        gold(3000, seed).to_parquet(d / name / "part-0.parquet")
    argv = sys.argv
    sys.argv = ["train", "--label", request.param, "--train", str(d / "train"), "--validation", str(d / "validation"),
                "--test", str(d / "test"), "--model-dir", str(d / "model"), "--n-trials", "2"]
    try:
        t.main()
    finally:
        sys.argv = argv
    return request.param, d / "model"


def test_training_writes_model_and_metrics(trained):
    label, model_dir = trained
    out = json.loads((model_dir / "metrics.json").read_text())
    assert out["label"] == label and len(out["trials"]) == 2
    m = out["metrics"]
    for k in ("test_auc", "test_bal_acc", "test_baseline_logloss", "test_persistence_bal_acc"):
        assert k in m
    assert out["rows"]["test"] == gold(3000, 2)[label].notna().sum()  # null labels dropped
    if label == "y_vis":  # synthetic signal: y_vis follows current visibility
        assert m["test_logloss"] < m["test_baseline_logloss"]


def test_serving_round_trip_without_labels(trained):
    label, model_dir = trained
    model = inference_weather.model_fn(str(model_dir))
    buf = io.BytesIO()
    gold(100, 3).drop(columns=t.LABELS).to_parquet(buf)
    body, ctype = inference_weather.output_fn(
        inference_weather.predict_fn(inference_weather.input_fn(buf.getvalue(), inference_weather.PARQUET), model),
        inference_weather.PARQUET)
    out = pd.read_parquet(io.BytesIO(body))
    assert list(out.columns) == inference_weather.OUT_KEYS + [f"p_{label}", f"{label}_pred"]
    assert len(out) == 100 and set(out[f"{label}_pred"]) <= {0, 1}


def test_registry_evaluate_matches_training_metrics(trained):
    label, model_dir = trained
    model = inference_weather.model_fn(str(model_dir))
    m = evaluate(model, gold(3000, 2))  # same rows as the training job's test set
    trained_m = json.loads((model_dir / "metrics.json").read_text())["metrics"]
    for k in ("test_logloss", "test_bal_acc", "test_persistence_bal_acc"):
        assert m[k] == pytest.approx(trained_m[k])


NEW = {"test_logloss": 0.20, "test_baseline_logloss": 0.30, "test_bal_acc": 0.80, "test_persistence_bal_acc": 0.75}


def test_decide_requires_beating_base_rate_and_persistence():
    assert decide(NEW) == (True, [])
    approved, reasons = decide(NEW | {"test_bal_acc": 0.70})
    assert not approved and "persystencji" in reasons[0]


def test_decide_champion_tolerance():
    assert decide(NEW, {"test_logloss": 0.197})[0]  # 1.5% worse: within 2%
    assert not decide(NEW, {"test_logloss": 0.19})[0]
