"""Unit tests for ml.inference and ml.register_landing_eta (no AWS).

Run from repository root:
    PYTHONPATH=src pytest -q tests/test_landing_eta_registry.py
"""
import io
import sys

import joblib
import pandas as pd
import pytest

from ml import inference
from ml import train_landing_eta as t
from ml.register_landing_eta import decide, evaluate
from test_train_landing_eta import gold


@pytest.fixture(scope="module")
def model_dir(tmp_path_factory):
    d = tmp_path_factory.mktemp("data")
    for name, seed in (("train", 0), ("validation", 1), ("test", 2)):
        (d / name).mkdir()
        gold(3000, seed).to_parquet(d / name / "part-0.parquet")
    argv = sys.argv
    sys.argv = ["train", "--train", str(d / "train"), "--validation", str(d / "validation"),
                "--test", str(d / "test"), "--model-dir", str(d / "model"), "--n-trials", "1"]
    try:
        t.main()
    finally:
        sys.argv = argv
    return d / "model"


def test_serving_round_trip_without_labels(model_dir):
    model = inference.model_fn(str(model_dir))
    df = gold(200, 3).drop(columns=t.LABELS)
    buf = io.BytesIO()
    df.to_parquet(buf)
    body, content_type = inference.output_fn(
        inference.predict_fn(inference.input_fn(buf.getvalue(), inference.PARQUET), model), inference.PARQUET)
    out = pd.read_parquet(io.BytesIO(body))
    assert content_type == inference.PARQUET
    assert list(out.columns) == inference.OUT_KEYS + ["p_land", "land", "eta_min_pred"]
    assert len(out) == 200 and out["p_land"].between(0, 1).all()
    assert out.loc[~out["land"], "eta_min_pred"].isna().all()
    assert out.loc[out["land"], "eta_min_pred"].notna().all()


def test_evaluate_matches_training_metrics(model_dir):
    model = joblib.load(model_dir / "model.joblib")
    m = evaluate(model, gold(3000, 2))  # same rows as the training job's test set
    trained = pd.read_json(model_dir / "metrics.json", typ="series")["metrics"]
    assert m["eta_mae"] == pytest.approx(trained["eta_test_mae"])
    assert m["land_logloss"] == pytest.approx(trained["land_test_logloss"])


NEW = {"eta_mae": 2.0, "eta_mae_where_naive": 2.0, "eta_naive_mae": 7.5,
       "land_logloss": 0.035, "land_baseline_logloss": 0.55}


def test_first_model_needs_only_to_beat_baselines():
    assert decide(NEW) == (True, [])
    approved, reasons = decide(NEW | {"eta_mae_where_naive": 8.0})
    assert not approved and "naive" in reasons[0]


def test_champion_comparison_uses_tolerance():
    assert decide(NEW, {"eta_mae": 1.97, "land_logloss": 0.035})[0]  # 1.5% worse: within 2%
    approved, reasons = decide(NEW, {"eta_mae": 1.90, "land_logloss": 0.035})
    assert not approved and reasons[0].startswith("eta_mae")
