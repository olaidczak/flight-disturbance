"""Trening airport_weather_t60 (SageMaker script mode albo lokalnie): klasyfikacja --label y_vis (zadanie 2)
albo y_ceil (zadanie 3) za 60 min.

Wejście: katalogi z Parquet z ml/airport_weather_t60/v=<D>/{train,validation,test} (prepare_weather.py);
wiersze z null w etykiecie są odrzucane. Wyszukiwanie hiperparametrów, próg i metryki jak w
train_landing_eta.py (krok 1). Baseline'y: stały base rate (logloss) i persystencja "za 60 min tak jak
teraz" (visibility < 3 km / cloud_ceiling < 0.5 km; brak pułapu = nie nisko).

Lokalnie, z katalogu głównego repo:
    PYTHONPATH=src .venv/bin/python -m ml.train_weather --label y_vis --train D/train --validation D/validation \
        --test D/test --model-dir /tmp/model
"""
import argparse
import json
import os

import joblib
import lightgbm as lgb
import numpy as np
import pandas as pd
from sklearn.metrics import balanced_accuracy_score, f1_score, log_loss

try:  # w kontenerze pliki leżą płasko, lokalnie w pakiecie ml
    from train_landing_eta import best_threshold, land_metrics, tune
except ImportError:
    from ml.train_landing_eta import best_threshold, land_metrics, tune

KEYS = ["event_id", "event_time"]
LABELS = ["y_vis", "y_ceil"]
CATEGORICAL = ["station", "weather_code"]
PERSISTENCE = {"y_vis": ("visibility", 3.0), "y_ceil": ("cloud_ceiling", 0.5)}  # progi ze specu


def fit_encoding(train):
    return {"cats": {c: sorted(train[c].dropna().unique()) for c in CATEGORICAL}}


def features(df, enc):
    """Macierz cech; wartości kategorii spoza train -> brak (LightGBM traktuje jak missing)."""
    X = df.drop(columns=KEYS + LABELS, errors="ignore")  # przy predykcji etykiet może nie być
    for c in CATEGORICAL:
        cats = enc["cats"][c]
        X[c] = pd.Categorical(X[c].where(X[c].isin(cats)), categories=cats)
    return X.replace([np.inf, -np.inf], np.nan)


def persistence(df, label):
    """Predykcja 0/1: stan za 60 min = stan teraz. NaN < próg daje False (brak pułapu = nie nisko)."""
    col, threshold = PERSISTENCE[label]
    return (df[col] < threshold).to_numpy()


def class_metrics(model, df, label, prefix):
    """Metryki modelu (jak land_* w zadaniu 1) i obu baseline'ów na wierszach z etykietą."""
    y = df[label]
    m = land_metrics(y, model["model"].predict_proba(features(df, model["encoding"])[model["features"]])[:, 1],
                     prefix, model["threshold"])
    m[f"{prefix}_baseline_logloss"] = log_loss(y, np.full(len(y), model["base_rate"]), labels=[0, 1])
    m[f"{prefix}_persistence_bal_acc"] = balanced_accuracy_score(y, persistence(df, label))
    m[f"{prefix}_persistence_f1"] = f1_score(y, persistence(df, label))
    return {k: float(v) for k, v in m.items()}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--label", choices=LABELS, required=True)
    p.add_argument("--train", default=os.environ.get("SM_CHANNEL_TRAIN"))
    p.add_argument("--validation", default=os.environ.get("SM_CHANNEL_VALIDATION"))
    p.add_argument("--test", default=os.environ.get("SM_CHANNEL_TEST"))
    p.add_argument("--model-dir", default=os.environ.get("SM_MODEL_DIR"))
    p.add_argument("--n-trials", type=int, default=8)
    a = p.parse_args()

    train, val, test = (pd.read_parquet(d).dropna(subset=[a.label]) for d in (a.train, a.validation, a.test))
    enc = fit_encoding(train)
    X, Xv = features(train, enc), features(val, enc)
    clf, trials = tune(lgb.LGBMClassifier, "binary_logloss", X, train[a.label], Xv, val[a.label], a.n_trials)
    model = {"model": clf, "label": a.label, "encoding": enc, "features": list(X.columns),
             "threshold": best_threshold(val[a.label], clf.predict_proba(Xv)[:, 1]),  # wybrany na val
             "base_rate": float(train[a.label].mean())}

    metrics = {"threshold": model["threshold"]}
    for name, df in (("val", val), ("test", test)):
        metrics |= class_metrics(model, df, a.label, name)
    for k, v in metrics.items():
        print(f"{k}={v:.4f}")
    os.makedirs(a.model_dir, exist_ok=True)
    joblib.dump(model, os.path.join(a.model_dir, "model.joblib"))
    with open(os.path.join(a.model_dir, "metrics.json"), "w") as f:
        json.dump({"label": a.label, "metrics": metrics, "trials": trials,
                   "rows": {"train": len(train), "validation": len(val), "test": len(test)}}, f, indent=2)


if __name__ == "__main__":
    main()
