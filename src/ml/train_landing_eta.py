"""Trening landing_eta (SageMaker script mode albo lokalnie): krok 1 y_land, krok 2 eta_min.

Wejście: katalogi z Parquet z ml/landing_eta/v=<D>/{train,validation,test} (prepare_landing_eta.py).
W SageMakerze kanały train/validation/test trafiają do SM_CHANNEL_*, a model do SM_MODEL_DIR.

Wybór hiperparametrów: n_trials losowych kombinacji z GRID, każda z early stopping na validation;
wygrywa najlepszy wynik na validation (krok 1: logloss, krok 2: MAE). Test liczony raz, na końcu,
tylko dla wybranych modeli. Wyniki: metrics.json i linie "metryka=wartość" (dla CloudWatch).

Lokalnie, z katalogu głównego repo:
    PYTHONPATH=src .venv/bin/python -m ml.train_landing_eta --train D/train --validation D/validation \
        --test D/test --model-dir /tmp/model
"""
import argparse
import itertools
import json
import os
import random

import joblib
import lightgbm as lgb
import numpy as np
import pandas as pd
from sklearn.metrics import (accuracy_score, average_precision_score, balanced_accuracy_score, f1_score, log_loss,
                             mean_absolute_error, median_absolute_error, precision_score, r2_score,
                             recall_score, roc_auc_score, roc_curve)

KEYS = ["event_id", "event_time", "icao24", "flight_id"]
LABELS = ["y_land", "eta_min", "touchdown_estimated"]
CATEGORICAL = ["airport", "callsign_prefix", "weather_code"]
MIN_PREFIX_ROWS = 1000  # rzadsze linie lotnicze -> OTHER (spec: grupowanie przy treningu)
GRID = {
    "learning_rate": [0.03, 0.1],
    "num_leaves": [31, 63, 127],
    "min_child_samples": [20, 100],
    "reg_lambda": [0.0, 1.0],
}


def fit_encoding(train):
    """Kategorie z train: lista częstych prefiksów i kategorie każdej kolumny kategorycznej."""
    counts = train["callsign_prefix"].value_counts()
    prefixes = sorted(counts[counts >= MIN_PREFIX_ROWS].index)
    grouped = train["callsign_prefix"].where(train["callsign_prefix"].isin(prefixes), "OTHER")
    cats = {
        "airport": sorted(train["airport"].dropna().unique()),
        "callsign_prefix": sorted(grouped.unique()),
        "weather_code": sorted(train["weather_code"].dropna().unique()),
    }
    return {"prefixes": prefixes, "cats": cats}


def features(df, enc):
    """Macierz cech; wartości kategorii spoza train -> brak (LightGBM traktuje jak missing)."""
    X = df.drop(columns=KEYS + LABELS, errors="ignore")  # przy predykcji etykiet może nie być
    X["callsign_prefix"] = X["callsign_prefix"].where(X["callsign_prefix"].isin(enc["prefixes"]), "OTHER")
    for c in CATEGORICAL:
        cats = enc["cats"][c]
        X[c] = pd.Categorical(X[c].where(X[c].isin(cats)), categories=cats)
    return X.replace([np.inf, -np.inf], np.nan)


def candidates(n_trials, seed=0):
    grid = [dict(zip(GRID, values)) for values in itertools.product(*GRID.values())]
    return random.Random(seed).sample(grid, min(n_trials, len(grid)))


def tune(model_cls, metric, X, y, Xv, yv, n_trials):
    """Zwraca (najlepszy model, lista prób); metryka: mniejsza = lepsza."""
    best, trials = None, []
    for params in candidates(n_trials):
        m = model_cls(n_estimators=2000, metric=metric, random_state=0, verbose=-1, **params)
        m.fit(X, y, eval_X=(Xv,), eval_y=(yv,), callbacks=[lgb.early_stopping(50, verbose=False)])
        score = m.best_score_["valid_0"][metric]
        trials.append({**params, "best_iteration": m.best_iteration_, f"val_{metric}": score})
        if best is None or score < best[0]:
            best = (score, m)
    return best[1], trials


def best_threshold(y, p):
    """Próg z maksymalnym balanced accuracy = (TPR + 1 − FPR) / 2, czyli max(TPR − FPR)."""
    fpr, tpr, thresholds = roc_curve(y, p)
    return float(thresholds[np.argmax(tpr - fpr)])


def land_metrics(y, p, prefix, threshold):
    """Metryki rankingowe (bez progu) i decyzyjne przy progu wybranym na validation."""
    yhat = p >= threshold
    return {f"{prefix}_auc": roc_auc_score(y, p), f"{prefix}_pr_auc": average_precision_score(y, p),
            f"{prefix}_logloss": log_loss(y, p),
            f"{prefix}_acc": accuracy_score(y, yhat),
            f"{prefix}_bal_acc": balanced_accuracy_score(y, yhat),
            f"{prefix}_precision": precision_score(y, yhat, zero_division=0),
            f"{prefix}_recall": recall_score(y, yhat),
            f"{prefix}_f1": f1_score(y, yhat)}


def eta_metrics(df, pred, prefix):
    """Błędy modelu (minuty) oraz MAE modelu i naive_eta_min na wierszach, gdzie naive istnieje."""
    y = df["eta_min"].to_numpy()
    naive = df["naive_eta_min"].replace([np.inf, -np.inf], np.nan).to_numpy()
    has_naive = ~np.isnan(naive)
    return {
        f"{prefix}_mae": mean_absolute_error(y, pred),
        f"{prefix}_rmse": float(np.sqrt(np.mean((y - pred) ** 2))),
        f"{prefix}_median_ae": median_absolute_error(y, pred),
        f"{prefix}_p90_ae": float(np.percentile(np.abs(y - pred), 90)),
        f"{prefix}_r2": r2_score(y, pred),
        f"{prefix}_mae_where_naive": mean_absolute_error(y[has_naive], pred[has_naive]),
        f"{prefix}_naive_mae": mean_absolute_error(y[has_naive], naive[has_naive]),
    }


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--train", default=os.environ.get("SM_CHANNEL_TRAIN"))
    p.add_argument("--validation", default=os.environ.get("SM_CHANNEL_VALIDATION"))
    p.add_argument("--test", default=os.environ.get("SM_CHANNEL_TEST"))
    p.add_argument("--model-dir", default=os.environ.get("SM_MODEL_DIR"))
    p.add_argument("--n-trials", type=int, default=8)
    a = p.parse_args()

    train, val, test = (pd.read_parquet(d) for d in (a.train, a.validation, a.test))
    enc = fit_encoding(train)
    X, Xv, Xt = (features(df, enc) for df in (train, val, test))
    metrics = {}

    # Krok 1: czy wyląduje na tym lotnisku
    clf, clf_trials = tune(lgb.LGBMClassifier, "binary_logloss", X, train["y_land"], Xv, val["y_land"], a.n_trials)
    base_rate = train["y_land"].mean()
    threshold = best_threshold(val["y_land"], clf.predict_proba(Xv)[:, 1])  # wybrany na val, stosowany na test
    metrics["land_threshold"] = threshold
    for name, df, Xs in (("val", val, Xv), ("test", test, Xt)):
        metrics |= land_metrics(df["y_land"], clf.predict_proba(Xs)[:, 1], f"land_{name}", threshold)
        metrics[f"land_{name}_baseline_logloss"] = log_loss(df["y_land"], np.full(len(df), base_rate))

    # Krok 2: minuty do przyziemienia, tylko wiersze y_land = 1
    land = [df["y_land"] == 1 for df in (train, val, test)]
    reg, reg_trials = tune(lgb.LGBMRegressor, "l1", X[land[0]], train.loc[land[0], "eta_min"],
                           Xv[land[1]], val.loc[land[1], "eta_min"], a.n_trials)
    for name, df, Xs, mask in (("val", val, Xv, land[1]), ("test", test, Xt, land[2])):
        metrics |= eta_metrics(df[mask], reg.predict(Xs[mask]), f"eta_{name}")

    for k, v in metrics.items():
        print(f"{k}={v:.4f}")
    os.makedirs(a.model_dir, exist_ok=True)
    joblib.dump({"land": clf, "land_threshold": threshold, "eta": reg, "encoding": enc,
                 "features": list(X.columns)},
                os.path.join(a.model_dir, "model.joblib"))
    with open(os.path.join(a.model_dir, "metrics.json"), "w") as f:
        json.dump({"metrics": metrics, "land_trials": clf_trials, "eta_trials": reg_trials,
                   "rows": {"train": len(train), "validation": len(val), "test": len(test)}}, f, indent=2)


if __name__ == "__main__":
    main()
