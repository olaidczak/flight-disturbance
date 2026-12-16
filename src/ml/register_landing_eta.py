"""Rejestracja modelu landing_eta (zadanie 1) w grupie landing-eta; mechanika w registry.py.

Reguły (decide): challenger musi pobić baseline'y (naive_eta_min, stały base rate) i nie może być gorszy
od championa o więcej niż --tolerance (domyślnie 2%) w ETA MAE ani w land logloss.

Uruchomienie z katalogu głównego repo:
    PYTHONPATH=src .venv/bin/python -m ml.register_landing_eta --training-job <nazwa joba>
"""
import argparse

import numpy as np
from sklearn.metrics import log_loss

from ml.registry import register
from ml.train_landing_eta import eta_metrics, features, land_metrics


def evaluate(model, test):
    """Metryki jak w treningu (eta na wierszach y_land = 1) plus baseline base rate z tego zbioru."""
    X = features(test, model["encoding"])[model["features"]]
    y = test["y_land"]
    m = land_metrics(y, model["land"].predict_proba(X)[:, 1], "land", model["land_threshold"])
    landed = (y == 1).to_numpy()
    m |= eta_metrics(test[landed], model["eta"].predict(X[landed]), "eta")
    m["land_baseline_logloss"] = log_loss(y, np.full(len(y), y.mean()))
    return {k: float(v) for k, v in m.items()}


def decide(new, champion=None, tolerance=0.02):
    """Zwraca (approved, powody odrzucenia). Mniejsze = lepsze dla obu metryk."""
    reasons = []
    if new["eta_mae_where_naive"] >= new["eta_naive_mae"]:
        reasons.append(f"ETA MAE {new['eta_mae_where_naive']:.3f} nie lepsze od naive {new['eta_naive_mae']:.3f}")
    if new["land_logloss"] >= new["land_baseline_logloss"]:
        reasons.append(f"logloss {new['land_logloss']:.4f} nie lepszy od base rate {new['land_baseline_logloss']:.4f}")
    if champion:
        for k in ("eta_mae", "land_logloss"):
            if new[k] > champion[k] * (1 + tolerance):
                reasons.append(f"{k} {new[k]:.4f} gorsze od championa {champion[k]:.4f} (tolerancja {tolerance:.0%})")
    return not reasons, reasons


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--training-job", required=True)
    p.add_argument("--tolerance", type=float, default=0.02)
    a = p.parse_args()
    register(
        a.training_job,
        group="landing-eta",
        group_description="landing_eta: y_land + eta_min (LightGBM)",
        prefix="landing_eta",
        program="inference.py",
        code_files=["inference.py", "train_landing_eta.py", "requirements.txt"],
        evaluate=evaluate,
        decide=decide,
        summary={"eta_test_mae": "eta_mae", "land_test_logloss": "land_logloss", "land_test_bal_acc": "land_bal_acc"},
        tolerance=a.tolerance,
    )


if __name__ == "__main__":
    main()
