"""Rejestracja modeli airport_weather_t60 (zadanie 2: y_vis, zadanie 3: y_ceil); mechanika w registry.py.

Etykieta jest brana z hiperparametru "label" joba treningowego i wyznacza grupę w rejestrze.
Reguły (decide): challenger musi pobić stały base rate (logloss) i persystencję (balanced accuracy) oraz
nie może mieć logloss gorszego od championa o więcej niż --tolerance (domyślnie 2%).

Uruchomienie z katalogu głównego repo:
    PYTHONPATH=src .venv/bin/python -m ml.register_weather --training-job <nazwa joba>
"""
import argparse

import boto3

from ml.registry import REGION, register
from ml.train_weather import class_metrics

GROUPS = {"y_vis": "airport-weather-vis", "y_ceil": "airport-weather-ceil"}
DESCRIPTIONS = {"y_vis": "airport_weather_t60 zadanie 2: visibility < 3 km za 60 min (LightGBM)",
                "y_ceil": "airport_weather_t60 zadanie 3: cloud ceiling < 0.5 km za 60 min (LightGBM)"}


def evaluate(model, test):
    return class_metrics(model, test.dropna(subset=[model["label"]]), model["label"], "test")


def decide(new, champion=None, tolerance=0.02):
    """Zwraca (approved, powody odrzucenia)."""
    reasons = []
    if new["test_logloss"] >= new["test_baseline_logloss"]:
        reasons.append(f"logloss {new['test_logloss']:.4f} nie lepszy od base rate {new['test_baseline_logloss']:.4f}")
    if new["test_bal_acc"] <= new["test_persistence_bal_acc"]:
        reasons.append(f"bal_acc {new['test_bal_acc']:.4f} nie lepsze od persystencji "
                       f"{new['test_persistence_bal_acc']:.4f}")
    if champion and new["test_logloss"] > champion["test_logloss"] * (1 + tolerance):
        reasons.append(f"logloss {new['test_logloss']:.4f} gorszy od championa {champion['test_logloss']:.4f} "
                       f"(tolerancja {tolerance:.0%})")
    return not reasons, reasons


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--training-job", required=True)
    p.add_argument("--tolerance", type=float, default=0.02)
    a = p.parse_args()
    hps = boto3.client("sagemaker", region_name=REGION).describe_training_job(
        TrainingJobName=a.training_job)["HyperParameters"]
    label = hps["label"].strip('"')
    register(
        a.training_job,
        group=GROUPS[label],
        group_description=DESCRIPTIONS[label],
        prefix=f"airport_weather_t60/{label}",
        program="inference_weather.py",
        code_files=["inference_weather.py", "train_weather.py", "train_landing_eta.py", "requirements.txt"],
        evaluate=evaluate,
        decide=decide,
        summary={"test_logloss": "test_logloss", "test_bal_acc": "test_bal_acc", "test_pr_auc": "test_pr_auc"},
        tolerance=a.tolerance,
    )


if __name__ == "__main__":
    main()
