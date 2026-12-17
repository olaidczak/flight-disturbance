"""Serwowanie modelu landing_eta w kontenerze SageMaker sklearn (batch transform / endpoint).

Wejście: Parquet (application/x-parquet) albo CSV z kolumnami gold landing_eta (etykiety niepotrzebne).
Wyjście: Parquet z kluczami i predykcjami:
    event_id, event_time, flight_id, airport, p_land, land, eta_min_pred (null, gdy land = False)

predict() jest używane także przez register_landing_eta.py, więc ocena przed rejestracją
liczy dokładnie to samo, co później serwowany model.
"""
import io
import os

import joblib
import numpy as np
import pandas as pd

try:  # w kontenerze pliki leżą płasko w code/, lokalnie w pakiecie ml
    from train_landing_eta import features
except ImportError:
    from ml.train_landing_eta import features

PARQUET = "application/x-parquet"
OUT_KEYS = ["event_id", "event_time", "flight_id", "airport"]


def predict(model, df):
    X = features(df, model["encoding"])[model["features"]]
    p_land = model["land"].predict_proba(X)[:, 1]
    land = p_land >= model["land_threshold"]
    eta = np.full(len(df), np.nan)
    if land.any():
        eta[land] = model["eta"].predict(X[land])
    out = df[[c for c in OUT_KEYS if c in df.columns]].reset_index(drop=True)
    return out.assign(p_land=p_land, land=land, eta_min_pred=eta)


# ---- kontrakt kontenera SageMaker ----
def model_fn(model_dir):
    return joblib.load(os.path.join(model_dir, "model.joblib"))


def input_fn(body, content_type):
    if content_type == PARQUET:
        return pd.read_parquet(io.BytesIO(body))
    if content_type == "text/csv":
        return pd.read_csv(io.StringIO(body.decode() if isinstance(body, bytes) else body))
    raise ValueError(f"Nieobsługiwany content type: {content_type}")


def predict_fn(df, model):
    return predict(model, df)


def output_fn(pred, accept):
    buf = io.BytesIO()
    pred.to_parquet(buf, index=False)
    return buf.getvalue(), PARQUET
