"""Serwowanie modeli airport_weather_t60 (y_vis / y_ceil) w kontenerze SageMaker sklearn.

Wejście: Parquet (application/x-parquet) albo CSV z kolumnami gold airport_weather_t60 (etykiety niepotrzebne).
Wyjście: Parquet: event_id, event_time, station, p_<label>, <label>_pred (0/1 przy progu z walidacji).
"""
import io
import os

import joblib
import pandas as pd

try:  # w kontenerze pliki leżą płasko w code/, lokalnie w pakiecie ml
    from train_weather import features
except ImportError:
    from ml.train_weather import features

PARQUET = "application/x-parquet"
OUT_KEYS = ["event_id", "event_time", "station"]


def predict(model, df):
    p = model["model"].predict_proba(features(df, model["encoding"])[model["features"]])[:, 1]
    out = df[[c for c in OUT_KEYS if c in df.columns]].reset_index(drop=True)
    return out.assign(**{f"p_{model['label']}": p, f"{model['label']}_pred": (p >= model["threshold"]).astype(int)})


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
