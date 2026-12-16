"""Rejestracja modelu landing_eta w SageMaker Model Registry z automatyczną decyzją champion/challenger.

    challenger = model z podanego joba treningowego, champion = najnowsza wersja Approved w grupie.
    Oba modele są oceniane na tym samym zbiorze: test challengera (z kanału "test" joba).

Reguły (decide): challenger musi pobić baseline'y (naive_eta_min, stały base rate) i nie może być gorszy
od championa o więcej niż --tolerance (domyślnie 2%) w ETA MAE ani w land logloss.
Wynik: nowa wersja w grupie ze statusem Approved albo Rejected i powodem w ApprovalDescription.

Artefakt w rejestrze: model.joblib + metrics.json + code/ (inference.py, train_landing_eta.py,
requirements.txt), więc kontener sklearn serwuje go bez dodatkowych plików.

Uruchomienie z katalogu głównego repo:
    PYTHONPATH=src .venv/bin/python -m ml.register_landing_eta --training-job <nazwa joba>
"""
import argparse
import io
import json
import re
import tarfile
from pathlib import Path

import boto3
import joblib
import numpy as np
import pandas as pd
from sklearn.metrics import log_loss

from ml.train_landing_eta import eta_metrics, features, land_metrics

REGION = "eu-north-1"
GROUP = "landing-eta"
CODE_FILES = ["inference.py", "train_landing_eta.py", "requirements.txt"]
CODE_DIR = Path(__file__).parent
PARQUET = "application/x-parquet"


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


def split_s3(uri):
    bucket, _, key = uri.removeprefix("s3://").partition("/")
    return bucket, key


def load_tar(s3, uri):
    """(model, metrics.json albo None) z model.tar.gz w S3."""
    bucket, key = split_s3(uri)
    with tarfile.open(fileobj=io.BytesIO(s3.get_object(Bucket=bucket, Key=key)["Body"].read())) as tar:
        model = joblib.load(tar.extractfile("model.joblib"))
        names = tar.getnames()
        metrics = json.load(tar.extractfile("metrics.json")) if "metrics.json" in names else None
    return model, metrics


def read_parquet_prefix(s3, uri):
    bucket, prefix = split_s3(uri)
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
            if o["Key"].endswith(".parquet")]
    return pd.concat([pd.read_parquet(io.BytesIO(s3.get_object(Bucket=bucket, Key=k)["Body"].read())) for k in keys],
                     ignore_index=True)


def latest_approved(sm):
    try:
        pkgs = sm.list_model_packages(ModelPackageGroupName=GROUP, ModelApprovalStatus="Approved",
                                      SortBy="CreationTime", SortOrder="Descending", MaxResults=1)
    except sm.exceptions.ResourceNotFound:
        return None
    if not pkgs["ModelPackageSummaryList"]:
        return None
    return sm.describe_model_package(ModelPackageName=pkgs["ModelPackageSummaryList"][0]["ModelPackageArn"])


def repack(s3, artifact_uri, dest_uri):
    """model.tar.gz z joba + code/ -> dest_uri."""
    bucket, key = split_s3(artifact_uri)
    src = tarfile.open(fileobj=io.BytesIO(s3.get_object(Bucket=bucket, Key=key)["Body"].read()))
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as out:
        for member in src.getmembers():
            out.addfile(member, src.extractfile(member))
        for name in CODE_FILES:
            out.add(CODE_DIR / name, arcname=f"code/{name}")
    bucket, key = split_s3(dest_uri)
    s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--training-job", required=True)
    p.add_argument("--tolerance", type=float, default=0.02)
    a = p.parse_args()

    sm, s3 = boto3.client("sagemaker", region_name=REGION), boto3.client("s3", region_name=REGION)
    job = sm.describe_training_job(TrainingJobName=a.training_job)
    if job["TrainingJobStatus"] != "Completed":
        raise SystemExit(f"Job {a.training_job} ma status {job['TrainingJobStatus']}")
    artifact = job["ModelArtifacts"]["S3ModelArtifacts"]
    test_uri = next(c["DataSource"]["S3DataSource"]["S3Uri"] for c in job["InputDataConfig"] if c["ChannelName"] == "test")
    dataset_version = re.search(r"v=([0-9-]+)", test_uri).group(1)

    test = read_parquet_prefix(s3, test_uri)
    model, _ = load_tar(s3, artifact)
    new = evaluate(model, test)

    champ_pkg, champ = latest_approved(sm), None
    if champ_pkg:
        champ_version = champ_pkg["CustomerMetadataProperties"]["dataset_version"]
        if dataset_version < champ_version:  # test challengera mógł być w treningu championa
            raise SystemExit(f"Zbiór challengera v={dataset_version} starszy niż championa v={champ_version}")
        champ = evaluate(load_tar(s3, champ_pkg["InferenceSpecification"]["Containers"][0]["ModelDataUrl"])[0], test)
    approved, reasons = decide(new, champ, a.tolerance)

    bucket = split_s3(artifact)[0]
    base = f"s3://{bucket}/ml/registry/landing_eta/{a.training_job}"
    repack(s3, artifact, f"{base}/model.tar.gz")
    evaluation = {"test_uri": test_uri, "challenger": new, "champion": champ,
                  "champion_arn": champ_pkg["ModelPackageArn"] if champ_pkg else None,
                  "approved": approved, "reasons": reasons, "tolerance": a.tolerance}
    s3.put_object(Bucket=bucket, Key=split_s3(f"{base}/evaluation.json")[1],
                  Body=json.dumps(evaluation, indent=2).encode())

    try:
        sm.create_model_package_group(ModelPackageGroupName=GROUP,
                                      ModelPackageGroupDescription="landing_eta: y_land + eta_min (LightGBM)")
    except sm.exceptions.ClientError as e:
        if "already exists" not in str(e):
            raise
    from sagemaker.core import image_uris
    image = image_uris.retrieve("sklearn", REGION, version="1.9-0", image_scope="inference", instance_type="ml.m5.xlarge")
    status = "Approved" if approved else "Rejected"
    pkg = sm.create_model_package(
        ModelPackageGroupName=GROUP,
        ModelPackageDescription=f"Training job {a.training_job}, dataset v={dataset_version}",
        ModelApprovalStatus=status,
        InferenceSpecification={
            "Containers": [{"Image": image, "ModelDataUrl": f"{base}/model.tar.gz",
                            "Environment": {"SAGEMAKER_PROGRAM": "inference.py",
                                            "SAGEMAKER_SUBMIT_DIRECTORY": "/opt/ml/model/code"}}],
            "SupportedContentTypes": [PARQUET, "text/csv"],
            "SupportedResponseMIMETypes": [PARQUET],
        },
        ModelMetrics={"ModelQuality": {"Statistics": {"ContentType": "application/json",
                                                      "S3Uri": f"{base}/evaluation.json"}}},
        CustomerMetadataProperties={
            "training_job": a.training_job,
            "dataset_version": dataset_version,
            "eta_test_mae": f"{new['eta_mae']:.4f}",
            "land_test_logloss": f"{new['land_logloss']:.4f}",
            "land_test_bal_acc": f"{new['land_bal_acc']:.4f}",
            "champion": champ_pkg["ModelPackageArn"] if champ_pkg else "none",
        },
    )
    sm.update_model_package(  # ApprovalDescription da się ustawić tylko przez update
        ModelPackageArn=pkg["ModelPackageArn"], ModelApprovalStatus=status,
        ApprovalDescription=("Auto: lepszy od baseline'ów" + (" i nie gorszy od championa" if champ else "")
                             if approved else "Auto: " + "; ".join(reasons))[:1024])
    print(json.dumps({k: v for k, v in evaluation.items() if k != "test_uri"}, indent=2))
    print(f"{status}: {pkg['ModelPackageArn']}")


if __name__ == "__main__":
    main()
