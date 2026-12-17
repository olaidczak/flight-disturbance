"""Wspólna rejestracja w SageMaker Model Registry z automatyczną decyzją champion/challenger.

    challenger = model z podanego joba treningowego, champion = najnowsza wersja Approved w grupie.
    Oba modele są oceniane tą samą funkcją evaluate na tym samym zbiorze: test challengera (kanał "test" joba).
    Wynik: nowa wersja w grupie ze statusem Approved albo Rejected (powód w ApprovalDescription).

Artefakt w rejestrze: model.joblib + metrics.json + code/ (pliki serwujące), więc kontener sklearn
serwuje go bez dodatkowych plików. Reguły i metryki są w modułach zadań (register_landing_eta.py,
register_weather.py).
"""
import io
import json
import re
import tarfile
from pathlib import Path

import boto3
import joblib
import pandas as pd

REGION = "eu-north-1"
CODE_DIR = Path(__file__).parent
PARQUET = "application/x-parquet"


def split_s3(uri):
    bucket, _, key = uri.removeprefix("s3://").partition("/")
    return bucket, key


def load_tar(s3, uri):
    """model.joblib z model.tar.gz w S3."""
    bucket, key = split_s3(uri)
    with tarfile.open(fileobj=io.BytesIO(s3.get_object(Bucket=bucket, Key=key)["Body"].read())) as tar:
        return joblib.load(tar.extractfile("model.joblib"))


def read_parquet_prefix(s3, uri):
    bucket, prefix = split_s3(uri)
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
            if o["Key"].endswith(".parquet")]
    return pd.concat([pd.read_parquet(io.BytesIO(s3.get_object(Bucket=bucket, Key=k)["Body"].read())) for k in keys],
                     ignore_index=True)


def latest_approved(sm, group):
    try:
        pkgs = sm.list_model_packages(ModelPackageGroupName=group, ModelApprovalStatus="Approved",
                                      SortBy="CreationTime", SortOrder="Descending", MaxResults=1)
    except sm.exceptions.ResourceNotFound:
        return None
    if not pkgs["ModelPackageSummaryList"]:
        return None
    return sm.describe_model_package(ModelPackageName=pkgs["ModelPackageSummaryList"][0]["ModelPackageArn"])


def repack(s3, artifact_uri, dest_uri, code_files):
    """model.tar.gz z joba + code/ -> dest_uri."""
    bucket, key = split_s3(artifact_uri)
    src = tarfile.open(fileobj=io.BytesIO(s3.get_object(Bucket=bucket, Key=key)["Body"].read()))
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as out:
        for member in src.getmembers():
            out.addfile(member, src.extractfile(member))
        for name in code_files:
            out.add(CODE_DIR / name, arcname=f"code/{name}")
    bucket, key = split_s3(dest_uri)
    s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue())


def register(training_job, *, group, group_description, prefix, program, code_files,
             evaluate, decide, summary, tolerance):
    """Ocena challengera i championa, decyzja i rejestracja nowej wersji w grupie `group`.

    evaluate(model, test) -> dict metryk; decide(new, champion|None, tolerance) -> (approved, powody);
    summary: {klucz metadanych: klucz metryki} zapisywane w CustomerMetadataProperties.
    """
    sm, s3 = boto3.client("sagemaker", region_name=REGION), boto3.client("s3", region_name=REGION)
    job = sm.describe_training_job(TrainingJobName=training_job)
    if job["TrainingJobStatus"] != "Completed":
        raise SystemExit(f"Job {training_job} ma status {job['TrainingJobStatus']}")
    artifact = job["ModelArtifacts"]["S3ModelArtifacts"]
    test_uri = next(c["DataSource"]["S3DataSource"]["S3Uri"] for c in job["InputDataConfig"] if c["ChannelName"] == "test")
    dataset_version = re.search(r"v=([0-9-]+)", test_uri).group(1)

    test = read_parquet_prefix(s3, test_uri)
    new = evaluate(load_tar(s3, artifact), test)

    champ_pkg, champ = latest_approved(sm, group), None
    if champ_pkg:
        champ_version = champ_pkg["CustomerMetadataProperties"]["dataset_version"]
        if dataset_version < champ_version:  # test challengera mógł być w treningu championa
            raise SystemExit(f"Zbiór challengera v={dataset_version} starszy niż championa v={champ_version}")
        champ = evaluate(load_tar(s3, champ_pkg["InferenceSpecification"]["Containers"][0]["ModelDataUrl"]), test)
    approved, reasons = decide(new, champ, tolerance)

    bucket = split_s3(artifact)[0]
    base = f"s3://{bucket}/ml/registry/{prefix}/{training_job}"
    repack(s3, artifact, f"{base}/model.tar.gz", code_files)
    evaluation = {"test_uri": test_uri, "challenger": new, "champion": champ,
                  "champion_arn": champ_pkg["ModelPackageArn"] if champ_pkg else None,
                  "approved": approved, "reasons": reasons, "tolerance": tolerance}
    s3.put_object(Bucket=bucket, Key=split_s3(f"{base}/evaluation.json")[1],
                  Body=json.dumps(evaluation, indent=2).encode())

    try:
        sm.create_model_package_group(ModelPackageGroupName=group, ModelPackageGroupDescription=group_description)
    except sm.exceptions.ClientError as e:
        if "already exists" not in str(e):
            raise
    from sagemaker.core import image_uris
    image = image_uris.retrieve("sklearn", REGION, version="1.9-0", image_scope="inference", instance_type="ml.m5.xlarge")
    status = "Approved" if approved else "Rejected"
    pkg = sm.create_model_package(
        ModelPackageGroupName=group,
        ModelPackageDescription=f"Training job {training_job}, dataset v={dataset_version}",
        ModelApprovalStatus=status,
        InferenceSpecification={
            "Containers": [{"Image": image, "ModelDataUrl": f"{base}/model.tar.gz",
                            "Environment": {"SAGEMAKER_PROGRAM": program,
                                            "SAGEMAKER_SUBMIT_DIRECTORY": "/opt/ml/model/code"}}],
            "SupportedContentTypes": [PARQUET, "text/csv"],
            "SupportedResponseMIMETypes": [PARQUET],
        },
        ModelMetrics={"ModelQuality": {"Statistics": {"ContentType": "application/json",
                                                      "S3Uri": f"{base}/evaluation.json"}}},
        CustomerMetadataProperties={
            "training_job": training_job,
            "dataset_version": dataset_version,
            "champion": champ_pkg["ModelPackageArn"] if champ_pkg else "none",
        } | {k: f"{new[m]:.4f}" for k, m in summary.items()},
    )
    sm.update_model_package(  # ApprovalDescription da się ustawić tylko przez update
        ModelPackageArn=pkg["ModelPackageArn"], ModelApprovalStatus=status,
        ApprovalDescription=("Auto: lepszy od baseline'ów" + (" i nie gorszy od championa" if champ else "")
                             if approved else "Auto: " + "; ".join(reasons))[:1024])
    print(json.dumps({k: v for k, v in evaluation.items() if k != "test_uri"}, indent=2))
    print(f"{status}: {pkg['ModelPackageArn']}")
