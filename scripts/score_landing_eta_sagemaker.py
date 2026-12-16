#!/usr/bin/env python3
"""Batch transform: najnowsza wersja Approved z grupy landing-eta ocenia jeden dzień gold.

    wejście:  s3://<datalake>/lake/gold/landing_eta/date=<D>/
    wyjście:  s3://<datalake>/ml/predictions/landing_eta/date=<D>/<plik>.parquet.out  (Parquet, patrz src/ml/inference.py)

Wymaga limitu "<typ instancji> for transform job usage" > 0 (domyślnie w koncie jest 0).

Użycie (z korzenia repo, zalogowany AWS CLI):
    .venv/bin/python scripts/score_landing_eta_sagemaker.py --date 2026-12-14
"""
import argparse
import time

import boto3

REGION = "eu-north-1"
BUCKET = "flight-disruption-datalake-592964949672"
ROLE = "arn:aws:iam::592964949672:role/flight-disruption-sagemaker"
GROUP = "landing-eta"
PARQUET = "application/x-parquet"

p = argparse.ArgumentParser()
p.add_argument("--date", required=True, help="dzień gold: lake/gold/landing_eta/date=<D>/")
p.add_argument("--instance-type", default="ml.m5.xlarge")
a = p.parse_args()

sm = boto3.client("sagemaker", region_name=REGION)
pkgs = sm.list_model_packages(ModelPackageGroupName=GROUP, ModelApprovalStatus="Approved",
                              SortBy="CreationTime", SortOrder="Descending", MaxResults=1)["ModelPackageSummaryList"]
if not pkgs:
    raise SystemExit(f"Brak wersji Approved w grupie {GROUP}")
pkg = pkgs[0]
model_name = f"{GROUP}-v{pkg['ModelPackageVersion']}"

# Model SageMakera dla wersji z rejestru (tworzony raz na wersję)
try:
    sm.describe_model(ModelName=model_name)
except sm.exceptions.ClientError:
    sm.create_model(ModelName=model_name, ExecutionRoleArn=ROLE,
                    Containers=[{"ModelPackageName": pkg["ModelPackageArn"]}])

job = f"{model_name}-{a.date}-{int(time.time())}"
sm.create_transform_job(
    TransformJobName=job,
    ModelName=model_name,
    BatchStrategy="SingleRecord",  # jeden plik Parquet = jedno żądanie
    MaxPayloadInMB=50,
    TransformInput={
        "DataSource": {"S3DataSource": {"S3DataType": "S3Prefix",
                                        "S3Uri": f"s3://{BUCKET}/lake/gold/landing_eta/date={a.date}/"}},
        "ContentType": PARQUET,
        "SplitType": "None",
    },
    TransformOutput={"S3OutputPath": f"s3://{BUCKET}/ml/predictions/landing_eta/date={a.date}/", "Accept": PARQUET},
    TransformResources={"InstanceType": a.instance_type, "InstanceCount": 1},
)
print(f"Transform job {job} (model {model_name}, {pkg['ModelPackageArn']})")
sm.get_waiter("transform_job_completed_or_stopped").wait(TransformJobName=job)
d = sm.describe_transform_job(TransformJobName=job)
print(d["TransformJobStatus"], d.get("FailureReason", ""))
