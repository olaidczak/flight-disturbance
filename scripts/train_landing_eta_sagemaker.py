#!/usr/bin/env python3
"""Uruchamia job treningowy SageMaker dla src/ml/train_landing_eta.py.

    wejście:  s3://<datalake>/ml/landing_eta/v=<wersja>/{train,validation,test}/
    model:    s3://<datalake>/ml/models/landing_eta/<job>/output/model.tar.gz (model.joblib + metrics.json)
    kod:      src/ml/ (+ src/ml/requirements.txt) wysyłany do s3://<datalake>/ml/...

Użycie (z korzenia repo, zalogowany AWS CLI):
    .venv/bin/python scripts/train_landing_eta_sagemaker.py --version 2026-12-14
"""
import argparse
import os

# SDK sprawdza rolę przez iam:SimulatePrincipalPolicy, który nie podaje regionu, więc SCP organizacji
# (ograniczenie regionów) wygląda jak explicitDeny. W eu-north-1 uprawnienia działają; walidację wyłączamy.
os.environ["SAGEMAKER_VALIDATE_ROLE"] = "false"

import boto3
from sagemaker.core import image_uris
from sagemaker.core.helper.session_helper import Session
from sagemaker.core.training.configs import Compute, InputData, OutputDataConfig, SourceCode, StoppingCondition
from sagemaker.train import ModelTrainer

REGION = "eu-north-1"
BUCKET = "flight-disruption-datalake-592964949672"
ROLE = "arn:aws:iam::592964949672:role/flight-disruption-sagemaker"  # terraform output sagemaker_role_arn

p = argparse.ArgumentParser()
p.add_argument("--version", default="2026-12-14", help="wersja zbioru: ml/landing_eta/v=<wersja>/")
p.add_argument("--instance-type", default="ml.m5.xlarge")
p.add_argument("--n-trials", type=int, default=8)
a = p.parse_args()

# default_bucket = datalake: bez tego SDK tworzy osobny bucket sagemaker-<region>-<konto>, do którego rola nie ma dostępu
session = Session(boto_session=boto3.Session(region_name=REGION), default_bucket=BUCKET, default_bucket_prefix="ml")
data = f"s3://{BUCKET}/ml/landing_eta/v={a.version}"

# Obraz sklearn istnieje tylko w wersji CPU; działa też na instancjach GPU (np. ml.g6.xlarge, gdy brak limitu CPU),
# więc typ CPU służy tylko do wyboru obrazu.
image = image_uris.retrieve("sklearn", REGION, version="1.9-0", instance_type="ml.m5.xlarge")

trainer = ModelTrainer(
    training_image=image,
    source_code=SourceCode(source_dir="src/ml", entry_script="train_landing_eta.py", requirements="requirements.txt"),
    compute=Compute(instance_type=a.instance_type, instance_count=1, volume_size_in_gb=30),
    output_data_config=OutputDataConfig(s3_output_path=f"s3://{BUCKET}/ml/models/landing_eta"),
    stopping_condition=StoppingCondition(max_runtime_in_seconds=3600),  # twardy limit kosztu: 1 h
    hyperparameters={"n-trials": a.n_trials},
    role=ROLE,
    sagemaker_session=session,
    base_job_name="landing-eta",
)
trainer.train(
    input_data_config=[InputData(channel_name=c, data_source=f"{data}/{c}/") for c in ("train", "validation", "test")],
    wait=True,
    logs=True,
)
