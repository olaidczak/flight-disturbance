# Flight Disturbance – Near-Real-Time Flight Disruption Analytics Platform

A cloud-native **AWS Lambda Architecture** platform for aviation operations analysts. It ingests and correlates live aircraft state vectors (**OpenSky Network**) with airport weather (**Tomorrow.io**), space weather (**NOAA SWPC**), and real-time seismic activity (**SeismicPortal EMSC**) to monitor Polish airspace, build near-real-time contextual features, and train/register short-term ML prediction models for aircraft landing ETA and adverse airport weather.

---

## Architecture Overview (Milestone 3 – Batch Parquet, Gold Layer & ML Pipeline)

```text
EventBridge Scheduler (5–15 min)     Raspberry Pi (1 min)         ECS Fargate (ARM64)
  ├─ tomorrow_io (REST, 2 keys)        └─ opensky (REST / OAuth2)   └─ seismic_ws (EMSC WS)
  └─ noaa_swpc (wind/mag/kp)
                 │                             │                            │
                 └─────────────────────────────┼────────────────────────────┘
                                               ▼
                                 Amazon SNS FIFO (events.fifo)
                                   raw_message_delivery=true
                         ┌─────────────────────┴─────────────────────┐
                         ▼ (Batch / Data Lake)                       ▼ (Speed Layer)
              SQS FIFO: archive-events.fifo               SQS FIFO: speed-events.fifo
                   (+ archive-events-dlq)                      (+ speed-events-dlq)
                         │                                           │
                         ▼                                           ▼
              Lambda: bronze_archiver                     Lambda: speed_consumer
              (NDJSON batches -> raw/, 3-day TTL)         (to_silver + light_features +
                         │                                 nearest airport/NOAA context)
                         ▼                                           │
              AWS Glue 5.0 (Spark, 02:00 UTC)                        ▼
              flight-disruption-batch                     DynamoDB: flight-disruption-realtime
              -> Parquet lake/bronze/ & lake/silver/      (LATEST views, 24h TTL, version_time)
                         │
                         ▼
              AWS Glue 5.0 (Spark, 03:30 UTC)
              flight-disruption-gold (+ Glue Data Catalog)
              -> Parquet lake/gold/landing_eta & airport_weather_t60
                         │
                         ▼
              Amazon SageMaker (Training + Model Registry)
              -> LightGBM models (landing-eta, airport-weather-vis, airport-weather-ceil)
                 with automated champion/challenger approval
```

- **Region & Stack**: AWS `eu-north-1` (Stockholm), Python `3.12` (AWS Glue `5.0` / Spark `3.5` / Python `3.11`), Terraform `>= 1.10` (`hashicorp/aws >= 5.0`), remote state in S3 bucket `flight-disruption-tfstate-592964949672` (`use_lockfile = true`).
- **Observability**: 10 CloudWatch Alarms (10/10 AWS Free Tier), `seismic_ws` log metric filter, consolidated 7-widget CloudWatch Dashboard (`flight-disruption-pipeline`), and optional SNS email alerts.
- **ML Analytical Module**: Three LightGBM tasks trained on rolling chronological Gold splits and managed in SageMaker Model Registry (`landing-eta` v3 Approved, `airport-weather-vis` v3 Approved, `airport-weather-ceil` v2 Rejected / persistence fallback). Seismic and NOAA SWPC streams remain stored in Silver and DynamoDB for situational monitoring rather than ML training.
- **Planned (Final Milestone)**: Unified serving API (`src/query_service/`), operations dashboard (`src/dashboard/`), live Speed-Layer & SageMaker Batch Transform scoring (pending AWS quota approval), model improvements (airport congestion feature & ceiling calibration), and automated retraining orchestration.

---

## Repository Structure

```text
src/
├── common/         # Shared Record schema (schema.py), SNS/SQS publisher (sqs.py), Secrets Manager (secrets.py)
├── ingestion/      # REST pollers: opensky.py (run on Raspberry Pi), tomorrow_io.py, noaa_swpc.py
├── seismic_ws/     # Persistent WebSocket client (main.py) & ARM64 Dockerfile for ECS Fargate
├── processing/     # archiver.py (raw/ JSONL), silver_transforms.py, batch_rows.py, batch_schemas.py,
│                   # lake_spark.py, gold_constants.py, gold_features.py, gold_spark.py (plus legacy silver_handler.py)
├── batch/          # AWS Glue 5.0 Spark entry points: batch_job.py (Bronze/Silver) & gold_job.py (Gold + Catalog)
├── speed/          # Speed Layer Lambda: handler.py & features.py (light features + DynamoDB realtime store)
├── ml/             # Dataset splits (prepare_*.py), LightGBM training (train_*.py), serving (inference*.py),
│                   # and SageMaker Model Registry champion/challenger approval (registry.py, register_*.py)
├── query_service/  # Planned (Final Milestone): Serving API / historical query service
└── dashboard/      # Planned (Final Milestone): Operations dashboard
infra/              # Terraform IaC (S3, SNS/SQS FIFO, Lambda, ECS, DynamoDB, Glue Batch/Gold, SageMaker IAM, Monitoring)
├── tests/          # Offline Terraform tests (glue_batch, gold_batch, monitoring, sagemaker)
tests/              # Offline pytest suites (10 test modules across ingestion, lake, batch, gold, speed, ML) & API samples
notebooks/          # Exploratory notebooks: parquet_test.ipynb, gold_features.ipynb, eda_report.ipynb
docs/               # Schemas, EDA report, Gold table specs, ML registry docs, and module test tables
scripts/            # build_lambda.{sh,ps1}, build_glue.sh, run_poller_local.{py,sh}, train_sagemaker.py,
                    # score_landing_eta_sagemaker.py
```

---

## Running Automated Tests Locally (Offline, Zero AWS Cost)

### 1. Python Unit & Transformation Quality Tests (`pytest`)
```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1  |  Linux/macOS: source .venv/bin/activate
pip install -r requirements-dev.txt
PYTHONPATH=src pytest -q
```

### 2. Terraform Infrastructure Validation & Unit Tests
```bash
terraform -chdir=infra fmt -check
terraform -chdir=infra validate
terraform -chdir=infra test
```

---

## Deployment & ML Workflow (`eu-north-1`)

1. **Package Poller & Speed Layer Lambdas (`build/lambda.zip`)**:
   ```bash
   bash scripts/build_lambda.sh
   # Windows PowerShell: .\scripts\build_lambda.ps1
   ```
   *(Archiver/Silver Lambdas are packaged automatically by Terraform into `build/datalake_layers.zip`.)*
2. **Package & Upload AWS Glue Scripts (`batch_job.py`, `gold_job.py`, `deps.zip`)**:
   ```bash
   bash scripts/build_glue.sh
   ```
3. **Apply Terraform Infrastructure**:
   ```bash
   cd infra
   terraform init
   terraform plan
   terraform apply
   ```
   *(Optional email alerts: `terraform apply -var="alarm_email=your@email.com"`.)*
4. **Build & Push `seismic_ws` Container Image (ARM64 for ECS Fargate)**:
   ```bash
   docker buildx build --platform linux/arm64 -f src/seismic_ws/Dockerfile -t <seismic_ws_ecr_url>:latest --push src
   ```
5. **Run OpenSky Local Poller (Raspberry Pi / On-Premise)** *(cloud OpenSky scheduler is disabled by default)*:
   ```bash
   python scripts/run_poller_local.py opensky --interval 60
   ```
6. **Train & Register ML Models on SageMaker** *(see [docs/ml-registry.md](docs/ml-registry.md) for details)*:
   ```bash
   PYTHONPATH=src python -m ml.prepare_landing_eta --test-end <YYYY-MM-DD>
   PYTHONPATH=src python -m ml.prepare_weather --test-end <YYYY-MM-DD>
   python scripts/train_sagemaker.py --task <landing_eta|y_vis|y_ceil> --version <YYYY-MM-DD> --instance-type ml.g5.xlarge
   PYTHONPATH=src python -m ml.register_landing_eta --training-job <job-name>
   PYTHONPATH=src python -m ml.register_weather --training-job <job-name>
   ```

---

## Documentation

- **[AGENTS.md](AGENTS.md)** – Project constitution, architecture constraints, rate limits, and AI agent guidelines.
- **[docs/event-schema.md](docs/event-schema.md)** – Shared `Record` contract, Silver transformations, DynamoDB Speed Layer schema, and Gold table overview.
- **[docs/eda-report.md](docs/eda-report.md)** – Exploratory Data Analysis across all six Silver datasets and two Gold ML tables.
- **[docs/batch-parquet.md](docs/batch-parquet.md)** & **[docs/gold-layer.md](docs/gold-layer.md)** – Nightly AWS Glue 5.0 Spark Batch Parquet and Gold feature pipeline documentation.
- **[docs/ml-task1-eta.md](docs/ml-task1-eta.md)** & **[docs/ml-task2-3-weather.md](docs/ml-task2-3-weather.md)** – Column-level Gold table specifications for the three ML tasks.
- **[docs/ml-registry.md](docs/ml-registry.md)** – SageMaker training, champion/challenger Model Registry rules, current model versions, and known limits.
- **[docs/idea-congestion-feature.md](docs/idea-congestion-feature.md)** – Error analysis of Task 1 winter delays and proposed airport congestion feature.
- **[docs/monitoring.md](docs/monitoring.md)**, **[docs/speed-layer.md](docs/speed-layer.md)** & **[docs/milestone2-tests.md](docs/milestone2-tests.md)** – Operational monitoring, Speed Layer documentation, and Milestone 2 test documentation.
