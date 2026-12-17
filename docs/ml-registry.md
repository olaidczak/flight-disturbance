# Module: ML Training & Model Registry (`src/ml/`, `scripts/train_sagemaker.py`, `infra/sagemaker.tf`)

## 1. Objective, Inputs & Outputs
Trains the models for the three ML tasks on SageMaker and puts them in the SageMaker Model Registry. A new model becomes the one in use only if it beats the baselines and is not worse than the currently approved model (champion/challenger). Task definitions and columns: [ml-task1-eta.md](ml-task1-eta.md) (`landing_eta`), [ml-task2-3-weather.md](ml-task2-3-weather.md) (`airport_weather_t60`).

| Task | Gold table | Label(s) | Model | Registry group |
|---|---|---|---|---|
| 1. Landing + ETA | `landing_eta` | `y_land` (classification), then `eta_min` on `y_land = 1` (regression) | 2 × LightGBM in one artifact | `landing-eta` |
| 2. Low visibility in 60 min | `airport_weather_t60` | `y_vis` (visibility < 3 km) | LightGBM classifier | `airport-weather-vis` |
| 3. Low ceiling in 60 min | `airport_weather_t60` | `y_ceil` (cloud ceiling < 0.5 km) | LightGBM classifier | `airport-weather-ceil` |

- **Inputs**: `lake/gold/<table>/date=D/` (read only).
- **Outputs** (all in the data lake bucket, under `ml/`):
  - `ml/<table>/v=<test_end>/{train,validation,test}/part-0.parquet` + `manifest.json` – frozen dataset versions
  - `ml/models/<task>/<training job>/output/model.tar.gz` – training output (`model.joblib`, `metrics.json`)
  - `ml/registry/<table>[/<label>]/<training job>/{model.tar.gz,evaluation.json}` – registered artifact (+ serving code in `code/`) and the champion/challenger evaluation
  - `ml/predictions/landing_eta/date=D/` – batch scoring output (task 1 only, see Limits)
- **IAM**: SageMaker execution role `flight-disruption-sagemaker` ([infra/sagemaker.tf](../infra/sagemaker.tf)): read `lake/gold/*`, read/write `ml/*`, pull AWS images, CloudWatch logs/metrics.

## 2. How to train and register a model
Run from the repository root with logged-in AWS CLI (`eu-north-1`) and the project `.venv`. Three steps per task: dataset → training job → registration.

```bash
# 1. Freeze a dataset version (D = last gold day for the test set; gold for D must exist)
PYTHONPATH=src .venv/bin/python -m ml.prepare_landing_eta --test-end D      # task 1
PYTHONPATH=src .venv/bin/python -m ml.prepare_weather --test-end D          # tasks 2 and 3 (one dataset)

# 2. Train on SageMaker (--task landing_eta | y_vis | y_ceil)
.venv/bin/python scripts/train_sagemaker.py --task y_vis --version D --instance-type ml.g6.xlarge

# 3. Register (the job name is printed by step 2 and shown in the console)
PYTHONPATH=src .venv/bin/python -m ml.register_landing_eta --training-job <job>   # task 1
PYTHONPATH=src .venv/bin/python -m ml.register_weather --training-job <job>       # tasks 2 and 3 (task read from the job)
```

- **Dataset split**: by time, as a rolling window ending at `--test-end` (required): test = the last 3 days, validation = the 3 days before, train = everything from `--start` (2026-11-21). Each new gold day moves the window, so training grows by one day per day; e.g. `--test-end 2026-12-15` gives train 11-21 → 12-09, validation 12-10 → 12-12, test 12-13 → 12-15. Override with `--train-end`, `--val-end`. Task 1 keeps each `flight_id` in one set (by its first record). Tasks 2/3 drop the last 60 min before each boundary because labels look 60 min ahead. Rows with a null label are dropped.
- **Training**: 8 random combinations of `learning_rate`, `num_leaves`, `min_child_samples`, `reg_lambda` (`--n-trials`), each with early stopping on validation; the best on validation wins. The decision threshold is chosen on validation (max balanced accuracy). The test set is scored once, at the end, and not used for any choice inside training.
- **Instance type**: the account has training quota only for GPU instances (`ml.g6.xlarge` is the cheapest, 1.195 USD/h; one at a time). The CPU default `ml.m5.xlarge` (~0.25 USD/h) works once quota `L-CCE2AFA6` is raised. The scikit-learn image is CPU-only and runs fine on GPU instances. Jobs are capped at 1 h; a run takes 1–3 billable minutes.

## 3. Approval rules (champion/challenger)
Registration scores the new model (challenger) and the latest **Approved** version (champion) on the **same rows**: the challenger's test set, which neither model was trained on. It refuses to compare if the challenger's dataset version is older than the champion's.

| Task | Must beat baselines | Not worse than champion (tolerance 2%, `--tolerance`) |
|---|---|---|
| 1 | ETA MAE < MAE of `naive_eta_min`; landing log loss < constant base rate | ETA MAE and landing log loss |
| 2, 3 | log loss < constant base rate; balanced accuracy > **persistence** ("in 60 min it is as now": visibility < 3 km / ceiling < 0.5 km, no ceiling = not low) | log loss |

- Pass → new version **Approved** (becomes the model in use). Fail → new version **Rejected**, the old version stays the latest Approved. The reason is in the version's *Approval description*; all numbers are in `evaluation.json` (linked as the version's model quality metrics).
- The first model in a group has no champion and only has to beat the baselines.
- To change a status by hand: `aws sagemaker update-model-package --model-package-arn <arn> --model-approval-status Approved|Rejected`.
- **Console**: SageMaker AI → Models → Model registry (or SageMaker Studio → Models) → group → version: status, description, metadata (training job, dataset version, key test metrics, champion ARN). Training jobs and their logs: SageMaker AI → Training → Training jobs → job → View logs.

## 4. Current state (2026-12-17, dataset `v=2026-12-15` rolling: train 11-21 → 12-09, validation 12-10 → 12-12, test 12-13 → 12-15)
| Group | Version in use | Status of latest | Test result of the version in use |
|---|---|---|---|
| `landing-eta` | 3 | Approved over v2 | landing AUC 0.999, balanced acc. 0.985; ETA MAE 2.08 min (naive 7.48), median error 0.73 min, 90% within 3.5 min |
| `airport-weather-vis` | 3 | Approved over v2 | AUC 0.956, PR-AUC 0.760, balanced acc. 0.887 (persistence 0.838), F1 0.714 |
| `airport-weather-ceil` | none | v2 Rejected (v1 Rejected) | v2: AUC 0.916, balanced acc. 0.786 < persistence 0.845. **No approved model: use persistence until a retrain passes.** |

Version history: v1 = dataset `v=2026-12-14` (fixed split, train up to 12-08). v2 of `landing-eta` and `airport-weather-vis` = the same training data with a longer test set (identical models, approved as "not worse"). v3 = rolling window with one more training day; compared with v2 on the v3 test set: `landing-eta` ETA MAE +1.6% (within the 2% tolerance), landing log loss −1.2%; `airport-weather-vis` log loss +0.4%, balanced acc. +1.3%, PR-AUC +3.1%.

Known model weaknesses: task 1 ETA misses large delays (e.g. EPKK snow evening 2026-12-13, 70+ min actual vs ~20 predicted), see [idea-congestion-feature.md](idea-congestion-feature.md). Task 3 ranks cases well (AUC 0.92) but its validation-tuned threshold fails on test days with far fewer low ceilings (37% vs 59% in validation); the test sets of tasks 2/3 are small (~1.4k rows).

## 5. Limits
- **Capacity waits**: GPU training instances in `eu-north-1` are often unavailable ("Training job waiting for capacity", up to 1.5 h observed for `ml.g6.*`). A pending job counts against the quota (1 per type), so jobs cannot queue behind each other; use another type (`ml.g5.xlarge` started immediately on 2026-12-17) or stop and resubmit.
- **Serving not run in SageMaker**: batch transform quota is 0 for every instance type, so `scripts/score_landing_eta_sagemaker.py` (task 1 batch scoring) has not run and the serving code (`inference*.py`) has only been tested locally. Needs quota `L-7939E4EC` (`ml.m5.xlarge for transform job usage`). No scoring script for tasks 2/3 yet.
- **No schedule**: retraining and registration are manual; no live (single-observation) prediction.
- **SDK role check disabled**: `scripts/train_sagemaker.py` sets `SAGEMAKER_VALIDATE_ROLE=false` because the organization's region-restricting SCP makes `iam:SimulatePrincipalPolicy` report false denies; the role works in `eu-north-1`.

## 6. Files Created / Modified
- `src/ml/prepare_landing_eta.py`, `src/ml/prepare_weather.py` – dataset export and split
- `src/ml/train_landing_eta.py`, `src/ml/train_weather.py` – training scripts (SageMaker script mode, also run locally)
- `src/ml/inference.py`, `src/ml/inference_weather.py` – serving code for the SageMaker scikit-learn container
- `src/ml/registry.py` – shared registration (champion/challenger, repack with `code/`, model package)
- `src/ml/register_landing_eta.py`, `src/ml/register_weather.py` – per-task evaluation and approval rules
- `src/ml/requirements.txt` – extra packages for the SageMaker containers (`lightgbm==4.7.0`, `pyarrow`)
- `scripts/train_sagemaker.py` – training job launcher (`--task`)
- `scripts/score_landing_eta_sagemaker.py` – batch transform with the latest Approved task 1 model
- `infra/sagemaker.tf` – execution role; `infra/outputs.tf` – `sagemaker_role_arn`
- `tests/test_prepare_landing_eta.py`, `tests/test_train_landing_eta.py`, `tests/test_landing_eta_registry.py`, `tests/test_weather.py`, `infra/tests/sagemaker.tftest.hcl`

## 7. Test Documentation Table (Ready for Milestone Report)

| Test ID | Objective | Steps | Expected Result | Actual Result (Log / Screenshot Evidence) |
|---|---|---|---|---|
| **T-ML-01** | Splits: one flight in one set (task 1), 60-min gap before each boundary (tasks 2/3), null labels dropped | `PYTHONPATH=src pytest -q tests/test_prepare_landing_eta.py tests/test_weather.py -k "split or null"` | all pass | 3 passed (144 passed in full suite) |
| **T-ML-02** | Training: keys/labels never features, rare categories grouped, deterministic search, model beats baseline on synthetic signal | `pytest -q tests/test_train_landing_eta.py tests/test_weather.py -k "train or features or candidates"` | all pass | 9 passed |
| **T-ML-03** | Serving round trip without label columns; registry evaluation reproduces training metrics | `pytest -q tests/test_landing_eta_registry.py tests/test_weather.py -k "serving or evaluate"` | all pass | 6 passed |
| **T-ML-04** | Approval rules: baselines, champion tolerance | `pytest -q -k "decide or champion or baselines"` | all pass | 4 passed |
| **T-ML-05** | Terraform: SageMaker role reads only `lake/gold/*`, writes only `ml/*` | `terraform -chdir=infra test` | all runs pass | 13 passed, 0 failed |
| **T-ML-06** | Live: training jobs | `scripts/train_sagemaker.py` for each task on `ml.g6.xlarge` | `Completed`, metrics in `metrics.json` | `landing-eta-2026-12-16-21-12-47-546` (134 s), `weather-vis-2026-12-16-22-22-54-275` (48 s), `weather-ceil-2026-12-16-22-24-38-229` (48 s): Completed; 2026-12-17 retrain on `ml.g5.xlarge`: `landing-eta-2026-12-17-16-39-14-657` (214 s), `weather-vis-2026-12-17-16-43-52-006` (59 s), `weather-ceil-2026-12-17-16-22-14-385` (59 s) |
| **T-ML-07** | Live: registration of first models; local evaluation equals training-job test metrics | `ml.register_landing_eta` / `ml.register_weather` | versions created with status from the rules | `landing-eta/1` Approved (ETA MAE 2.0205 = job), `airport-weather-vis/1` Approved, `airport-weather-ceil/1` Rejected (lost to persistence) |
| **T-ML-08** | Live: champion/challenger with an existing Approved version | register a second training job in a group with an Approved version | Approved or Rejected with both models' metrics in `evaluation.json` | `landing-eta/2`, `/3` and `airport-weather-vis/2`, `/3` Approved against the previous version (both models scored on the challenger's test set, see `evaluation.json`); `airport-weather-ceil/2` Rejected (no champion, lost to persistence) |
| **T-ML-09** | Live: batch scoring in the SageMaker container | `scripts/score_landing_eta_sagemaker.py --date D` | `Completed`, predictions in `ml/predictions/landing_eta/date=D/` | *(blocked: transform quota 0)* |
