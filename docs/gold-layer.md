# Module: Gold Layer (`src/processing/gold_*.py`, `src/batch/gold_job.py`, `infra/gold_batch.tf`)

## 1. Objective, Inputs & Outputs
Builds the two ML feature tables from silver Parquet with a nightly AWS Glue (Spark) job. The column-level specifications are the source of truth and are **not** repeated here: [ml-task1-eta.md](ml-task1-eta.md) (`landing_eta`) and [ml-task2-3-weather.md](ml-task2-3-weather.md) (`airport_weather_t60`). Reference notebook: `notebooks/gold_features.ipynb` (pandas; used for comparison only, the specs win on any difference).

- **Inputs**: `lake/silver/opensky`, `lake/silver/tomorrow_io` (partitioned by `ingest_date`), silver done markers `lake/_done/ingest_date=D`.
- **Outputs**: `lake/gold/landing_eta/date=D/*.parquet`, `lake/gold/airport_weather_t60/date=D/*.parquet` (partition = date of `event_time`), gold done markers `lake/_done_gold/<table>/date=D`, tables registered in the Glue Data Catalog (catalog only, no Athena).
- **Incremental load**: the unit of work is one day D. Day D is *ready* when silver done markers exist for D-1, D and D+1 (the specs need D-1 for lags/segment starts and D+1 for labels). A run without arguments builds every ready day that has no gold marker, starting at `2026-11-21` (first full day); `--day D` and `--from/--to` rebuild given days (needed after silver was recomputed). Silver is read for `ingest_date` D-1..D+1 only, filtered by `event_time`, and only rows of day D are written.
- **Idempotency**: per-day dynamic partition overwrite (`spark.sql.sources.partitionOverwriteMode=dynamic`), deterministic features and labels, marker written last; reruns give identical output.
- **Schedule / cost**: trigger `cron(30 3 * * ? *)` (after the 02:00 UTC batch job). Glue billed from credits (≈0.44 USD per DPU-hour); `number_of_workers = 2`, `timeout` and one concurrent run capped as in `flight-disruption-batch`. One-off backfill 21.11 → latest ready day on 10 workers, estimated 0.5–1 USD (estimate, not measured). No alarm on failed runs for now (10/10 alarms used).
- **Limits**: gold is not rebuilt automatically when silver is recomputed; late silver data for a finished day needs a manual rebuild. Online serving (speed layer) is out of scope; pure feature functions are written with stdlib only so the speed layer can reuse them later.

## 2. Files Created / Modified
- `src/processing/gold_constants.py` – constants from the specs (airports, thresholds, windows, touchdown offsets)
- `src/processing/gold_features.py` – pure stdlib functions (haversine, bearing, heading alignment, glide ratio, naive ETA, callsign filter/prefix, labels)
- `src/processing/gold_spark.py` – Spark logic for both tables (segments, landings, pairs, weather lags, joins)
- `src/batch/gold_job.py` – entry point (catch-up, `--day`, `--from/--to`, `--table`, done markers)
- `scripts/build_glue.sh` – also packages the gold modules
- `infra/gold_batch.tf` – Glue job, role (read `lake/silver/*`, `lake/_done/*`; write `lake/gold/*`, `lake/_done_gold/*`), trigger, catalog database/tables
- `tests/test_gold.py`, `infra/tests/gold_batch.tftest.hcl`

## 3. Test Documentation Table (Ready for Milestone Report)

| Test ID | Objective | Steps | Expected Result | Actual Result (Log / Screenshot Evidence) |
|---|---|---|---|---|
| **T-GOLD-01** | Pure feature functions match the specs (haversine, bearing, `heading_align`, `glide_ratio`, `naive_eta_min`, callsign exclusion and prefix) | `PYTHONPATH=src pytest -q tests/test_gold.py -k features` | all pass | *(to fill)* |
| **T-GOLD-02** | Label rules: `y_land` null when coverage is lost within 30 km, `y_vis`/`y_ceil` null without an observation at t+60±2 min, `y_ceil` null when there is no ceiling | `pytest -q tests/test_gold.py -k label` | all pass | *(to fill)* |
| **T-GOLD-03** | Day readiness and catch-up: a day is built only if D-1, D, D+1 silver markers exist; built days are skipped; start day is respected | `pytest -q tests/test_gold.py -k pending` | all pass | *(to fill)* |
| **T-GOLD-04** | Terraform: cost limits, script location, trigger disabled by default at 03:30 UTC, catalog database. IAM scope (write only `lake/gold/*`, `lake/_done_gold/*`, `lake_$folder$`) is checked by reviewing `aws_iam_policy_document.gold_job` (not testable with mocked ARNs) | `terraform -chdir=infra test` | all runs pass | *(to fill)* |
| **T-GOLD-05** | Live: one day built twice (idempotency) | `--day D` twice; compare row counts and label rates per table | identical counts, marker present | *(paste log `/aws-glue/jobs/output`)* |
| **T-GOLD-06** | Live: result agrees with the notebook for the same day | compare row counts, label rates and key feature statistics with `gold_features.ipynb` on the same silver | differences explained by spec vs notebook only | *(paste comparison)* |
| **T-GOLD-07** | Live: catch-up and backfill | backfill from 2026-11-21; then run the job without arguments | markers for every ready day; second run does nothing | *(paste log)* |
