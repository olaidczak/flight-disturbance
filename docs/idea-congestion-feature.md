# Idea: airport congestion feature for `landing_eta`

Status: idea, not implemented. Affects [ml-task1-eta.md](ml-task1-eta.md) (gold spec) and the gold job (`src/batch/gold_job.py`, `src/processing/gold_spark.py`).

## Problem
The first ETA model (training job `landing-eta-2026-12-16-21-12-47-546`, dataset `ml/landing_eta/v=2026-12-14`) has test MAE 2.0 min vs 1.2 min on validation. The median error is the same (0.73 min); the gap comes from a few large misses:

- The worst 1% of test rows (226 rows, 24 flights) cause 51% of the squared error.
- Almost all of them are EPKK arrivals on 2026-12-13, 17:00–20:00 UTC: aircraft 50–90 km out, 6–7 km altitude, pointed at the airport. The model predicted ~20 min; the true ETA was 70–77 min.
- That evening EPKK had snow (weather code 5100), cloud ceiling 100–300 m and visibility 2–3 km. The median ETA of EPKK arrivals rose from 13–15 min to 24–34 min, while landings continued at 5–7 per hour (arrivals slowed down, airport not closed: holding / runway clearing).

The weather features exist, but the training period (2026-11-21 → 12-08) has too few such evenings for the model to learn how weather turns into delay.

## Proposed feature
Measure the delay directly instead of inferring it from weather: **how long recent arrivals at this airport took from 100 km out to touchdown.**

| Column | Type | Definition (draft) |
|---|---|---|
| `recent_approach_min` | double | Median, over landings at `airport` with touchdown in `[t − 60 min, t)`, of (touchdown time − time the flight's segment was last at > `PAIR_RADIUS_KM` from the airport, i.e. when it entered the 100 km circle). Null if there were no such landings. |
| `recent_approach_n` | int | Number of landings the median is based on (0 if none). |

Holding, slow arrival flow and runway closures all show up in this number regardless of their cause, and it uses only information available at time `t` (landings that already happened).

Possible additions: the same median minus its normal value for that airport (a "delay" rather than an absolute time), and a 30-minute window for faster reaction.

## Notes for implementation
- No future leakage: only landings with touchdown strictly before `t`. Landings with `touchdown_estimated = true` (always EPKK) use the estimated touchdown time.
- The gold job already computes landing records and touchdown times (steps 4–5 in the spec) and `landings_prev_hour`; the 100 km entry time per segment is the new part.
- Day D needs landings from the last hour of D−1, which the job already reads.
- After the change: rebuild gold (backfill), re-export the dataset, retrain, and compare test MAE, especially on 2026-12-13 EPKK.
