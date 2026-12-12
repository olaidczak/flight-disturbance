# Gold Table: `landing_eta` (ML Task 1 – two-step landing ETA)

One row = one airborne aircraft snapshot at time `t` paired with one airport within 100 km. Step 1 model predicts `y_land` (will the aircraft land at this airport, no time limit). Step 2 model predicts `eta_min` (minutes to touchdown) for rows with `y_land = 1`. Reference implementation: `notebooks/gold_features.ipynb` (section 2).

## 1. Inputs
| Source | Columns used |
|---|---|
| `lake/silver/opensky` | `event_id`, `event_time`, `icao24`, `callsign`, `time_position`, `last_contact`, `latitude`, `longitude`, `baro_altitude`, `geo_altitude`, `on_ground`, `velocity`, `true_track`, `vertical_rate` |
| `lake/silver/tomorrow_io` | `station`, `event_time`, `visibility`, `cloud_ceiling`, `wind_speed`, `wind_gust`, `weather_code`, `snow_intensity` |

**Time window**: rows for day D need silver data from D−1 (segment start, previous record, last hour of landings) to D+1 (next landing / end of segment). Build day D after D+1 is complete. Output only rows with `event_time` in day D.

## 2. Constants
| Name | Value |
|---|---|
| `AIRPORTS` (lat, lon) | EPWA (52.166, 20.967), EPKK (50.078, 19.785), EPGD (54.378, 18.466), EPWR (51.103, 16.886), EPPO (52.421, 16.826) |
| `EXCLUDED_CALLSIGNS` / `EXCLUDED_PREFIXES` | `PPU01`, `PPU1` (flight inspection) / `PLF` (Polish Air Force), `SP` (Polish private aircraft); compare after removing spaces |
| `MAX_POSITION_AGE_S` | 60 |
| `MAX_VELOCITY` | 350 m/s |
| `SEGMENT_GAP` | 20 min |
| `LOW_ALT_M`, `LANDING_RADIUS_KM`, `FROM_ALT_M`, `FROM_WINDOW` | 600 m, 10 km, 2000 m, 30 records (~30 min) |
| `TOUCHDOWN_WINDOW` | 10 min |
| `TOUCHDOWN_OFFSET_MIN` (when touchdown is not seen) | EPWA 2.65, EPGD 2.03, EPWR 2.08, EPPO 2.10, EPKK 2.48 (no ground data; all-airport median). Fixed values from the 2026-11-21 → 12-11 data |
| `PAIR_RADIUS_KM`, `UNKNOWN_END_KM` | 100 km, 30 km |
| `WEATHER_MAX_AGE` | 30 min |

## 3. Processing Steps
1. **Clean OpenSky**: drop rows without `latitude`/`longitude`; drop excluded callsigns; drop rows with `last_contact − time_position > MAX_POSITION_AGE_S`; deduplicate on (`icao24`, `event_time`); sort by (`icao24`, `event_time`). Set `velocity > MAX_VELOCITY` to null. `alt = coalesce(baro_altitude, geo_altitude)`.
2. **Distances**: `dist_A` = haversine km (R = 6371) to each airport A; `nearest_airport` / `nearest_km` = closest airport and its distance.
3. **Segments**: a new segment starts at the first record of an `icao24` or after a gap > `SEGMENT_GAP`. `flight_id = icao24 + ":" + ISO time of the segment's first record`.
4. **Landing record**: `low = on_ground OR alt < LOW_ALT_M`, with null treated as false (`coalesce(on_ground, false) OR coalesce(alt < LOW_ALT_M, false)`); `low_near = low AND nearest_km < LANDING_RADIUS_KM`. A record is a landing at `nearest_airport` if `low_near` is true, `low_near` of the previous record in the segment is false, and the max `alt` over the last `FROM_WINDOW` records (including this one) is > `FROM_ALT_M`. Keep only the first landing per (segment, airport).
5. **Touchdown time**: the first record in the same segment with `on_ground` and `nearest_km < LANDING_RADIUS_KM`, between the landing record time and landing time + `TOUCHDOWN_WINDOW`. If there is none: landing time + `TOUCHDOWN_OFFSET_MIN[airport]`, `touchdown_estimated = true`.
6. **Next landing**: for each record, the first landing at or after it in the same segment gives `next_land_airport`, `next_land_touchdown`, `next_land_estimated`.
7. **Change since previous record** (same segment): `minutes = Δevent_time`; `alt_change = Δalt / minutes`; `speed_change = Δvelocity / minutes`; `closing_speed_A = −Δdist_A / minutes`. The first record of a segment gets null.
8. **Pairs**: for each airport A, take records with `dist_A ≤ PAIR_RADIUS_KM AND NOT low`. These are the output rows.
9. **Labels, features and weather join**: see section 4. Replace ±inf with null (division by zero when speed = 0).

## 4. Output Schema
| Column | Type | Kind | Definition |
|---|---|---|---|
| `event_id` | string | key | OpenSky silver `event_id` |
| `event_time` | timestamp UTC | key | Snapshot time `t` (used for time-based train/test split) |
| `icao24` | string | key | Aircraft id; **never a feature** |
| `flight_id` | string | key | Step 3; keep all rows of one flight in the same fold |
| `airport` | string | key + feature | Airport A of the pair (categorical) |
| `dist_km` | double | feature | `dist_A` |
| `closing_speed` | double | feature | `closing_speed_A`, km/min (positive = approaching) |
| `bearing_to_airport` | double | feature | Initial bearing from the aircraft to A, degrees 0–360 |
| `heading_align` | double | feature | `cos(true_track − bearing_to_airport)`; 1 = flying straight at A |
| `glide_ratio` | double | feature | `alt / (dist_km × 1000)` |
| `naive_eta_min` | double | feature | `dist_km / (velocity × 0.06)` |
| `alt` | double | feature | m, step 1 |
| `velocity` | double | feature | m/s, null if > 350 |
| `vertical_rate` | double | feature | m/s, as in silver |
| `alt_change`, `speed_change` | double | feature | Step 7, per minute |
| `callsign_prefix` | string | feature | First 3 characters of the trimmed `callsign` if it matches `^[A-Z]{3}[0-9]` (airline flight, e.g. `LOT3981` → `LOT`), else `OTHER`. Raw code is stored; grouping rare airlines into `OTHER` happens at training time |
| `hour` | int | feature | `hour(event_time)` UTC |
| `traffic` | int | feature | Number of output rows with the same `airport` and the same `event_time` truncated to the minute (includes the aircraft itself) |
| `landings_prev_hour` | int | feature | Landing records (step 4) at `airport` in the previous clock hour `[floor_h(t) − 1h, floor_h(t))`; 0 if none |
| `visibility`, `cloud_ceiling`, `wind_speed`, `wind_gust`, `weather_code`, `snow_intensity` | double / int | feature | Latest `tomorrow_io` observation at `station = airport` with `t − WEATHER_MAX_AGE ≤ event_time ≤ t` (observations every 15 min); all null if there is none. `cloud_ceiling` in km; null = no ceiling |
| `y_land` | double (0/1/null) | label | 1 if `next_land_airport = airport`; null if there is no next landing and the last record of the segment is ≤ `UNKNOWN_END_KM` from A (coverage lost); else 0 |
| `eta_min` | double | label | `(next_land_touchdown − event_time)` in minutes if `y_land = 1`, else null |
| `touchdown_estimated` | boolean | label flag | `next_land_estimated` if `y_land = 1`, else null. Always true for EPKK |

All other intermediate columns (`segment`, `low`, `nearest_*`, `next_land_*`, raw OpenSky fields, etc.) are **not written**: they are helpers or future information.

## 5. Output
- Location (proposed): `lake/gold/landing_eta/date=YYYY-MM-DD/*.parquet`, partitioned by the date of `event_time`.
- Rows with `y_land = null` are kept; training code filters them. Step 2 uses rows with `y_land = 1`.
- Rebuilding a day overwrites its partition (deterministic, idempotent).
