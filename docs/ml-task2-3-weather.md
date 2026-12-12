# Gold Table: `airport_weather_t60` (ML Tasks 2 and 3 – low visibility / low ceiling in 60 min)

One row = one Tomorrow.io observation at one airport at time `t`. Both tasks use the same rows and features and differ only in the label:
- **Task 2**: `y_vis` = 1 if visibility at `t + 60 min` is < 3 km.
- **Task 3**: `y_ceil` = 1 if cloud ceiling at `t + 60 min` is < 0.5 km.

Reference implementation: `notebooks/gold_features.ipynb` (sections 3–5).

## 1. Inputs
| Source | Columns used |
|---|---|
| `lake/silver/tomorrow_io` | `event_id`, `event_time`, `station`, `visibility`, `cloud_ceiling`, `cloud_base`, `cloud_cover`, `humidity`, `temperature`, `dew_point`, `wind_speed`, `wind_gust`, `wind_direction`, `pressure_surface_level`, `weather_code`, `precipitation_probability`, `rain_intensity`, `snow_intensity` |

Units (`units=metric`): `visibility`, `cloud_ceiling`, `cloud_base` in km; `cloud_cover`, `humidity`, `precipitation_probability` in %; `temperature`, `dew_point` in °C; `wind_*` in m/s, `wind_direction` in degrees; `pressure_surface_level` in hPa; `*_intensity` in mm/h; `weather_code` is a Tomorrow.io code. **`cloud_ceiling = null` means no ceiling** (low cloud cover), not missing data.

**Time window**: rows for day D need silver data from the last 60 min of D−1 (lags) to the first 62 min of D+1 (labels). Build day D after D+1 has started. Output only rows with `event_time` in day D.

## 2. Constants
| Name | Value |
|---|---|
| `STATIONS` | EPWA, EPKK, EPGD, EPWR, EPPO (observations every 15 min, at :03, :18, :33, :48) |
| `HORIZON`, `MATCH_TOLERANCE` | 60 min, ±2 min |
| `LAGS` | 30 min, 60 min (each matched with ±`MATCH_TOLERANCE`) |
| `SLOT` | 15 min (to group the 5 airports at the same time) |
| `VIS_THRESHOLD_KM`, `CEIL_THRESHOLD_KM` | 3.0, 0.5 |

## 3. Processing Steps
1. **Clean**: deduplicate on (`station`, `event_time`); sort by (`station`, `event_time`).
2. **Row features** (same row): `dewpoint_spread = temperature − dew_point`; `gust_excess = wind_gust − wind_speed`; `ceiling_missing = 1 if cloud_ceiling is null else 0`; `hour = hour(event_time)` UTC.
3. **Lag features**: for each `L` in `LAGS` and each `X` in {`visibility`, `cloud_ceiling`, `humidity`, `dewpoint_spread`, `pressure_surface_level`}: `X_change_{L}min = X(t) − X(t − L)`, where `X(t − L)` is the same station's observation closest to `t − L` within ±`MATCH_TOLERANCE`. Null if there is no such observation or either value is null.
4. **Cross-airport features**: `slot = floor(event_time, SLOT)`. `visibility_all_airports` / `ceiling_all_airports` = mean of `visibility` / `cloud_ceiling` over all stations in the same slot, including this one (nulls ignored).
5. **Future values**: `visibility_in_60min`, `ceiling_in_60min` = the same station's observation closest to `t + HORIZON` within ±`MATCH_TOLERANCE`. They are used only to build the labels and are **not written**.
6. **Labels**: see section 4.

## 4. Output Schema
| Column | Type | Kind | Definition |
|---|---|---|---|
| `event_id` | string | key | Silver `event_id` (`tomorrow_io:{station}:{time}`) |
| `event_time` | timestamp UTC | key | Observation time `t` (used for time-based train/test split) |
| `station` | string | key + feature | Airport ICAO code (categorical) |
| `visibility`, `cloud_ceiling`, `cloud_base`, `cloud_cover`, `humidity`, `temperature`, `dew_point`, `wind_speed`, `wind_gust`, `wind_direction`, `pressure_surface_level`, `precipitation_probability`, `rain_intensity`, `snow_intensity` | double | feature | Silver values at `t` |
| `weather_code` | int | feature | Silver value at `t` (categorical code) |
| `dewpoint_spread`, `gust_excess`, `ceiling_missing`, `hour` | double / int | feature | Step 2 |
| `visibility_change_30min`, `visibility_change_60min`, `cloud_ceiling_change_30min`, `cloud_ceiling_change_60min`, `humidity_change_30min`, `humidity_change_60min`, `dewpoint_spread_change_30min`, `dewpoint_spread_change_60min`, `pressure_surface_level_change_30min`, `pressure_surface_level_change_60min` | double | feature | Step 3 |
| `visibility_all_airports`, `ceiling_all_airports` | double | feature | Step 4 |
| `y_vis` | double (0/1/null) | label (task 2) | 1 if `visibility_in_60min < VIS_THRESHOLD_KM`, 0 if ≥; null if there is no observation at `t + 60 ± 2 min` or `visibility_in_60min` is null |
| `y_ceil` | double (0/1/null) | label (task 3) | 1 if `ceiling_in_60min < CEIL_THRESHOLD_KM`, 0 if ≥; null if there is no observation at `t + 60 ± 2 min` **or** `ceiling_in_60min` is null (no ceiling ⇒ no label, by decision) |

Not written: the other silver fields (`pressure_sea_level`, `altimeter_setting`, `temperature_apparent`, `sleet_intensity`, `freezing_rain_intensity`, `uv_*`; duplicates or almost always 0), NOAA space weather (`kp` etc.; no physical link to airport fog or cloud), `visibility_in_60min`, `ceiling_in_60min`, `slot`.

## 5. Output
- Location (proposed): `lake/gold/airport_weather_t60/date=YYYY-MM-DD/*.parquet`, partitioned by the date of `event_time`.
- Rows with a null label are kept; training code filters on `y_vis` or `y_ceil`.
- Train/test split must be by time, with a gap of at least `HORIZON` (60 min) between sets, because labels look 60 min ahead.
- Rebuilding a day overwrites its partition (deterministic, idempotent).
