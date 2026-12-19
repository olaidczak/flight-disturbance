# Exploratory Data Analysis (EDA)

This document summarizes the four data sources collected in our S3 Data Lake (`lake/silver/`) and the two ML tables built in `lake/gold/`. All tables and charts below were generated directly by [`notebooks/eda_report.ipynb`](../notebooks/eda_report.ipynb) on local Parquet exports (`2026-11-20` to `2026-12-18`).

---

## 1. Silver Data Lake Overview

Our ingestion pipeline collects four data sources into six Silver Parquet tables (`noaa_swpc` is split into three streams: `wind`, `mag`, and `kp`).

| Dataset | Rows | Columns | From (UTC) | To (UTC) | Avg. Missing (%) |
|---|---:|---:|---|---|---:|
| `opensky` | 3,071,360 | 21 | 2026-11-21 14:51 | 2026-12-18 23:59 | 2.93 |
| `tomorrow_io` | 13,685 | 26 | 2026-11-20 11:49 | 2026-12-18 23:48 | 0.62 |
| `seismic` | 11,888 | 17 | 2023-12-02 14:44 | 2026-12-18 23:48 | 0.00 |
| `noaa_wind` | 9,054 | 33 | 2026-11-20 11:40 | 2026-12-18 23:52 | 30.37 |
| `noaa_mag` | 15,917 | 24 | 2026-11-20 11:40 | 2026-12-18 23:53 | 12.50 |
| `noaa_kp` | 241 | 7 | 2026-11-20 06:00 | 2026-12-18 18:00 | 0.00 |

- **OpenSky** dominates storage volume (~100k–135k rows/day after the first partial day on Nov 21).
- **Tomorrow.io** is completely stable at **480 rows/day** (5 airports × 4 readings/hour × 24 hours).
- **NOAA `wind` / `mag`** show higher average missingness mainly because some optional sensor fields (e.g., `alpha_*` particles and `range`/`scale`/`sensitivity`) are always `NULL` for the active `SOLAR1` satellite.

![Daily record volume across all Silver datasets](images/eda/01_daily_volume.png)

---

## 2. OpenSky Network (Aircraft State Vectors)

- **Coverage**: **3,071,360** snapshots over Poland (`48.9–54.9°N, 14.0–24.2°E`) covering **12,563 unique aircraft** (`icao24`) and **18,237 callsigns**, sampled every ~1 minute.
- **Traffic patterns**: Clear diurnal cycle with a night minimum around `00:00–03:00 UTC` and peak traffic around `10:00–12:00 UTC`. On the map, dense corridors surround Warsaw (`EPWA`) and western/southern Poland, while the eastern border is mostly empty due to closed Ukrainian airspace.
- **Data quality & cleaning rules**:
  - **11.10%** (`340,821` rows) repeat an old GPS position (`last_contact − time_position > 60 s`) — dropped in Gold so airport distances remain accurate.
  - **3.27%** (`100,302` rows) report unphysical velocities (`> 350 m/s`) — set to `NULL` in Gold.
  - **5.42%** (`166,315` rows) are military, private, or flight-inspection callsigns (`PLF*`, `SP*`, `PPU*`) — excluded from commercial landing prediction.
  - *Notable limitation*: OpenSky has almost no surface ADS-B coverage at Kraków (`EPKK`) — only **2 `on_ground` records** within 10 km across the whole month (vs. `5,697`–`88,018` at the other four airports).

![OpenSky flight density and hourly traffic](images/eda/02_opensky.png)

---

## 3. Tomorrow.io (Airport Weather)

Polled every 15 minutes at the five main Polish airports (`EPWA`, `EPKK`, `EPGD`, `EPWR`, `EPPO`) in metric units (`km`, `m/s`, `°C`).

| Airport | Rows | Median Visibility (km) | Visibility < 3 km (%) | Ceiling NULL (%) | Ceiling < 0.5 km (% non-null) | Mean Temp (°C) | Mean Wind (m/s) | Snow (%) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `EPGD` | 2,737 | 10.0 | 5.85 | 16.00 | 55.02 | 0.97 | 4.65 | 3.98 |
| `EPKK` | 2,737 | 9.5 | 15.16 | 10.74 | 43.51 | -0.57 | 2.66 | 8.77 |
| `EPPO` | 2,737 | 10.0 | 17.39 | 10.45 | 49.53 | 0.75 | 2.33 | 5.99 |
| `EPWA` | 2,737 | 10.0 | 7.67 | 16.48 | 63.08 | 0.37 | 3.06 | 3.76 |
| `EPWR` | 2,737 | 10.0 | 9.90 | 8.77 | 42.65 | 0.53 | 2.02 | 3.95 |

- **Operational weather differences**: Low visibility (`< 3 km`) was most frequent in Poznań (`EPPO`, 17.4%) and Kraków (`EPKK`, 15.2%), while low cloud ceilings (`< 0.5 km`) occurred most often in Warsaw (`EPWA`, 63.1%) and Gdańsk (`EPGD`, 55.0%). Visibility dropped sharply across all airports during the foggy/overcast spell in early December.
- **Why `cloud_ceiling` is `NULL`**: When `cloud_ceiling` is present, median `cloud_cover` is **87.5%**, whereas when `cloud_ceiling` is `NULL`, median `cloud_cover` drops to **25.0%**. This confirms that `NULL` represents clear/scattered sky (no ceiling), not missing sensor data.

![Tomorrow.io airport visibility and hazard frequency](images/eda/03_tomorrow_io.png)

---

## 4. SeismicPortal EMSC (Global Earthquakes)

- **Volume & magnitudes**: **11,888 unique earthquakes** worldwide (deduplicated to the latest update per event in Silver). Magnitudes range from `M0.1` to `M7.4` (median `M2.7`), with a median depth of `10.0 km`. Most events occur along the Pacific Ring of Fire and the Mediterranean belt (top regions: Western/Central/Eastern Turkey, Chile, Aleutian Islands).
- *Historical catalog updates*: **1,330 events (~11.2%)** have `event_time` from before collection started (including `2023–2025`), because EMSC broadcasts revisions to older earthquake entries over the live WebSocket.
- **Relevance to Polish aviation**: Within 500 km of our 5 Polish airports there were **63 minor tremors** (max `M3.7`, **0 events ≥ M4.0**), so seismic events did not cause aviation disruptions during this window and are excluded from ML training.

![SeismicPortal EMSC global map and magnitude distribution](images/eda/04_seismic.png)

---

## 5. NOAA SWPC (Space Weather)

- **Streams**: `noaa_wind` (**9,054** rows), `noaa_mag` (**15,917** rows), and `noaa_kp` (**241** 3-hour rows). After filtering out inactive satellites in Silver, **100%** of `wind` and `mag` readings come from the active **`SOLAR1`** satellite.
- **Activity level**: Median solar wind speed is **385.1 km/s** (max **604.7 km/s**), median IMF `Bt` is **5.10 nT** (`Bz < −5 nT` in only `3.0%` of readings). Geomagnetic conditions stayed predominantly quiet (**89.2%** with `Kp < 3`, peak `Kp = 4.67`, and **0 geomagnetic storms** reaching the G1 threshold `Kp ≥ 5`). Because no storms occurred and space weather has no physical link to airport fog, NOAA is kept for monitoring only.

![NOAA SWPC solar wind speed and planetary Kp index](images/eda/05_noaa.png)

---

## 6. Weather Feature Correlations

The Spearman correlation matrix confirms clear physical relationships in Tomorrow.io:
- **Humidity** has the strongest negative correlation with both `visibility` (`-0.62`) and `cloud_ceiling` (`-0.60`).
- **Cloud base** correlates strongly with `cloud_ceiling` (`+0.69`) and `visibility` (`+0.57`).
- `temperature` / `dew_point` (`+0.87`) and `wind_speed` / `wind_gust` (`+0.90`) are strongly collinear, which is why derived differences (`dewpoint_spread` and `gust_excess`) are used as features in Gold.

![Tomorrow.io weather features Spearman correlation matrix](images/eda/06_weather_correlations.png)

---

## 7. Gold Layer ML Tables

Our nightly Glue job builds two ML-ready tables from `opensky` and `tomorrow_io` (`2026-11-21` to `2026-12-17`, 27 days):

- **`landing_eta`** (**750,552** airborne aircraft–airport pairs within 100 km): overall `y_land = 1` rate is **21.9%**, ranging from **8.8%** (`EPPO`) to **43.1%** (`EPWA`) depending on how much transit traffic passes over the airport. Median `eta_min` is ~`10 min`. Because of missing ground ADS-B coverage, **100%** of `EPKK` touchdowns are estimated.
- **`airport_weather_t60`** (**12,965** observations): Task 2 (`y_vis`: visibility `< 3 km` in 60 min) is imbalanced (**10.7%** positive), while Task 3 (`y_ceil`: ceiling `< 0.5 km` in 60 min) is balanced overall (**51.2%** positive).
- *Temporal drift*: As shown on the right panel below, the daily positive rate of `y_ceil` shifts dramatically across weather regimes (from ~1% in late November to >95% in early December, then down to ~18%), which helps explain why the Task 3 classifier struggled with a fixed threshold compared to persistence.

![Gold ML target class balance and daily weather label drift](images/eda/07_gold_targets.png)
