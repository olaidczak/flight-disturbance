"""Constants of the gold tables. Single source: docs/ml-task1-eta.md and docs/ml-task2-3-weather.md.

Stdlib only, no Spark: the same values can be reused by the speed layer.
"""
from __future__ import annotations

EARTH_RADIUS_KM = 6371.0

# First day built by the nightly catch-up (2026-11-20 is a partial day: data starts mid-day).
FIRST_DAY = "2026-11-21"

AIRPORTS = {  # ICAO -> (lat, lon)
    "EPWA": (52.166, 20.967),
    "EPKK": (50.078, 19.785),
    "EPGD": (54.378, 18.466),
    "EPWR": (51.103, 16.886),
    "EPPO": (52.421, 16.826),
}

# ----------------------------------------------------------------- landing_eta (task 1)
EXCLUDED_CALLSIGNS = ("PPU01", "PPU1")  # flight inspection
EXCLUDED_PREFIXES = ("PLF", "SP")       # Polish Air Force, Polish private aircraft
MAX_POSITION_AGE_S = 60
MAX_VELOCITY = 350.0                    # m/s, above it velocity is set to null
SEGMENT_GAP_S = 20 * 60
LOW_ALT_M = 600.0
LANDING_RADIUS_KM = 10.0
FROM_ALT_M = 2000.0
FROM_WINDOW = 30                        # records (~30 min)
TOUCHDOWN_WINDOW_S = 10 * 60
# Minutes from the landing record to touchdown when touchdown is not seen (fixed, from 2026-11-21 -> 12-11 data).
TOUCHDOWN_OFFSET_MIN = {"EPWA": 2.65, "EPGD": 2.03, "EPWR": 2.08, "EPPO": 2.10, "EPKK": 2.48}
PAIR_RADIUS_KM = 100.0
UNKNOWN_END_KM = 30.0
WEATHER_MAX_AGE_S = 30 * 60

# ----------------------------------------------------------- airport_weather_t60 (tasks 2, 3)
STATIONS = tuple(AIRPORTS)
HORIZON_MIN = 60
MATCH_TOLERANCE_S = 2 * 60
LAGS_MIN = (30, 60)
SLOT_S = 15 * 60
VIS_THRESHOLD_KM = 3.0
CEIL_THRESHOLD_KM = 0.5
LAG_COLS = ("visibility", "cloud_ceiling", "humidity", "dewpoint_spread", "pressure_surface_level")
