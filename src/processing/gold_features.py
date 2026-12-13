"""Pure (stdlib only) feature and label rules of the gold tables, plus the catch-up day selection.

The Spark job (gold_spark.py) implements the same rules with column expressions; these functions are
the executable definition of the rules (tested offline) and can be reused by the speed layer.
"""
from __future__ import annotations

import math
import re
from datetime import date, timedelta

from processing import gold_constants as C


# ------------------------------------------------------------------------------ geometry
def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi, dlam = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlam / 2) ** 2
    return 2 * C.EARTH_RADIUS_KM * math.asin(math.sqrt(min(1.0, a)))


def bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Initial bearing from point 1 to point 2, degrees 0-360."""
    p1, p2, dlam = math.radians(lat1), math.radians(lat2), math.radians(lon2 - lon1)
    y = math.sin(dlam) * math.cos(p2)
    x = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dlam)
    return math.degrees(math.atan2(y, x)) % 360


def nearest_airport(lat: float, lon: float) -> tuple[str, float]:
    """(ICAO, km) of the closest airport."""
    return min(((code, haversine_km(lat, lon, *pos)) for code, pos in C.AIRPORTS.items()), key=lambda t: t[1])


# --------------------------------------------------------------------------- row features
def heading_align(true_track: float | None, bearing: float | None) -> float | None:
    """cos(true_track - bearing_to_airport); 1 = flying straight at the airport."""
    if true_track is None or bearing is None:
        return None
    return math.cos(math.radians(true_track - bearing))


def glide_ratio(alt: float | None, dist_km: float) -> float | None:
    if alt is None or dist_km == 0:
        return None
    return alt / (dist_km * 1000)


def naive_eta_min(dist_km: float, velocity: float | None) -> float | None:
    """Distance / speed in minutes; null when speed is null or 0 (no +-inf)."""
    if velocity is None or velocity == 0:
        return None
    return dist_km / (velocity * 0.06)


def clean_velocity(velocity: float | None) -> float | None:
    return None if velocity is not None and velocity > C.MAX_VELOCITY else velocity


def is_excluded_callsign(callsign: str | None) -> bool:
    """Flight inspection, Polish Air Force and Polish private aircraft (compared without spaces)."""
    if callsign is None:
        return False
    cs = callsign.replace(" ", "")
    return cs in C.EXCLUDED_CALLSIGNS or cs.startswith(C.EXCLUDED_PREFIXES)


_AIRLINE = re.compile(r"^[A-Z]{3}[0-9]")


def callsign_prefix(callsign: str | None) -> str:
    """Airline code of an airline flight (LOT3981 -> LOT), else OTHER."""
    cs = (callsign or "").strip()
    return cs[:3] if _AIRLINE.match(cs) else "OTHER"


def position_is_fresh(last_contact_s: float | None, time_position_s: float | None) -> bool:
    """Drop rows only when the position is older than MAX_POSITION_AGE_S; unknown age is kept (spec)."""
    if last_contact_s is None or time_position_s is None:
        return True
    return last_contact_s - time_position_s <= C.MAX_POSITION_AGE_S


def is_low(on_ground: bool | None, alt: float | None) -> bool:
    """on_ground OR alt < 600 m, null treated as false."""
    return bool(on_ground) or (alt is not None and alt < C.LOW_ALT_M)


# ------------------------------------------------------------------------------- labels
def y_land(next_land_airport: str | None, airport: str, end_dist_km: float | None) -> float | None:
    """1 if the next landing is at `airport`; null if there is no next landing and the segment ended within
    UNKNOWN_END_KM of it (coverage lost); else 0."""
    if next_land_airport is None:
        return None if end_dist_km is not None and end_dist_km <= C.UNKNOWN_END_KM else 0.0
    return 1.0 if next_land_airport == airport else 0.0


def eta_min(y: float | None, touchdown_s: float | None, event_s: float) -> float | None:
    """Minutes to touchdown for positive step-1 rows, else null."""
    if y != 1.0 or touchdown_s is None:
        return None
    return (touchdown_s - event_s) / 60


def touchdown_offset_min(airport: str) -> float:
    return C.TOUCHDOWN_OFFSET_MIN[airport]


def y_below(value_in_60min: float | None, threshold: float) -> float | None:
    """1 if the value 60 min later is below the threshold, 0 if not; null if there is no such value
    (no observation at t+60 +-2 min, or the value is null, e.g. no cloud ceiling)."""
    if value_in_60min is None:
        return None
    return 1.0 if value_in_60min < threshold else 0.0


def dewpoint_spread(temperature: float | None, dew_point: float | None) -> float | None:
    return None if temperature is None or dew_point is None else temperature - dew_point


def gust_excess(wind_gust: float | None, wind_speed: float | None) -> float | None:
    return None if wind_gust is None or wind_speed is None else wind_gust - wind_speed


# ------------------------------------------------------------------------- catch-up days
def _shift(day: str, days: int) -> str:
    return (date.fromisoformat(day) + timedelta(days=days)).isoformat()


def ready_days(silver_done, gold_done, first_day: str = C.FIRST_DAY) -> list[str]:
    """Days that can be built: silver done markers exist for D-1, D and D+1 (the specs need D-1 for lags and
    segment starts and D+1 for labels), D >= first_day and D has no gold marker yet. Oldest first."""
    silver, built = set(silver_done), set(gold_done)
    return sorted(d for d in silver
                  if d >= first_day and d not in built and _shift(d, -1) in silver and _shift(d, 1) in silver)


def missing_inputs(day: str, silver_done) -> list[str]:
    """Silver days (D-1, D, D+1) that are not finished yet; empty = `day` can be built."""
    done = set(silver_done)
    return [d for d in (_shift(day, -1), day, _shift(day, 1)) if d not in done]


def days_between(first: str, last: str) -> list[str]:
    """Every day from `first` to `last` inclusive."""
    start, end = date.fromisoformat(first), date.fromisoformat(last)
    return [(start + timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]
