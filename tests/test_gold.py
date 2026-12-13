"""Unit tests for the gold layer rules without Spark: gold_constants, gold_features, catch-up days.

Run from repository root:
    PYTHONPATH=src pytest -q tests/test_gold.py
Tests do not call AWS or live external APIs.
"""
import math

import pytest

from processing import gold_constants as C
from processing import gold_features as G


# ------------------------------------------------------------------ geometry (T-GOLD-01)
def test_haversine_zero_and_known_distance():
    assert G.haversine_km(52.0, 21.0, 52.0, 21.0) == 0
    # EPWA -> EPKK: 2.088 deg of latitude = 232.2 km, 1.182 deg of longitude at 51.1 deg N = 82.5 km -> 246.4 km
    assert G.haversine_km(*C.AIRPORTS["EPWA"], *C.AIRPORTS["EPKK"]) == pytest.approx(246.4, abs=0.5)
    assert G.haversine_km(0, 0, 0, 1) == pytest.approx(111.19, abs=0.05)  # 1 degree of longitude at the equator


def test_bearing_cardinal_directions():
    assert G.bearing_deg(0, 0, 1, 0) == pytest.approx(0)       # north
    assert G.bearing_deg(0, 0, 0, 1) == pytest.approx(90)      # east
    assert G.bearing_deg(0, 0, -1, 0) == pytest.approx(180)    # south
    assert G.bearing_deg(0, 0, 0, -1) == pytest.approx(270)    # west


def test_nearest_airport():
    code, km = G.nearest_airport(52.2, 21.0)
    assert code == "EPWA" and km < 10
    assert G.nearest_airport(54.4, 18.5)[0] == "EPGD"


def test_heading_align():
    assert G.heading_align(90, 90) == pytest.approx(1)
    assert G.heading_align(90, 270) == pytest.approx(-1)
    assert G.heading_align(0, 90) == pytest.approx(0, abs=1e-12)
    assert G.heading_align(None, 90) is None and G.heading_align(10, None) is None


def test_glide_ratio_and_naive_eta_have_no_infinity():
    assert G.glide_ratio(3000, 60) == pytest.approx(0.05)
    assert G.glide_ratio(None, 60) is None and G.glide_ratio(3000, 0) is None
    assert G.naive_eta_min(60, 100) == pytest.approx(10)  # 60 km at 100 m/s = 10 min
    assert G.naive_eta_min(60, 0) is None and G.naive_eta_min(60, None) is None


def test_velocity_above_limit_becomes_null():
    assert G.clean_velocity(350.0) == 350.0
    assert G.clean_velocity(350.1) is None and G.clean_velocity(None) is None


@pytest.mark.parametrize("callsign,excluded", [
    ("PPU01", True), ("PPU1", True), ("PPU 01", True), ("PLF123", True), ("PLF 45", True),
    ("SP-ABC", True), ("SPX", True), ("LOT3981", False), ("RYR12AB", False), (None, False), ("", False),
])
def test_excluded_callsigns(callsign, excluded):
    assert G.is_excluded_callsign(callsign) is excluded


@pytest.mark.parametrize("callsign,prefix", [
    ("LOT3981", "LOT"), ("  RYR45  ", "RYR"), ("SP-ABC", "OTHER"), ("LOTA12", "OTHER"),
    ("N123AB", "OTHER"), ("", "OTHER"), (None, "OTHER"),
])
def test_callsign_prefix(callsign, prefix):
    assert G.callsign_prefix(callsign) == prefix


def test_stale_position_is_dropped_but_unknown_age_is_kept():
    assert G.position_is_fresh(100, 40) is True      # 60 s: kept
    assert G.position_is_fresh(101, 40) is False     # 61 s: dropped
    assert G.position_is_fresh(100, None) is True and G.position_is_fresh(None, 40) is True


def test_low_treats_null_as_false():
    assert G.is_low(True, None) and G.is_low(None, 599.9) and G.is_low(False, 0)
    assert not G.is_low(None, None) and not G.is_low(False, 600.0) and not G.is_low(None, 5000)


def test_airport_constants_are_complete():
    assert set(C.AIRPORTS) == set(C.TOUCHDOWN_OFFSET_MIN) == set(C.STATIONS)
    assert G.touchdown_offset_min("EPWA") == 2.65 and G.touchdown_offset_min("EPKK") == 2.48


# ---------------------------------------------------------------------- labels (T-GOLD-02)
def test_y_land_cases():
    assert G.y_land("EPWA", "EPWA", 5) == 1.0          # next landing here
    assert G.y_land("EPKK", "EPWA", 5) == 0.0          # lands elsewhere
    assert G.y_land(None, "EPWA", 30.0) is None        # track ended within 30 km: unknown
    assert G.y_land(None, "EPWA", 30.1) == 0.0         # track ended far away: did not land here
    assert G.y_land(None, "EPWA", None) == 0.0


def test_eta_min_only_for_positive_rows():
    assert G.eta_min(1.0, 1300.0, 1000.0) == pytest.approx(5.0)
    assert G.eta_min(0.0, 1300.0, 1000.0) is None
    assert G.eta_min(None, 1300.0, 1000.0) is None


def test_y_below_threshold_and_missing_value():
    assert G.y_below(2.99, C.VIS_THRESHOLD_KM) == 1.0
    assert G.y_below(3.0, C.VIS_THRESHOLD_KM) == 0.0           # at the threshold: not below
    assert G.y_below(0.49, C.CEIL_THRESHOLD_KM) == 1.0
    assert G.y_below(None, C.CEIL_THRESHOLD_KM) is None        # no ceiling => no label (decision in the spec)
    assert G.y_below(None, C.VIS_THRESHOLD_KM) is None         # no observation at t+60


def test_weather_derived_values_with_nulls():
    assert G.dewpoint_spread(5.0, 3.5) == pytest.approx(1.5)
    assert G.dewpoint_spread(None, 3.5) is None
    assert G.gust_excess(9.0, 6.0) == pytest.approx(3.0)
    assert G.gust_excess(None, 6.0) is None


def test_spec_window_constants():
    assert C.SEGMENT_GAP_S == 1200 and C.FROM_WINDOW == 30 and C.PAIR_RADIUS_KM == 100
    assert C.LAGS_MIN == (30, 60) and C.HORIZON_MIN == 60 and C.MATCH_TOLERANCE_S == 120
    assert math.isclose(C.EARTH_RADIUS_KM, 6371.0)


# ------------------------------------------------------------------ catch-up (T-GOLD-03)
def test_ready_days_need_previous_and_next_silver_day():
    silver = ["2026-11-27", "2026-11-28", "2026-11-29", "2026-11-30"]
    # 27: D-1 (11-26) missing; 28 and 29 have both neighbours; 30 has no D+1 yet
    assert G.ready_days(silver, [], first_day="2026-11-21") == ["2026-11-28", "2026-11-29"]


def test_ready_days_skip_built_days_and_respect_start_day():
    silver = [f"2026-11-{d}" for d in range(20, 31)]
    built = ["2026-11-22", "2026-11-23"]
    days = G.ready_days(silver, built, first_day="2026-11-21")
    assert "2026-11-20" not in days and "2026-11-22" not in days and "2026-11-23" not in days
    assert days[0] == "2026-11-21" and days[-1] == "2026-11-29"
    assert days == sorted(days)


def test_ready_days_empty_when_everything_is_built():
    silver = ["2026-11-27", "2026-11-28", "2026-11-29"]
    assert G.ready_days(silver, ["2026-11-28"], first_day="2026-11-21") == []


def test_ready_days_default_start_is_first_full_day():
    silver = ["2026-11-19", "2026-11-20", "2026-11-21", "2026-11-22"]
    assert G.ready_days(silver, []) == ["2026-11-21"]


def test_missing_inputs_lists_unfinished_silver_days():
    done = ["2026-11-27", "2026-11-28", "2026-11-29"]
    assert G.missing_inputs("2026-11-28", done) == []
    assert G.missing_inputs("2026-11-29", done) == ["2026-11-30"]
    assert G.missing_inputs("2026-11-26", done) == ["2026-11-25", "2026-11-26"]


def test_days_between_is_inclusive_and_crosses_months():
    assert G.days_between("2026-11-29", "2026-12-02") == ["2026-11-29", "2026-11-30", "2026-12-01", "2026-12-02"]
    assert G.days_between("2026-11-28", "2026-11-28") == ["2026-11-28"]
