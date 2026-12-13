"""Spark implementation of the gold tables `landing_eta` and `airport_weather_t60`.

Rules and constants: docs/ml-task1-eta.md, docs/ml-task2-3-weather.md, gold_constants.py. The same rules as
pure Python live in gold_features.py (tested offline); this module expresses them as Spark columns.

Assumes spark.sql.session.timeZone=UTC and spark.sql.sources.partitionColumnTypeInference.enabled=false
(set in gold_job.py), so `ingest_date` is read as a string.
"""
from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from processing import gold_constants as C

ISO_UTC = "yyyy-MM-dd'T'HH:mm:ss'Z'"
LANDING_ETA = "landing_eta"
AIRPORT_WEATHER = "airport_weather_t60"
TABLES = (LANDING_ETA, AIRPORT_WEATHER)


# ------------------------------------------------------------------------------ reading
def _shift(day: str, days: int) -> str:
    return (date.fromisoformat(day) + timedelta(days=days)).isoformat()


def read_silver(spark: SparkSession, base: str, name: str, day: str) -> DataFrame:
    """Silver rows of one dataset for building `day`: ingest_date D-1..D+1, event_time from D-1 00:00 to D+2 00:00."""
    lo, hi = _shift(day, -1), _shift(day, 1)
    df = (spark.read.parquet(f"{base}/lake/silver/{name}")
          .where((F.col("ingest_date") >= lo) & (F.col("ingest_date") <= hi))
          .withColumn("event_time", F.col("event_time").cast("timestamp")))
    return df.where((F.col("event_time") >= F.lit(lo).cast("timestamp"))
                    & (F.col("event_time") < F.lit(_shift(day, 2)).cast("timestamp")))


def _day_bounds(day: str):
    return F.lit(day).cast("timestamp"), F.lit(_shift(day, 1)).cast("timestamp")


# ------------------------------------------------------------------------------ geometry
def haversine_km(lat: F.Column, lon: F.Column, lat2: float, lon2: float) -> F.Column:
    p1, p2 = F.radians(lat), F.radians(F.lit(lat2))
    dphi, dlam = p2 - p1, F.radians(F.lit(lon2) - lon)
    a = F.sin(dphi / 2) ** 2 + F.cos(p1) * F.cos(p2) * F.sin(dlam / 2) ** 2
    return 2 * C.EARTH_RADIUS_KM * F.asin(F.sqrt(F.least(F.lit(1.0), a)))


def bearing_deg(lat: F.Column, lon: F.Column, lat2: float, lon2: float) -> F.Column:
    p1, p2 = F.radians(lat), F.radians(F.lit(lat2))
    dlam = F.radians(F.lit(lon2) - lon)
    y = F.sin(dlam) * F.cos(p2)
    x = F.cos(p1) * F.sin(p2) - F.sin(p1) * F.cos(p2) * F.cos(dlam)
    return F.pmod(F.degrees(F.atan2(y, x)), F.lit(360.0))


# ------------------------------------------------------------------- landing_eta: cleaning
def clean_opensky(raw: DataFrame) -> DataFrame:
    """Step 1 of ml-task1-eta.md: cleaning, deduplication, velocity and altitude."""
    d = F.col("data")
    df = raw.select(
        "event_id", "event_time",
        d["icao24"].alias("icao24"), d["callsign"].alias("callsign"),
        d["time_position"].cast("timestamp").alias("time_position"),
        d["last_contact"].cast("timestamp").alias("last_contact"),
        d["latitude"].alias("latitude"), d["longitude"].alias("longitude"),
        d["baro_altitude"].alias("baro_altitude"), d["geo_altitude"].alias("geo_altitude"),
        d["on_ground"].alias("on_ground"), d["velocity"].alias("velocity"),
        d["true_track"].alias("true_track"), d["vertical_rate"].alias("vertical_rate"))
    df = df.where(F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
    cs = F.regexp_replace("callsign", " ", "")
    excluded = cs.isin(*C.EXCLUDED_CALLSIGNS)
    for prefix in C.EXCLUDED_PREFIXES:
        excluded = excluded | cs.startswith(prefix)
    df = df.where(~F.coalesce(excluded, F.lit(False)))  # null callsign is kept
    age = F.unix_timestamp("last_contact") - F.unix_timestamp("time_position")
    df = df.where(age.isNull() | (age <= C.MAX_POSITION_AGE_S))  # unknown age is kept (spec)
    rank = F.row_number().over(Window.partitionBy("icao24", "event_time").orderBy("event_id"))
    df = df.withColumn("_rn", rank).where(F.col("_rn") == 1).drop("_rn")
    velocity = F.when(F.col("velocity") > C.MAX_VELOCITY, F.lit(None).cast("double")).otherwise(F.col("velocity"))
    return (df.withColumn("velocity", velocity)
              .withColumn("alt", F.coalesce("baro_altitude", "geo_altitude")))


# ---------------------------------------------------------------- landing_eta: landings
def add_geometry(fl: DataFrame) -> DataFrame:
    """Step 2: distance to every airport, nearest airport and its distance."""
    for code, (lat, lon) in C.AIRPORTS.items():
        fl = fl.withColumn(f"dist_{code}", haversine_km(F.col("latitude"), F.col("longitude"), lat, lon))
    nearest = F.array_min(F.array(*[
        F.struct(F.col(f"dist_{c}").alias("km"), F.lit(c).alias("code")) for c in C.AIRPORTS]))
    return (fl.withColumn("_n", nearest)
              .withColumn("nearest_km", F.col("_n.km"))
              .withColumn("nearest_airport", F.col("_n.code")).drop("_n"))


def add_segments(fl: DataFrame) -> DataFrame:
    """Step 3: a new segment starts at the first record of an icao24 or after a gap > SEGMENT_GAP_S."""
    w = Window.partitionBy("icao24").orderBy("event_time")
    gap = F.unix_timestamp("event_time") - F.unix_timestamp(F.lag("event_time").over(w))
    fl = fl.withColumn("_new", (gap.isNull() | (gap > C.SEGMENT_GAP_S)).cast("int"))
    fl = fl.withColumn("seg", F.sum("_new").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow))).drop("_new")
    whole = Window.partitionBy("icao24", "seg").orderBy("event_time").rowsBetween(
        Window.unboundedPreceding, Window.unboundedFollowing)
    first = F.first("event_time").over(whole)
    return fl.withColumn("flight_id", F.concat_ws(":", F.col("icao24"), F.date_format(first, ISO_UTC)))


def segment_window() -> Window:
    return Window.partitionBy("icao24", "seg").orderBy("event_time")


def add_landings(fl: DataFrame) -> DataFrame:
    """Steps 4-6: landing records, touchdown time and next landing of every record."""
    ws = segment_window()
    low = F.coalesce(F.col("on_ground"), F.lit(False)) | F.coalesce(F.col("alt") < C.LOW_ALT_M, F.lit(False))
    fl = fl.withColumn("low", low).withColumn("low_near", F.col("low") & (F.col("nearest_km") < C.LANDING_RADIUS_KM))
    prev_low_near = F.lag("low_near").over(ws)  # null for the first record of a segment: not a landing
    max_alt = F.max("alt").over(ws.rowsBetween(-(C.FROM_WINDOW - 1), Window.currentRow))
    cand = F.coalesce(F.col("low_near") & (prev_low_near == F.lit(False)) & (max_alt > C.FROM_ALT_M), F.lit(False))
    fl = fl.withColumn("_cand", cand)
    wa = Window.partitionBy("icao24", "seg", "nearest_airport").orderBy("event_time").rowsBetween(
        Window.unboundedPreceding, Window.currentRow)
    fl = fl.withColumn("is_landing", F.col("_cand") & (F.sum(F.col("_cand").cast("int")).over(wa) == 1)).drop("_cand")

    # touchdown: first on_ground record within LANDING_RADIUS_KM, from the landing record to +TOUCHDOWN_WINDOW_S
    ground = (fl.where(F.coalesce(F.col("on_ground"), F.lit(False)) & (F.col("nearest_km") < C.LANDING_RADIUS_KM))
                .select(F.col("icao24").alias("g_icao24"), F.col("seg").alias("g_seg"),
                        F.col("event_time").alias("ground_time")))
    landings = fl.where("is_landing").select(
        "icao24", "seg", F.col("event_time").alias("land_time"), F.col("nearest_airport").alias("land_airport"))
    in_window = ((F.col("icao24") == F.col("g_icao24")) & (F.col("seg") == F.col("g_seg"))
                 & (F.col("ground_time") >= F.col("land_time"))
                 & (F.unix_timestamp("ground_time") <= F.unix_timestamp("land_time") + C.TOUCHDOWN_WINDOW_S))
    seen = (landings.join(ground, in_window, "left")
            .groupBy("icao24", "seg", "land_time", "land_airport")
            .agg(F.min("ground_time").alias("seen_touchdown")))
    offset = F.coalesce(*[F.when(F.col("land_airport") == code, F.lit(minutes))
                          for code, minutes in C.TOUCHDOWN_OFFSET_MIN.items()])
    estimated = (F.col("land_time").cast("double") + offset * 60).cast("timestamp")
    landings = (seen.withColumn("touchdown_time", F.coalesce("seen_touchdown", estimated))
                    .withColumn("touchdown_estimated", F.col("seen_touchdown").isNull())
                    .select("icao24", "seg", F.col("land_time").alias("event_time"), "land_airport",
                            "touchdown_time", "touchdown_estimated"))
    fl = fl.join(landings, ["icao24", "seg", "event_time"], "left")
    land = F.when(F.col("is_landing"), F.struct(
        F.col("touchdown_time").alias("touchdown"), F.col("land_airport").alias("airport"),
        F.col("touchdown_estimated").alias("estimated")))
    fl = fl.withColumn("_land", land)
    fl = fl.withColumn("next_land", F.first("_land", ignorenulls=True).over(
        ws.rowsBetween(Window.currentRow, Window.unboundedFollowing)))
    return fl.drop("_land", "land_airport", "touchdown_time", "touchdown_estimated", "seen_touchdown")


def landing_counts(fl: DataFrame) -> DataFrame:
    """Landing records per airport and clock hour (for landings_prev_hour)."""
    return (fl.where("is_landing")
              .groupBy(F.col("nearest_airport").alias("airport"), F.date_trunc("hour", "event_time").alias("hour_start"))
              .agg(F.count("*").cast("int").alias("landings_prev_hour")))


def add_changes(fl: DataFrame) -> DataFrame:
    """Step 7: change since the previous record of the same segment, per minute."""
    ws = segment_window()
    minutes = (F.unix_timestamp("event_time") - F.unix_timestamp(F.lag("event_time").over(ws))) / 60.0
    fl = fl.withColumn("_min", minutes)
    fl = fl.withColumn("alt_change", (F.col("alt") - F.lag("alt").over(ws)) / F.col("_min"))
    fl = fl.withColumn("speed_change", (F.col("velocity") - F.lag("velocity").over(ws)) / F.col("_min"))
    whole = ws.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
    for code in C.AIRPORTS:
        d = F.col(f"dist_{code}")
        fl = fl.withColumn(f"closing_{code}", -(d - F.lag(d).over(ws)) / F.col("_min"))
        fl = fl.withColumn(f"end_{code}", F.last(d).over(whole))
    return fl


# ------------------------------------------------------------------------- landing_eta
def clean_weather_obs(raw: DataFrame, columns) -> DataFrame:
    """Tomorrow.io observations of the five stations, deduplicated on (station, event_time)."""
    d = F.col("data")
    df = raw.select("event_id", "event_time", d["station"].alias("station"),
                    *[d[c].alias(c) for c in columns]).where(F.col("station").isin(*C.STATIONS))
    rank = F.row_number().over(Window.partitionBy("station", "event_time").orderBy("event_id"))
    return df.withColumn("_rn", rank).where(F.col("_rn") == 1).drop("_rn")


def build_landing_eta(spark: SparkSession, base: str, day: str) -> DataFrame:
    fl = clean_opensky(read_silver(spark, base, "opensky", day))
    fl = add_changes(add_landings(add_segments(add_geometry(fl))))
    counts = landing_counts(fl)
    start, end = _day_bounds(day)

    parts = []
    for code, (lat, lon) in C.AIRPORTS.items():
        dist = F.col(f"dist_{code}")
        p = fl.where((dist <= C.PAIR_RADIUS_KM) & ~F.col("low")
                     & (F.col("event_time") >= start) & (F.col("event_time") < end))
        parts.append(p.select(
            "event_id", "event_time", "icao24", "flight_id", "callsign", "alt", "velocity", "vertical_rate",
            "true_track", "alt_change", "speed_change", "next_land",
            F.lit(code).alias("airport"), dist.alias("dist_km"),
            F.col(f"closing_{code}").alias("closing_speed"), F.col(f"end_{code}").alias("end_dist_km"),
            bearing_deg(F.col("latitude"), F.col("longitude"), lat, lon).alias("bearing_to_airport")))
    eta = parts[0]
    for extra in parts[1:]:
        eta = eta.unionByName(extra)

    nl = F.col("next_land")
    y = (F.when(nl.isNull(), F.when(F.col("end_dist_km") <= C.UNKNOWN_END_KM, F.lit(None).cast("double"))
                .otherwise(F.lit(0.0)))
         .when(nl["airport"] == F.col("airport"), F.lit(1.0)).otherwise(F.lit(0.0)))
    cs = F.trim("callsign")
    eta = (eta.withColumn("y_land", y)
           .withColumn("eta_min", F.when(F.col("y_land") == 1.0,
                                         (nl["touchdown"].cast("double") - F.col("event_time").cast("double")) / 60.0))
           .withColumn("touchdown_estimated", F.when(F.col("y_land") == 1.0, nl["estimated"]))
           .withColumn("heading_align", F.cos(F.radians(F.col("true_track") - F.col("bearing_to_airport"))))
           .withColumn("glide_ratio", F.when(F.col("dist_km") != 0, F.col("alt") / (F.col("dist_km") * 1000.0)))
           .withColumn("naive_eta_min", F.when(F.col("velocity") != 0, F.col("dist_km") / (F.col("velocity") * 0.06)))
           .withColumn("callsign_prefix", F.when(cs.rlike("^[A-Z]{3}[0-9]"), cs.substr(1, 3)).otherwise(F.lit("OTHER")))
           .withColumn("hour", F.hour("event_time"))
           .withColumn("_min", F.date_trunc("minute", "event_time"))
           .withColumn("traffic", F.count(F.lit(1)).over(Window.partitionBy("airport", "_min")).cast("int"))
           .withColumn("hour_start", F.date_trunc("hour", "event_time") - F.expr("INTERVAL 1 HOUR")))
    counts = counts.select(F.col("airport").alias("c_airport"), F.col("hour_start").alias("c_hour"), "landings_prev_hour")
    eta = (eta.join(counts, (F.col("airport") == F.col("c_airport")) & (F.col("hour_start") == F.col("c_hour")), "left")
              .drop("c_airport", "c_hour", "hour_start"))
    eta = eta.withColumn("landings_prev_hour", F.coalesce("landings_prev_hour", F.lit(0)).cast("int"))

    # latest tomorrow_io observation at the airport within WEATHER_MAX_AGE_S before t
    wcols = ["visibility", "cloud_ceiling", "wind_speed", "wind_gust", "weather_code", "snow_intensity"]
    obs = clean_weather_obs(read_silver(spark, base, "tomorrow_io", day), wcols).select(
        F.col("station").alias("w_station"), F.col("event_time").alias("w_time"), *wcols)
    cond = ((F.col("airport") == F.col("w_station")) & (F.col("w_time") <= F.col("event_time"))
            & (F.col("w_time") >= F.expr(f"event_time - INTERVAL {C.WEATHER_MAX_AGE_S} SECONDS")))
    eta = eta.join(obs, cond, "left")
    latest = F.row_number().over(Window.partitionBy("event_id", "airport").orderBy(F.col("w_time").desc_nulls_last()))
    eta = eta.withColumn("_rn", latest).where(F.col("_rn") == 1).drop("_rn", "w_station", "w_time")
    eta = eta.withColumn("weather_code", F.col("weather_code").cast("int"))

    return eta.select(
        "event_id", "event_time", "icao24", "flight_id", "airport", "dist_km", "closing_speed",
        "bearing_to_airport", "heading_align", "glide_ratio", "naive_eta_min", "alt", "velocity", "vertical_rate",
        "alt_change", "speed_change", "callsign_prefix", "hour", "traffic", "landings_prev_hour",
        *wcols, "y_land", "eta_min", "touchdown_estimated",
        F.date_format("event_time", "yyyy-MM-dd").alias("date"))


# ------------------------------------------------------------------ airport_weather_t60
WEATHER_COLS = ["visibility", "cloud_ceiling", "cloud_base", "cloud_cover", "humidity", "temperature", "dew_point",
                "wind_speed", "wind_gust", "wind_direction", "pressure_surface_level", "weather_code",
                "precipitation_probability", "rain_intensity", "snow_intensity"]


def nearest_observation(base: DataFrame, obs: DataFrame, offset_min: int, cols) -> DataFrame:
    """For every row of `base`: values of `cols` of the same station's observation closest to t + offset_min,
    within +-MATCH_TOLERANCE_S (null if there is none). Returns event_id and the columns prefixed with `o_`."""
    o = obs.select(F.col("station").alias("o_station"), F.col("event_time").alias("o_time"),
                   *[F.col(c).alias(f"o_{c}") for c in cols])
    target = F.col("event_time").cast("double") + offset_min * 60
    diff = F.abs(F.col("o_time").cast("double") - target)
    j = base.select("event_id", "station", "event_time").join(
        o, (F.col("station") == F.col("o_station")) & (diff <= C.MATCH_TOLERANCE_S), "left")
    rank = F.row_number().over(Window.partitionBy("event_id").orderBy(diff.asc_nulls_last(), F.col("o_time").asc()))
    return j.withColumn("_rn", rank).where(F.col("_rn") == 1).select("event_id", *[f"o_{c}" for c in cols])


def build_airport_weather(spark: SparkSession, base: str, day: str) -> DataFrame:
    obs = clean_weather_obs(read_silver(spark, base, "tomorrow_io", day), WEATHER_COLS)
    obs = (obs.withColumn("dewpoint_spread", F.col("temperature") - F.col("dew_point"))
              .withColumn("gust_excess", F.col("wind_gust") - F.col("wind_speed"))
              .withColumn("ceiling_missing", F.col("cloud_ceiling").isNull().cast("int"))
              .withColumn("hour", F.hour("event_time")))
    start, end = _day_bounds(day)
    cur = obs.where((F.col("event_time") >= start) & (F.col("event_time") < end))

    for lag in C.LAGS_MIN:
        past = nearest_observation(cur, obs, -lag, C.LAG_COLS)
        cur = cur.join(past, "event_id", "left")
        for c in C.LAG_COLS:
            cur = cur.withColumn(f"{c}_change_{lag}min", F.col(c) - F.col(f"o_{c}")).drop(f"o_{c}")

    slot = F.floor(F.col("event_time").cast("long") / C.SLOT_S)
    cur = (cur.withColumn("visibility_all_airports", F.avg("visibility").over(Window.partitionBy(slot)))
              .withColumn("ceiling_all_airports", F.avg("cloud_ceiling").over(Window.partitionBy(slot))))

    future = nearest_observation(cur, obs, C.HORIZON_MIN, ["visibility", "cloud_ceiling"])
    cur = cur.join(future, "event_id", "left")
    cur = (cur.withColumn("y_vis", F.when(F.col("o_visibility").isNotNull(),
                                          (F.col("o_visibility") < C.VIS_THRESHOLD_KM).cast("double")))
              .withColumn("y_ceil", F.when(F.col("o_cloud_ceiling").isNotNull(),
                                           (F.col("o_cloud_ceiling") < C.CEIL_THRESHOLD_KM).cast("double"))))
    changes = [f"{c}_change_{lag}min" for c in C.LAG_COLS for lag in C.LAGS_MIN]  # same order as the spec table
    return cur.select(
        "event_id", "event_time", "station", *WEATHER_COLS[:11],
        F.col("weather_code").cast("int").alias("weather_code"), *WEATHER_COLS[12:],
        "dewpoint_spread", "gust_excess", "ceiling_missing", "hour",
        *changes, "visibility_all_airports", "ceiling_all_airports", "y_vis", "y_ceil",
        F.date_format("event_time", "yyyy-MM-dd").alias("date"))


BUILDERS = {LANDING_ETA: build_landing_eta, AIRPORT_WEATHER: build_airport_weather}
