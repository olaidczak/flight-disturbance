"""Unit tests for the Glue job code without Spark: batch_rows (parse/to_doc), batch_schemas, catch-up days.

Run from repository root:
    PYTHONPATH=src pytest -q tests/test_batch.py
Tests do not call AWS or live external APIs.
"""
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from processing import batch_rows, batch_schemas
from processing.silver_transforms import to_silver
from test_lake import NOW, STATE, noaa_swpc, opensky_record, seismic_record, tomorrow_io

HERE = Path(__file__).parent
NOAA_SAMPLE = json.loads((HERE / "noaa_sample.json").read_text())
TOMORROW_SAMPLE = json.loads((HERE / "tomorrow_io_sample.json").read_text())
SINCE = "2026-11-01T00:00:00Z"


def sample_records():
    """One or more sample records for every silver dataset (from the *_sample.json files)."""
    wind = noaa_swpc.parse_rtsw([r for r in NOAA_SAMPLE["wind"] if r["active"]], "wind", NOW, since=SINCE)
    mag = noaa_swpc.parse_rtsw([r for r in NOAA_SAMPLE["mag"] if r["active"]], "mag", NOW, since=SINCE)
    kp = noaa_swpc.parse_kp(NOAA_SAMPLE["kp"], NOW)
    weather = tomorrow_io.parse(
        {"data": {"time": "2026-11-20T11:55:00Z", "values": TOMORROW_SAMPLE["data"]["values"]},
         "location": {"lat": 52.1, "lon": 20.9}}, "EPWA", NOW)
    return {
        "opensky": [opensky_record()],
        "tomorrow_io": [weather],
        "seismic": [seismic_record()],
        "noaa_swpc_wind": wind,
        "noaa_swpc_mag": mag,
        "noaa_swpc_kp": kp,
    }


# ------------------------------------------------------------------ schemas
@pytest.mark.parametrize("name", [d[0] for d in batch_schemas.DATASETS])
def test_schema_covers_every_silver_field_from_samples(name):
    records = sample_records()[name]
    assert records, f"no sample records for {name}"
    lines = [json.dumps(to_silver(r)) for r in records]
    assert batch_schemas.unknown_fields(name, lines) == set()


def test_schema_detects_new_field():
    doc = to_silver(opensky_record())
    doc["data"]["new_field"] = 1
    assert batch_schemas.unknown_fields("opensky", [json.dumps(doc)]) == {"new_field"}


@pytest.mark.parametrize("name", [d[0] for d in batch_schemas.DATASETS])
def test_ddl_has_envelope_and_all_data_fields(name):
    ddl = batch_schemas.ddl(name)
    for col in ("event_id STRING", "ingestion_time STRING", "location STRUCT<lat: DOUBLE, lon: DOUBLE, depth: DOUBLE>",
                "silver_version INT", "ingest_date STRING"):
        assert col in ddl
    for field in batch_schemas.data_fields(name):
        assert f"`{field}`:" in ddl
    assert ddl.count("<") == ddl.count(">")
    assert len(batch_schemas.data_fields(name)) == len(set(batch_schemas.data_fields(name)))  # no duplicates


def test_dataset_name_and_datasets_cover_all_sources():
    assert batch_schemas.dataset_name("noaa_swpc", "wind") == "noaa_swpc_wind"
    assert batch_schemas.dataset_name("opensky") == "opensky"
    assert {s for _, s, _ in batch_schemas.DATASETS} == {"opensky", "tomorrow_io", "seismic", "noaa_swpc"}


# --------------------------------------------------------------- parse / to_doc
def row_from(rec, ingest_date="2026-11-20"):
    return SimpleNamespace(**dict(zip(batch_rows.COLS, batch_rows.parse(rec.to_json()))), ingest_date=ingest_date)


def test_parse_keeps_envelope_and_stores_location_and_payload_as_json_text():
    rec = opensky_record()
    event_id, source, event_time, ingestion_time, location, payload = batch_rows.parse(rec.to_json())
    assert (event_id, source, event_time, ingestion_time) == (rec.event_id, rec.source, rec.event_time, rec.ingestion_time)
    assert json.loads(location) == rec.location
    assert json.loads(payload) == rec.payload


def test_to_doc_equals_to_silver_plus_ingest_date():
    rec = opensky_record()
    doc = json.loads(batch_rows.to_doc(row_from(rec)))
    expected = to_silver(rec)
    expected["ingest_date"] = "2026-11-20"
    assert doc == expected
    assert doc["data"]["callsign"] == "LOT123"


def test_to_doc_inactive_satellite_is_none():
    inactive = noaa_swpc.parse_rtsw(
        [{"time_tag": "2026-11-20T11:57:00", "source": "ACE", "active": False, "proton_speed": 1.0}],
        "wind", NOW, since="2026-11-20T11:00:00Z")[0]
    assert batch_rows.to_doc(row_from(inactive)) is None


def test_seismic_silver_event_id_has_no_lastupdate():
    doc = json.loads(batch_rows.to_doc(row_from(seismic_record())))
    assert doc["event_id"] == seismic_record().silver_event_id
    assert doc["event_id"].count(":") == 1


# ------------------------------------------------------------------ catch-up days
def test_pending_days_skips_today_and_marked_days():
    raw = ["2026-11-25", "2026-11-26", "2026-11-27", "2026-11-28"]
    assert batch_rows.pending_days(raw, ["2026-11-26"], "2026-11-28") == ["2026-11-25", "2026-11-27"]


def test_pending_days_empty_when_everything_is_done():
    assert batch_rows.pending_days(["2026-11-27"], ["2026-11-27"], "2026-11-28") == []


# ------------------------------------------------- fast reader for legacy JSON files
class ListingS3:
    """Minimal S3 stub: list_objects_v2 (Prefix, Delimiter, ContinuationToken; 2 items per page) and get_object."""

    PAGE = 2

    def __init__(self, objects: dict[str, bytes]):
        self.objects = objects
        self.fail_on: str | None = None

    def list_objects_v2(self, Bucket, Prefix, Delimiter=None, ContinuationToken=None):
        keys = sorted(k for k in self.objects if k.startswith(Prefix))
        if Delimiter:
            dirs = sorted({k[: k.index(Delimiter, len(Prefix)) + 1] for k in keys if Delimiter in k[len(Prefix):]})
            items = [("dir", d) for d in dirs] + [("key", k) for k in keys if Delimiter not in k[len(Prefix):]]
        else:
            items = [("key", k) for k in keys]
        start = int(ContinuationToken or 0)
        page = items[start:start + self.PAGE]
        resp = {"CommonPrefixes": [{"Prefix": v} for t, v in page if t == "dir"],
                "Contents": [{"Key": v} for t, v in page if t == "key"]}
        if start + self.PAGE < len(items):
            resp["NextContinuationToken"] = str(start + self.PAGE)
        return resp

    def get_object(self, Bucket, Key):
        import io

        if Key == self.fail_on:
            raise RuntimeError("boom")
        return {"Body": io.BytesIO(self.objects[Key])}


def legacy_store():
    recs = [opensky_record(), opensky_record(state=["abc123"] + STATE[1:])]
    kp = noaa_swpc.parse_kp([{"time_tag": "2026-11-20T09:00:00", "Kp": 3.0}], NOW)[0]
    objects = {r.s3_key_bronze: r.to_json().encode() for r in recs + [kp]}
    objects["bronze/source=opensky/date=2026-11-19/old.json"] = recs[0].to_json().encode()
    objects["bronze/source=opensky/date=2026-11-19/notes.txt"] = b"ignored"
    objects["silver/source=opensky/date=2026-11-20/x.json"] = b"{}"  # silver must never be read
    objects["raw/ingest_date=2026-11-28/source=opensky/h.jsonl"] = b"{}"
    return ListingS3(objects), recs, kp


def test_list_legacy_keys_returns_only_bronze_json_across_pages():
    s3, recs, kp = legacy_store()
    keys = batch_rows.list_legacy_keys(s3, "b")
    assert keys == sorted([r.s3_key_bronze for r in recs] + [kp.s3_key_bronze, "bronze/source=opensky/date=2026-11-19/old.json"])
    assert all(k.startswith("bronze/") and k.endswith(".json") for k in keys)


def test_list_legacy_keys_can_filter_by_event_date():
    s3, recs, kp = legacy_store()
    keys = batch_rows.list_legacy_keys(s3, "b", event_dates=["2026-11-19"])
    assert keys == ["bronze/source=opensky/date=2026-11-19/old.json"]


def test_read_legacy_rows_matches_parse_and_keeps_order():
    s3, recs, kp = legacy_store()
    keys = [r.s3_key_bronze for r in recs] + [kp.s3_key_bronze]
    rows = list(batch_rows.read_legacy_rows(s3, "b", keys, threads=4))
    assert rows == [batch_rows.parse(r.to_json()) for r in recs + [kp]]


def test_read_legacy_rows_failure_is_raised_not_swallowed():
    s3, recs, _ = legacy_store()
    s3.fail_on = recs[1].s3_key_bronze
    with pytest.raises(RuntimeError):
        list(batch_rows.read_legacy_rows(s3, "b", [r.s3_key_bronze for r in recs]))


def test_list_keys_filters_by_prefix_and_suffix():
    s3, recs, kp = legacy_store()
    assert batch_rows.list_keys(s3, "b", "raw/ingest_date=2026-11-28/", ".jsonl") == [
        "raw/ingest_date=2026-11-28/source=opensky/h.jsonl"]
    assert batch_rows.list_keys(s3, "b", "raw/ingest_date=2030-01-01/", ".jsonl") == []


def test_read_rows_jsonl_returns_one_row_per_line_and_skips_blank_lines():
    s3, recs, kp = legacy_store()
    a, b = recs
    s3.objects["raw/ingest_date=2026-11-28/source=opensky/x.jsonl"] = (a.to_json() + "\n" + b.to_json() + "\n\n").encode()
    s3.objects["raw/ingest_date=2026-11-28/source=noaa_swpc/y.jsonl"] = kp.to_json().encode()
    keys = ["raw/ingest_date=2026-11-28/source=opensky/x.jsonl", "raw/ingest_date=2026-11-28/source=noaa_swpc/y.jsonl"]
    rows = list(batch_rows.read_rows(s3, "b", keys, jsonl=True, threads=4))
    assert rows == [batch_rows.parse(r.to_json()) for r in (a, b, kp)]


def test_read_rows_jsonl_failure_is_raised():
    s3, recs, _ = legacy_store()
    key = "raw/ingest_date=2026-11-28/source=opensky/x.jsonl"
    s3.objects[key] = b'{"event_id": "not a record"'  # truncated JSON
    with pytest.raises(ValueError):
        list(batch_rows.read_rows(s3, "b", [key], jsonl=True))


def test_read_rows_jsonl_does_not_split_on_unicode_line_separators():
    s3, recs, _ = legacy_store()
    rec = opensky_record()
    rec = type(rec)(**{**rec.__dict__, "payload": {**rec.payload, "note": "a b\u0085c"}})
    key = "raw/ingest_date=2026-11-28/source=opensky/u.jsonl"
    s3.objects[key] = rec.to_json().encode()
    rows = list(batch_rows.read_rows(s3, "b", [key], jsonl=True))
    assert len(rows) == 1 and json.loads(rows[0][5])["note"] == "a b\u0085c"


def test_to_doc_accepts_ingest_date_read_by_spark_as_date_object():
    import datetime

    doc = json.loads(batch_rows.to_doc(row_from(opensky_record(), ingest_date=datetime.date(2026, 11, 28))))
    assert doc["ingest_date"] == "2026-11-28"


def test_to_doc_upgrades_legacy_flat_tomorrow_io_payload():
    new = tomorrow_io.parse(
        {"data": {"time": "2026-11-20T11:55:00Z", "values": TOMORROW_SAMPLE["data"]["values"]},
         "location": {"lat": 52.1, "lon": 20.9}}, "EPWA", NOW)
    legacy = type(new)(**{**new.__dict__, "payload": {"station": "EPWA", **TOMORROW_SAMPLE["data"]["values"]}})
    assert json.loads(batch_rows.to_doc(row_from(legacy))) == json.loads(batch_rows.to_doc(row_from(new)))
