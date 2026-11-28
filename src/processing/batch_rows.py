"""Funkcje dla jobu Glue/Spark (src/batch/batch_job.py). Bez importu pyspark, więc da się je testować offline."""
from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor

from common.schema import Record
from processing.silver_transforms import to_silver

COLS = ["event_id", "source", "event_time", "ingestion_time", "location", "payload"]


def parse(line: str) -> tuple:
    """Jedna linia JSON (Record.to_json()) -> krotka kolumn bronze. location i payload jako tekst JSON."""
    r = json.loads(line)
    return (r["event_id"], r["source"], r["event_time"], r["ingestion_time"],
            json.dumps(r.get("location")), json.dumps(r["payload"], separators=(",", ":")))


def _upgrade_payload(source: str, event_time: str, payload: dict) -> dict:
    """Stare rekordy sprzed zmiany formatu pollera -> obecny format payloadu (bronze zostaje nietknięte).

    tomorrow_io z 2026-11-20 miało płaski payload {station, <pola pogody>}; dziś jest
    {station, response: {data: {time, values}}}, którego oczekuje to_silver."""
    if source == "tomorrow_io" and "response" not in payload:
        values = {k: v for k, v in payload.items() if k != "station"}
        return {"station": payload.get("station"), "response": {"data": {"time": event_time, "values": values}}}
    return payload


def to_doc(row) -> str | None:
    """Wiersz bronze -> dokument silver jako tekst JSON (None = rekord odrzucony przez czyszczenie)."""
    rec = Record.from_json(json.dumps({
        "event_id": row.event_id, "source": row.source, "event_time": row.event_time,
        "ingestion_time": row.ingestion_time, "location": json.loads(row.location),
        "payload": _upgrade_payload(row.source, row.event_time, json.loads(row.payload))}))
    doc = to_silver(rec)
    if doc is None:
        return None
    doc["ingest_date"] = str(row.ingest_date)  # Spark może wczytać partycję jako date
    return json.dumps(doc, ensure_ascii=False)


def pending_days(raw_days, done_days, today: str) -> list[str]:
    """Dni z raw/ bez znacznika _done, tylko zakończone (przed `today`), od najstarszego."""
    return sorted(d for d in set(raw_days) - set(done_days) if d < today)


# ----------------------------------------------------- szybki odczyt starych plików JSON (backfill)
LEGACY_PREFIX = "bronze/"


def _pages(s3, bucket: str, prefix: str, delimiter: str | None = None):
    token = None
    while True:
        kw = {"Bucket": bucket, "Prefix": prefix}
        if delimiter:
            kw["Delimiter"] = delimiter
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        yield resp
        token = resp.get("NextContinuationToken")
        if not token:
            return


def list_legacy_keys(s3, bucket: str, event_dates=None, threads: int = 16) -> list[str]:
    """Klucze starych plików bronze/source=*/date=*/*.json (opcjonalnie tylko wybrane daty zdarzeń).

    Listuje sami (boto3, równolegle po folderach source/date) zamiast globu w Sparku,
    który przy setkach tysięcy plików sam potrzebuje dziesiątek tysięcy zadań na samo listowanie.
    """
    def subdirs(prefix):
        return [c["Prefix"] for r in _pages(s3, bucket, prefix, "/") for c in r.get("CommonPrefixes", [])]

    date_dirs = [d for src in subdirs(f"{LEGACY_PREFIX}source=") for d in subdirs(src)]
    if event_dates is not None:
        wanted = {f"date={d}/" for d in event_dates}
        date_dirs = [d for d in date_dirs if d.rsplit("/", 2)[-2] + "/" in wanted]

    def keys_in(prefix):
        return [o["Key"] for r in _pages(s3, bucket, prefix) for o in r.get("Contents", [])
                if o["Key"].endswith(".json")]

    with ThreadPoolExecutor(threads) as pool:
        return sorted(k for part in pool.map(keys_in, date_dirs) for k in part)


def list_keys(s3, bucket: str, prefix: str, suffix: str = "") -> list[str]:
    """Wszystkie klucze pod prefiksem (rekurencyjnie), opcjonalnie tylko z danym sufiksem."""
    return sorted(o["Key"] for r in _pages(s3, bucket, prefix) for o in r.get("Contents", [])
                  if o["Key"].endswith(suffix))


def read_rows(s3, bucket: str, keys, jsonl: bool = False, threads: int = 32):
    """Czyta pliki równolegle (wątki) i zwraca krotki jak parse().

    jsonl=False: jeden rekord w pliku (stare bronze/). jsonl=True: jeden rekord w linii (raw/).
    Błąd odczytu/parsowania przerywa job, żeby żaden rekord nie zginął po cichu."""
    def get(key):
        text = s3.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
        if not jsonl:
            return [parse(text)]
        return [parse(line) for line in text.split(chr(10)) if line.strip()]

    with ThreadPoolExecutor(threads) as pool:
        for rows in pool.map(get, keys):
            yield from rows


def read_legacy_rows(s3, bucket: str, keys, threads: int = 32):
    return read_rows(s3, bucket, keys, jsonl=False, threads=threads)
