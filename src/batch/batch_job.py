"""Job AWS Glue (Spark): raw/ (JSONL) -> lake/bronze (Parquet) -> lake/silver (Parquet).

Tryby (--mode):
  nightly   przetwarza dni z raw/ (ingest_date < dziś UTC), które nie mają znacznika
            lake/_done/ingest_date=<dzień>. Bez --day sam nadrabia zaległe dni.
            Z --day przelicza tylko ten dzień (np. ponowienie), z --legacy true dołącza
            stare pliki JSON z bronze/ o ingestion_time w tym dniu (tylko przy przejściu).
  backfill  jednorazowo przenosi stare pliki JSON z bronze/ do Parquet (--from, --before).
  check     drukuje liczby wierszy i liczbę starych rekordów, których brakuje w lake/bronze.

Małe pliki z S3 (stare JSON w bronze/, paczki JSONL w raw/) czytają processing.lake_spark.legacy_df
i raw_df: listowanie i odczyt przez boto3 z wątkami w zadaniach Sparka, wielokrotnie szybciej niż
spark.read.text / textFile na globie. Do backfillu uruchamiaj z większą liczbą workerów
(aws glue start-job-run --number-of-workers 10 --timeout 120).

Idempotencja: zapis nadpisuje tylko partycje ingest_date z danego dnia
(spark.sql.sources.partitionOverwriteMode=dynamic), więc powtórka daje ten sam wynik.
Seismic w silver to jeden wiersz na trzęsienie (wygrywa najnowszy lastupdate) i jest
liczony z całego bronze.

Pakiet zależności (common/, processing/) dostarcza --extra-py-files s3://.../glue/deps.zip.
"""
import argparse
from datetime import datetime, timezone

import boto3
from pyspark.sql import SparkSession, functions as F

from processing.batch_rows import pending_days as _pending
from processing.lake_spark import build_silver, legacy_df, raw_df, write_bronze

p = argparse.ArgumentParser()
p.add_argument("--bucket", required=True)
p.add_argument("--mode", choices=["nightly", "backfill", "check"], default="nightly")
p.add_argument("--day")                       # nightly: tylko ten dzień ingestion
p.add_argument("--legacy", default="false")   # nightly: "true" = dołącz stare JSON-y z tego dnia
p.add_argument("--from", dest="from_day", default="0000-00-00")  # backfill: od (włącznie)
p.add_argument("--before")                    # backfill: do (bez tego dnia)
a, _ = p.parse_known_args()                   # Glue dokłada własne argumenty

B = f"s3://{a.bucket}"
spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")  # ingest_date zostaje tekstem
s3 = boto3.client("s3")


# ----------------------------------------------------------------------- S3 / znaczniki
def _list_days(prefix, key_prefix):
    """Dni z kluczy/folderów postaci <prefix><key_prefix>YYYY-MM-DD..."""
    days, token = set(), None
    while True:
        kw = {"Bucket": a.bucket, "Prefix": prefix + key_prefix, "Delimiter": "/"}
        if token:
            kw["ContinuationToken"] = token
        r = s3.list_objects_v2(**kw)
        for item in [c["Prefix"] for c in r.get("CommonPrefixes", [])] + [o["Key"] for o in r.get("Contents", [])]:
            days.add(item[len(prefix + key_prefix):][:10])
        token = r.get("NextContinuationToken")
        if not token:
            return days


def pending_days():
    today = datetime.now(timezone.utc).date().isoformat()
    return _pending(_list_days("raw/", "ingest_date="), _list_days("lake/_done/", "ingest_date="), today)


def mark_done(day):
    s3.put_object(Bucket=a.bucket, Key=f"lake/_done/ingest_date={day}", Body=b"")


# ----------------------------------------------------------------------------- tryby
def process_day(day, legacy=False):
    parts = []
    raw = raw_df(spark, a.bucket, day)
    if raw is not None:
        parts.append(raw)
    else:
        print("brak raw dla", day)
    if legacy:  # stare pliki, których ingestion_time wypada w tym dniu
        # Czytamy wszystkie daty zdarzenia: aktualizacje starych trzęsień ziemi mają starą datę
        # zdarzenia, a ingestion_time z tego dnia (filtr po dacie zdarzenia je pomijał).
        old = legacy_df(spark, a.bucket)
        parts.append(old.where(F.substring("ingestion_time", 1, 10) == day))
    if not parts:
        return
    df = parts[0]
    for extra in parts[1:]:
        df = df.unionByName(extra)
    write_bronze(df, B, day)
    build_silver(spark, B, day)
    mark_done(day)
    print("dzień", day, "gotowy")


if a.mode == "nightly":
    days = [a.day] if a.day else pending_days()
    print("dni do przetworzenia:", days)
    for d in days:
        process_day(d, legacy=a.legacy == "true")

elif a.mode == "backfill":
    df = legacy_df(spark, a.bucket).where(
        (F.substring("ingestion_time", 1, 10) >= a.from_day)
        & (F.substring("ingestion_time", 1, 10) < a.before))
    write_bronze(df, B)  # ingest_date z ingestion_time
    build_silver(spark, B)

else:  # check
    bronze = spark.read.parquet(f"{B}/lake/bronze")
    bronze.groupBy("source").agg(F.count("*").alias("rows")).show()
    legacy = legacy_df(spark, a.bucket).select("event_id")
    missing = legacy.join(bronze.select("event_id"), "event_id", "left_anti").count()
    print("CHECK brakujące stare rekordy w bronze:", missing)
