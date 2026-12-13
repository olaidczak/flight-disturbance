"""Job AWS Glue (Spark): lake/silver (Parquet) -> lake/gold (Parquet), tabele cech ML.

Tabele (--table, domyślnie obie): landing_eta (docs/ml-task1-eta.md), airport_weather_t60
(docs/ml-task2-3-weather.md). Logika: processing.gold_spark, reguły: processing.gold_features.

Bez argumentów job buduje każdy gotowy dzień bez znacznika lake/_done_gold/<tabela>/date=D. Dzień D jest
gotowy, gdy silver ma znaczniki lake/_done/ingest_date= dla D-1, D i D+1 (cechy potrzebują D-1, etykiety D+1),
a D >= 2026-11-21. Zapis nadpisuje tylko partycję date=D (partitionOverwriteMode=dynamic), więc powtórka daje
ten sam wynik.

Ręcznie (np. po przeliczeniu silver; gold nie unieważnia się sam):
  --day D                 jeden dzień
  --from D1 --to D2       zakres dni (włącznie)
  --force true            pomiń kontrolę, czy silver z D-1..D+1 jest gotowy (tylko świadomie)
Zbudowane dni rejestrowane są w Glue Data Catalog (baza --database, tabela = nazwa tabeli gold).

Pakiet zależności (common/, processing/) dostarcza --extra-py-files s3://.../glue/deps.zip.
"""
import argparse

import boto3
from pyspark.sql import SparkSession, functions as F

from processing import gold_features as G
from processing.batch_rows import _pages
from processing.gold_spark import BUILDERS, TABLES

p = argparse.ArgumentParser()
p.add_argument("--bucket", required=True)
p.add_argument("--table", default="all", choices=["all", *TABLES])
p.add_argument("--day")
p.add_argument("--from", dest="from_day")
p.add_argument("--to", dest="to_day")
p.add_argument("--force", default="false")
p.add_argument("--database", default="flight_disruption_gold")
a, _ = p.parse_known_args()                   # Glue dokłada własne argumenty

B = f"s3://{a.bucket}"
spark = SparkSession.builder.getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "false")  # ingest_date zostaje tekstem
s3 = boto3.client("s3")
glue = boto3.client("glue")


# ----------------------------------------------------------------------- znaczniki
def list_days(prefix, key_prefix):
    """Dni z kluczy <prefix><key_prefix>YYYY-MM-DD..."""
    start = len(prefix + key_prefix)
    return {o["Key"][start:][:10] for r in _pages(s3, a.bucket, prefix + key_prefix) for o in r.get("Contents", [])}


def silver_done():
    return list_days("lake/_done/", "ingest_date=")


def gold_done(table):
    return list_days(f"lake/_done_gold/{table}/", "date=")


def mark_done(table, day):
    s3.put_object(Bucket=a.bucket, Key=f"lake/_done_gold/{table}/date={day}", Body=b"")


# --------------------------------------------------------------------- katalog Glue
PARQUET = {
    "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
    "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
    "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"},
}


def register_catalog(table, schema, day):
    """Tabela (kolumny ze schematu DataFrame, partycja date) i partycja dnia w Glue Data Catalog."""
    location = f"{B}/lake/gold/{table}/"
    columns = [{"Name": f.name, "Type": f.dataType.simpleString()} for f in schema.fields if f.name != "date"]
    table_input = {
        "Name": table, "TableType": "EXTERNAL_TABLE",
        "Parameters": {"classification": "parquet", "EXTERNAL": "TRUE"},
        "PartitionKeys": [{"Name": "date", "Type": "string"}],
        "StorageDescriptor": {"Columns": columns, "Location": location, **PARQUET},
    }
    try:
        glue.get_table(DatabaseName=a.database, Name=table)
        glue.update_table(DatabaseName=a.database, TableInput=table_input)
    except glue.exceptions.EntityNotFoundException:
        glue.create_table(DatabaseName=a.database, TableInput=table_input)
    partition = {"Values": [day], "StorageDescriptor": {"Columns": columns, "Location": f"{location}date={day}/", **PARQUET}}
    try:
        glue.create_partition(DatabaseName=a.database, TableName=table, PartitionInput=partition)
    except glue.exceptions.AlreadyExistsException:
        pass  # partycja z poprzedniego przebiegu; dane nadpisane w tej samej lokalizacji


# ----------------------------------------------------------------------------- praca
def summary(table, df):
    """Krótkie podsumowanie do logu: liczba wierszy, pokrycie i odsetek etykiet."""
    labels = ["y_land"] if table == "landing_eta" else ["y_vis", "y_ceil"]
    row = df.agg(F.count("*").alias("n"), *[F.count(c).alias(f"{c}_n") for c in labels],
                 *[F.avg(c).alias(f"{c}_avg") for c in labels]).first()
    return row["n"], {c: (row[f"{c}_n"], row[f"{c}_avg"]) for c in labels}


def process_day(table, day):
    df = BUILDERS[table](spark, B, day).cache()
    n, stats = summary(table, df)
    parts = ", ".join(f"{c}: {k} z etykietą, średnia {avg if avg is None else round(avg, 4)}" for c, (k, avg) in stats.items())
    print(f"gold {table} {day}: {n} wierszy ({parts})")
    if n == 0:
        print(f"UWAGA: brak wierszy dla {table} {day}, nic nie zapisano")
    else:
        df.coalesce(1).write.mode("overwrite").partitionBy("date").parquet(f"{B}/lake/gold/{table}")
        register_catalog(table, df.schema, day)
    df.unpersist()
    mark_done(table, day)


def days_for(table, silver):
    if a.day:
        days = [a.day]
    elif a.from_day and a.to_day:
        days = G.days_between(a.from_day, a.to_day)
    else:
        return G.ready_days(silver, gold_done(table))
    if a.force == "true":
        return days
    ready = []
    for d in days:
        missing = G.missing_inputs(d, silver)
        if missing:
            print(f"UWAGA: pomijam {table} {d}, silver nie jest gotowy dla dni: {missing}")
        else:
            ready.append(d)
    return ready


silver = silver_done()
for table in TABLES if a.table == "all" else [a.table]:
    days = days_for(table, silver)
    print(f"{table}: dni do przetworzenia: {days}")
    for d in days:
        process_day(table, d)
