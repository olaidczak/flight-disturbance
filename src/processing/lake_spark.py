"""Operacje Sparka na lake/ współdzielone przez job Glue (src/batch/batch_job.py): zapis bronze,
budowa silver i szybki odczyt starych plików JSON. Wymaga pyspark (Glue), więc testowane tylko na AWS."""
from __future__ import annotations

import random

from pyspark.sql import Window, functions as F

from processing.batch_rows import COLS, list_keys, list_legacy_keys, parse, to_doc
from processing.batch_schemas import DATASETS, ddl, unknown_fields

SCHEMA = ", ".join(f"{c} string" for c in COLS)  # wszystkie kolumny bronze (poza partycjami) to tekst
FILES_PER_PARTITION = 1500


def _s3_client():
    import boto3
    from botocore.config import Config

    return boto3.client("s3", config=Config(max_pool_connections=64, retries={"max_attempts": 8, "mode": "adaptive"}))


def keys_df(spark, bucket: str, keys: list[str], jsonl: bool, per_partition: int = FILES_PER_PARTITION):
    """Pliki o podanych kluczach jako DataFrame kolumn bronze. Odczyt robią wątki wewnątrz zadań Sparka
    (po `per_partition` plików na zadanie), zamiast jednego zadania na ~30 plików."""
    keys = list(keys)
    random.Random(0).shuffle(keys)  # równomierne obciążenie prefiksów S3 i zadań
    parts = max(1, -(-len(keys) // per_partition))

    def read(it):  # działa na executorze: własny klient S3
        from processing.batch_rows import read_rows

        yield from read_rows(_s3_client(), bucket, list(it), jsonl=jsonl)

    rdd = spark.sparkContext.parallelize(keys, parts).mapPartitions(read)
    return spark.createDataFrame(rdd, SCHEMA)


def legacy_df(spark, bucket: str, event_dates=None):
    """Stare pliki JSON z bronze/ (jeden rekord w pliku) jako DataFrame."""
    keys = list_legacy_keys(_s3_client(), bucket, event_dates)
    print(f"stare pliki JSON do odczytu: {len(keys)}")
    return keys_df(spark, bucket, keys, jsonl=False)


def raw_df(spark, bucket: str, day: str):
    """Paczki JSONL z raw/ jednego dnia ingestion albo None, gdy nie ma plików."""
    keys = list_keys(_s3_client(), bucket, f"raw/ingest_date={day}/", ".jsonl")
    print(f"raw {day}: {len(keys)} plików")
    return keys_df(spark, bucket, keys, jsonl=True, per_partition=500) if keys else None


def write_bronze(df, base: str, day: str | None = None):
    """Dedup po event_id i zapis partycji ingest_date/source (nadpisuje tylko te partycje)."""
    ingest = F.lit(day) if day else F.substring("ingestion_time", 1, 10)
    df = df.withColumn("ingest_date", ingest)
    w = Window.partitionBy("event_id").orderBy("ingestion_time")
    df = df.withColumn("n", F.row_number().over(w)).where("n = 1").drop("n")
    (df.repartition("ingest_date", "source").write.mode("overwrite")
       .partitionBy("ingest_date", "source").parquet(f"{base}/lake/bronze"))


def build_silver(spark, base: str, day: str | None = None):
    bronze = spark.read.parquet(f"{base}/lake/bronze")
    for name, source, series in DATASETS:  # NOAA dzielimy na trzy zbiory (wind, mag, kp)
        src = bronze.where(F.col("source") == source)
        if series:
            src = src.where(F.col("payload").contains(f'"series":"{series}"'))
        if day and source != "seismic":  # seismic zawsze liczymy z całej historii
            src = src.where(F.col("ingest_date") == day)
        docs = src.rdd.map(to_doc).filter(lambda x: x is not None)
        if docs.isEmpty():
            continue
        extra = unknown_fields(name, docs.take(2000))  # wykrywa nowe pola w źródle
        if extra:
            print(f"UWAGA {name}: pola spoza schematu zostaną pominięte: {sorted(extra)}")
        silver = spark.read.schema(ddl(name)).json(docs)
        out = f"{base}/lake/silver/{name}"
        if name == "seismic":  # jeden wiersz na trzęsienie, wygrywa najnowszy lastupdate
            w = Window.partitionBy("event_id").orderBy(F.col("data.lastupdate").desc())
            silver = silver.withColumn("n", F.row_number().over(w)).where("n = 1").drop("n")
            silver.coalesce(1).write.mode("overwrite").parquet(out)
        else:
            (silver.repartition("ingest_date").write.mode("overwrite")
                   .partitionBy("ingest_date").parquet(out))
        print(f"silver {name}: {silver.count()} wierszy")
