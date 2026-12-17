"""Zbiór treningowy airport_weather_t60 (zadania 2 i 3): lake/gold/airport_weather_t60 -> ml/airport_weather_t60/v=<test_end>/.

    ml/airport_weather_t60/v=<test_end>/{train,validation,test}/part-0.parquet + manifest.json

Podział po dniu event_time. Etykiety patrzą 60 min w przód, więc z train i validation odrzucane są wiersze
z ostatnich GAP_MIN minut przed granicą (spec: przerwa >= HORIZON). Zostają obie etykiety (y_vis, y_ceil);
wiersze z null w danej etykiecie odrzuca trening. Granice zbiorów: okno kroczące jak w prepare_landing_eta.py
(test = ostatnie 3 dni, validation = 3 dni przed nim, train = reszta).

Uruchomienie z katalogu głównego repo:
    PYTHONPATH=src .venv/bin/python -m ml.prepare_weather --test-end 2026-12-14
"""
import argparse
import io
import json
from datetime import date, datetime, timedelta, timezone

import boto3
import pandas as pd

from ml.prepare_landing_eta import days, rolling_bounds

GOLD_PREFIX = "lake/gold/airport_weather_t60/"
OUT_PREFIX = "ml/airport_weather_t60/"
GAP_MIN = 60
LABELS = ["y_vis", "y_ceil"]


def split(df, train_end, val_end):
    """Zwraca {"train", "validation", "test"}; daty 'YYYY-MM-DD' włącznie, test = reszta po val_end."""
    day = df["event_time"].dt.strftime("%Y-%m-%d")

    def before_gap(end):  # event_time + GAP_MIN nie wychodzi poza dzień `end`
        return df["event_time"] < pd.Timestamp(date.fromisoformat(end) + timedelta(days=1)) - pd.Timedelta(minutes=GAP_MIN)

    return {
        "train": df[(day <= train_end) & before_gap(train_end)],
        "validation": df[(day > train_end) & (day <= val_end) & before_gap(val_end)],
        "test": df[day > val_end],
    }


def read_gold(s3, bucket, start, end):
    frames = []
    for day in days(start, end):
        objs = s3.list_objects_v2(Bucket=bucket, Prefix=f"{GOLD_PREFIX}date={day}/").get("Contents", [])
        keys = [o["Key"] for o in objs if o["Key"].endswith(".parquet")]
        if not keys:
            raise SystemExit(f"Brak partycji gold dla {day} (s3://{bucket}/{GOLD_PREFIX}date={day}/)")
        for key in keys:
            frames.append(pd.read_parquet(io.BytesIO(s3.get_object(Bucket=bucket, Key=key)["Body"].read())))
    return pd.concat(frames, ignore_index=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bucket", default="flight-disruption-datalake-592964949672")
    p.add_argument("--start", default="2026-11-21")
    p.add_argument("--test-end", required=True, help="ostatni dzień gold w zbiorze (wersja v=<test-end>)")
    p.add_argument("--train-end", help="domyślnie okno kroczące: test-end − 6 dni")
    p.add_argument("--val-end", help="domyślnie okno kroczące: test-end − 3 dni")
    a = p.parse_args()
    rolling = rolling_bounds(a.test_end)
    a.train_end, a.val_end = a.train_end or rolling[0], a.val_end or rolling[1]

    s3 = boto3.client("s3")
    parts = split(read_gold(s3, a.bucket, a.start, a.test_end), a.train_end, a.val_end)

    base = f"{OUT_PREFIX}v={a.test_end}/"
    manifest = {
        "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "source": f"s3://{a.bucket}/{GOLD_PREFIX}",
        "ranges": {"train": [a.start, a.train_end], "validation": [a.train_end, a.val_end],
                   "test": [a.val_end, a.test_end]},
        "range_rule": f"date of event_time; train [start, train_end], others (prev_end, end]; "
                      f"train and validation drop the last {GAP_MIN} min before their end",
        "splits": {},
    }
    for name, df in parts.items():
        buf = io.BytesIO()
        df.to_parquet(buf, index=False)
        s3.put_object(Bucket=a.bucket, Key=f"{base}{name}/part-0.parquet", Body=buf.getvalue())
        manifest["splits"][name] = {"rows": len(df)} | {
            f"{y}_rows": int(df[y].notna().sum()) for y in LABELS} | {
            f"{y}_1_share": round(float(df[y].mean()), 4) for y in LABELS}
        print(name, manifest["splits"][name])
    s3.put_object(Bucket=a.bucket, Key=f"{base}manifest.json", Body=json.dumps(manifest, indent=2).encode())
    print(f"Zapisano s3://{a.bucket}/{base}")


if __name__ == "__main__":
    main()
