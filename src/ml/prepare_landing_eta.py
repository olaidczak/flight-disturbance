"""Zbiór treningowy landing_eta: lake/gold/landing_eta (S3) -> ml/landing_eta/v=<test_end>/ (S3).

    ml/landing_eta/v=<test_end>/{train,validation,test}/part-0.parquet + manifest.json

Podział po czasie: lot (flight_id) trafia w całości do zbioru, w którego zakresie dat jest jego
pierwszy rekord. Wiersze z y_land = null (utracony zasięg, wynik nieznany) są odrzucane.
Obie etykiety zostają: krok 1 uczy y_land na wszystkich wierszach, krok 2 eta_min na y_land = 1.

Okno kroczące (domyślnie): test = ostatnie 3 dni do --test-end, validation = 3 dni przed nim,
train = wszystko od --start; każdy nowy dzień gold przesuwa okno, więc train rośnie.

Uruchomienie z katalogu głównego repo:
    PYTHONPATH=src .venv/bin/python -m ml.prepare_landing_eta --test-end 2026-12-15
"""
import argparse
import io
import json
from datetime import date, datetime, timedelta, timezone

import boto3
import pandas as pd

GOLD_PREFIX = "lake/gold/landing_eta/"
OUT_PREFIX = "ml/landing_eta/"


def split(df, train_end, val_end):
    """Zwraca {"train", "validation", "test"}; daty 'YYYY-MM-DD' włącznie, test = reszta po val_end."""
    df = df[df["y_land"].notna()]
    first_day = df.groupby("flight_id")["event_time"].transform("min").dt.strftime("%Y-%m-%d")
    return {
        "train": df[first_day <= train_end],
        "validation": df[(first_day > train_end) & (first_day <= val_end)],
        "test": df[first_day > val_end],
    }


def days(start, end):
    d, last = date.fromisoformat(start), date.fromisoformat(end)
    while d <= last:
        yield d.isoformat()
        d += timedelta(days=1)


def rolling_bounds(test_end, test_days=3, val_days=3):
    """Okno kroczące: test = ostatnie test_days dni, validation = val_days dni przed nim, train = reszta.
    Zwraca (train_end, val_end) dla split()."""
    end = date.fromisoformat(test_end)
    val_end = end - timedelta(days=test_days)
    return (val_end - timedelta(days=val_days)).isoformat(), val_end.isoformat()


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
        "range_rule": "first record date of flight_id; train [start, train_end], others (prev_end, end]",
        "splits": {},
    }
    for name, df in parts.items():
        buf = io.BytesIO()
        df.to_parquet(buf, index=False)
        s3.put_object(Bucket=a.bucket, Key=f"{base}{name}/part-0.parquet", Body=buf.getvalue())
        manifest["splits"][name] = {
            "rows": len(df),
            "flights": int(df["flight_id"].nunique()),
            "y_land_1_share": round(float(df["y_land"].mean()), 4),
        }
        print(name, manifest["splits"][name])
    s3.put_object(Bucket=a.bucket, Key=f"{base}manifest.json", Body=json.dumps(manifest, indent=2).encode())
    print(f"Zapisano s3://{a.bucket}/{base}")


if __name__ == "__main__":
    main()
