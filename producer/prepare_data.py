"""Prepare the Beijing Multi-Site Air Quality dataset.

Reads the 12 raw UCI CSVs, renames columns to the contract names, adds
station coordinates, splits chronologically into train / test and writes
a 60-message sample.jsonl for the Grafana role.

Usage:
    python prepare_data.py --raw-dir ../data/raw --out-dir ../data/processed \
        --sample-out ../data/sample/sample.jsonl
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd

from schema import (
    COLUMN_RENAME,
    CSV_COLUMNS,
    DATE_FIELDS,
    MEASUREMENT_FIELDS,
    build_message,
    validate_message,
)
from stations import STATIONS

log = logging.getLogger("prepare_data")

RAW_PATTERN = "PRSA_Data_*_20130301-20170228.csv"
EXPECTED_FILE_COUNT = 12

TRAIN_START = pd.Timestamp("2013-03-01 00:00")
TRAIN_END = pd.Timestamp("2016-02-29 23:00")
TEST_START = pd.Timestamp("2016-03-01 00:00")
TEST_END = pd.Timestamp("2017-02-28 23:00")

EXPECTED_TRAIN_ROWS = 315_648  # 26,304 hours x 12 stations
EXPECTED_TEST_ROWS = 105_120  # 8,760 hours x 12 stations

SAMPLE_HOURS = 5
SAMPLE_PM25_THRESHOLD = 150.0


def find_raw_files(raw_dir: Path, expected: int = EXPECTED_FILE_COUNT) -> list[Path]:
    files = sorted(raw_dir.glob(RAW_PATTERN))
    if len(files) != expected:
        raise FileNotFoundError(
            f"{raw_dir} icinde {expected} adet '{RAW_PATTERN}' dosyasi bekleniyordu, "
            f"{len(files)} bulundu. UCI 'Beijing Multi-Site Air Quality' veri setindeki "
            f"12 CSV'yi bu klasore koyun."
        )
    return files


def load_raw(files: list[Path]) -> pd.DataFrame:
    frames = [pd.read_csv(f, na_values=["NA"]) for f in files]
    return pd.concat(frames, ignore_index=True)


def transform(raw: pd.DataFrame) -> pd.DataFrame:
    """Clean raw rows into contract columns plus a temporary obs_time column."""
    df = raw.drop(columns=["No"], errors="ignore").rename(columns=COLUMN_RENAME)

    missing_cols = [c for c in DATE_FIELDS + MEASUREMENT_FIELDS + ["wd", "station"] if c not in df.columns]
    if missing_cols:
        raise ValueError(f"Ham veride beklenen sutunlar yok: {missing_cols}")

    for col in DATE_FIELDS:
        n_na = int(df[col].isna().sum())
        if n_na:
            raise ValueError(f"'{col}' sutununda {n_na} adet NA var; tarih sutunlari eksiksiz olmali")
        df[col] = df[col].astype("int64")

    df["obs_time"] = pd.to_datetime(
        {"year": df["year"], "month": df["month"], "day": df["day"], "hour": df["hour"]}
    )

    df["station"] = df["station"].astype(str)
    unknown = sorted(set(df["station"]) - set(STATIONS))
    if unknown:
        raise ValueError(f"STATIONS sozlugunde olmayan istasyon(lar): {unknown}")
    df["lat"] = df["station"].map(lambda s: STATIONS[s][0]).astype("float64")
    df["lon"] = df["station"].map(lambda s: STATIONS[s][1]).astype("float64")

    for col in MEASUREMENT_FIELDS:
        df[col] = pd.to_numeric(df[col], errors="raise").astype("float64")
    df["wd"] = df["wd"].astype("string")

    df = df.sort_values(["obs_time", "station"], kind="mergesort").reset_index(drop=True)
    return df[CSV_COLUMNS + ["obs_time"]]


def split(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    t = df["obs_time"]
    train = df[(t >= TRAIN_START) & (t <= TRAIN_END)].reset_index(drop=True)
    test = df[(t >= TEST_START) & (t <= TEST_END)].reset_index(drop=True)
    return train, test


def write_csv(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df[CSV_COLUMNS].to_csv(path, index=False, na_rep="")


def select_sample_window(test: pd.DataFrame, hours: int = SAMPLE_HOURS) -> pd.DataFrame:
    """Pick `hours` consecutive hours (12 stations each) with high PM2.5.

    Among windows that contain at least one null field and at least one
    pm25 > threshold, the one with the highest mean pm25 is chosen.
    """
    n_stations = len(STATIONS)
    row_has_null = test[MEASUREMENT_FIELDS + ["wd"]].isna().any(axis=1)
    by_hour = test.assign(_has_null=row_has_null).groupby("obs_time", sort=True)
    hourly = pd.DataFrame(
        {
            "count": by_hour.size(),
            "pm25_mean": by_hour["pm25"].mean(),
            "pm25_max": by_hour["pm25"].max(),
            "has_null": by_hour["_has_null"].any(),
        }
    )
    times = list(hourly.index)
    best_start, best_score = None, float("-inf")
    for i in range(len(times) - hours + 1):
        window = times[i : i + hours]
        if window[-1] - window[0] != pd.Timedelta(hours=hours - 1):
            continue
        h = hourly.loc[window]
        if (h["count"] != n_stations).any():
            continue
        if not h["has_null"].any() or not (h["pm25_max"] > SAMPLE_PM25_THRESHOLD).any():
            continue
        score = h["pm25_mean"].mean()
        if score > best_score:
            best_start, best_score = window[0], score
    if best_start is None:
        raise ValueError("Ornek icin uygun (null + pm25>150 iceren) ardisik pencere bulunamadi")
    end = best_start + pd.Timedelta(hours=hours - 1)
    return test[(test["obs_time"] >= best_start) & (test["obs_time"] <= end)].sort_values(
        ["obs_time", "station"], kind="mergesort"
    )


def build_sample_messages(window: pd.DataFrame, now: datetime | None = None) -> list[dict]:
    """Messages for the sample window; last hour's timestamp = now, earlier hours step back 1h."""
    now = now or datetime.now(timezone.utc)
    hours = sorted(pd.Timestamp(h) for h in window["obs_time"].unique())
    n = len(hours)
    sent_at_by_hour = {h: now - timedelta(hours=n - 1 - i) for i, h in enumerate(hours)}
    messages = []
    for row in window.to_dict("records"):
        messages.append(build_message(row, sent_at_by_hour[row["obs_time"]]))
    return messages


def write_sample(messages: list[dict], path: Path) -> None:
    expected = SAMPLE_HOURS * len(STATIONS)
    assert len(messages) == expected, f"sample {expected} satir olmali, {len(messages)} var"
    for m in messages:
        errs = validate_message(m)
        assert not errs, f"sample mesaji gecersiz: {errs}"
    assert any(v is None for m in messages for v in m.values()), "sample en az bir null icermeli"
    assert any(m["pm25"] is not None and m["pm25"] > SAMPLE_PM25_THRESHOLD for m in messages), (
        "sample en az bir pm25 > 150 satiri icermeli"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="\n") as fh:
        for m in messages:
            fh.write(json.dumps(m, allow_nan=False, ensure_ascii=False) + "\n")


def log_summary(df: pd.DataFrame, train: pd.DataFrame, test: pd.DataFrame) -> None:
    log.info("Toplam satir: %d", len(df))
    log.info("Train satir: %d (%s .. %s)", len(train), TRAIN_START, TRAIN_END)
    log.info("Test satir:  %d (%s .. %s)", len(test), TEST_START, TEST_END)
    log.info("Istasyon basina satir:")
    for station, count in df["station"].value_counts().sort_index().items():
        log.info("  %-15s %d", station, count)
    log.info("Sutun NA oranlari (%):")
    for col in CSV_COLUMNS:
        log.info("  %-8s %6.2f", col, df[col].isna().mean() * 100)

    if len(train) != EXPECTED_TRAIN_ROWS:
        log.warning("UYARI: train %d satir, beklenen %d", len(train), EXPECTED_TRAIN_ROWS)
    if len(test) != EXPECTED_TEST_ROWS:
        log.warning("UYARI: test %d satir, beklenen %d", len(test), EXPECTED_TEST_ROWS)


def run(raw_dir: Path, out_dir: Path, sample_out: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    files = find_raw_files(raw_dir)
    log.info("%d ham dosya bulundu", len(files))
    df = transform(load_raw(files))
    train, test = split(df)

    write_csv(train, out_dir / "train.csv")
    write_csv(test, out_dir / "test_stream.csv")
    log.info("Yazildi: %s, %s", out_dir / "train.csv", out_dir / "test_stream.csv")

    window = select_sample_window(test)
    messages = build_sample_messages(window)
    write_sample(messages, sample_out)
    first = window["obs_time"].min()
    log.info(
        "Yazildi: %s (%d mesaj, orijinal %s itibariyle %d saat, ort. pm25=%.1f)",
        sample_out, len(messages), first, SAMPLE_HOURS, window["pm25"].mean(),
    )

    log_summary(df, train, test)
    return train, test


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Beijing Air Quality veri hazirligi")
    parser.add_argument("--raw-dir", type=Path, default=Path("../data/raw"))
    parser.add_argument("--out-dir", type=Path, default=Path("../data/processed"))
    parser.add_argument("--sample-out", type=Path, default=Path("../data/sample/sample.jsonl"))
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        run(args.raw_dir, args.out_dir, args.sample_out)
    except (FileNotFoundError, ValueError) as exc:
        log.error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
