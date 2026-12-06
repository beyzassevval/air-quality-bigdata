"""Single source of truth for the air-quality message contract.

Every role (Producer, Spark, ML, Grafana) relies on the names, types and
order defined here. Do not change them without agreeing with the team.
"""

from __future__ import annotations

import math
import re
from datetime import datetime, timezone
from typing import Any, Mapping

from stations import STATIONS, get_coordinates

# Pollutant + weather measurements; always float (or null) in messages.
MEASUREMENT_FIELDS = ["pm25", "pm10", "so2", "no2", "co", "o3", "temp", "pres", "dewp", "rain", "wspm"]

# Original observation date (Beijing local time, not converted); always int.
DATE_FIELDS = ["year", "month", "day", "hour"]

# Raw UCI CSV column -> contract name.
COLUMN_RENAME = {
    "PM2.5": "pm25",
    "PM10": "pm10",
    "SO2": "so2",
    "NO2": "no2",
    "CO": "co",
    "O3": "o3",
    "TEMP": "temp",
    "PRES": "pres",
    "DEWP": "dewp",
    "RAIN": "rain",
    "wd": "wd",
    "WSPM": "wspm",
    "station": "station",
}

# Field order of a Kafka message.
MESSAGE_FIELDS = [
    "station", "timestamp", "year", "month", "day", "hour", "lat", "lon",
    "pm25", "pm10", "no2", "so2", "co", "o3",
    "temp", "pres", "dewp", "rain", "wd", "wspm",
]

# Column order of train.csv / test_stream.csv (message order without timestamp).
CSV_COLUMNS = [f for f in MESSAGE_FIELDS if f != "timestamp"]

COORD_FIELDS = ["lat", "lon"]

TIMESTAMP_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$")


def format_timestamp(dt: datetime) -> str:
    """Format an aware datetime as UTC ISO-8601 with milliseconds and 'Z'."""
    if dt.tzinfo is None:
        raise ValueError("sent_at timezone bilgisi icermeli (UTC aware datetime)")
    dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}Z"


def _is_missing(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    # pandas.NA / NaT and numpy NaN variants
    try:
        import pandas as pd

        return bool(pd.isna(value)) if not isinstance(value, (str, bytes)) else False
    except (TypeError, ValueError):
        return False


def _to_float(value: Any) -> float | None:
    return None if _is_missing(value) else float(value)


def build_message(row: Mapping[str, Any], sent_at: datetime) -> dict:
    """Build one contract message from a processed CSV row.

    Measurements -> float or None, date fields -> int, wd -> str or None.
    lat/lon are taken from the row if present, otherwise from STATIONS.
    """
    station = str(row["station"])
    if "lat" in row and not _is_missing(row["lat"]) and "lon" in row and not _is_missing(row["lon"]):
        lat, lon = float(row["lat"]), float(row["lon"])
    else:
        lat, lon = get_coordinates(station)

    wd = row.get("wd")
    wd = None if _is_missing(wd) or str(wd) == "" else str(wd)

    values: dict[str, Any] = {
        "station": station,
        "timestamp": format_timestamp(sent_at),
        "lat": lat,
        "lon": lon,
        "wd": wd,
    }
    for field in DATE_FIELDS:
        values[field] = int(row[field])
    for field in MEASUREMENT_FIELDS:
        values[field] = _to_float(row.get(field))

    return {field: values[field] for field in MESSAGE_FIELDS}


def _is_real_float(value: Any) -> bool:
    return isinstance(value, float) and not isinstance(value, bool)


def validate_message(msg: dict) -> list[str]:
    """Return a list of contract violations; empty list means valid."""
    errors: list[str] = []
    if not isinstance(msg, dict):
        return [f"mesaj dict degil: {type(msg).__name__}"]

    keys = list(msg.keys())
    missing = [f for f in MESSAGE_FIELDS if f not in msg]
    extra = [k for k in keys if k not in MESSAGE_FIELDS]
    if missing:
        errors.append(f"eksik alan(lar): {missing}")
    if extra:
        errors.append(f"fazla alan(lar): {extra}")
    if not missing and not extra and keys != MESSAGE_FIELDS:
        errors.append("alan sirasi sozlesmeye uymuyor")

    station = msg.get("station")
    if "station" in msg:
        if not isinstance(station, str):
            errors.append("station string olmali")
        elif station not in STATIONS:
            errors.append(f"bilinmeyen istasyon: {station!r}")

    ts = msg.get("timestamp")
    if "timestamp" in msg and (not isinstance(ts, str) or not TIMESTAMP_PATTERN.match(ts)):
        errors.append(f"timestamp formati hatali: {ts!r}")

    for field in DATE_FIELDS:
        if field in msg:
            v = msg[field]
            if not isinstance(v, int) or isinstance(v, bool):
                errors.append(f"{field} int olmali, gelen: {type(v).__name__}")

    for field in COORD_FIELDS:
        if field in msg:
            v = msg[field]
            if not _is_real_float(v):
                errors.append(f"{field} float olmali, gelen: {type(v).__name__}")
            elif not math.isfinite(v):
                errors.append(f"{field} sonlu olmali (NaN/inf)")

    for field in MEASUREMENT_FIELDS:
        if field in msg:
            v = msg[field]
            if v is None:
                continue
            if not _is_real_float(v):
                errors.append(f"{field} float veya null olmali, gelen: {type(v).__name__}")
            elif not math.isfinite(v):
                errors.append(f"{field} NaN/inf iceriyor")

    if "wd" in msg and msg["wd"] is not None and not isinstance(msg["wd"], str):
        errors.append("wd string veya null olmali")

    return errors
