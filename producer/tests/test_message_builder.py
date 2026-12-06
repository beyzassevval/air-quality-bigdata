import json
import math
import re
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd
import pytest

from kafka_producer import build_message, load_ticks, serialize
from schema import MEASUREMENT_FIELDS, MESSAGE_FIELDS, TIMESTAMP_PATTERN, format_timestamp, validate_message

SENT_AT = datetime(2026, 12, 6, 12, 31, 5, 120456, tzinfo=timezone.utc)


def make_row(**overrides):
    row = {"station": "Aotizhongxin", "year": 2016, "month": 12, "day": 21, "hour": 8,
           "lat": 39.982, "lon": 116.397, "pm25": 312.0, "pm10": 355.0, "no2": 98.0,
           "so2": 41.0, "co": 4200.0, "o3": float("nan"), "temp": -3.5, "pres": 1027.1,
           "dewp": -8.2, "rain": 0.0, "wd": "NE", "wspm": 1.1}
    row.update(overrides)
    return row


def test_matches_contract_example():
    msg = build_message(make_row(), SENT_AT)
    expected = json.loads(
        '{"station":"Aotizhongxin","timestamp":"2026-12-06T12:31:05.120Z","year":2016,"month":12,'
        '"day":21,"hour":8,"lat":39.982,"lon":116.397,"pm25":312.0,"pm10":355.0,"no2":98.0,'
        '"so2":41.0,"co":4200.0,"o3":null,"temp":-3.5,"pres":1027.1,"dewp":-8.2,"rain":0.0,'
        '"wd":"NE","wspm":1.1}'
    )
    assert msg == expected
    assert validate_message(msg) == []


def test_field_order():
    assert list(build_message(make_row(), SENT_AT).keys()) == MESSAGE_FIELDS


@pytest.mark.parametrize("na", [float("nan"), np.nan, None, pd.NA])
def test_na_becomes_none(na):
    msg = build_message(make_row(pm25=na, wd=na), SENT_AT)
    assert msg["pm25"] is None
    assert msg["wd"] is None


def test_empty_wd_becomes_none():
    assert build_message(make_row(wd=""), SENT_AT)["wd"] is None


def test_types():
    row = make_row(year=np.int64(2016), hour=np.int64(8), pm10=np.int64(355), co=np.float32(4200))
    msg = build_message(row, SENT_AT)
    for f in ["year", "month", "day", "hour"]:
        assert type(msg[f]) is int
    for f in MEASUREMENT_FIELDS:
        assert msg[f] is None or type(msg[f]) is float
    assert type(msg["lat"]) is float and type(msg["lon"]) is float


def test_missing_coordinates_fall_back_to_stations():
    row = make_row()
    del row["lat"], row["lon"]
    msg = build_message(row, SENT_AT)
    assert (msg["lat"], msg["lon"]) == (39.982, 116.397)


def test_timestamp_format():
    ts = build_message(make_row(), SENT_AT)["timestamp"]
    assert ts == "2026-12-06T12:31:05.120Z"
    assert TIMESTAMP_PATTERN.match(ts)
    assert TIMESTAMP_PATTERN.match(format_timestamp(datetime.now(timezone.utc)))


def test_timestamp_converted_to_utc():
    beijing = timezone(timedelta(hours=8))
    ts = format_timestamp(datetime(2026, 12, 6, 20, 0, 0, tzinfo=beijing))
    assert ts == "2026-12-06T12:00:00.000Z"


def test_naive_sent_at_rejected():
    with pytest.raises(ValueError):
        build_message(make_row(), datetime(2026, 12, 6, 12, 0, 0))


def test_nan_row_serializes_without_nan():
    row = make_row(**{f: float("nan") for f in MEASUREMENT_FIELDS}, wd=float("nan"))
    raw = serialize(build_message(row, SENT_AT))  # allow_nan=False would raise on NaN
    text = raw.decode("utf-8")
    assert "NaN" not in text
    parsed = json.loads(text)
    assert all(parsed[f] is None for f in MEASUREMENT_FIELDS)
    assert validate_message(parsed) == []


def test_json_roundtrip_keeps_float_type():
    parsed = json.loads(serialize(build_message(make_row(pm25=312), SENT_AT)))
    assert type(parsed["pm25"]) is float
    assert validate_message(parsed) == []


# ---- validate_message catches bad messages ----

def valid_msg():
    return build_message(make_row(), SENT_AT)


def test_detects_missing_field():
    m = valid_msg()
    del m["pm25"]
    assert any("eksik" in e for e in validate_message(m))


def test_detects_extra_field():
    m = valid_msg()
    m["aqi"] = 3.0
    assert any("fazla" in e for e in validate_message(m))


def test_detects_wrong_order():
    m = valid_msg()
    reordered = {"timestamp": m.pop("timestamp"), **m}
    assert any("sira" in e for e in validate_message(reordered))


@pytest.mark.parametrize("field,value", [
    ("pm25", 312),          # int instead of float
    ("pm25", "312.0"),
    ("year", 2016.0),
    ("hour", True),
    ("lat", None),
    ("wd", 3),
    ("station", 5),
])
def test_detects_wrong_types(field, value):
    m = valid_msg()
    m[field] = value
    assert validate_message(m)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), -math.inf])
def test_detects_nan_inf(value):
    m = valid_msg()
    m["co"] = value
    assert any("NaN/inf" in e for e in validate_message(m))


@pytest.mark.parametrize("ts", [
    "2026-12-06T12:31:05Z",
    "2026-12-06T12:31:05.120",
    "2026-12-06 12:31:05.120Z",
    "2026-12-06T12:31:05.120+00:00",
    "2026-12-06T12:31:05.120456Z",
])
def test_detects_bad_timestamp(ts):
    m = valid_msg()
    m["timestamp"] = ts
    assert any("timestamp" in e for e in validate_message(m))


def test_detects_unknown_station():
    m = valid_msg()
    m["station"] = "Atlantis"
    assert any("istasyon" in e for e in validate_message(m))


def test_load_ticks_groups_by_hour(tmp_path):
    csv = tmp_path / "t.csv"
    csv.write_text(
        "station,year,month,day,hour,lat,lon,pm25,pm10,no2,so2,co,o3,temp,pres,dewp,rain,wd,wspm\n"
        "Dongsi,2016,12,15,0,39.929,116.417,10.0,,1,1,1,1,1,1,1,0,,1\n"
        "Tiantan,2016,12,15,0,39.886,116.407,10.0,20,1,1,1,1,1,1,1,0,N,1\n"
        "Dongsi,2016,12,15,1,39.929,116.417,11.0,20,1,1,1,1,1,1,1,0,NW,1\n"
        "Dongsi,2016,12,14,23,39.929,116.417,9.0,20,1,1,1,1,1,1,1,0,N,1\n",
        encoding="utf-8",
    )
    ticks = load_ticks(csv)
    assert [k for k, _ in ticks] == [(2016, 12, 14, 23), (2016, 12, 15, 0), (2016, 12, 15, 1)]
    assert len(ticks[1][1]) == 2
    first = build_message(ticks[1][1][0], SENT_AT)
    assert first["pm10"] is None and first["wd"] is None
    assert validate_message(first) == []
    assert [k for k, _ in load_ticks(csv, start_date=pd.Timestamp("2016-12-15").date())] == [
        (2016, 12, 15, 0), (2016, 12, 15, 1)]


def test_regex_constant_matches_spec():
    assert TIMESTAMP_PATTERN.pattern == re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$").pattern
