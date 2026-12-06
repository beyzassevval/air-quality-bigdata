import json
from datetime import datetime, timezone

import pandas as pd
import pytest

import prepare_data as pdx
from schema import CSV_COLUMNS, validate_message
from stations import STATIONS

RAW_HEADER = ["No", "year", "month", "day", "hour", "PM2.5", "PM10", "SO2", "NO2", "CO", "O3",
              "TEMP", "PRES", "DEWP", "RAIN", "wd", "WSPM", "station"]


def _raw_rows(station, times, pm25=50, null_at=None):
    rows = []
    for i, t in enumerate(times):
        pm = "NA" if null_at == i else pm25
        rows.append([i + 1, t.year, t.month, t.day, t.hour, pm, 80, 5, 30, 900, 40,
                     1.5, 1015.0, -5.0, 0, "NE", 2.1, station])
    return rows


def _write_raw(path, station, times, **kw):
    df = pd.DataFrame(_raw_rows(station, times, **kw), columns=RAW_HEADER)
    df.to_csv(path / f"PRSA_Data_{station}_20130301-20170228.csv", index=False, na_rep="NA")


BOUNDARY_TIMES = [
    pd.Timestamp("2016-03-01 00:00"),
    pd.Timestamp("2016-02-29 23:00"),
    pd.Timestamp("2013-03-01 00:00"),
    pd.Timestamp("2017-02-28 23:00"),
    pd.Timestamp("2016-02-29 22:00"),
]


@pytest.fixture
def raw_dir(tmp_path):
    d = tmp_path / "raw"
    d.mkdir()
    for i, station in enumerate(STATIONS):
        _write_raw(d, station, BOUNDARY_TIMES, null_at=0 if i == 0 else None)
    return d


def test_find_raw_files_requires_12(tmp_path):
    d = tmp_path / "raw"
    d.mkdir()
    _write_raw(d, "Dongsi", BOUNDARY_TIMES)
    with pytest.raises(FileNotFoundError, match="12"):
        pdx.find_raw_files(d)


def test_transform_renames_and_types(raw_dir):
    df = pdx.transform(pdx.load_raw(pdx.find_raw_files(raw_dir)))
    assert list(df.columns) == CSV_COLUMNS + ["obs_time"]
    assert "No" not in df.columns
    for col in ["year", "month", "day", "hour"]:
        assert df[col].dtype == "int64"
    for col in ["pm25", "pm10", "co", "temp", "wspm", "lat", "lon"]:
        assert df[col].dtype == "float64"
    assert df["pm25"].isna().sum() == 1  # NA kept, not imputed


def test_coordinates_added(raw_dir):
    df = pdx.transform(pdx.load_raw(pdx.find_raw_files(raw_dir)))
    row = df[df["station"] == "Huairou"].iloc[0]
    assert (row["lat"], row["lon"]) == STATIONS["Huairou"]


def test_unknown_station_raises(tmp_path):
    raw = pd.DataFrame(_raw_rows("Atlantis", BOUNDARY_TIMES[:1]), columns=RAW_HEADER)
    with pytest.raises(ValueError, match="Atlantis"):
        pdx.transform(raw)


def test_na_in_date_column_raises():
    raw = pd.DataFrame(_raw_rows("Dongsi", BOUNDARY_TIMES[:2]), columns=RAW_HEADER)
    raw.loc[0, "hour"] = None
    with pytest.raises(ValueError, match="hour"):
        pdx.transform(raw)


def test_sorted_chronologically_then_station(raw_dir):
    df = pdx.transform(pdx.load_raw(pdx.find_raw_files(raw_dir)))
    expected = df.sort_values(["obs_time", "station"]).reset_index(drop=True)
    pd.testing.assert_frame_equal(df, expected)
    assert df["obs_time"].is_monotonic_increasing
    first_hour = df[df["obs_time"] == df["obs_time"].min()]
    assert list(first_hour["station"]) == sorted(STATIONS)


def test_split_boundaries(raw_dir):
    df = pdx.transform(pdx.load_raw(pdx.find_raw_files(raw_dir)))
    train, test = pdx.split(df)
    assert pd.Timestamp("2016-02-29 23:00") in set(train["obs_time"])
    assert pd.Timestamp("2016-02-29 23:00") not in set(test["obs_time"])
    assert pd.Timestamp("2016-03-01 00:00") in set(test["obs_time"])
    assert pd.Timestamp("2016-03-01 00:00") not in set(train["obs_time"])
    assert train["obs_time"].min() == pd.Timestamp("2013-03-01 00:00")
    assert test["obs_time"].max() == pd.Timestamp("2017-02-28 23:00")
    assert len(train) == 3 * 12 and len(test) == 2 * 12


def test_written_csv_has_contract_columns_and_empty_na(raw_dir, tmp_path):
    df = pdx.transform(pdx.load_raw(pdx.find_raw_files(raw_dir)))
    _, test = pdx.split(df)
    out = tmp_path / "test_stream.csv"
    pdx.write_csv(test, out)
    text = out.read_text(encoding="utf-8")
    header = text.splitlines()[0].split(",")
    assert header == CSV_COLUMNS
    assert "obs_time" not in text
    assert "NA" not in text and "nan" not in text.lower()
    assert ",," in text  # the NA pm25 became an empty cell


def test_sample_window_and_messages(tmp_path):
    hours = pd.date_range("2016-12-20 00:00", periods=8, freq="h")
    rows = []
    for t in hours:
        for s in STATIONS:
            high = t.hour in (3, 4, 5, 6, 7)
            rows.append({"station": s, "year": t.year, "month": t.month, "day": t.day, "hour": t.hour,
                         "lat": STATIONS[s][0], "lon": STATIONS[s][1],
                         "pm25": 300.0 if high else 20.0, "pm10": 100.0, "no2": 10.0, "so2": 3.0,
                         "co": 800.0, "o3": None if (high and s == "Dongsi") else 5.0,
                         "temp": -2.0, "pres": 1020.0, "dewp": -9.0, "rain": 0.0, "wd": "N",
                         "wspm": 1.0, "obs_time": t})
    test = pd.DataFrame(rows)
    window = pdx.select_sample_window(test)
    assert window["obs_time"].min() == pd.Timestamp("2016-12-20 03:00")
    now = datetime(2026, 12, 6, 12, 0, 0, 123000, tzinfo=timezone.utc)
    msgs = pdx.build_sample_messages(window, now=now)
    out = tmp_path / "sample.jsonl"
    pdx.write_sample(msgs, out)
    lines = out.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 60
    parsed = [json.loads(line) for line in lines]
    assert all(validate_message(m) == [] for m in parsed)
    stamps = sorted({m["timestamp"] for m in parsed})
    assert stamps[-1] == "2026-12-06T12:00:00.123Z"
    assert stamps[0] == "2026-12-06T08:00:00.123Z"
    assert len(stamps) == 5
