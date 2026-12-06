import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

ROOT = Path(__file__).resolve().parent.parent
ENV_PATH = ROOT / "docker" / ".env"
SAMPLE_PATH = ROOT / "data" / "sample" / "sample.jsonl"

def load_env(path: Path):
    if not path.exists():
        raise RuntimeError(f".env bulunamadı: {path}")
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))

load_env(ENV_PATH)

URL = "http://localhost:8086"
ORG = os.environ["INFLUX_ORG"]
BUCKET = os.environ["INFLUX_BUCKET"]
TOKEN = os.environ["INFLUX_TOKEN"]

FLOAT_FIELDS = [
    "lat", "lon", "pm25", "pm10", "no2", "so2", "co", "o3",
    "temp", "pres", "dewp", "rain", "wspm",
]
INT_FIELDS = ["year", "month", "day", "hour"]

def get_alert_level(val: float) -> str:
    if val <= 35:
        return "Good"
    if val <= 75:
        return "Moderate"
    if val <= 115:
        return "Unhealthy_Sensitive"
    if val <= 150:
        return "Unhealthy"
    if val <= 250:
        return "Very_Unhealthy"
    return "Hazardous"

records = [
    json.loads(line)
    for line in SAMPLE_PATH.read_text(encoding="utf-8").splitlines()
    if line.strip()
]

# 12 istasyonluk tick'lere böl (60 kayıt = 5 tick)
ticks = [records[i : i + 12] for i in range(0, len(records), 12)]

client = InfluxDBClient(url=URL, token=TOKEN, org=ORG)
write_api = client.write_api(write_options=SYNCHRONOUS)

print(f"InfluxDB'ye yazılıyor -> {URL} | org={ORG} | bucket={BUCKET}")
print(f"Kaynak: {SAMPLE_PATH.name} ({len(records)} kayıt, {len(ticks)} tick) — Durdurmak için Ctrl+C")

tick_no = 0
try:
    while True:
        batch = ticks[tick_no % len(ticks)]
        now_utc = datetime.now(timezone.utc)
        points = []

        for row in batch:
            actual_pm25 = row.get("pm25")
            # pm25 null ise makul bir tahmin üret, doluysa etrafında ufak sapma ekle
            base = actual_pm25 if actual_pm25 is not None else random.uniform(60.0, 140.0)
            predicted_pm25 = round(max(1.0, base + random.uniform(-12.0, 12.0)), 2)
            alert_level = get_alert_level(predicted_pm25)

            p = (
                Point("station_metrics")
                .tag("station", str(row["station"]))
                .tag("alert_level", alert_level)
                .field("predicted_pm25", float(predicted_pm25))
                .time(now_utc, WritePrecision.MS)
            )

            # Null olan alanları atlayarak ekle
            for f in FLOAT_FIELDS:
                if row.get(f) is not None:
                    p.field(f, float(row[f]))

            for f in INT_FIELDS:
                if row.get(f) is not None:
                    p.field(f, int(row[f]))

            points.append(p)

        write_api.write(bucket=BUCKET, org=ORG, record=points)
        print(f"[{now_utc.strftime('%H:%M:%S')}] Tick #{tick_no + 1} yazıldı ({len(points)} istasyon)")
        tick_no += 1
        time.sleep(2)
except KeyboardInterrupt:
    print("\nDurduruldu.")
finally:
    client.close()