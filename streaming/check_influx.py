"""InfluxDB'de station_metrics verisi var mı, hangi zamanlarda? (Rol 3 kontrol aracı)
Çalıştırma (repo kök dizininden):  python streaming\\check_influx.py
"""
import os
from datetime import datetime, timezone
from pathlib import Path

from influxdb_client import InfluxDBClient

env = Path(__file__).resolve().parent.parent / "docker" / ".env"
for line in env.read_text(encoding="utf-8").splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))

url = os.getenv("INFLUX_URL", "http://localhost:8086")
org = os.getenv("INFLUX_ORG")
bucket = os.getenv("INFLUX_BUCKET")
token = os.getenv("INFLUX_TOKEN")
print(f"org={org}  bucket={bucket}  token={'VAR' if token else 'YOK'}")
print("Simdi (UTC):", datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))

query = f'''
from(bucket: "{bucket}")
  |> range(start: -7d, stop: 7d)
  |> filter(fn: (r) => r._measurement == "station_metrics" and r._field == "pm25")
  |> group()
'''
with InfluxDBClient(url=url, token=token, org=org) as client:
    tables = client.query_api().query(query)
    recs = [r for t in tables for r in t.records]

if not recs:
    print("SONUC: InfluxDB'de hic pm25 kaydi YOK.")
else:
    times = sorted(r.get_time() for r in recs)
    stations = sorted({r.values.get("station") for r in recs})
    print(f"SONUC: {len(recs)} kayit var, {len(stations)} istasyon")
    print("En eski kayit (UTC):", times[0].strftime("%Y-%m-%d %H:%M:%S"))
    print("En yeni kayit (UTC):", times[-1].strftime("%Y-%m-%d %H:%M:%S"))
    print("Ornek tag'ler:", {k: v for k, v in recs[-1].values.items()
                             if k in ("station", "alert_level")})
