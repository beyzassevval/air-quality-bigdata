"""
Rol 3 - Akış İşleme ve Entegrasyon
Kafka (air-quality-raw) -> Spark Structured Streaming -> MLlib tahmin + AQI -> InfluxDB

Ortak sürümler: Python 3.11, PySpark 3.5.x, Java 17.
Çalıştırma (repo kök dizininden, Docker konteynerleri açıkken):
  pip install -r streaming/requirements.txt
  python streaming/spark_streaming_job.py

InfluxDB org/bucket/token otomatik olarak docker/.env dosyasından okunur.
Model: ml/models/air_quality_model klasörü varsa otomatik yüklenir (Rol 2'nin
PipelineModel'i; Kafka mesajını olduğu gibi alır, çıktı sütunu predicted_pm25).
Klasör yoksa DUMMY mod: predicted_pm25 = pm25.  Zorlamak için USE_DUMMY_MODEL=1 / 0.
"""
import os
import sys
from pathlib import Path

# Windows: Spark'ın Python işçileri .venv içindeki Python'u kullansın.
# (Ayarlanmazsa başka bir "python" açılıp "Accept timed out" hatası veriyor.)
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

import pyspark
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               DoubleType, IntegerType)

REPO_ROOT = Path(__file__).resolve().parent.parent


def load_env_file(path: Path):
    """docker/.env içindeki KEY=VALUE satırlarını ortam değişkeni yapar (varsa)."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))


load_env_file(REPO_ROOT / "docker" / ".env")

# ---------------------------------------------------------------- Ayarlar
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "air-quality-raw")

INFLUX_URL = os.getenv("INFLUX_URL", "http://localhost:8086")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "")
INFLUX_ORG = os.getenv("INFLUX_ORG", "bigdata")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "air_quality")
MEASUREMENT = "station_metrics"

MODEL_PATH = os.getenv("MODEL_PATH", str(REPO_ROOT / "ml" / "models" / "air_quality_model"))
_dummy_env = os.getenv("USE_DUMMY_MODEL")
USE_DUMMY_MODEL = (_dummy_env == "1") if _dummy_env is not None else not Path(MODEL_PATH).exists()
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", str(REPO_ROOT / "streaming" / "checkpoints"))

# ---------------- 1) Ortak JSON şeması (producer/schema.py ile aynı alanlar)
schema = StructType([
    StructField("station", StringType()),
    StructField("timestamp", StringType()),          # GÖNDERİM anı (UTC)
    StructField("year", IntegerType()), StructField("month", IntegerType()),
    StructField("day", IntegerType()), StructField("hour", IntegerType()),  # ölçüm saati (Pekin)
    StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("pm25", DoubleType()), StructField("pm10", DoubleType()),
    StructField("no2", DoubleType()), StructField("so2", DoubleType()),
    StructField("co", DoubleType()), StructField("o3", DoubleType()),
    StructField("temp", DoubleType()), StructField("pres", DoubleType()),
    StructField("dewp", DoubleType()), StructField("rain", DoubleType()),
    StructField("wd", StringType()), StructField("wspm", DoubleType()),
])

FLOAT_FIELDS = ["lat", "lon", "pm25", "pm10", "no2", "so2", "co", "o3",
                "temp", "pres", "dewp", "rain", "wspm"]
INT_FIELDS = ["year", "month", "day", "hour"]


def aqi_level(col):
    """PM2.5 (µg/m³) -> alert_level. Etiketler Rol 4'ün panosuyla birebir aynı."""
    return (F.when(col.isNull(), None)
             .when(col <= 12.0, "Good")
             .when(col <= 35.4, "Moderate")
             .when(col <= 55.4, "Unhealthy_Sensitive")
             .when(col <= 150.4, "Unhealthy")
             .when(col <= 250.4, "Very_Unhealthy")
             .otherwise("Hazardous"))


def main():
    if not pyspark.__version__.startswith("3.5."):
        raise RuntimeError(f"Ekip PySpark 3.5.x kullanıyor, kurulu: {pyspark.__version__}")
    if not INFLUX_TOKEN:
        raise RuntimeError("INFLUX_TOKEN bulunamadı: docker/.env dosyası var mı?")
    kafka_pkg = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark.__version__}"

    spark = (SparkSession.builder
             .appName("AirQualityStreaming")
             .config("spark.jars.packages", kafka_pkg)
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    model = None
    if not USE_DUMMY_MODEL:
        from pyspark.ml import PipelineModel
        model = PipelineModel.load(MODEL_PATH)
        print(f"Model yüklendi: {MODEL_PATH}")
    else:
        print("DUMMY mod: predicted_pm25 = pm25 (gerçek model henüz bağlı değil)")

    # ---------------------------------- 2) Kafka'dan okuma + ayrıştırma
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", KAFKA_TOPIC)
           .option("startingOffsets", "latest")
           .load())

    parsed = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
                 .select("d.*")
                 .withColumn("event_time", F.to_timestamp("timestamp"))
                 .filter(F.col("station").isNotNull() & F.col("event_time").isNotNull()))

    # ---------------- 3) Her mikro-partide tahmin + AQI + InfluxDB'ye yazma
    def write_to_influx(batch_df: DataFrame, batch_id: int):
        if batch_df.isEmpty():
            return
        # Model kendi özelliklerini (gün, mevsim, eksik değer doldurma...) içeride
        # üretiyor; bu yüzden Kafka mesajını olduğu gibi veriyoruz.
        if model is not None:
            df = model.transform(batch_df)
        else:
            df = batch_df.withColumn("predicted_pm25", F.col("pm25"))
        df = df.withColumn("alert_level", aqi_level(F.col("predicted_pm25")))

        # Zamanı epoch milisaniye olarak al: Python datetime'a çevrilince yerel saat
        # dilimi kayboluyor ve InfluxDB onu UTC sanıp 3 saat ileri yazıyordu.
        df = df.withColumn("event_ms", F.unix_millis("event_time"))
        cols = ["station", "alert_level", "event_ms", "predicted_pm25"] + FLOAT_FIELDS + INT_FIELDS
        rows = df.select(*cols).collect()

        from influxdb_client import InfluxDBClient, Point, WritePrecision
        from influxdb_client.client.write_api import SYNCHRONOUS
        points = []
        for r in rows:
            p = (Point(MEASUREMENT)
                 .tag("station", r["station"])
                 .time(int(r["event_ms"]), WritePrecision.MS))
            if r["alert_level"] is not None:
                p = p.tag("alert_level", r["alert_level"])
            for name in FLOAT_FIELDS + ["predicted_pm25"]:
                if r[name] is not None:                  # null alanlar atlanır
                    p = p.field(name, float(r[name]))
            for name in INT_FIELDS:
                if r[name] is not None:
                    p = p.field(name, int(r[name]))
            points.append(p)

        with InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG) as client:
            client.write_api(write_options=SYNCHRONOUS).write(bucket=INFLUX_BUCKET, record=points)
        print(f"[batch {batch_id}] {len(points)} kayıt InfluxDB'ye yazıldı")

    (parsed.writeStream
     .foreachBatch(write_to_influx)
     .option("checkpointLocation", CHECKPOINT_DIR + "/main")
     .trigger(processingTime="5 seconds")
     .start())

    # -------- 4) İstasyon bazlı pencere ortalamaları (konsola)
    # 0,5 sn/tick ile 1 gerçek dakika ≈ 120 simüle saat, bu yüzden pencereler kısa.
    windowed = (parsed.withWatermark("event_time", "10 seconds")
                .groupBy(F.window("event_time", "10 seconds"), "station")
                .agg(F.avg("pm25").alias("avg_pm25"),
                     F.avg("pm10").alias("avg_pm10"),
                     F.avg("no2").alias("avg_no2"),
                     F.count("*").alias("n")))

    (windowed.writeStream
     .outputMode("update")
     .format("console")
     .option("truncate", "false")
     .option("checkpointLocation", CHECKPOINT_DIR + "/window")
     .start())

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
