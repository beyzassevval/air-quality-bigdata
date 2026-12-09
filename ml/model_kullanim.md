# PM2.5 modeli — Rol 3 için kullanım notu

## Özet

| | |
|---|---|
| Model yolu | `ml/models/air_quality_model` (Spark `PipelineModel`) |
| Model | RandomForestRegressor (60 ağaç, derinlik 12), PM10'lu senaryo |
| Test başarısı (2016-03 – 2017-02) | RMSE 24,72 · MAE 14,53 · R² 0,911 · PM2.5>150 alarm F1 0,872 |
| Çıktı sütunu | **`predicted_pm25`** (double, µg/m³) |
| Spark | **3.5.x** ile eğitildi (3.5.10). Farklı ana sürüm (3.4, 4.x) ile yüklemeyin. |
| Python | 3.11 |
| Alternatif | `ml/models/air_quality_model_no_pm10`: PM10 kullanmayan RandomForest (RMSE 39,63, R² 0,771) |

## Modeli edinme

`ml/models/` git'e girmez (14 MB). İki yol var:

1. **Kendiniz üretin (önerilen).** `seed=42` sabit olduğu için aynı model çıkar:
   ```bash
   cd producer && python prepare_data.py --raw-dir ../data/raw --out-dir ../data/processed --sample-out ../data/sample/sample.jsonl
   cd .. && python ml/mllib_train.py      # ~15 dk
   python ml/model_smoke_test.py          # "SONUC: BASARILI" görmelisiniz
   ```
   > `prepare_data.py` her çalıştığında `data/sample/sample.jsonl`'daki timestamp'leri yeniler. Bu dosya git'te kayıtlı, değişikliği commit etmeyin (`git checkout data/sample/sample.jsonl`).
2. **Hazır zip.** Rol 2'den `air_quality_model.zip` dosyasını alın, `ml/models/` içine açın. `ml/models/air_quality_model/metadata` ve `ml/models/air_quality_model/stages` klasörleri görünmeli.

## Girdi

Kafka mesajını `from_json` ile ayrıştırdığınız DataFrame **olduğu gibi** verilir. Ek ön işleme gerekmez: eksik değer doldurma, zaman özellikleri ve kategorik indeksleme modelin içinde.

| Sütun | Tip | Gerekli mi | Not |
|---|---|---|---|
| `station` | string | evet | Bilinmeyen istasyon hata vermez (ayrı kategori, genel medyan) |
| `year`, `month`, `day`, `hour` | int | **evet, null olamaz** | Zaman özellikleri bunlardan türetilir. `timestamp` kullanılmaz. |
| `lat`, `lon` | double | evet | |
| `pm10`, `no2`, `so2`, `co`, `o3`, `temp`, `pres`, `dewp`, `rain`, `wspm` | double | null olabilir | Null → o istasyonun eğitim medyanı |
| `wd` | string | null olabilir | Null/bilinmeyen yön → ayrı kategori |
| `pm25` | double | **hayır** | Model girdisi değil. Null olsa da tahmin üretilir. |
| `timestamp` vb. ek sütunlar | — | — | Dokunulmaz, çıktıda aynen kalır |

Tamsayı alanlar `long` gelse de çalışır (model içinde `CAST` var).

## Çıktı

`model.transform(df)` girdideki bütün sütunları korur ve şunları ekler: `predicted_pm25`, ara sütunlar (`*_st`, `*_imp`, `station_idx`, `wd_idx`, `features`, zaman özellikleri). InfluxDB'ye yazmadan önce yalnızca ihtiyacınız olanları `select` edin.

**Bilinen sınırlılık:** RandomForest çok yüksek değerleri (>400 µg/m³) olduğundan düşük tahmin eder, çünkü ağaçlar eğitimde gördükleri aralığın dışına çıkamaz. Tahmin yine de 150 eşiğinin üstünde kaldığı için alarm tetiklenir. PM10 null gelirse tahmin belirgin şekilde düşer (medyanla doldurulur). Bu durumda `air_quality_model_no_pm10` daha güvenilirdir.

## Örnek: Kafka → model → InfluxDB

```python
import os, sys
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F, types as T

spark = (SparkSession.builder.appName("air-quality-stream")
         .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10")  # PySpark sürümünüzle aynı
         .getOrCreate())

MESSAGE_SCHEMA = T.StructType(
    [T.StructField("station", T.StringType()), T.StructField("timestamp", T.StringType())]
    + [T.StructField(c, T.IntegerType()) for c in ["year", "month", "day", "hour"]]
    + [T.StructField(c, T.DoubleType()) for c in ["lat", "lon", "pm25", "pm10", "no2", "so2", "co",
                                                  "o3", "temp", "pres", "dewp", "rain"]]
    + [T.StructField("wd", T.StringType()), T.StructField("wspm", T.DoubleType())]
)

model = PipelineModel.load("ml/models/air_quality_model")   # bir kez, akış başlamadan

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "air-quality-raw")
       .option("startingOffsets", "latest").load())

msgs = (raw.select(F.from_json(F.col("value").cast("string"), MESSAGE_SCHEMA).alias("m"))
           .select("m.*")
           .withColumn("event_time", F.to_timestamp("timestamp")))

pred = model.transform(msgs)

# AQI etiketi (Grafana'daki alert_level değerleri ve 35/75/150/250 renk eşikleriyle uyumlu öneri)
p = F.col("predicted_pm25")
pred = pred.withColumn("alert_level",
    F.when(p <= 35, "Good").when(p <= 75, "Moderate").when(p <= 115, "Unhealthy_Sensitive")
     .when(p <= 150, "Unhealthy").when(p <= 250, "Very_Unhealthy").otherwise("Hazardous"))

out = pred.select("station", "event_time", "year", "month", "day", "hour", "lat", "lon",
                  "pm25", "predicted_pm25", "pm10", "no2", "so2", "co", "o3",
                  "temp", "pres", "dewp", "rain", "wspm", "alert_level")

def write_to_influx(batch_df, batch_id):
    rows = batch_df.collect()   # mikro-parti küçük (tick başına 12 satır)
    # influxdb_client ile Point("station_metrics").tag("station", ...).tag("alert_level", ...)
    # null alanları ATLAYIN (InfluxDB null field kabul etmez)
    ...

(out.writeStream.foreachBatch(write_to_influx)
    .option("checkpointLocation", "streaming/checkpoints/influx")
    .start().awaitTermination())
```

**Pencereleme notu:** Modeli her mesaja (satıra) uygulayın. Pencere ortalamalarını (window/watermark) ayrı bir akışta panolar için hesaplayın. Ortalama satırlara model uygulanacaksa `year/month/day/hour` (ör. `F.max`) ve `wd` (ör. `F.first`) sütunları korunmalıdır, aksi halde model hata verir.

## Doğrulama

`python ml/model_smoke_test.py` modeli yükler, `data/sample/sample.jsonl` üzerinde hem batch hem Structured Streaming (`foreachBatch`) ile tahmin üretir. Beklenen çıktı: `SONUC: BASARILI`.
