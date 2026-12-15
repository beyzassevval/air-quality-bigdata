# Rol 3 — Akış İşleme ve Sistem Entegrasyonu

**Hazırlayan:** Nisa Nur Altıntaş
**Kod:** `streaming/spark_streaming_job.py`, `streaming/check_influx.py`

## 1. Görev Tanımı ve Sistemdeki Yeri

Rol 3, veri hattının ortasındaki köprüdür. Rol 1'in Kafka'ya gönderdiği sensör mesajlarını gerçek zamanlı okur, Rol 2'nin eğittiği MLlib modeliyle PM2.5 tahmini üretir, tahmine göre AQI uyarı seviyesi ekler ve sonuçları Rol 4'ün Grafana panosunun okuduğu InfluxDB'ye yazar.

```
Kafka [air-quality-raw]
      │  readStream (JSON, ortak şema)
      ▼
Spark Structured Streaming ──► istasyon bazlı 10 sn pencere ortalamaları (konsol)
      │  foreachBatch (5 sn)
      ▼
MLlib PipelineModel ──► predicted_pm25 ──► AQI etiketi (alert_level)
      │  influxdb-client
      ▼
InfluxDB [bucket=air_quality, measurement=station_metrics] ──► Grafana
```

## 2. Kullanılan Teknolojiler

| Bileşen | Sürüm / Ayrıntı |
|---|---|
| PySpark (Structured Streaming + MLlib) | 3.5.10 (modelin kaydedildiği sürümle aynı) |
| Kafka konektörü | `spark-sql-kafka-0-10_2.12`, kurulu PySpark sürümüyle otomatik eşleştirilir |
| InfluxDB istemcisi | `influxdb-client` (Python) |
| Çalışma ortamı | Python 3.11, Java 17 (Temurin), Spark host'ta; Kafka/InfluxDB/Grafana Docker'da |

## 3. Kafka'dan Okuma ve Şema Doğrulama

- `spark.readStream.format("kafka")` ile `air-quality-raw` topic'i okunur (`startingOffsets=latest`).
- Mesaj değeri, Rol 1'in `producer/schema.py` sözleşmesindeki alanlarla birebir aynı bir `StructType` ile `from_json` kullanılarak ayrıştırılır: `station, timestamp, year, month, day, hour, lat, lon, pm25, pm10, no2, so2, co, o3, temp, pres, dewp, rain, wd, wspm`.
- `timestamp` alanı **gönderim anıdır** (UTC). `event_time` sütununa dönüştürülür ve pencereleme ile InfluxDB zaman damgası için kullanılır. Ölçüme ait tarih/saat bilgisi ise `year/month/day/hour` alanlarındadır (Pekin yerel saati).
- `station` veya `event_time` değeri boş olan bozuk mesajlar filtrelenir.

## 4. Pencereleme (Windowing)

- İstasyon bazlı **10 saniyelik** pencerelerde `avg(pm25)`, `avg(pm10)`, `avg(no2)` ve mesaj sayısı hesaplanır; geç gelen veriler için 10 saniyelik watermark kullanılır.
- Pencerelerin kısa tutulmasının nedeni simülasyon hızıdır: producer 0,5 sn'de bir "saat" gönderdiğinden 1 gerçek dakika ≈ 120 simüle saate karşılık gelir.
- Pencere sonuçları `update` modunda konsola yazılır ve canlı izleme/doğrulama için kullanılır.

## 5. Model Entegrasyonu

- Rol 2'nin kaydettiği model `PipelineModel.load("ml/models/air_quality_model")` ile akışa dahil edilir. Model 6 aşamadan oluşur: SQLTransformer (zaman özellikleri), Imputer, iki StringIndexer (`station`, `wd`), VectorAssembler ve RandomForestRegressor.
- Özellik mühendisliği ve eksik değer doldurma modelin **içinde** olduğundan, Kafka mesajı modele olduğu gibi verilir. Model `predicted_pm25` sütununu üretir.
- Model klasörü bulunmazsa kod "DUMMY" modda çalışır (`predicted_pm25 = pm25`). Bu sayede hat, model hazır olmadan önce de uçtan uca test edilebilmiştir.

## 6. AQI Uyarı Seviyesi

Her kayıt için `predicted_pm25` değerine göre `alert_level` etiketi üretilir. Etiketler Rol 4'ün pano ve alarm sözleşmesiyle birebir aynıdır:

| PM2.5 (µg/m³) | alert_level |
|---|---|
| ≤ 12,0 | Good |
| 12,1 – 35,4 | Moderate |
| 35,5 – 55,4 | Unhealthy_Sensitive |
| 55,5 – 150,4 | Unhealthy |
| 150,5 – 250,4 | Very_Unhealthy |
| > 250,4 | Hazardous |

## 7. InfluxDB Yazma Hattı

- `writeStream.foreachBatch()` ile her mikro-parti (tetikleme aralığı 5 sn) işlenir: model tahmini → AQI etiketi → InfluxDB.
- Yazılan yapı: **measurement** `station_metrics`; **tag'ler** `station`, `alert_level`; **field'lar** `pm25, predicted_pm25, pm10, no2, so2, co, o3, temp, pres, dewp, rain, wspm, lat, lon` (float) ve `year, month, day, hour` (int).
- Boş (null) gelen sensör değerleri atlanır, çünkü InfluxDB boş field kabul etmez.
- Zaman damgası epoch milisaniye (`unix_millis(event_time)`) olarak yazılır.
- Bağlantı bilgileri (org, bucket, token) koda gömülmez; `docker/.env` dosyasından okunur.
- Akışın kaldığı yer `streaming/checkpoints/` klasöründe tutulur (repoya eklenmez).

## 8. Test ve Doğrulama

- **Model testi:** Rol 2'nin `ml/model_smoke_test.py` scripti çalıştırıldı; 60 mesajın tamamı için geçerli tahmin üretildi ("SONUC: BASARILI").
- **Uçtan uca test:** Producer ile 200 tick (2.400 mesaj) gönderildi. Spark konsolunda pencere ortalamaları ve `[batch N] … kayıt InfluxDB'ye yazıldı` satırları, Grafana panosunda ise harita, gerçek ve tahmin PM2.5 grafiği, göstergeler ve istasyon tablosu canlı olarak doğrulandı.
- **Veritabanı kontrolü:** `streaming/check_influx.py`, InfluxDB'deki kayıt sayısını, istasyonları ve kayıtların zaman aralığını raporlar.

## 9. Karşılaşılan Sorunlar ve Çözümler

| Sorun | Neden | Çözüm |
|---|---|---|
| `HADOOP_HOME and hadoop.home.dir are unset` | Spark'ın Windows'ta Hadoop yardımcı dosyalarına ihtiyacı var | `winutils.exe` ve `hadoop.dll` (Hadoop 3.3.5) `C:\hadoop\bin` klasörüne kondu, `HADOOP_HOME` ayarlandı |
| Grafana'da veri görünmemesi | Zaman damgası Python `datetime`'a çevrilirken saat dilimi kayboluyor, InfluxDB'ye 3 saat ileri yazılıyordu | Zaman epoch milisaniye olarak yazıldı |
| `PythonWorkerFactory … Accept timed out` | Spark, Python işçilerini sanal ortam dışındaki bir Python ile başlatmaya çalışıyordu | `PYSPARK_PYTHON` değişkeni çalışan Python'a sabitlendi |
| Özellik sütunu çakışması riski | Model zaman özelliklerini kendisi üretiyor | Akıştaki ayrı özellik fonksiyonu kaldırıldı, ham mesaj modele verildi |
| Spark/konektör sürüm uyumu | Model 3.5.10 ile kaydedilmiş | PySpark 3.5.10'a sabitlendi, Kafka konektörü kurulu sürümden otomatik seçiliyor |
| "Current batch is falling behind" uyarısı | 60 ağaçlı Random Forest bir partiyi ~10 sn'de işliyor | İşleyişi bozmuyor; gerekirse tetikleme aralığı 10 sn'ye çıkarılabilir |

## 10. Ekran Görüntüleri

<!-- Görselleri docs/images/ klasörüne koyup aşağıdaki satırları güncelleyin -->
- Şekil 1 – Spark konsolu: pencere ortalamaları ve InfluxDB yazma logları — `images/rol3_spark_konsol.png`
- Şekil 2 – Grafana: gerçek ve tahmin PM2.5 grafiği — `images/rol3_gercek_tahmin.png`
- Şekil 3 – Grafana: istasyon tablosu ve AQI etiketleri — `images/rol3_istasyon_tablo.png`
