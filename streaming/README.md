# streaming/ — Rol 3: Spark Structured Streaming

Kafka (`air-quality-raw`) → Spark Structured Streaming → MLlib tahmini + AQI → InfluxDB (`station_metrics`)

## Gereksinimler
- Python 3.11, Java 17
- `pip install -r streaming/requirements.txt` (PySpark 3.5.10, influxdb-client)
- Docker'da Kafka, InfluxDB ve Grafana çalışıyor olmalı (`cd docker && docker compose up -d`)
- Model: `ml/models/air_quality_model` (Rol 2). Klasör yoksa kod DUMMY modda çalışır (tahmin = gerçek pm25).

### Yalnızca Windows için (bir kez)
Spark'ın Windows'ta çalışması için Hadoop yardımcı dosyaları gerekir:
```powershell
mkdir C:\hadoop\bin
Invoke-WebRequest https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/winutils.exe -OutFile C:\hadoop\bin\winutils.exe
Invoke-WebRequest https://github.com/cdarlint/winutils/raw/master/hadoop-3.3.5/bin/hadoop.dll -OutFile C:\hadoop\bin\hadoop.dll
[Environment]::SetEnvironmentVariable("HADOOP_HOME", "C:\hadoop", "User")
[Environment]::SetEnvironmentVariable("Path", [Environment]::GetEnvironmentVariable("Path","User") + ";C:\hadoop\bin", "User")
```
Ardından terminali kapatıp yeniden açın.

## Çalıştırma
Repo kök dizininden, sanal ortam açıkken:
```bash
python streaming/spark_streaming_job.py      # "Model yüklendi" yazısını bekleyin
```
Ayrı bir terminalde veri gönderin:
```bash
cd producer
python kafka_producer.py --limit 200
```
Konsolda `[batch N] … kayıt InfluxDB'ye yazıldı` satırları görünmeli; Grafana (localhost:3000) panosu canlı dolar.

## Ayarlar (ortam değişkenleri, isteğe bağlı)
| Değişken | Varsayılan |
|---|---|
| `KAFKA_BOOTSTRAP` | `localhost:9092` |
| `INFLUX_URL` | `http://localhost:8086` |
| `INFLUX_ORG` / `INFLUX_BUCKET` / `INFLUX_TOKEN` | `docker/.env` dosyasından okunur |
| `MODEL_PATH` | `ml/models/air_quality_model` |
| `USE_DUMMY_MODEL` | otomatik (model klasörü yoksa 1) |

## Kontrol
```bash
python streaming/check_influx.py
```
InfluxDB'deki kayıt sayısını, istasyonları ve en eski/en yeni kaydın zamanını gösterir.

## Sorun giderme
- **`HADOOP_HOME and hadoop.home.dir are unset`** → Windows adımlarını uygulayın.
- **Kafka'ya bağlanılamıyor** → Docker Desktop açık mı? `cd docker && docker compose ps` ile `healthy` olduklarını kontrol edin.
- **Grafana'da "No data"** → Zaman aralığını "Last 15 minutes" yapın ve producer'ı yeniden çalıştırın.
- **`falling behind` uyarısı** → Hata değil; model bir partiyi ~10 sn'de işliyor.
