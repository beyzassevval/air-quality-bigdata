# IoT Hava Kalitesi — Gerçek Zamanlı İzleme (Büyük Veri Final Projesi)

## 1. Mimari özet

Beijing Multi-Site Air Quality veri setinin test dönemi (2016-03-01 – 2017-02-28), Python producer tarafından saat saat "tekrar oynatılarak" Kafka'ya gönderilir. Her tick orijinal verideki bir saattir ve o saatin 12 istasyon ölçümünü içerir. Spark Structured Streaming (host'ta, PySpark 3.5.x) Kafka'dan okur, MLlib modeliyle tahmin yapar ve sonuçları InfluxDB 2.x'e yazar. Grafana InfluxDB'den panoları ve alarmları besler. Docker'da yalnızca Kafka, InfluxDB ve Grafana çalışır.

```
data/raw (12 CSV)
      │  download_data.py → prepare_data.py
      ▼
data/processed/test_stream.csv
      │  kafka_producer.py  (1 tick = 1 orijinal saat = 12 mesaj, key=station)
      ▼
Kafka [air-quality-raw, 3 partition]      (Docker, localhost:9092)
      │
      ▼
Spark Structured Streaming + MLlib        (host, PySpark 3.5.x)  — Rol 2/3
      │
      ▼
InfluxDB 2.7 [org=bigdata, bucket=air_quality]  (Docker, localhost:8086)
      │
      ▼
Grafana 11.3                              (Docker, localhost:3000)  — Rol 4
```

## 2. Gereksinimler

- Docker Desktop (en az ~3 GB bellek ayrılmış olmalı; konteynerlerin toplam limiti ~2 GB)
- Python 3.11
- (Spark tarafı için) Java 17, PySpark 3.5.x

## 3. Kurulum

```bash
cp docker/.env.example docker/.env      # sonra docker/.env içindeki şifre ve token'ı değiştirin
cd docker
docker compose up -d
docker compose ps -a
```

Beklenen durum: `kafka`, `influxdb`, `grafana` → `Up (healthy)`; `kafka-init` → `Exited (0)`.
`docker compose logs kafka-init` çıktısında `Created topic air-quality-raw.` görünmelidir (ikinci açılışta topic zaten var olduğu için mesaj basmaz, bu normaldir).

Topic'i kontrol etmek için:

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic air-quality-raw
```

> Windows'ta Git Bash kullanıyorsanız `/opt/...` yolları Windows yoluna çevrilir; komutun başına `MSYS_NO_PATHCONV=1` ekleyin ya da PowerShell kullanın.

Python ortamı:

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    Linux/macOS: source .venv/bin/activate
pip install -r producer/requirements.txt
```

## 4. Veri hazırlığı

Veri seti (UCI **"Beijing Multi-Site Air Quality"**, CC BY 4.0, ~8 MB) repoda yoktur; herkes kendi bilgisayarında indirir. Tek komutla:

```bash
cd producer
python download_data.py      # UCI'den indirir, 12 CSV'yi data/raw/'a koyar (varsa atlar; --force ile yeniden)
python prepare_data.py --raw-dir ../data/raw --out-dir ../data/processed --sample-out ../data/sample/sample.jsonl
```

`prepare_data.py` her makinede aynı çıktıyı üretir, bu yüzden işlenmiş dosyaların ekip içinde ayrıca paylaşılmasına gerek yoktur.

Elle indirmek isterseniz: <https://archive.ics.uci.edu/dataset/501/beijing+multi+site+air+quality+data> → zip içindeki `PRSA2017_Data_20130301-20170228.zip`'i açın → 12 adet `PRSA_Data_<İstasyon>_20130301-20170228.csv` dosyasını `data/raw/`'a koyun.

Çıktılar:

| Dosya | İçerik | Satır |
|---|---|---|
| `data/processed/train.csv` | 2013-03-01 00:00 – 2016-02-29 23:00 | 315.648 |
| `data/processed/test_stream.csv` | 2016-03-01 00:00 – 2017-02-28 23:00 | 105.120 |
| `data/sample/sample.jsonl` | Rol 4 için örnek mesajlar (5 saat × 12 istasyon), repoya girer | 60 |

CSV sütun sırası: `station, year, month, day, hour, lat, lon, pm25, pm10, no2, so2, co, o3, temp, pres, dewp, rain, wd, wspm`. Eksik değerler **boş hücre** olarak yazılır; hiçbir doldurma yapılmaz.

## 5. Producer'ı çalıştırma

```bash
cd producer

# Tüm test dönemi (8.760 tick, 0,5 sn/tick ≈ 73 dk)
python kafka_producer.py

# Demo: Aralık ortasından başla, daha hızlı
python kafka_producer.py --start-date 2016-12-15 --interval 0.3

# Kafka'ya göndermeden JSON'ları ekrana bas (loglar stderr'e gider)
python kafka_producer.py --dry-run --limit 2 --interval 0

# Sadece 10 tick (120 mesaj)
python kafka_producer.py --limit 10

# Veri bitince başa dön (uzun demo)
python kafka_producer.py --loop
```

| Parametre | Varsayılan | Açıklama |
|---|---|---|
| `--bootstrap` | `localhost:9092` | Kafka adresi |
| `--topic` | `air-quality-raw` | Hedef topic |
| `--file` | `../data/processed/test_stream.csv` | Kaynak CSV |
| `--interval` | `0.5` | Tick'ler arası bekleme (sn) |
| `--start-date` / `--end-date` | — | Orijinal tarihe göre filtre, `YYYY-MM-DD`, ikisi de dahil |
| `--limit` | — | Maksimum tick sayısı |
| `--loop` | kapalı | Veri bitince başa dön |
| `--dry-run` | kapalı | Kafka yerine stdout'a JSON satırları |
| `--log-every` | `24` | Kaç tick'te bir ilerleme logu (0 = kapalı) |

Ctrl+C (SIGINT), SIGTERM veya Windows'ta Ctrl+Break ile durdurulduğunda bekleyen mesajlar `flush(10)` ile gönderilir ve özet istatistik basılır. Teslim hatası varsa çıkış kodu 1'dir.

### Mesaj formatı (sözleşme — `producer/schema.py` tek doğruluk kaynağıdır)

```json
{"station":"Aotizhongxin","timestamp":"2026-12-06T12:31:05.120Z","year":2016,"month":12,"day":21,"hour":8,"lat":39.982,"lon":116.397,"pm25":312.0,"pm10":355.0,"no2":98.0,"so2":41.0,"co":4200.0,"o3":null,"temp":-3.5,"pres":1027.1,"dewp":-8.2,"rain":0.0,"wd":"NE","wspm":1.1}
```

| Alan | Tip | Not |
|---|---|---|
| `station` | string | 12 istasyondan biri; Kafka key'i ile aynı |
| `timestamp` | string | **Gönderim anı**, UTC, `YYYY-MM-DDTHH:MM:SS.mmmZ`; aynı tick'teki 12 mesajda aynı |
| `year`, `month`, `day`, `hour` | int | Orijinal ölçüm zamanı, **Pekin yerel saati**, dönüştürülmeden |
| `lat`, `lon` | float | `producer/stations.py` |
| `pm25`, `pm10`, `no2`, `so2`, `co`, `o3`, `temp`, `pres`, `dewp`, `rain`, `wspm` | float veya `null` | Hiç int gelmez |
| `wd` | string veya `null` | Rüzgâr yönü (N, NNE, …) |

## 6. Doğrulama

```bash
cd producer

# Topic'in başından 120 mesaj oku ve şemaya göre doğrula
python consume_check.py --bootstrap localhost:9092 --topic air-quality-raw -n 120

# Sadece bundan sonra gelecek mesajları oku (producer ayrı terminalde çalışırken)
python consume_check.py -n 50 --latest
```

Rapor: geçerli/geçersiz sayısı, key↔station uyumu, görülen istasyonlar, partition dağılımı, aynı istasyonun birden fazla partition'a düşüp düşmediği, null alan sayıları. Her şey yolundaysa çıkış kodu 0'dır.

Konteyner içinden ham mesajlara bakmak için:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic air-quality-raw \
  --from-beginning --max-messages 5 --property print.key=true --property print.partition=true
```

Testler:

```bash
cd producer
python -m pytest -q
```

## 7. Diğer roller için bağlantı bilgileri

| Bileşen | Bilgi |
|---|---|
| Kafka | `localhost:9092`, topic `air-quality-raw`, 3 partition, replication 1, key = `station` (UTF-8), value = UTF-8 JSON |
| InfluxDB | `http://localhost:8086`; org / bucket / token `docker/.env` içinde (`INFLUX_ORG`, `INFLUX_BUCKET`, `INFLUX_TOKEN`); retention `INFLUX_RETENTION` (varsayılan 30d) |
| Grafana | `http://localhost:3000`; kullanıcı/şifre `docker/.env` (`GRAFANA_USER`, `GRAFANA_PASSWORD`). Datasource, dashboard ve alarm yok — Rol 4 ekleyecek (aşağıya bakın) |
| Spark (Rol 3) | Paket: `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.x` — `x` kurulu PySpark sürümüyle **birebir aynı** olmalı (ör. PySpark 3.5.3 → `...:3.5.3`) |
| Örnek veri (Rol 4) | `data/sample/sample.jsonl` (60 mesaj, en az bir `null`, en az bir `pm25 > 150`) |

### Grafana Görselleştirme ve Uyarı Sistemi (Rol 4)

Grafana veri kaynağı, ana pano ve alarm kuralları provisioning ile otomatik yüklenir; ek manuel ayar gerekmez.

#### Eklenen Dosyalar

| Dosya | Açıklama |
|---|---|
| `grafana/provisioning/datasources/influxdb.yml` | InfluxDB 2.7 (Flux) bağlantısı (`http://influxdb:8086`, `uid: influxdb`). Org, bucket ve token `.env` ortam değişkenlerinden (`$INFLUX_ORG`, `$INFLUX_BUCKET`, `$INFLUX_TOKEN`) okunur. |
| `grafana/provisioning/dashboards/dashboards.yml` | `Air Quality` klasörüne `/var/lib/grafana/dashboards` altındaki JSON panoları otomatik yükler (`allowUiUpdates: true`). |
| `grafana/dashboards/air_quality_dashboard.json` | 6 panelli canlı izleme panosu (`IoT Hava Kalitesi - Canlı İzleme ve Uyarı Panosu`, 5 sn otomatik yenileme, çoklu istasyon filtresi). |
| `grafana/provisioning/alerting/alerts.yml` | 10 sn değerlendirme aralıklı 2 adet kritik kirlilik alarm kuralı. |
| `grafana/dummy_writer.py` | Spark akışı hazır olmadan `data/sample/sample.jsonl` verisiyle InfluxDB ve Grafana'yı test etmek için geliştirme amaçlı sahte veri yazıcısı. |

#### InfluxDB Veri Sözleşmesi (Rol 3 → Rol 4)

Panolar ve alarmlar `air_quality` bucket'ındaki **`station_metrics`** measurement'ını okur:

* **Tags:** `station` (12 Pekin istasyonu), `alert_level` (`Good`, `Moderate`, `Unhealthy_Sensitive`, `Unhealthy`, `Very_Unhealthy`, `Hazardous`)
* **Fields:** `lat`, `lon` *(harita için zorunlu)*, `pm25`, `predicted_pm25`, `pm10`, `no2`, `so2`, `co`, `o3`, `temp`, `pres`, `dewp`, `rain`, `wspm` (float), `year`, `month`, `day`, `hour` (int)
* Null gelen sensör alanları InfluxDB'ye yazılırken atlanır; zaman serisi panolarında çizgi kopmasını önlemek için `spanNulls: true` aktiftir.

#### Pano İçeriği (`http://localhost:3000` → Dashboards → Air Quality)

1. **Pekin Hava Kalitesi Haritası (Geomap — OpenStreetMap):** 12 istasyonun konumunu anlık PM2.5 eşik renklerine göre gösterir.
2. **Gerçek vs. Tahmin PM2.5 (Time Series):** Sensör ölçümü (`pm25`) ile MLlib regresyon tahminini (`predicted_pm25`) karşılaştırır.
3. **Ortalama Kirletici Göstergeleri (Stat):** Gerçek PM2.5, Tahmin PM2.5, PM10 ve NO₂ son değerlerini AQI renk eşikleriyle gösterir.
4. **Meteoroloji ve Kirlilik İlişkisi (Time Series):** PM2.5 ile rüzgar hızı (`wspm`) ve sıcaklık (`temp`) değişimini çift Y ekseninde izler.
5. **İstasyon Bazlı Güncel Durum Tablosu (Table):** İstasyonların son değerlerini, renkli `alert_level` etiketini ve simüle edilen tarihi (`year/month/day/hour`) listeler.
6. **Aktif Kirlilik Alarmları (Alert List):** Tetiklenen uyarıları anlık olarak gösterir.

#### Alarm Kuralları

* **Kritik PM2.5 Kirlilik Alarmı (`pm25-critical-alert`):** Son 3 dakikalık istasyon ortalaması `pm25 > 150 µg/m³` olduğunda tetiklenir (`severity: critical`).
* **MLlib Erken Uyarı (`pm25-predicted-early-warning`):** Son 3 dakikalık istasyon ortalaması `predicted_pm25 > 150 µg/m³` olduğunda tetiklenir (`severity: warning`).
* Her iki kuralda da veri akışı durduğunda veya alan null geldiğinde sahte hata üretmemesi için `noDataState: OK` ve `execErrState: OK` ayarlanmıştır.

#### Test Etme (Spark Akışı Olmadan)

```bash
pip install influxdb-client
python grafana/dummy_writer.py
```
Script `data/sample/sample.jsonl` dosyasındaki 12 istasyonu 2 saniyelik tick'ler halinde InfluxDB'ye yazar.

Spark'ta okuma örneği:

```python
spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "air-quality-raw") \
    .option("startingOffsets", "latest") \
    .load()
```

## 8. Ekip için önemli notlar

- **`timestamp` gönderim anıdır, ölçüm anı değildir.** 0,5 sn/tick hızında 1 gerçek dakika ≈ 120 simüle saattir. Spark pencereleri (window/watermark) kısa tutulmalı (5–10 sn). Saat/gün/hafta içi/mevsim gibi zaman özellikleri **`year/month/day/hour`'dan** türetilmelidir, `timestamp`'ten değil.
- `year/month/day/hour` Pekin yerel saatidir (UTC+8); dönüştürülmemiştir.
- Ölçüm alanları her zaman float (veya null) gelir, bu yüzden InfluxDB'de field type conflict olmaz. **Null alanlar InfluxDB'ye yazılırken atlanmalıdır** (InfluxDB null field kabul etmez).
- `wd` null gelebilir → `StringIndexer(handleInvalid="keep")` kullanın.
- Producer hiçbir doldurma yapmaz. Eksik değer doldurma (Imputer vb.) **PipelineModel'in içinde** olmalı ki akışta da aynı şekilde uygulanabilsin.
- Train verisi `data/processed/train.csv` (aynı sütunlar, timestamp yok). Model yalnızca bununla eğitilmeli; test dönemi akışta kullanılır.
- Spark'ta JSON şeması `schema.py`'deki alan listesine göre kurulmalı; isim/tip değişikliği gerekiyorsa önce Rol 1 ile konuşun.

## 9. Sorun giderme

- **InfluxDB org/bucket/token değişmiyor:** `DOCKER_INFLUXDB_INIT_*` değişkenleri yalnızca ilk açılışta (volume boşken) çalışır. `.env` sonradan değiştiyse `docker compose down -v` gerekir — **bu TÜM veriyi siler** (Kafka mesajları, InfluxDB verisi, Grafana ayarları).
- **Producer Kafka'ya bağlanamıyor:** `docker compose ps` ile `kafka` healthy mi bakın. Advertised listener `localhost:9092` olduğu için Kafka'ya yalnızca host'tan `localhost` ile erişilir. 9092 portunu başka bir süreç kullanıyorsa (`netstat -ano | findstr 9092`) onu kapatın.
- **"Topic bulunamadı":** `docker compose logs kafka-init` ile topic oluşturma çıktısına bakın; gerekirse `docker compose up -d kafka-init` ile tekrar çalıştırın. Otomatik topic oluşturma kapalıdır.
- **İlk bağlantıda `Coordinator load in progress` uyarısı:** Broker yeni açıldığında görülebilir, producer kendiliğinden tekrar dener; zararsızdır.
- **Bellek yetersiz / konteyner yeniden başlıyor:** Docker Desktop → Settings → Resources'tan belleği artırın (en az 3 GB).
- **Port 3000 dolu:** Başka bir Grafana veya uygulama 3000'i kullanıyorsa onu durdurun.

## Varsayımlar (Rol 1)

- `build_message` ve `format_timestamp`, `prepare_data.py`'nin `confluent-kafka`'ya bağımlı olmaması için `schema.py` içinde tanımlıdır; `kafka_producer.py` bunları içe aktarır (`from kafka_producer import build_message` de çalışır).
- `validate_message` ayrıca istasyonun `STATIONS`'ta olmasını, alan sırasını ve `lat/lon`'un sonlu float olmasını kontrol eder. Ölçüm alanlarında int (ör. `312`) geçersiz sayılır; her zaman `312.0` beklenir.
- `sample.jsonl` penceresi: test döneminde, 12 istasyonun tam olduğu, en az bir null ve en az bir `pm25 > 150` içeren ardışık 5 saatlik pencerelerden ortalama PM2.5'i en yüksek olanı seçilir (şu anki veriyle 2017-01-28 01:00–05:00). Son saatin `timestamp`'i dosyanın oluşturulduğu an, öncekiler birer saat geridir. `prepare_data.py` her çalıştığında timestamp'ler yenilenir.
- `--end-date` dahildir (o günün 23:00'ı dahil).
- Grafana'ya da bir healthcheck (`/api/health`) eklendi; "3 servis healthy" kabul kriterinin ölçülebilmesi için. Provisioning klasörleri (boş) bağlandı; içerik Rol 4'ün.
- `.env` değişkenleri boşsa `docker compose` anlaşılır bir hatayla durur (`${VAR:?...}`); `INFLUX_RETENTION` boşsa `30d` kullanılır.
- Kafka log dizini `/var/lib/kafka/data` (isimli volume `kafka_data`).
