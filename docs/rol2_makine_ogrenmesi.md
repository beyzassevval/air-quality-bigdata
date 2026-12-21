# Rol 2 — Makine Öğrenmesi (PySpark MLlib)

**Hazırlayan:** [Ad Soyad]
**Kod:** `ml/eda.ipynb`, `ml/mllib_train.py`, `ml/model_smoke_test.py`, `ml/model_kullanim.md`

## 1. Görev Tanımı ve Sistemdeki Yeri

Rol 2, sistemin tahmin bileşenini üretir. Geçmiş sensör verisiyle PM2.5 tahmin modeli eğitilir ve Rol 3'ün Spark Structured Streaming uygulamasına tek bir `PipelineModel` olarak teslim edilir. Kafka'dan gelen ham mesaj başka bir ön işleme gerekmeden modele girer, model `predicted_pm25` sütununu üretir. Bu değer Grafana'da gerçek ölçümle karşılaştırılır ve "MLlib Erken Uyarı" alarmını (`predicted_pm25 > 150 µg/m³`) besler. PM2.5 sensörünün ölçüm gönderemediği saatlerde (verinin %2'si) tahmin, eksik ölçümün yerini tutan bir *sanal sensör* değeri olarak da kullanılabilir.

```
data/processed/train.csv (2013-03 – 2016-02)
      │  temizleme + özellik mühendisliği + model eğitimi (mllib_train.py)
      ▼
ml/models/air_quality_model  (PipelineModel)
      │  PipelineModel.load()  — Rol 3
      ▼
Kafka mesajı ──► model.transform() ──► predicted_pm25 ──► InfluxDB / Grafana
```

## 2. Kullanılan Teknolojiler

| Bileşen | Sürüm / Ayrıntı |
|---|---|
| PySpark (MLlib, Spark SQL) | 3.5.10, `local[*]` modunda |
| Python | 3.11 (sanal ortam) |
| Java | 17 (Temurin) |
| Analiz ve grafik | pandas, matplotlib, seaborn, Jupyter |
| MLlib bileşenleri | `SQLTransformer`, `Imputer`, `StringIndexer`, `OneHotEncoder`, `StandardScaler`, `VectorAssembler`, `LinearRegression`, `RandomForestRegressor`, `GBTRegressor`, `RegressionEvaluator` |

## 3. Veri Seti ve Eğitim/Test Ayrımı

**Veri seti:** Beijing Multi-Site Air Quality (UCI). 12 istasyon, saatlik, 2013-03-01 – 2017-02-28, toplam 420.768 satır. Kirleticiler (PM2.5, PM10, SO2, NO2, CO, O3) ve meteoroloji (sıcaklık, basınç, çiy noktası, yağış, rüzgâr yönü ve hızı) aynı kayıtta bulunur.

**Veri setinin seçilme nedeni:** Veri seti herkese açık, iyi belgelenmiş ve akademik çalışmalarda sık kullanılır. Kirletici ve meteoroloji ölçümleri istasyon ve saat bazında hazır eşleşmiş durumdadır. Yüksek kirlilik olayları içerdiği için (saatlerin %15,5'inde PM2.5 > 150 µg/m³) erken uyarı sisteminin gerçekten test edilmesine imkân verir. Kurulan mimari veri setine bağlı değildir. Aynı biçimde hazırlanmış başka bir şehrin verisi (ör. Türkiye Ulusal Hava Kalitesi İzleme Ağı) model yeniden eğitilerek kullanılabilir.

12 ham CSV, Rol 1'in `prepare_data.py` scriptiyle birleştirilir. Sütun adları ekip sözleşmesine çevrilir (`PM2.5→pm25`, `TEMP→temp` …) ve istasyon koordinatları eklenir. Veri **zamana göre** ikiye ayrılır:

| Küme | Dönem | Satır (pm25 dolu) | Kullanım |
|---|---|---|---|
| Eğitim | 2013-03-01 – 2016-02-29 (3 yıl) | 309.276 | EDA, istasyon medyanları, model eğitimi |
| Test | 2016-03-01 – 2017-02-28 (son 1 yıl) | 102.753 | Değerlendirme. Kafka'dan canlı akan dönemle aynıdır. |

Rastgele bölme yapılsaydı aynı saatin ve komşu saatlerin ölçümleri hem eğitimde hem testte bulunurdu ve başarı olduğundan yüksek görünürdü. Zamana göre bölme, modelin hiç görmediği bir gelecek dönem üzerinde değerlendirilmesini sağlar. EDA da yalnızca eğitim döneminde yapılmıştır, böylece test döneminden modele bilgi sızmaz.

## 4. Keşifsel Veri Analizi

Analiz `ml/eda.ipynb` notebook'unda yapılmıştır. Modele yön veren bulgular:

| Bulgu | Modele etkisi |
|---|---|
| Eksik oranları: CO %5,7, O3 %3,2, NO2 %3,1, PM2.5 %2,0. Meteoroloji sütunlarında %0,1'in altında (Şekil 2.1). | Özellik sütunları doldurulur. Hedefi (`pm25`) boş olan 6.372 satır eğitimden çıkarılır, hedef hiçbir zaman doldurulmaz. |
| PM2.5 boşluklarının çoğu 1–2 saatlik, ancak eksik saatlerin %31'i 24 saatten uzun boşluklarda (en uzunu 343 saat). | İleri doldurma uzun boşluklarda günlerce eski değeri taşırdı. Ayrıca akışta her mesaj tek başına gelir, "önceki değer" yoktur. Bu nedenle **istasyon bazlı medyan** seçildi. |
| PM2.5 sağa çarpık: medyan 56, ortalama 80, maksimum 999 µg/m³. | Uç değerler gerçek kirlilik olayları olduğu için atılmadı. |
| PM2.5 ile korelasyonlar: PM10 0,87, CO 0,78, NO2 0,65, SO2 0,50, rüzgâr hızı −0,27 (Şekil 2.2). | PM10'lu ve PM10'suz iki senaryo karşılaştırıldı (Bölüm 7.1). |
| Saatle ilişki U biçiminde (gece 21–23 en yüksek, 07 ve 16 en düşük), doğrusal korelasyon ≈ 0. Kış ortalaması 92, yaz 67 µg/m³ (Şekil 2.3). | Döngüsel `sin/cos` saat ve ay özellikleri ile mevsim eklendi. Doğrusal olmayan ilişki ağaç modellerini öne çıkarır. |
| Şehir merkezi istasyonları ≈ 83–86, banliyöler 67–72 µg/m³. Rüzgâr hızı arttıkça PM2.5 belirgin düşüyor. Kuzeybatı rüzgârı temiz, doğu/güneydoğu rüzgârı kirli (Şekil 2.4). | `station`, `lat/lon`, `wd` ve `wspm` özellik olarak kullanıldı. |

![Şekil 2.1](images/rol2_eksik_deger.png)
*Şekil 2.1 – İstasyon bazlı eksik değer oranları (%), eğitim dönemi*

![Şekil 2.2](images/rol2_korelasyon.png)
*Şekil 2.2 – Pearson korelasyon matrisi*

![Şekil 2.3](images/rol2_zaman_oruntuleri.png)
*Şekil 2.3 – Saate, haftanın gününe ve aya göre ortalama PM2.5*

![Şekil 2.4](images/rol2_ruzgar.png)
*Şekil 2.4 – Rüzgâr yönü ve hızına göre ortalama PM2.5*

## 5. Veri Temizleme ve Özellik Mühendisliği

Tüm adımlar tek bir Spark ML `Pipeline` içindedir. Böylece eğitimde ve canlı akışta birebir aynı dönüşüm uygulanır (*training/serving skew* önlenir) ve Rol 3 ek kod yazmadan modeli kullanabilir.

| Sıra | Aşama | Görev |
|---|---|---|
| 1 | `SQLTransformer` | `year/month/day/hour`'dan `day_of_week`, `is_weekend`, `season`, `hour_sin/cos`, `month_sin/cos` türetir. 10 ölçüm sütunundaki boşlukları, eğitim döneminden hesaplanan **istasyon medyanıyla** doldurur (`COALESCE` + `CASE station`). |
| 2 | `Imputer` (median) | Kalan boşlukları (ör. bilinmeyen istasyon) genel medyanla doldurur. |
| 3–4 | `StringIndexer` ×2, `handleInvalid="keep"` | `station` ve rüzgâr yönü `wd`'yi sayısal indekse çevirir. Boş veya bilinmeyen değerler ayrı bir kategoriye düşer, akış hata vermez. |
| 5 | `VectorAssembler` | 23 özelliği tek vektörde toplar. |
| (LR) | `OneHotEncoder` + `StandardScaler` | Yalnızca doğrusal regresyonda: kategorikleri one-hot kodlar, özellikleri ölçekler. |
| 6 | Regresör | Çıktı sütunu `predicted_pm25` |

Zaman özellikleri Kafka mesajındaki `timestamp` alanından değil, `year/month/day/hour` alanlarından türetilir. `timestamp` mesajın gönderildiği andır, ölçümün yapıldığı an değildir.

**Özellikler (23):** `pm10`, `no2`, `so2`, `co`, `o3`, `temp`, `pres`, `dewp`, `rain`, `wspm`, `lat`, `lon`, `station_idx`, `wd_idx`, `hour`, `month`, `day_of_week`, `season`, `is_weekend`, `hour_sin`, `hour_cos`, `month_sin`, `month_cos`.

## 6. Modeller

| Model | Hiperparametreler |
|---|---|
| LinearRegression (taban model) | regParam 0,01, L2 düzenlileştirme, 100 iterasyon |
| RandomForestRegressor | 60 ağaç, maxDepth 12, minInstancesPerNode 5, subsamplingRate 0,8 |
| GBTRegressor | 80 iterasyon, maxDepth 6, stepSize 0,1, subsamplingRate 0,8 |

Hiperparametreler önceden sabitlendi ve test kümesine bakılarak ayarlanmadı. Test dönemi yalnızca son değerlendirme için bir kez kullanıldı. Tüm rastgelelik `seed=42` ile sabitlendiği için aynı veriyle her bilgisayarda aynı model üretilir. Bu, model dosyası repoya eklenmediğinde (bkz. Bölüm 9) ekip üyelerinin modeli kendilerinin üretebilmesini sağlar.

## 7. Sonuçlar

Test dönemi: 2016-03-01 – 2017-02-28, 102.753 saatlik ölçüm.

| Senaryo | Model | RMSE | MAE | R² | Alarm Precision | Alarm Recall | Alarm F1 | Eğitim (sn) |
|---|---|---|---|---|---|---|---|---|
| PM10'lu | LinearRegression | 27,86 | 18,83 | 0,887 | 0,855 | 0,822 | 0,838 | 22 |
| PM10'lu | **RandomForest** | **24,72** | **14,53** | **0,911** | **0,901** | 0,844 | **0,872** | 131 |
| PM10'lu | GBT | 25,57 | 14,71 | 0,904 | 0,891 | **0,852** | 0,871 | 224 |
| PM10'suz | LinearRegression | 41,95 | 27,91 | 0,743 | 0,817 | 0,698 | 0,753 | 6 |
| PM10'suz | RandomForest | 39,63 | 23,69 | 0,771 | 0,805 | 0,711 | 0,755 | 158 |
| PM10'suz | GBT | 40,98 | 24,28 | 0,755 | 0,783 | 0,728 | 0,755 | 211 |

*RMSE ve MAE birimi µg/m³'tür. Alarm metrikleri, gerçek ve tahmin edilen değerin 150 µg/m³ eşiğini (Grafana alarm eşiği) aşıp aşmamasına göre hesaplandı.*

**Seçilen model: RandomForest (PM10'lu).** RMSE, MAE, R² ve alarm F1 metriklerinde en iyi sonucu verdi ve GBT'den yaklaşık 1,7 kat hızlı eğitildi. GBT ile farkı küçüktür (RMSE farkı 0,85). Model, 150 µg/m³ üzerindeki saatlerin %84,4'ünü yakaladı ve verdiği alarmların %90,1'i doğruydu. En iyi PM10'suz model (RandomForest) de yedek olarak `ml/models/air_quality_model_no_pm10` klasörüne kaydedildi.

![Şekil 2.5](images/rol2_model_karsilastirma.png)
*Şekil 2.5 – Test döneminde model karşılaştırması (RMSE, MAE, R²)*

![Şekil 2.6](images/rol2_gercek_tahmin_dagilim.png)
*Şekil 2.6 – Gerçek ve tahmin edilen PM2.5 (sol: PM10'lu, sağ: PM10'suz RandomForest)*

![Şekil 2.7](images/rol2_gercek_tahmin_zaman.png)
*Şekil 2.7 – Dongsi istasyonu, Aralık 2016: gerçek ve tahmin PM2.5*

### 7.1 PM10'lu ve PM10'suz senaryolar

PM2.5 parçacıkları PM10'un alt kümesidir ve aynı saatte ölçülür (korelasyon 0,87). PM10 modele girdiğinde RMSE 39,6'dan 24,7'ye düşer, R² 0,771'den 0,911'e çıkar. Bu başarının önemli bir kısmı aynı anda ölçülen kardeş kirleticiden gelir. Yani model geleceği öngörmekten çok, *o anki* PM2.5 değerini diğer sensörlerden kestirir. Bu, projenin kullanım senaryosuyla uyumludur: model, PM2.5 sensörü arızalandığında sanal sensör olarak çalışabilir ve gerçek ölçümle tutarlılık kontrolü sağlar. PM10'suz senaryo bile R² 0,77 ve alarm F1 0,755 verir. CO, NO2 ve çiy noktası tek başına güçlü bir sinyal taşır.

### 7.2 Özellik önemleri (RandomForest)

| Özellik | PM10'lu | PM10'suz |
|---|---|---|
| pm10 | 0,505 | — |
| co | 0,241 | 0,465 |
| no2 | 0,090 | 0,185 |
| dewp (çiy noktası) | 0,034 | 0,086 |
| so2 | 0,029 | 0,076 |
| o3 | 0,018 | 0,029 |
| Zaman özellikleri (9 özelliğin toplamı) | 0,043 | 0,086 |

![Şekil 2.8](images/rol2_ozellik_onemi.png)
*Şekil 2.8 – En önemli 15 özellik (sol: PM10'lu, sağ: PM10'suz RandomForest)*

Tam liste: `ml/reports/feature_importance.csv`.

## 8. Test ve Doğrulama

- **Model yükleme testi:** Eğitim scripti, kaydettiği modeli diskten yeniden yükleyip Rol 1'in örnek Kafka mesajlarıyla (`data/sample/sample.jsonl`, 60 mesaj, boş alanlar dahil) dener. 60 mesajın tamamı için geçerli tahmin üretildi.
- **Akış uyumluluk testi:** `ml/model_smoke_test.py`, aynı mesajları Kafka olmadan Structured Streaming dosya kaynağından okur, `model.transform()` ve `foreachBatch` ile işler. Sonuç: "SONUC: BASARILI". Bu test Rol 3 tarafından da çalıştırıldı.
- **Yeniden üretilebilirlik:** Repo boş bir klasöre sıfırdan indirilip eğitim tekrarlandığında metrikler önceki çalıştırmayla virgülden sonrasına kadar aynı çıktı.
- **Uçtan uca:** Rol 3'ün akış uygulamasında model gerçek zamanlı çalıştırıldı. Grafana panosunda tahmin çizgisinin gerçek değeri izlediği görüldü (Rol 3 bölümü, Şekil 2).

## 9. Karşılaşılan Sorunlar ve Çözümler

| Sorun | Neden | Çözüm |
|---|---|---|
| `Could not find or load main class SparkSubmit` | Dosya yolunda Türkçe karakter ve boşluk vardı | Proje ASCII karakterli, boşluksuz bir klasöre (`C:\buyukveriprojeler`) taşındı |
| "Python bulunamadı" hatası | Spark, işçi süreçlerini sanal ortam dışındaki Python ile başlatmaya çalışıyordu | Her script ve notebook'un başında `PYSPARK_PYTHON` ve `PYSPARK_DRIVER_PYTHON` çalışan Python'a sabitlendi |
| İleri doldurma akışta uygulanamaz | Kafka'dan her mesaj tek başına gelir, modelin elinde önceki saatin değeri yoktur | Eksik değerler istasyon medyanıyla, Pipeline'ın içinde dolduruldu |
| Zaman özelliklerinin yanlış türetilme riski | Mesajdaki `timestamp` gönderim anı (2026), ölçüm anı değil | Özellikler `year/month/day/hour` alanlarından türetildi |
| Model dosyası repoya eklenmiyor | Ekip kararıyla `ml/models/` `.gitignore`'da (≈14 MB) | Sabit `seed` ile yeniden üretilebilir eğitim, ayrıca model zip olarak Rol 3'e iletildi |
| Ön işlemenin akışta tekrar yazılması gerekmesi | Eğitimdeki dönüşümler akışta birebir uygulanmazsa tahminler bozulur | Tüm ön işleme `PipelineModel` içine alındı. Rol 3 ham mesajı doğrudan modele verir. |

## 10. Sınırlılıklar ve Geliştirme Önerileri

- **Uç değerlerde düşük tahmin:** Ağaç modelleri eğitimde gördükleri aralığın dışına çıkamaz. 400 µg/m³ üzerindeki olaylarda tahmin gerçeğin altında kalır (ör. gerçek 576, tahmin 289). Alarm yine tetiklenir, ancak kirliliğin büyüklüğü eksik tahmin edilir. Logaritmik hedef dönüşümü (log1p) veya yüksek değerlere ağırlık verilmesi denenebilir.
- **PM10 eksikse tahmin zayıflar:** PM10 boş geldiğinde istasyon medyanıyla doldurulur ve tahmin belirgin düşer (örnek mesajlarda gerçek 739, tahmin 121). Akışta PM10 boşsa PM10'suz modele geçilmesi daha doğru olur.
- **Geçmiş bilgisi kullanılmadı:** Akış mesajı yalnızca o saatin ölçümünü taşıdığı için gecikmeli değerler (önceki saatlerin PM2.5'i) kullanılmadı. Akışta istasyon bazlı durum tutulursa (*stateful streaming*) gecikmeli özellikler ve gerçek ileri tahmin (ör. +1 saat) eklenebilir.
- **Hiperparametre araması yapılmadı:** Eğitim döneminin son yılı doğrulama kümesi yapılarak `TrainValidationSplit` ile arama yapılması sonuçları bir miktar iyileştirebilir.
- **Akış hızı:** 60 ağaçlı RandomForest bir mikro-partiyi yaklaşık 5–10 saniyede işliyor (Rol 3 bölümü). Daha hızlı akış gerekirse ağaç sayısı azaltılabilir.

## 11. Teslim Edilenler

| Çıktı | Yol |
|---|---|
| Keşifsel veri analizi | `ml/eda.ipynb` |
| Eğitim kodu | `ml/mllib_train.py` |
| Kaydedilen model | `ml/models/air_quality_model` (+ `_no_pm10`, `*_info.json`). Repoda yok, script ile üretilir. |
| Model doğrulama | `ml/model_smoke_test.py` |
| Rol 3 kullanım notu | `ml/model_kullanim.md` |
| Metrik tabloları | `ml/reports/metrics.md`, `metrics.csv`, `feature_importance.csv` |
| Grafikler | `ml/reports/figures/` (13 grafik), rapordakiler `docs/images/rol2_*.png` |
