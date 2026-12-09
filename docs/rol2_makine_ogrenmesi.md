# Rol 2 — Makine Öğrenmesi (PySpark MLlib): PM2.5 Tahmini

*Final raporu için bölüm taslağı. Kod: `ml/mllib_train.py`, analiz: `ml/eda.ipynb`, grafikler: `ml/reports/figures/`.*

## 1. Amaç

Gerçek zamanlı hava kalitesi hattında, Kafka'dan gelen her istasyon ölçümü için PM2.5 değerini tahmin eden bir model üretmek. Model, Spark Structured Streaming uygulamasına (Rol 3) tek bir `PipelineModel` olarak verilir. Akıştaki ham mesaj başka bir ön işleme gerekmeden modele girer ve `predicted_pm25` sütunu üretilir. Bu tahmin Grafana'da gerçek değerle karşılaştırılır ve "MLlib Erken Uyarı" alarmını (`predicted_pm25 > 150`) besler. PM2.5 sensörünün ölçüm gönderemediği saatlerde (verinin %2'si) tahmin, eksik ölçümün yerini tutan bir *sanal sensör* değeri olarak da kullanılabilir.

## 2. Veri ve eğitim/test ayrımı

- **Veri seti:** Beijing Multi-Site Air Quality (UCI), 12 istasyon, saatlik, 2013-03-01 – 2017-02-28, toplam 420.768 satır.
- 12 ham CSV, Rol 1'in `prepare_data.py` scriptiyle birleştirilir. Sütun adları ekip sözleşmesine çevrilir (`PM2.5→pm25`, `TEMP→temp` …) ve istasyon koordinatları eklenir.
- **Zamana göre ayrım (rastgele değil):**

| Küme | Dönem | Satır (pm25 dolu) | Kullanım |
|---|---|---|---|
| Eğitim | 2013-03-01 – 2016-02-29 (3 yıl) | 309.276 | Model eğitimi, EDA, medyanların hesabı |
| Test | 2016-03-01 – 2017-02-28 (son 1 yıl) | 102.753 | Değerlendirme. Kafka'dan canlı akan dönemle aynıdır. |

Rastgele bölme yapılsaydı aynı saatin komşu ölçümleri hem eğitimde hem testte bulunurdu ve başarı olduğundan yüksek görünürdü. Zamana göre bölme, modelin "geleceği" görmeden değerlendirilmesini sağlar.

Hedefi (`pm25`) boş olan 6.372 eğitim satırı atıldı. Hedef değer hiçbir zaman doldurulmaz.

## 3. Keşifsel analizden modele taşınan bulgular

| Bulgu | Karar |
|---|---|
| Eksik oranları: CO %5,7, O3 %3,2, NO2 %3,1, PM2.5 %2,0. Meteorolojide %0,1'in altında. | Özellikler doldurulur, hedef doldurulmaz. |
| Eksik PM2.5 saatlerinin %31'i 24 saatten uzun boşluklarda (en uzunu 343 saat). | İleri doldurma yerine **istasyon bazlı medyan** seçildi. Akışta her mesaj tek başına geldiği için ileri doldurma zaten uygulanamaz. |
| PM2.5 sağa çarpık (medyan 56, ortalama 80, maks. 999). Saatlerin %15,5'i 150'nin üstünde. | Uç değerler gerçek kirlilik olayları olduğu için atılmadı. |
| PM2.5 korelasyonları: PM10 0,87, CO 0,78, NO2 0,65, SO2 0,50, rüzgâr hızı −0,27. | PM10'lu ve PM10'suz iki senaryo karşılaştırıldı (bkz. 6. bölüm). |
| Saatle ilişki U biçiminde (gece yüksek), doğrusal korelasyon ≈ 0. Kış ortalaması 92, yaz ortalaması 67. | Döngüsel `sin/cos` zaman özellikleri ve mevsim eklendi. |
| Şehir merkezi istasyonları ≈ 85, banliyöler 67–72. Kuzeybatı rüzgârı temiz, doğu rüzgârı kirli. | `station`, `lat/lon` ve `wd` özellik olarak kullanıldı. |

Grafikler: `ml/reports/figures/01–09`.

## 4. Ön işleme ve özellik mühendisliği (Pipeline içinde)

Bütün adımlar tek bir Spark ML `Pipeline` içindedir. Böylece eğitimde ve akışta birebir aynı dönüşüm uygulanır (*training/serving skew* önlenir).

| Sıra | Aşama | Görev |
|---|---|---|
| 1 | `SQLTransformer` | `year/month/day/hour`'dan `day_of_week`, `is_weekend`, `season`, `hour_sin/cos`, `month_sin/cos` türetir. 10 ölçüm sütunundaki boşlukları, eğitim döneminden hesaplanan **istasyon medyanıyla** doldurur (`COALESCE` + `CASE station`). |
| 2 | `Imputer` (median) | Kalan boşlukları (bilinmeyen istasyon) genel medyanla doldurur. |
| 3–4 | `StringIndexer` ×2 (`handleInvalid="keep"`) | `station` ve rüzgâr yönü `wd`'yi sayısal indekse çevirir. Null veya bilinmeyen değerler ayrı bir kategoriye düşer. |
| 5 | `VectorAssembler` | 23 özelliği tek vektörde toplar. |
| (LR) | `OneHotEncoder` + `StandardScaler` | Yalnızca doğrusal regresyonda: kategorikleri one-hot kodlar, özellikleri ölçekler. |
| 6 | Regresör | `predictionCol = "predicted_pm25"` |

Zaman özellikleri Kafka mesajındaki `timestamp`'ten değil `year/month/day/hour`'dan türetilir, çünkü `timestamp` mesajın gönderildiği an, ölçüm anı değil.

**Özellikler (23):** `pm10`, `no2`, `so2`, `co`, `o3`, `temp`, `pres`, `dewp`, `rain`, `wspm`, `lat`, `lon`, `station_idx`, `wd_idx`, `hour`, `month`, `day_of_week`, `season`, `is_weekend`, `hour_sin`, `hour_cos`, `month_sin`, `month_cos`.

## 5. Modeller

| Model | Hiperparametreler |
|---|---|
| LinearRegression (taban model) | regParam 0,01, L2, 100 iterasyon |
| RandomForestRegressor | 60 ağaç, maxDepth 12, minInstancesPerNode 5, subsamplingRate 0,8 |
| GBTRegressor | 80 iterasyon, maxDepth 6, stepSize 0,1, subsamplingRate 0,8 |

Hiperparametreler önceden sabitlendi ve test kümesine bakılarak ayarlanmadı. Test dönemi yalnızca bir kez, son değerlendirme için kullanıldı. Bütün rastgelelik `seed=42` ile sabit.

## 6. Sonuçlar (test dönemi 2016-03 – 2017-02, 102.753 saat)

| Senaryo | Model | RMSE | MAE | R² | Alarm Precision | Alarm Recall | Alarm F1 | Eğitim (sn) |
|---|---|---|---|---|---|---|---|---|
| PM10'lu | LinearRegression | 27,86 | 18,83 | 0,887 | 0,855 | 0,822 | 0,838 | 22 |
| PM10'lu | **RandomForest** | **24,72** | **14,53** | **0,911** | **0,901** | 0,844 | **0,872** | 131 |
| PM10'lu | GBT | 25,57 | 14,71 | 0,904 | 0,891 | **0,852** | 0,871 | 224 |
| PM10'suz | LinearRegression | 41,95 | 27,91 | 0,743 | 0,817 | 0,698 | 0,753 | 6 |
| PM10'suz | RandomForest | 39,63 | 23,69 | 0,771 | 0,805 | 0,711 | 0,755 | 158 |
| PM10'suz | GBT | 40,98 | 24,28 | 0,755 | 0,783 | 0,728 | 0,755 | 211 |

*Alarm metrikleri, gerçek ve tahmin edilen değerin 150 µg/m³ eşiğini aşıp aşmamasına göre hesaplandı (Grafana alarm eşiği).*

![Model karşılaştırması](../ml/reports/figures/10_model_karsilastirma.png)

**Seçilen model: RandomForest (PM10'lu).** RMSE, MAE, R² ve alarm F1'de en iyi sonucu verdi, GBT'den yaklaşık 1,7 kat da hızlı eğitildi. GBT ile farkı küçük (RMSE 0,85). En iyi PM10'suz model (RandomForest) de yedek olarak kaydedildi.

![Gerçek ve tahmin, dağılım](../ml/reports/figures/11_gercek_tahmin_scatter.png)

![Gerçek ve tahmin, zaman serisi](../ml/reports/figures/12_gercek_tahmin_zaman.png)

### PM10'lu ve PM10'suz senaryolar

PM2.5 parçacıkları PM10'un alt kümesidir ve aynı saatte ölçülür (korelasyon 0,87). PM10 modele girdiğinde RMSE 39,6'dan 24,7'ye düşüyor, R² 0,771'den 0,911'e çıkıyor. Bu başarının önemli bir kısmı "aynı anda ölçülen kardeş kirleticiden" geliyor. Yani model geleceği öngörmekten çok, *o anki* PM2.5'i diğer sensörlerden kestiriyor. Bu durum projenin kullanım senaryosuyla uyumlu: model, PM2.5 sensörü arızalandığında sanal sensör olarak çalışabilir ve gerçek ölçümle tutarlılık kontrolü yapabilir. PM10'suz senaryo bile R² 0,77 ve alarm F1 0,755 veriyor. CO, NO2 ve nem (çiy noktası) tek başına güçlü bir sinyal taşıyor.

### Özellik önemleri (RandomForest)

| Özellik | PM10'lu | PM10'suz |
|---|---|---|
| pm10 | 0,505 | — |
| co | 0,241 | 0,465 |
| no2 | 0,090 | 0,185 |
| dewp | 0,034 | 0,086 |
| so2 | 0,029 | 0,076 |
| o3 | 0,018 | 0,029 |
| Zaman özellikleri (toplam 9) | 0,043 | 0,076 |

![Özellik önemleri](../ml/reports/figures/13_ozellik_onemi.png)

Tam liste: `ml/reports/feature_importance.csv`.

## 7. Sınırlılıklar ve geliştirme önerileri

- **Uç değerlerde düşük tahmin:** Ağaç modelleri eğitimde gördükleri aralığın dışına çıkamaz. 400 µg/m³'ün üzerindeki olaylarda tahmin gerçeğin altında kalıyor (ör. 576 → 289). Alarm yine tetikleniyor, ancak büyüklük eksik tahmin ediliyor. Logaritmik hedef dönüşümü (log1p) veya yüksek değerlere ağırlık verilmesi denenebilir.
- **PM10 eksikse tahmin zayıflıyor:** PM10 boş geldiğinde istasyon medyanıyla dolduruluyor ve tahmin belirgin düşüyor (örnek mesajlarda 739 → 121). Akışta PM10 boşsa `air_quality_model_no_pm10` modeline geçmek daha doğru olur.
- **Geçmiş bilgisi yok:** Akış mesajı yalnızca o saatin ölçümünü taşıdığı için gecikmeli değerler (önceki saatlerin PM2.5'i) kullanılmadı. Akışta istasyon bazlı durum tutulursa (*stateful streaming*), gecikmeli özellikler ve gerçek ileri tahmin (ör. +1 saat) eklenebilir.
- **Hiperparametre araması yapılmadı:** Eğitim döneminin son yılını doğrulama kümesi yaparak `TrainValidationSplit` ile arama yapmak sonuçları bir miktar iyileştirebilir.

## 8. Teslim edilenler

| Çıktı | Yol |
|---|---|
| EDA | `ml/eda.ipynb` |
| Eğitim kodu | `ml/mllib_train.py` |
| Kaydedilen model | `ml/models/air_quality_model` (+ `_no_pm10`, `*_info.json`). Git'te yok, script ile üretilir. |
| Model doğrulama | `ml/model_smoke_test.py` (batch + Structured Streaming) |
| Rol 3 notu | `ml/model_kullanim.md` |
| Metrikler | `ml/reports/metrics.md`, `metrics.csv`, `feature_importance.csv` |
| Grafikler | `ml/reports/figures/01–13` |
