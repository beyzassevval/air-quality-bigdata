# ml/ — Rol 2: Makine Öğrenmesi (PySpark MLlib)

PM2.5 tahmini yapan MLlib `PipelineModel`'in eğitimi, değerlendirmesi ve kaydı.

| Dosya / klasör | Açıklama |
|---|---|
| `eda.ipynb` | Keşifsel veri analizi (eksik değerler, PM2.5 dağılımı, korelasyonlar, istasyon/mevsim/saat örüntüleri) |
| `mllib_train.py` | Ön işleme + LinearRegression / RandomForest / GBT eğitimi (PM10'lu ve PM10'suz), metrikler, model kaydı |
| `model_smoke_test.py` | Kaydedilen modeli batch ve Structured Streaming (`foreachBatch`) ile Kafka'sız dener |
| `model_kullanim.md` | **Rol 3 için**: girdi/çıktı sütunları, yükleme ve akışta kullanım örneği |
| `reports/metrics.md`, `metrics.csv` | Test dönemi metrik tablosu |
| `reports/feature_importance.csv` | Ağaç modellerinin özellik önemleri |
| `reports/figures/` | EDA (01–09) ve model (10–13) grafikleri |
| `models/` | Kaydedilen modeller (**git'e girmez**, aşağıdaki komutla üretilir) |

## Çalıştırma

Ön koşul: `data/processed/train.csv` ve `test_stream.csv` (kök README 4. bölüm: `producer/prepare_data.py`).

```bash
# proje kökünden; Python 3.11 + PySpark 3.5.x, Java 17
python ml/mllib_train.py            # tam eğitim (~10-15 dk)
python ml/mllib_train.py --hizli    # küçük modellerle hızlı deneme (~5 dk)
python ml/model_smoke_test.py       # kaydedilen modeli doğrula
```

Çıktılar:
- `ml/models/air_quality_model/` — en iyi model (Rol 3 bunu yükler)
- `ml/models/air_quality_model_no_pm10/` — en iyi PM10'suz model (PM10 sensörü yoksa alternatif)
- `ml/models/*_info.json` — model adı, özellikler, metrikler, Spark sürümü

Tüm rastgelelik `seed=42` ile sabit; aynı veriyle her makinede aynı model üretilir.
