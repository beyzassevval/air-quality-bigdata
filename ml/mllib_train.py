"""Rol 2 - PySpark MLlib ile PM2.5 tahmin modeli egitimi.

Ne yapar?
  1. data/processed/train.csv (2013-03 .. 2016-02) ile egitir,
     data/processed/test_stream.csv (2016-03 .. 2017-02, Kafka akis donemi) ile test eder.
  2. Butun on isleme adimlari (zaman ozellikleri, eksik deger doldurma, kategorik
     indeksleme) PipelineModel'in ICINDEDIR. Rol 3 ham Kafka mesajini dogrudan
     model.transform()'a verebilir; cikti sutunu `predicted_pm25`.
  3. LinearRegression / RandomForest / GBT modellerini PM10'lu ve PM10'suz iki
     senaryoda karsilastirir (RMSE, MAE, R2 + PM2.5>150 alarm basarisi).
  4. En iyi modeli ml/models/air_quality_model'e, en iyi PM10'suz modeli
     ml/models/air_quality_model_no_pm10'a kaydeder; metrik tablolarini ve
     grafikleri ml/reports/ altina yazar.
  5. Kaydedilen modeli diskten yeniden yukleyip data/sample/sample.jsonl
     (Rol 1'in ornek Kafka mesajlari) uzerinde dener.

Calistirma (proje kokunden):
    C:\\buyukveriprojeler\\venv\\Scripts\\python.exe ml\\mllib_train.py
    C:\\buyukveriprojeler\\venv\\Scripts\\python.exe ml\\mllib_train.py --hizli   # kucuk modellerle hizli deneme
"""

import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import argparse
import json
import time
from datetime import datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # ekran olmadan PNG uret
import matplotlib.pyplot as plt
import pandas as pd
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import (
    Imputer,
    OneHotEncoder,
    SQLTransformer,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

# ---------------------------------------------------------------------------
# Yollar ve sabitler
# ---------------------------------------------------------------------------
ROOT = Path(__file__).resolve().parents[1]
TRAIN_CSV = ROOT / "data" / "processed" / "train.csv"
TEST_CSV = ROOT / "data" / "processed" / "test_stream.csv"
SAMPLE_JSONL = ROOT / "data" / "sample" / "sample.jsonl"
MODEL_DIR = ROOT / "ml" / "models"
BEST_MODEL_PATH = MODEL_DIR / "air_quality_model"
NO_PM10_MODEL_PATH = MODEL_DIR / "air_quality_model_no_pm10"
REPORT_DIR = ROOT / "ml" / "reports"
FIG_DIR = REPORT_DIR / "figures"

LABEL = "pm25"
PRED = "predicted_pm25"
SEED = 42
ALARM_THRESHOLD = 150.0  # Grafana alarm esigi (ug/m3)

# Doldurulacak olcum sutunlari (pm25 hedef oldugu icin girdi degildir)
IMPUTE_COLS = ["pm10", "no2", "so2", "co", "o3", "temp", "pres", "dewp", "rain", "wspm"]

# train.csv / test_stream.csv semasi (producer/schema.py CSV_COLUMNS ile ayni sira)
CSV_SCHEMA = T.StructType(
    [T.StructField("station", T.StringType())]
    + [T.StructField(c, T.IntegerType()) for c in ["year", "month", "day", "hour"]]
    + [T.StructField(c, T.DoubleType()) for c in ["lat", "lon", "pm25", "pm10", "no2", "so2", "co",
                                                  "o3", "temp", "pres", "dewp", "rain"]]
    + [T.StructField("wd", T.StringType()), T.StructField("wspm", T.DoubleType())]
)

# Kafka mesaj semasi (producer/schema.py MESSAGE_FIELDS) - Rol 3 de bunu kullanir
MESSAGE_SCHEMA = T.StructType(
    [T.StructField("station", T.StringType()), T.StructField("timestamp", T.StringType())]
    + [T.StructField(c, T.IntegerType()) for c in ["year", "month", "day", "hour"]]
    + [T.StructField(c, T.DoubleType()) for c in ["lat", "lon", "pm25", "pm10", "no2", "so2", "co",
                                                  "o3", "temp", "pres", "dewp", "rain"]]
    + [T.StructField("wd", T.StringType()), T.StructField("wspm", T.DoubleType())]
)

# Model girdileri
TIME_FEATURES = ["hour", "month", "day_of_week", "season", "is_weekend",
                 "hour_sin", "hour_cos", "month_sin", "month_cos"]
TREE_BASE = [f"{c}_imp" for c in IMPUTE_COLS if c != "pm10"] + ["lat", "lon", "station_idx", "wd_idx"] + TIME_FEATURES
LR_BASE = [f"{c}_imp" for c in IMPUTE_COLS if c != "pm10"] + [
    "station_ohe", "wd_ohe", "season_ohe", "is_weekend", "hour_sin", "hour_cos", "month_sin", "month_cos"]

SCENARIOS = {
    "PM10'lu": {"tree": ["pm10_imp"] + TREE_BASE, "lr": ["pm10_imp"] + LR_BASE},
    "PM10'suz": {"tree": TREE_BASE, "lr": LR_BASE},
}


def log(msg: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


# ---------------------------------------------------------------------------
# On isleme (Pipeline'in ortak ilk kismi)
# ---------------------------------------------------------------------------
def station_medians(train) -> dict:
    """Her olcum sutunu icin {istasyon: medyan} sozlugu (yalnizca egitim verisinden)."""
    aggs = [F.percentile_approx(c, 0.5, 10000).alias(c) for c in IMPUTE_COLS]
    rows = train.groupBy("station").agg(*aggs).collect()
    return {c: {r["station"]: float(r[c]) for r in rows if r[c] is not None} for c in IMPUTE_COLS}


def build_feature_sql(medians: dict) -> str:
    """Zaman ozelliklerini turetir ve eksik olcumleri istasyon medyaniyla doldurur.

    Ozellikler `year/month/day/hour`'dan turetilir; Kafka mesajindaki `timestamp`
    gonderim anidir, olcum ani degildir (bkz. README 8. bolum).
    Bilinmeyen istasyon / hic medyani olmayan sutun -> NULL kalir, sonraki
    Imputer genel medyanla doldurur.
    """
    date = "make_date(CAST(year AS INT), CAST(month AS INT), CAST(day AS INT))"
    dow = f"((dayofweek({date}) + 5) % 7)"  # 0 = Pazartesi ... 6 = Pazar
    cols = [
        f"{dow} AS day_of_week",
        f"CASE WHEN {dow} >= 5 THEN 1 ELSE 0 END AS is_weekend",
        "CASE WHEN month IN (12, 1, 2) THEN 0 WHEN month IN (3, 4, 5) THEN 1 "
        "WHEN month IN (6, 7, 8) THEN 2 ELSE 3 END AS season",  # 0 Kis, 1 Ilkbahar, 2 Yaz, 3 Sonbahar
        "sin(2 * pi() * hour / 24) AS hour_sin",
        "cos(2 * pi() * hour / 24) AS hour_cos",
        "sin(2 * pi() * (month - 1) / 12) AS month_sin",
        "cos(2 * pi() * (month - 1) / 12) AS month_cos",
    ]
    for c in IMPUTE_COLS:
        whens = " ".join(f"WHEN '{s}' THEN {v!r}" for s, v in sorted(medians[c].items()))
        cols.append(f"COALESCE(CAST({c} AS DOUBLE), CASE station {whens} ELSE NULL END) AS {c}_st")
    return "SELECT *, " + ", ".join(cols) + " FROM __THIS__"


def build_prep_pipeline(medians: dict) -> Pipeline:
    return Pipeline(stages=[
        SQLTransformer(statement=build_feature_sql(medians)),
        Imputer(strategy="median",
                inputCols=[f"{c}_st" for c in IMPUTE_COLS],
                outputCols=[f"{c}_imp" for c in IMPUTE_COLS]),
        StringIndexer(inputCol="station", outputCol="station_idx",
                      handleInvalid="keep", stringOrderType="alphabetAsc"),
        StringIndexer(inputCol="wd", outputCol="wd_idx",
                      handleInvalid="keep", stringOrderType="alphabetAsc"),
    ])


# ---------------------------------------------------------------------------
# Modeller
# ---------------------------------------------------------------------------
def model_specs(hizli: bool) -> dict:
    n_trees, depth, gbt_iter = (20, 8, 20) if hizli else (60, 12, 80)
    return {
        "LinearRegression": LinearRegression(
            featuresCol="features", labelCol=LABEL, predictionCol=PRED,
            regParam=0.01, elasticNetParam=0.0, maxIter=100),
        "RandomForest": RandomForestRegressor(
            featuresCol="features", labelCol=LABEL, predictionCol=PRED,
            numTrees=n_trees, maxDepth=depth, minInstancesPerNode=5,
            subsamplingRate=0.8, maxBins=32, seed=SEED),
        "GBT": GBTRegressor(
            featuresCol="features", labelCol=LABEL, predictionCol=PRED,
            maxIter=gbt_iter, maxDepth=6, stepSize=0.1,
            subsamplingRate=0.8, maxBins=32, seed=SEED),
    }


def fit_full_model(name, estimator, features, prep_model, train_f) -> PipelineModel:
    """On isleme + (gerekirse OHE/olcekleme) + model -> tek PipelineModel."""
    if name == "LinearRegression":
        stages = [
            OneHotEncoder(inputCols=["station_idx", "wd_idx", "season"],
                          outputCols=["station_ohe", "wd_ohe", "season_ohe"], handleInvalid="keep"),
            VectorAssembler(inputCols=features, outputCol="features_raw", handleInvalid="keep"),
            StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True),
            estimator,
        ]
        tail = Pipeline(stages=stages).fit(train_f).stages
    else:
        assembler = VectorAssembler(inputCols=features, outputCol="features", handleInvalid="keep")
        tail = [assembler, estimator.fit(assembler.transform(train_f))]
    return PipelineModel(stages=prep_model.stages + tail)


def evaluate(pred_df) -> dict:
    out = {}
    for metric in ["rmse", "mae", "r2"]:
        out[metric] = RegressionEvaluator(labelCol=LABEL, predictionCol=PRED, metricName=metric).evaluate(pred_df)
    # Alarm basarisi: gercek > 150 iken model de > 150 dedi mi?
    a = pred_df.select(
        F.sum(((F.col(LABEL) > ALARM_THRESHOLD) & (F.col(PRED) > ALARM_THRESHOLD)).cast("int")).alias("tp"),
        F.sum(((F.col(LABEL) <= ALARM_THRESHOLD) & (F.col(PRED) > ALARM_THRESHOLD)).cast("int")).alias("fp"),
        F.sum(((F.col(LABEL) > ALARM_THRESHOLD) & (F.col(PRED) <= ALARM_THRESHOLD)).cast("int")).alias("fn"),
    ).first()
    tp, fp, fn = a["tp"], a["fp"], a["fn"]
    p = tp / (tp + fp) if tp + fp else 0.0
    r = tp / (tp + fn) if tp + fn else 0.0
    out.update(alarm_precision=p, alarm_recall=r, alarm_f1=2 * p * r / (p + r) if p + r else 0.0)
    return out


def feature_importances(model: PipelineModel, features: list) -> pd.Series | None:
    last = model.stages[-1]
    if not hasattr(last, "featureImportances"):
        return None
    return pd.Series(last.featureImportances.toArray(), index=features).sort_values(ascending=False)


# ---------------------------------------------------------------------------
# Raporlama
# ---------------------------------------------------------------------------
def save_reports(results: pd.DataFrame, importances: dict, preds: dict, best_key, best_nopm10_key):
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    FIG_DIR.mkdir(parents=True, exist_ok=True)

    results.to_csv(REPORT_DIR / "metrics.csv", index=False, float_format="%.4f")
    tablo = results.copy()
    for c in ["rmse", "mae"]:
        tablo[c] = tablo[c].map(lambda v: f"{v:.2f}")
    for c in ["r2", "alarm_precision", "alarm_recall", "alarm_f1"]:
        tablo[c] = tablo[c].map(lambda v: f"{v:.3f}")
    tablo["egitim_sn"] = tablo["egitim_sn"].map(lambda v: f"{v:.0f}")
    header = "| " + " | ".join(tablo.columns) + " |\n|" + "---|" * len(tablo.columns) + "\n"
    rows = "".join("| " + " | ".join(map(str, r)) + " |\n" for r in tablo.itertuples(index=False))
    (REPORT_DIR / "metrics.md").write_text(
        "# Model karsilastirmasi (test donemi 2016-03-01 .. 2017-02-28)\n\n" + header + rows, encoding="utf-8")

    imp_df = pd.DataFrame({f"{s} | {m}": v for (s, m), v in importances.items()})
    imp_df = imp_df.sort_values(imp_df.columns[0], ascending=False)
    imp_df.index.name = "ozellik"
    imp_df.to_csv(REPORT_DIR / "feature_importance.csv", float_format="%.5f")

    # 10: metrik karsilastirma
    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    for ax, metric, title in zip(axes, ["rmse", "mae", "r2"], ["RMSE (dusuk iyi)", "MAE (dusuk iyi)", "R² (yuksek iyi)"]):
        pv = results.pivot(index="model", columns="senaryo", values=metric).reindex(
            ["LinearRegression", "RandomForest", "GBT"])
        pv.plot.bar(ax=ax, rot=0, color=["#1f77b4", "#ff7f0e"])
        ax.set_title(title); ax.set_xlabel("")
        for cont in ax.containers:
            ax.bar_label(cont, fmt="%.2f" if metric != "r2" else "%.3f", fontsize=8)
    fig.suptitle("Test donemi (2016-03 .. 2017-02) model karsilastirmasi")
    plt.tight_layout(); fig.savefig(FIG_DIR / "10_model_karsilastirma.png", dpi=150); plt.close(fig)

    # 11: gercek vs tahmin (en iyi model, PM10'lu ve PM10'suz)
    fig, axes = plt.subplots(1, 2, figsize=(13, 5.5))
    for ax, key in zip(axes, [best_key, best_nopm10_key]):
        p = preds[key].sample(min(30000, len(preds[key])), random_state=SEED)
        hb = ax.hexbin(p[LABEL], p[PRED], gridsize=70, bins="log", cmap="viridis", extent=(0, 600, 0, 600))
        ax.plot([0, 600], [0, 600], "r--", lw=1)
        r = results.set_index(["senaryo", "model"]).loc[key]
        ax.set_title(f"{key[1]} - {key[0]}\nRMSE={r['rmse']:.1f}  R²={r['r2']:.3f}")
        ax.set_xlabel("Gercek PM2.5"); ax.set_ylabel("Tahmin PM2.5")
        fig.colorbar(hb, ax=ax, label="log(sayi)")
    plt.tight_layout(); fig.savefig(FIG_DIR / "11_gercek_tahmin_scatter.png", dpi=150); plt.close(fig)

    # 12: zaman serisi - Dongsi, Aralik 2016
    fig, ax = plt.subplots(figsize=(15, 4.5))
    for key, style in [(best_key, "-"), (best_nopm10_key, "--")]:
        p = preds[key]
        p = p[(p["station"] == "Dongsi") & (p["year"] == 2016) & (p["month"] == 12)].sort_values("obs_time")
        if key == best_key:
            ax.plot(p["obs_time"], p[LABEL], color="black", lw=1.6, label="Gercek PM2.5")
        ax.plot(p["obs_time"], p[PRED], style, lw=1.1, label=f"Tahmin: {key[1]} ({key[0]})")
    ax.axhline(ALARM_THRESHOLD, color="red", ls=":", label="Alarm esigi 150")
    ax.set_title("Dongsi istasyonu, Aralik 2016: gercek ve tahmin PM2.5")
    ax.set_ylabel("PM2.5 (ug/m3)"); ax.legend(loc="upper left", fontsize=8)
    plt.tight_layout(); fig.savefig(FIG_DIR / "12_gercek_tahmin_zaman.png", dpi=150); plt.close(fig)

    # 13: ozellik onemleri
    fig, axes = plt.subplots(1, 2, figsize=(14, 6))
    for ax, key in zip(axes, [best_key, best_nopm10_key]):
        if key in importances:
            importances[key].head(15)[::-1].plot.barh(ax=ax, color="seagreen")
            ax.set_title(f"Ozellik onemi: {key[1]} ({key[0]})")
    plt.tight_layout(); fig.savefig(FIG_DIR / "13_ozellik_onemi.png", dpi=150); plt.close(fig)


# ---------------------------------------------------------------------------
# Ana akis
# ---------------------------------------------------------------------------
def main() -> int:
    parser = argparse.ArgumentParser(description="PM2.5 MLlib model egitimi")
    parser.add_argument("--hizli", action="store_true", help="Kucuk modellerle hizli deneme (rapor icin degil)")
    args = parser.parse_args()

    for p in [TRAIN_CSV, TEST_CSV]:
        if not p.exists():
            log(f"HATA: {p} yok. Once producer/prepare_data.py calistirilmali (README 4. bolum).")
            return 1

    spark = (SparkSession.builder.appName("air-quality-mllib-train").master("local[*]")
             .config("spark.driver.memory", "4g")
             .config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.ui.showConsoleProgress", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    log(f"Spark {spark.version} | Python {sys.version.split()[0]} | hizli={args.hizli}")

    # 1) Veri
    train_all = spark.read.csv(str(TRAIN_CSV), header=True, schema=CSV_SCHEMA)
    test_all = spark.read.csv(str(TEST_CSV), header=True, schema=CSV_SCHEMA)
    train = train_all.filter(F.col(LABEL).isNotNull()).cache()  # hedef asla doldurulmaz
    test = test_all.filter(F.col(LABEL).isNotNull()).cache()
    log(f"Train: {train.count():,} satir (pm25 bos {train_all.count() - train.count():,} satir atildi)")
    log(f"Test : {test.count():,} satir (2016-03-01 .. 2017-02-28)")

    # 2) Ortak on isleme
    medians = station_medians(train)
    prep_model = build_prep_pipeline(medians).fit(train)
    train_f = prep_model.transform(train).cache()
    log(f"On isleme hazir. wd kategorileri: {prep_model.stages[3].labels}")

    # 3) Egitim + degerlendirme
    results, models, importances, feats_of = [], {}, {}, {}
    for scen, feats in SCENARIOS.items():
        for name, est in model_specs(args.hizli).items():
            features = feats["lr"] if name == "LinearRegression" else feats["tree"]
            log(f"Egitiliyor: {name:<16} | {scen} | {len(features)} ozellik")
            t0 = time.time()
            model = fit_full_model(name, est, features, prep_model, train_f)
            sec = time.time() - t0
            m = evaluate(model.transform(test))
            log(f"   RMSE={m['rmse']:.2f}  MAE={m['mae']:.2f}  R2={m['r2']:.4f}  "
                f"alarm F1={m['alarm_f1']:.3f}  ({sec:.0f} sn)")
            key = (scen, name)
            results.append({"senaryo": scen, "model": name, **m, "egitim_sn": sec})
            models[key], feats_of[key] = model, features
            imp = feature_importances(model, features)
            if imp is not None:
                importances[key] = imp

    res = pd.DataFrame(results)
    best_key = tuple(res.loc[res["rmse"].idxmin(), ["senaryo", "model"]])
    nopm = res[res["senaryo"] == "PM10'suz"]
    best_nopm10_key = tuple(nopm.loc[nopm["rmse"].idxmin(), ["senaryo", "model"]])
    log(f"En iyi model: {best_key[1]} ({best_key[0]}) | En iyi PM10'suz: {best_nopm10_key[1]}")

    # 4) Kaydet
    MODEL_DIR.mkdir(parents=True, exist_ok=True)
    for key, path in [(best_key, BEST_MODEL_PATH), (best_nopm10_key, NO_PM10_MODEL_PATH)]:
        models[key].write().overwrite().save(str(path))
        row = res.set_index(["senaryo", "model"]).loc[key]
        info = {
            "model": key[1], "senaryo": key[0], "features": feats_of[key],
            "output_column": PRED, "label": LABEL,
            "train_period": "2013-03-01 .. 2016-02-29", "test_period": "2016-03-01 .. 2017-02-28",
            "metrics_test": {k: round(float(row[k]), 4) for k in ["rmse", "mae", "r2", "alarm_precision",
                                                                  "alarm_recall", "alarm_f1"]},
            "spark_version": spark.version, "python_version": sys.version.split()[0],
            "hizli_mod": args.hizli, "created": datetime.now().isoformat(timespec="seconds"),
        }
        (MODEL_DIR / f"{path.name}_info.json").write_text(json.dumps(info, indent=2, ensure_ascii=False),
                                                          encoding="utf-8")
        log(f"Kaydedildi: {path}")

    # 5) Rapor ciktilari
    preds = {}
    for key in {best_key, best_nopm10_key}:
        pdf = (models[key].transform(test)
               .select("station", "year", "month", "day", "hour", LABEL, PRED).toPandas())
        pdf["obs_time"] = pd.to_datetime(pdf[["year", "month", "day", "hour"]])
        preds[key] = pdf
    save_reports(res, importances, preds, best_key, best_nopm10_key)
    log(f"Raporlar: {REPORT_DIR}")

    # 6) Rol 3 provasi: diskten yukle + ornek Kafka mesajlari (null'lar dahil)
    loaded = PipelineModel.load(str(BEST_MODEL_PATH))
    msgs = spark.read.schema(MESSAGE_SCHEMA).json(str(SAMPLE_JSONL))
    out = loaded.transform(msgs)
    n_null_pred = out.filter(F.col(PRED).isNull() | F.isnan(PRED)).count()
    log(f"Yukleme testi: {msgs.count()} ornek mesaj, tahmini bos/NaN olan: {n_null_pred}")
    out.select("station", "year", "month", "day", "hour", "pm25", "pm10", "o3", "wd",
               F.round(PRED, 1).alias(PRED)).show(8, truncate=False)

    print("\n" + res.drop(columns=["egitim_sn"]).round(4).to_string(index=False), flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
