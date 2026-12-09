"""Kaydedilen modelin Rol 3 tarafinda calisacagini Kafka olmadan dogrular.

1) Batch: data/sample/sample.jsonl -> model.transform()
2) Streaming: ayni mesajlar dosya kaynagindan readStream ile okunur,
   model.transform() akis DataFrame'ine uygulanir, foreachBatch ile toplanir
   (Rol 3'un Kafka -> model -> InfluxDB hattinin Kafka/InfluxDB'siz provasi).

Calistirma (proje kokunden):
    C:\\buyukveriprojeler\\venv\\Scripts\\python.exe ml\\model_smoke_test.py
"""

import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import shutil
import tempfile
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

ROOT = Path(__file__).resolve().parents[1]
MODEL_PATH = ROOT / "ml" / "models" / "air_quality_model"
SAMPLE_JSONL = ROOT / "data" / "sample" / "sample.jsonl"

MESSAGE_SCHEMA = T.StructType(
    [T.StructField("station", T.StringType()), T.StructField("timestamp", T.StringType())]
    + [T.StructField(c, T.IntegerType()) for c in ["year", "month", "day", "hour"]]
    + [T.StructField(c, T.DoubleType()) for c in ["lat", "lon", "pm25", "pm10", "no2", "so2", "co",
                                                  "o3", "temp", "pres", "dewp", "rain"]]
    + [T.StructField("wd", T.StringType()), T.StructField("wspm", T.DoubleType())]
)


def main() -> int:
    if not MODEL_PATH.exists():
        print(f"HATA: {MODEL_PATH} yok. Once ml/mllib_train.py calistirin.")
        return 1

    spark = (SparkSession.builder.appName("model-smoke-test").master("local[2]")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.showConsoleProgress", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    model = PipelineModel.load(str(MODEL_PATH))
    print(f"Model yuklendi: {len(model.stages)} asama -> "
          + ", ".join(type(s).__name__ for s in model.stages))

    # 1) Batch
    batch = model.transform(spark.read.schema(MESSAGE_SCHEMA).json(str(SAMPLE_JSONL)))
    n = batch.count()
    bad = batch.filter(F.col("predicted_pm25").isNull() | F.isnan("predicted_pm25")).count()
    print(f"[batch]  {n} mesaj, gecersiz tahmin: {bad}")

    # 2) Streaming (dosya kaynagi -> model -> foreachBatch)
    tmp = Path(tempfile.mkdtemp(prefix="aq_smoke_"))
    try:
        src = tmp / "in"
        src.mkdir()
        shutil.copy(SAMPLE_JSONL, src / "part-0.json")
        collected = []

        def sink(df, batch_id):
            collected.extend(df.select("station", "pm25", "predicted_pm25").collect())

        stream = spark.readStream.schema(MESSAGE_SCHEMA).json(str(src))
        q = (model.transform(stream).writeStream.foreachBatch(sink)
             .option("checkpointLocation", str(tmp / "chk")).trigger(availableNow=True).start())
        q.awaitTermination(120)
        print(f"[stream] {len(collected)} satir foreachBatch'e ulasti")
        ok = n == 60 and bad == 0 and len(collected) == 60
    finally:
        spark.stop()
        shutil.rmtree(tmp, ignore_errors=True)

    print("SONUC:", "BASARILI" if ok else "BASARISIZ")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
