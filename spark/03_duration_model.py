"""
03_duration_model.py - موديل Spark MLlib يتوقع مدة الرحلة trip_duration_min (يوم 4)

Features: trip_distance, pickup_hour, day_of_week, is_weekend, is_rush_hour,
          pu_location_id, do_location_id
Models  : Baseline (المتوسط) ، Linear Regression ، Random Forest
Metrics : RMSE, MAE, R2 على test set (split 80/20)

تشغيل:
  spark-submit --master yarn --driver-memory 2g --executor-memory 2g \
      03_duration_model.py --source clean --path hdfs:///taxi/clean/ --sample 0.1
  --sample: نسبة الداتا اللي هنتدرب عليها (6 شهور ~ 18 مليون رحلة، كتير على VM).
"""
import time
import pandas as pd
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, OneHotEncoder
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.ml.evaluation import RegressionEvaluator
from common import base_args, create_spark, load_trips, save_csv

p = base_args("Trip duration model (MLlib)")
p.add_argument("--sample", type=float, default=0.1, help="نسبة العينة من الداتا (0-1]")
p.add_argument("--trees", type=int, default=30)
p.add_argument("--depth", type=int, default=10)
p.add_argument("--save-model", default=None, help="مسار لحفظ أحسن موديل (اختياري) مثلًا hdfs:///taxi/models/rf")
args = p.parse_args()
spark = create_spark("taxi-03-model", hive=(args.source == "hive"))

LABEL = "trip_duration_min"
NUM = ["trip_distance", "pickup_hour", "day_of_week", "is_weekend", "is_rush_hour"]
LOC = ["pu_location_id", "do_location_id"]

df = load_trips(spark, args).select(LABEL, *NUM, *LOC).dropna()
# نشيل رحلات غريبة: سرعة أكبر من 80 ميل/ساعة أو مدة أقل من دقيقة
df = df.filter((F.col(LABEL) >= 1) & (F.col("trip_distance") / (F.col(LABEL) / 60) <= 80))
if args.sample < 1.0:
    df = df.sample(False, args.sample, seed=42)

train, test = df.randomSplit([0.8, 0.2], seed=42)
train = train.cache()
test = test.cache()
print(f"[data] train={train.count():,}  test={test.count():,}")

ev = {m: RegressionEvaluator(labelCol=LABEL, predictionCol="prediction", metricName=m)
      for m in ["rmse", "mae", "r2"]}
results = []


def evaluate(name, pred, seconds):
    row = {"model": name, **{m: round(e.evaluate(pred), 4) for m, e in ev.items()},
           "train_seconds": round(seconds, 1)}
    results.append(row)
    print(f"[{name}] RMSE={row['rmse']}  MAE={row['mae']}  R2={row['r2']}  ({row['train_seconds']}s)")


# ---------- 0) Baseline: نتوقع متوسط المدة لكل رحلة ----------
mean_dur = train.agg(F.avg(LABEL)).first()[0]
evaluate("Baseline (mean)", test.withColumn("prediction", F.lit(mean_dur)), 0)

# ---------- 1) Linear Regression ----------
# أرقام المناطق مش "كمية" (منطقة 200 مش أكبر من 100)، فبنعملها One-Hot للـ LR
ohe = OneHotEncoder(inputCols=LOC + ["pickup_hour", "day_of_week"],
                    outputCols=["pu_vec", "do_vec", "hour_vec", "dow_vec"], handleInvalid="keep")
lr_assembler = VectorAssembler(
    inputCols=["trip_distance", "is_weekend", "is_rush_hour", "pu_vec", "do_vec", "hour_vec", "dow_vec"],
    outputCol="features")
lr = LinearRegression(featuresCol="features", labelCol=LABEL, regParam=0.01, elasticNetParam=0.0)
t0 = time.time()
lr_model = Pipeline(stages=[ohe, lr_assembler, lr]).fit(train)
lr_time = time.time() - t0
evaluate("Linear Regression", lr_model.transform(test), lr_time)

# ---------- 2) Random Forest ----------
# الشجر بيقدر يتعامل مع أرقام المناطق كأرقام عادية ويقسمها لوحده
rf_assembler = VectorAssembler(inputCols=NUM + LOC, outputCol="features")
rf = RandomForestRegressor(featuresCol="features", labelCol=LABEL, numTrees=args.trees,
                           maxDepth=args.depth, maxBins=64, subsamplingRate=0.8, seed=42)
t0 = time.time()
rf_model = Pipeline(stages=[rf_assembler, rf]).fit(train)
rf_time = time.time() - t0
rf_pred = rf_model.transform(test).cache()
evaluate("Random Forest", rf_pred, rf_time)

# ---------- النتايج ----------
res = pd.DataFrame(results)
print("\n=== مقارنة الموديلات (test set) ===")
print(res.to_string(index=False))
save_csv(res, args.out, "model_metrics.csv")

imp = rf_model.stages[-1].featureImportances
fi = (pd.DataFrame({"feature": NUM + LOC, "importance": [round(float(imp[i]), 4) for i in range(len(NUM + LOC))]})
      .sort_values("importance", ascending=False))
print("\n=== أهمية الـ features في Random Forest ===")
print(fi.to_string(index=False))
save_csv(fi, args.out, "feature_importance.csv")

# عينة actual vs predicted للرسم
save_csv(rf_pred.select(F.col(LABEL).alias("actual"), F.round("prediction", 2).alias("predicted"))
         .sample(False, min(1.0, 5000 / max(test.count(), 1)), seed=1).limit(5000).toPandas(),
         args.out, "rf_actual_vs_predicted.csv")

# الخطأ حسب الساعة: الموديل بيغلط أكتر إمتى؟
err_hour = (rf_pred.groupBy("pickup_hour")
            .agg(F.round(F.sqrt(F.avg((F.col("prediction") - F.col(LABEL)) ** 2)), 2).alias("rmse"),
                 F.count("*").alias("trips"))
            .orderBy("pickup_hour").toPandas())
save_csv(err_hour, args.out, "rf_rmse_by_hour.csv")

if args.save_model:
    best = rf_model if rf_pred is not None and results[-1]["rmse"] <= results[-2]["rmse"] else lr_model
    best.write().overwrite().save(args.save_model)
    print(f"[saved model] {args.save_model}")

spark.stop()
