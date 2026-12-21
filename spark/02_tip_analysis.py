"""
02_tip_analysis.py - العلاقة بين المسافة ونسبة البقشيش + أنماط البقشيش (يوم 2-3)

- بناخد رحلات الكارت بس (payment_type = 1) لأن البقشيش الكاش مش بيتسجل (بيبقى 0).
- بنشيل tip_pct الشاذة (> 100% من الأجرة) عشان متبوظش الـ correlation.
- Pearson (علاقة خطية) + Spearman (علاقة ترتيبية، أقل تأثر بالقيم الشاذة).

تشغيل:
  spark-submit --master yarn 02_tip_analysis.py --source clean --path hdfs:///taxi/clean/
"""
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.stat import Correlation
from common import base_args, create_spark, load_trips, save_csv, DAY_NAMES

p = base_args("Distance vs tip %% analysis")
p.add_argument("--scatter-n", type=int, default=20000, help="عدد النقط في عينة الـ scatter")
args = p.parse_args()
spark = create_spark("taxi-02-tips", hive=(args.source == "hive"))

df = load_trips(spark, args)
card = (df.filter((F.col("payment_type") == 1) & (F.col("tip_pct") >= 0) & (F.col("tip_pct") <= 1))
          .cache())
n_card = card.count()
print(f"[data] رحلات الكارت بعد الفلترة: {n_card:,}")

# ---------- 1) Correlation ----------
pearson = card.stat.corr("trip_distance", "tip_pct")            # Pearson
vec = VectorAssembler(inputCols=["trip_distance", "tip_pct"], outputCol="v").transform(card).select("v")
spearman = Correlation.corr(vec, "v", "spearman").head()[0][0, 1]
# تأكيد: هل اللي بيدفع بقشيش أصلًا بيختلف حسب المسافة؟
pearson_tip_amt = card.stat.corr("trip_distance", "tip_amount")

print("\n=== Correlation (رحلات الكارت) ===")
print(f"Pearson  (trip_distance, tip_pct)    = {pearson:.4f}")
print(f"Spearman (trip_distance, tip_pct)    = {spearman:.4f}")
print(f"Pearson  (trip_distance, tip_amount) = {pearson_tip_amt:.4f}")
print("تفسير: قرب الصفر = مفيش علاقة خطية تذكر. tip_amount بيزيد مع المسافة (لأن الأجرة بتزيد)،"
      " لكن النسبة نفسها غالبًا ثابتة تقريبًا.")

import pandas as pd
save_csv(pd.DataFrame([
    {"metric": "pearson_distance_tip_pct", "value": round(pearson, 4)},
    {"metric": "spearman_distance_tip_pct", "value": round(float(spearman), 4)},
    {"metric": "pearson_distance_tip_amount", "value": round(pearson_tip_amt, 4)},
    {"metric": "card_trips_used", "value": n_card},
]), args.out, "correlation.csv")

# عينة صغيرة للـ scatter plot (مينفعش نرسم ملايين النقط)
frac = min(1.0, args.scatter_n / max(n_card, 1))
sample = card.sample(False, frac, seed=42).select("trip_distance", "tip_pct").limit(args.scatter_n)
save_csv(sample.toPandas(), args.out, "scatter_sample.csv")

# ---------- 2) نسبة البقشيش حسب طول الرحلة ----------
bucket = (F.when(F.col("trip_distance") < 2, "1_short (<2 mi)")
           .when(F.col("trip_distance") < 7, "2_medium (2-7 mi)")
           .otherwise("3_long (7+ mi)"))
by_len = (card.withColumn("distance_bucket", bucket)
          .groupBy("distance_bucket")
          .agg(F.count("*").alias("trips"),
               F.round(F.avg("tip_pct") * 100, 2).alias("avg_tip_pct"),
               F.round(F.expr("percentile_approx(tip_pct, 0.5)") * 100, 2).alias("median_tip_pct"),
               F.round(F.avg("tip_amount"), 2).alias("avg_tip_usd"),
               F.round(F.avg(F.when(F.col("tip_amount") == 0, 1).otherwise(0)) * 100, 2).alias("pct_no_tip"))
          .orderBy("distance_bucket"))

# ---------- 3) حسب الساعة ويوم الأسبوع ----------
by_hour = (card.groupBy("pickup_hour")
           .agg(F.round(F.avg("tip_pct") * 100, 2).alias("avg_tip_pct"), F.count("*").alias("trips"))
           .orderBy("pickup_hour"))
by_dow = (card.groupBy("day_of_week")
          .agg(F.round(F.avg("tip_pct") * 100, 2).alias("avg_tip_pct"), F.count("*").alias("trips"))
          .orderBy("day_of_week"))
heat = (card.groupBy("day_of_week", "pickup_hour")
        .agg(F.round(F.avg("tip_pct") * 100, 2).alias("avg_tip_pct"))
        .orderBy("day_of_week", "pickup_hour"))
rush = (card.groupBy("is_rush_hour", "is_weekend")
        .agg(F.round(F.avg("tip_pct") * 100, 2).alias("avg_tip_pct"), F.count("*").alias("trips"))
        .orderBy("is_weekend", "is_rush_hour"))

for name, d in [("tip_by_distance_bucket", by_len), ("tip_by_hour", by_hour),
                ("tip_by_dow", by_dow), ("tip_heatmap_dow_hour", heat), ("tip_rush_weekend", rush)]:
    pdf = d.toPandas()
    if "day_of_week" in pdf.columns:
        pdf.insert(1, "day_name", pdf["day_of_week"].map(DAY_NAMES))
    print(f"\n=== {name} ===")
    print(pdf.head(30).to_string(index=False))
    save_csv(pdf, args.out, f"{name}.csv")

spark.stop()
