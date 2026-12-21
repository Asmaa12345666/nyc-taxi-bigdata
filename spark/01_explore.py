"""
01_explore.py - قراءة الداتا واستكشافها في Spark (يوم 1)

تشغيل (أمثلة):
  # على شهر Parquet خام محلي للتجربة
  spark-submit 01_explore.py --source parquet --path file:///home/hadoop/data/yellow_tripdata_2024-01.parquet
  # على الداتا النظيفة من Pig على HDFS، عن طريق YARN
  spark-submit --master yarn 01_explore.py --source clean --path hdfs:///taxi/clean/
"""
import time
from pyspark.sql import functions as F
from common import base_args, create_spark, load_trips, save_csv

args = base_args("Explore taxi trips with Spark").parse_args()
spark = create_spark("taxi-01-explore", hive=(args.source == "hive"))

df = load_trips(spark, args).cache()   # cache: هنستخدمه كذا مرة فنخليه في الـ memory

print("\n=== Schema ===")
df.printSchema()

t0 = time.time()
n = df.count()
print(f"\n=== عدد الرحلات: {n:,}  (count took {time.time() - t0:.1f}s, partitions={df.rdd.getNumPartitions()})")

print("\n=== أول 5 صفوف ===")
df.show(5, truncate=False)

print("\n=== إحصائيات وصفية ===")
df.select("trip_distance", "trip_duration_min", "fare_amount",
          "tip_amount", "tip_pct", "passenger_count").summary(
    "count", "mean", "stddev", "min", "25%", "50%", "75%", "max").show()

print("\n=== القيم الناقصة (nulls) لكل عمود ===")
df.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]).show(vertical=True)

# ---- aggregations بسيطة (هتتحفظ CSV للرسومات) ----
by_month = (df.groupBy("year", "month")
            .agg(F.count("*").alias("trips"),
                 F.round(F.sum("total_amount"), 2).alias("revenue"))
            .orderBy("year", "month"))
by_hour = (df.groupBy("pickup_hour")
           .agg(F.count("*").alias("trips"),
                F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
                F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"))
           .orderBy("pickup_hour"))
by_dow = (df.groupBy("day_of_week")
          .agg(F.count("*").alias("trips"),
               F.round(F.avg("fare_amount"), 2).alias("avg_fare"))
          .orderBy("day_of_week"))
payment = df.groupBy("payment_type").count().orderBy("payment_type")

for name, d in [("trips_by_month", by_month), ("trips_by_hour", by_hour),
                ("trips_by_dow", by_dow), ("payment_types", payment)]:
    print(f"\n=== {name} ===")
    pdf = d.toPandas()        # النتيجة صغيرة (عشرات الصفوف) فينفع نجيبها للـ driver
    print(pdf.to_string(index=False))
    save_csv(pdf, args.out, f"{name}.csv")

# ---- نفس السؤال بـ Spark SQL (عشان نوضح إن Spark بيفهم SQL زي Hive) ----
df.createOrReplaceTempView("trips")
t0 = time.time()
spark.sql("""
    SELECT pickup_hour, COUNT(*) AS trips, ROUND(AVG(fare_amount), 2) AS avg_fare
    FROM trips GROUP BY pickup_hour ORDER BY trips DESC LIMIT 5
""").show()
print(f"[timing] Spark SQL top-5 hours took {time.time() - t0:.2f}s (قارنيه بنفس الـ query في Hive)")

spark.stop()
