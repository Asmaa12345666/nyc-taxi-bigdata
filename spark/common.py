"""
common.py - حاجات مشتركة بين كل سكريبتات Spark (أمنية)

- create_spark(): بيعمل SparkSession (يشتغل local أو على YARN حسب spark-submit)
- load_trips(): بيقرا الداتا من أي مصدر من دول ويرجّع DataFrame بنفس الأعمدة دايمًا:
    clean   -> ناتج Pig على HDFS (/taxi/clean/) CSV من غير header (الـ schema المتفق عليه)
    hive    -> جدول Hive (trips_part أو trips_clean)
    parquet -> ملف Parquet خام من موقع TLC (للتجربة قبل ما الداتا النظيفة تجهز)
    rawcsv  -> CSV خام بـ header (اللي أسماء حولته ورفعته على /taxi/raw/)
  في حالة الخام (parquet/rawcsv) السكريبت بيعمل نفس تنظيف وخصائص Pig بنفسه.
"""
import argparse
import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, IntegerType,
                               DoubleType, StringType)

# نفس ترتيب /mnt/project-files/shared/clean_schema.md بالظبط (ناتج Pig)
CLEAN_SCHEMA = StructType([
    StructField("vendor_id", IntegerType()),
    StructField("pickup_datetime", StringType()),
    StructField("dropoff_datetime", StringType()),
    StructField("passenger_count", IntegerType()),
    StructField("trip_distance", DoubleType()),
    StructField("pu_location_id", IntegerType()),
    StructField("do_location_id", IntegerType()),
    StructField("payment_type", IntegerType()),
    StructField("fare_amount", DoubleType()),
    StructField("tip_amount", DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("trip_duration_min", DoubleType()),
    StructField("pickup_hour", IntegerType()),
    StructField("day_of_week", IntegerType()),   # 1 = الاتنين ... 7 = الحد
    StructField("is_weekend", IntegerType()),
    StructField("is_rush_hour", IntegerType()),
    StructField("tip_pct", DoubleType()),
    StructField("year", IntegerType()),
    StructField("month", IntegerType()),
])
COLUMNS = [f.name for f in CLEAN_SCHEMA.fields]

DAY_NAMES = {1: "Mon", 2: "Tue", 3: "Wed", 4: "Thu", 5: "Fri", 6: "Sat", 7: "Sun"}


def base_args(description):
    """الـ arguments اللي كل السكريبتات بتاخدها."""
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--source", choices=["clean", "hive", "parquet", "rawcsv"],
                   default="clean", help="منين نقرا الداتا (default: clean)")
    p.add_argument("--path", default="hdfs:///taxi/clean/",
                   help="مسار الداتا (للـ clean / parquet / rawcsv)")
    p.add_argument("--table", default="trips_part",
                   help="اسم جدول Hive لو --source hive")
    p.add_argument("--out", default="output",
                   help="فولدر محلي تتحفظ فيه النتايج CSV")
    return p


def create_spark(app_name, hive=False):
    builder = (SparkSession.builder.appName(app_name)
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "64"))
    if hive:
        builder = builder.enableHiveSupport()
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    print(f"[spark] version={spark.version} master={sc.master} app_id={sc.applicationId}")
    return spark


def _clean_and_features(df):
    """نفس شروط وخصائص Pig، للداتا الخام بس."""
    df = (df
          .withColumn("pickup_ts", F.to_timestamp("pickup_datetime"))
          .withColumn("dropoff_ts", F.to_timestamp("dropoff_datetime"))
          .withColumn("trip_duration_min",
                      (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0))
    df = df.filter(
        (F.col("fare_amount") > 0) & (F.col("fare_amount") <= 500) &
        (F.col("trip_distance") > 0) & (F.col("trip_distance") < 100) &
        F.col("passenger_count").between(1, 6) &
        F.col("pu_location_id").between(1, 263) &
        F.col("do_location_id").between(1, 263) &
        (F.col("trip_duration_min") > 0) & (F.col("trip_duration_min") < 180) &
        (F.col("trip_distance") / (F.col("trip_duration_min") / 60.0) <= 80)  # سرعة <= 80 ميل/ساعة
    )
    # Spark dayofweek: 1 = الحد ... 7 = السبت  ->  نحوله لـ 1 = الاتنين ... 7 = الحد زي Pig
    dow = ((F.dayofweek("pickup_ts") + 5) % 7) + 1
    hour = F.hour("pickup_ts")
    df = (df
          .withColumn("pickup_hour", hour)
          .withColumn("day_of_week", dow)
          .withColumn("is_weekend", F.when(dow >= 6, 1).otherwise(0))
          .withColumn("is_rush_hour",
                      F.when((dow <= 5) & (hour.between(7, 9) | hour.between(16, 19)), 1)
                      .otherwise(0))
          .withColumn("tip_pct", F.col("tip_amount") / F.col("fare_amount"))
          .withColumn("year", F.year("pickup_ts"))
          .withColumn("month", F.month("pickup_ts"))
          .withColumn("pickup_datetime", F.date_format("pickup_ts", "yyyy-MM-dd HH:mm:ss"))
          .withColumn("dropoff_datetime", F.date_format("dropoff_ts", "yyyy-MM-dd HH:mm:ss")))
    return df


RAW_RENAME = {  # أسماء أعمدة TLC الأصلية -> أسماءنا
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "PULocationID": "pu_location_id",
    "DOLocationID": "do_location_id",
}


def load_trips(spark, args):
    if args.source == "clean":
        df = spark.read.csv(args.path, schema=CLEAN_SCHEMA, header=False)
    elif args.source == "hive":
        df = spark.table(args.table).select(*COLUMNS)
    else:
        if args.source == "parquet":
            raw = spark.read.parquet(args.path)
        else:
            raw = spark.read.csv(args.path, header=True, inferSchema=True)
        for old, new in RAW_RENAME.items():
            if old in raw.columns:
                raw = raw.withColumnRenamed(old, new)
        raw = raw.select(
            F.col("vendor_id").cast("int"),
            F.col("pickup_datetime").cast("string"),
            F.col("dropoff_datetime").cast("string"),
            F.col("passenger_count").cast("int"),
            F.col("trip_distance").cast("double"),
            F.col("pu_location_id").cast("int"),
            F.col("do_location_id").cast("int"),
            F.col("payment_type").cast("int"),
            F.col("fare_amount").cast("double"),
            F.col("tip_amount").cast("double"),
            F.col("total_amount").cast("double"),
        )
        df = _clean_and_features(raw).select(*COLUMNS)
    return df


def save_csv(pdf, out_dir, name):
    """يحفظ pandas DataFrame صغير (نتيجة aggregation) كـ CSV محلي للرسومات."""
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, name)
    pdf.to_csv(path, index=False)
    print(f"[saved] {path}  ({len(pdf)} rows)")
    return path
