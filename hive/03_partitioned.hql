-- 03_partitioned.hql
-- جدول مقسم بالسنة والشهر. كل partition = فولدر لوحده على HDFS:
--   /user/hive/warehouse/taxi.db/trips_part/year=2024/month=1/
-- فـ query على شهر واحد بتقرا الفولدر ده بس (partition pruning).
-- ORC = تخزين عمودي ومضغوط: الـ query بتقرا الأعمدة اللي محتاجاها بس، فأسرع بكتير من CSV.
USE taxi;

DROP TABLE IF EXISTS trips_part;
CREATE TABLE trips_part (
  vendor_id         INT,
  pickup_datetime   STRING,
  dropoff_datetime  STRING,
  passenger_count   INT,
  trip_distance     DOUBLE,
  pu_location_id    INT,
  do_location_id    INT,
  payment_type      INT,
  fare_amount       DOUBLE,
  tip_amount        DOUBLE,
  total_amount      DOUBLE,
  trip_duration_min DOUBLE,
  pickup_hour       INT,
  day_of_week       INT,
  is_weekend        INT,
  is_rush_hour      INT,
  tip_pct           DOUBLE
)
PARTITIONED BY (year INT, month INT)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS ORC;

-- Dynamic partitioning: Hive يعمل الـ partitions لوحده من قيم year وmonth
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;
SET hive.exec.max.dynamic.partitions = 1000;
SET hive.exec.max.dynamic.partitions.pernode = 1000;

-- أعمدة الـ partition لازم تبقى آخر أعمدة في الـ SELECT وبنفس الترتيب
INSERT OVERWRITE TABLE trips_part PARTITION (year, month)
SELECT vendor_id, pickup_datetime, dropoff_datetime, passenger_count, trip_distance,
       pu_location_id, do_location_id, payment_type, fare_amount, tip_amount, total_amount,
       trip_duration_min, pickup_hour, day_of_week, is_weekend, is_rush_hour, tip_pct,
       year, month
FROM trips_clean            -- وقت التطوير على شهر خام: غيّريها لـ trips_clean_dev
WHERE year = 2024 AND month BETWEEN 1 AND 6;

SHOW PARTITIONS trips_part;

-- عدد الرحلات في كل partition
SELECT year, month, COUNT(*) AS trips
FROM trips_part
GROUP BY year, month
ORDER BY year, month;
