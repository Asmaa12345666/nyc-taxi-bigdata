-- 02_clean_external.hql
-- جدول External على ناتج Pig. External يعني لو عملنا DROP TABLE الداتا على HDFS متتمسحش.
-- ترتيب الأعمدة لازم يطابق STORE بتاع Pig (shared/clean_schema.md).
USE taxi;

DROP TABLE IF EXISTS trips_clean;
CREATE EXTERNAL TABLE trips_clean (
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
  tip_pct           DOUBLE,
  year              INT,
  month             INT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/taxi/clean';

-- تأكيد إن الأعمدة اتقرت صح (لو فيه NULL كتير يبقى الترتيب مش مطابق)
SELECT * FROM trips_clean LIMIT 5;
SELECT COUNT(*) AS total_rows,
       SUM(CASE WHEN fare_amount IS NULL THEN 1 ELSE 0 END) AS null_fares,
       SUM(CASE WHEN month IS NULL THEN 1 ELSE 0 END)       AS null_months
FROM trips_clean;
