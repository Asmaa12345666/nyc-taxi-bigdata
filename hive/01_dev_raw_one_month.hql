-- 01_dev_raw_one_month.hql
-- للتطوير بس: لحد ما داتا أسماء النظيفة تجهز، نشتغل على شهر واحد خام.
-- الملف الخام: CSV فيه header، من سكريبت أسماء download_convert.py (11 عمود بس)، على HDFS في:
--   /taxi/raw/year=2024/month=01/
USE taxi;

DROP TABLE IF EXISTS trips_raw_dev;
CREATE EXTERNAL TABLE trips_raw_dev (
  vendorid              INT,
  tpep_pickup_datetime  STRING,
  tpep_dropoff_datetime STRING,
  passenger_count       INT,
  trip_distance         DOUBLE,
  pulocationid          INT,
  dolocationid          INT,
  payment_type          INT,
  fare_amount           DOUBLE,
  tip_amount            DOUBLE,
  total_amount          DOUBLE
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/taxi/raw/year=2024/month=01'
TBLPROPERTIES ("skip.header.line.count"="1");

SELECT * FROM trips_raw_dev LIMIT 5;
SELECT COUNT(*) FROM trips_raw_dev;

-- View بتعمل نفس تنظيف وخصائص Pig تقريبًا، وبنفس أسماء أعمدة trips_clean.
-- كدا كل الـ queries اللي بعد كدا تشتغل عليها من غير تعديل.
DROP VIEW IF EXISTS trips_clean_dev;
CREATE VIEW trips_clean_dev AS
SELECT
  vendor_id, pickup_datetime, dropoff_datetime, passenger_count, trip_distance,
  pu_location_id, do_location_id, payment_type, fare_amount, tip_amount, total_amount,
  trip_duration_min, pickup_hour, day_of_week,
  CASE WHEN day_of_week IN (6, 7) THEN 1 ELSE 0 END AS is_weekend,
  CASE WHEN day_of_week <= 5
        AND (pickup_hour BETWEEN 7 AND 9 OR pickup_hour BETWEEN 16 AND 19)
       THEN 1 ELSE 0 END AS is_rush_hour,
  tip_amount / fare_amount AS tip_pct,
  year, month
FROM (
  SELECT
    vendorid                                  AS vendor_id,
    tpep_pickup_datetime                      AS pickup_datetime,
    tpep_dropoff_datetime                     AS dropoff_datetime,
    passenger_count,
    trip_distance,
    pulocationid                              AS pu_location_id,
    dolocationid                              AS do_location_id,
    payment_type, fare_amount, tip_amount, total_amount,
    (unix_timestamp(tpep_dropoff_datetime) - unix_timestamp(tpep_pickup_datetime)) / 60.0
                                              AS trip_duration_min,
    hour(tpep_pickup_datetime)                AS pickup_hour,
    -- 1900-01-01 كان يوم اتنين، فده بيدي 1 = الاتنين ... 7 = الحد (بيشتغل على أي إصدار Hive)
    pmod(datediff(to_date(tpep_pickup_datetime), '1900-01-01'), 7) + 1
                                              AS day_of_week,
    year(tpep_pickup_datetime)                AS year,
    month(tpep_pickup_datetime)               AS month
  FROM trips_raw_dev
) t
WHERE fare_amount > 0
  AND trip_distance > 0 AND trip_distance < 100
  AND passenger_count BETWEEN 1 AND 6
  AND pu_location_id BETWEEN 1 AND 263
  AND do_location_id BETWEEN 1 AND 263
  AND trip_duration_min > 0 AND trip_duration_min < 180
  -- ملفات TLC فيها رحلات قليلة بتواريخ غلط (2002، 2009...) فبنشيلها
  AND year = 2024 AND month = 1;

SELECT COUNT(*) FROM trips_clean_dev;
SELECT * FROM trips_clean_dev LIMIT 5;
