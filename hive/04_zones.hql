-- 04_zones.hql
-- جدول المناطق من taxi_zone_lookup.csv (فيه header وكل القيم بين علامات تنصيص)
-- ارفعيه الأول:
--   hdfs dfs -mkdir -p /taxi/zones
--   hdfs dfs -put taxi_zone_lookup.csv /taxi/zones/
USE taxi;

-- OpenCSVSerde بيفهم علامات التنصيص، بس بيقرا كل الأعمدة STRING
DROP TABLE IF EXISTS zones_raw;
CREATE EXTERNAL TABLE zones_raw (
  location_id  STRING,
  borough      STRING,
  zone         STRING,
  service_zone STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES ("separatorChar" = ",", "quoteChar" = "\"")
STORED AS TEXTFILE
LOCATION '/taxi/zones'
TBLPROPERTIES ("skip.header.line.count"="1");

-- نسخة بأنواع صح عشان الـ JOIN
DROP TABLE IF EXISTS zones;
CREATE TABLE zones AS
SELECT CAST(location_id AS INT) AS location_id, borough, zone, service_zone
FROM zones_raw;

SELECT COUNT(*) FROM zones;            -- المفروض 265
SELECT * FROM zones WHERE location_id IN (1, 132, 138, 161);

-- تجربة الـ JOIN
SELECT z.zone, z.borough, t.fare_amount
FROM trips_part t
JOIN zones z ON t.pu_location_id = z.location_id
LIMIT 10;
