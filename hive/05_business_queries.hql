-- 05_business_queries.hql
-- كل سؤال business = VIEW + SELECT يعرض النتيجة (للسكرين شوت).
-- 07_export_results.hql بيصدّر نفس الـ views دي CSV لأمنية عشان الرسومات.
USE taxi;

-- Q1: أكتر 10 مناطق ركوب (peak demand zones)
DROP VIEW IF EXISTS q1_top_pickup_zones;
CREATE VIEW q1_top_pickup_zones AS
SELECT z.zone, z.borough, COUNT(*) AS trips
FROM trips_part t
JOIN zones z ON t.pu_location_id = z.location_id
GROUP BY z.zone, z.borough
ORDER BY trips DESC
LIMIT 10;
SELECT * FROM q1_top_pickup_zones;

-- Q2: أكتر 10 مناطق نزول
DROP VIEW IF EXISTS q2_top_dropoff_zones;
CREATE VIEW q2_top_dropoff_zones AS
SELECT z.zone, z.borough, COUNT(*) AS trips
FROM trips_part t
JOIN zones z ON t.do_location_id = z.location_id
GROUP BY z.zone, z.borough
ORDER BY trips DESC
LIMIT 10;
SELECT * FROM q2_top_dropoff_zones;

-- Q3: عدد الرحلات ومتوسط الأجرة حسب الساعة (إمتى الذروة)
DROP VIEW IF EXISTS q3_trips_by_hour;
CREATE VIEW q3_trips_by_hour AS
SELECT pickup_hour, COUNT(*) AS trips, ROUND(AVG(fare_amount), 2) AS avg_fare
FROM trips_part
GROUP BY pickup_hour
ORDER BY pickup_hour;
SELECT * FROM q3_trips_by_hour;

-- Q4: عدد الرحلات ومتوسط الأجرة حسب يوم الأسبوع (1 = الاتنين ... 7 = الحد)
DROP VIEW IF EXISTS q4_trips_by_day;
CREATE VIEW q4_trips_by_day AS
SELECT day_of_week,
       CASE day_of_week WHEN 1 THEN 'Mon' WHEN 2 THEN 'Tue' WHEN 3 THEN 'Wed'
                        WHEN 4 THEN 'Thu' WHEN 5 THEN 'Fri' WHEN 6 THEN 'Sat'
                        ELSE 'Sun' END AS day_name,
       COUNT(*) AS trips,
       ROUND(AVG(fare_amount), 2) AS avg_fare
FROM trips_part
GROUP BY day_of_week
ORDER BY day_of_week;
SELECT * FROM q4_trips_by_day;

-- Q5: متوسط الأجرة حسب وقت اليوم
--   Night 0–5، Morning 6–11، Afternoon 12–16، Evening 17–23
DROP VIEW IF EXISTS q5_fare_by_time_of_day;
CREATE VIEW q5_fare_by_time_of_day AS
SELECT time_of_day,
       COUNT(*) AS trips,
       ROUND(AVG(fare_amount), 2)       AS avg_fare,
       ROUND(AVG(trip_distance), 2)     AS avg_distance,
       ROUND(AVG(trip_duration_min), 1) AS avg_duration_min
FROM (
  SELECT fare_amount, trip_distance, trip_duration_min,
         CASE WHEN pickup_hour BETWEEN 0 AND 5   THEN '1_Night'
              WHEN pickup_hour BETWEEN 6 AND 11  THEN '2_Morning'
              WHEN pickup_hour BETWEEN 12 AND 16 THEN '3_Afternoon'
              ELSE '4_Evening' END AS time_of_day
  FROM trips_part
) t
GROUP BY time_of_day
ORDER BY time_of_day;
SELECT * FROM q5_fare_by_time_of_day;

-- Q6: rush hour ولا لأ: الأجرة والمدة والسرعة
DROP VIEW IF EXISTS q6_rush_hour;
CREATE VIEW q6_rush_hour AS
SELECT CASE WHEN is_rush_hour = 1 THEN 'Rush hour' ELSE 'Normal' END AS period,
       COUNT(*) AS trips,
       ROUND(AVG(fare_amount), 2)       AS avg_fare,
       ROUND(AVG(trip_duration_min), 1) AS avg_duration_min,
       ROUND(SUM(trip_distance) / (SUM(trip_duration_min) / 60.0), 1) AS avg_speed_mph
FROM trips_part
GROUP BY CASE WHEN is_rush_hour = 1 THEN 'Rush hour' ELSE 'Normal' END;
SELECT * FROM q6_rush_hour;

-- Q7: رحلات المطارات (Newark = 1، JFK = 132، LaGuardia = 138)
DROP VIEW IF EXISTS q7_airports;
CREATE VIEW q7_airports AS
SELECT airport, direction,
       COUNT(*) AS trips,
       ROUND(AVG(fare_amount), 2)   AS avg_fare,
       ROUND(AVG(trip_distance), 2) AS avg_distance,
       ROUND(AVG(tip_pct) * 100, 1) AS avg_tip_pct
FROM (
  SELECT fare_amount, trip_distance, tip_pct,
         CASE WHEN pu_location_id IN (1, 132, 138) THEN 'From airport' ELSE 'To airport' END AS direction,
         CASE WHEN pu_location_id = 132 OR (pu_location_id NOT IN (1, 138) AND do_location_id = 132) THEN 'JFK'
              WHEN pu_location_id = 138 OR (pu_location_id NOT IN (1, 132) AND do_location_id = 138) THEN 'LaGuardia'
              ELSE 'Newark' END AS airport
  FROM trips_part
  WHERE pu_location_id IN (1, 132, 138) OR do_location_id IN (1, 132, 138)
) t
GROUP BY airport, direction
ORDER BY airport, direction;
SELECT * FROM q7_airports;

-- Q8: مقارنة الشهور: عدد الرحلات والإيراد ومتوسط الأجرة
DROP VIEW IF EXISTS q8_monthly;
CREATE VIEW q8_monthly AS
SELECT year, month,
       COUNT(*) AS trips,
       ROUND(SUM(total_amount), 0) AS revenue,
       ROUND(AVG(fare_amount), 2)  AS avg_fare
FROM trips_part
GROUP BY year, month
ORDER BY year, month;
SELECT * FROM q8_monthly;

-- Q9: أكتر 10 أزواج (منطقة ركوب -> منطقة نزول)
DROP VIEW IF EXISTS q9_top_routes;
CREATE VIEW q9_top_routes AS
SELECT pz.zone AS pickup_zone, dz.zone AS dropoff_zone,
       COUNT(*) AS trips,
       ROUND(AVG(t.fare_amount), 2) AS avg_fare
FROM trips_part t
JOIN zones pz ON t.pu_location_id = pz.location_id
JOIN zones dz ON t.do_location_id = dz.location_id
GROUP BY pz.zone, dz.zone
ORDER BY trips DESC
LIMIT 10;
SELECT * FROM q9_top_routes;

-- Q10: الطلب حسب الحي (Borough) في أيام الأسبوع مقابل الويك إند
DROP VIEW IF EXISTS q10_borough_weekend;
CREATE VIEW q10_borough_weekend AS
SELECT z.borough,
       SUM(CASE WHEN t.is_weekend = 0 THEN 1 ELSE 0 END) AS weekday_trips,
       SUM(CASE WHEN t.is_weekend = 1 THEN 1 ELSE 0 END) AS weekend_trips,
       ROUND(AVG(t.fare_amount), 2) AS avg_fare
FROM trips_part t
JOIN zones z ON t.pu_location_id = z.location_id
GROUP BY z.borough
ORDER BY weekday_trips DESC;
SELECT * FROM q10_borough_weekend;
