-- 07_export_results.hql
-- تصدير نتايج كل سؤال CSV على الـ VM (زي مثال Lec 7) عشان أمنية ترسمها.
-- كل view بيطلع في فولدر فيه ملف اسمه 000000_0 (CSV من غير header).
-- بعد التشغيل: bash hive/collect_results.sh بيجمعهم في results/*.csv بالـ headers.
USE taxi;

INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_results/q1_top_pickup_zones'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' SELECT * FROM q1_top_pickup_zones;

INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_results/q2_top_dropoff_zones'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' SELECT * FROM q2_top_dropoff_zones;

INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_results/q3_trips_by_hour'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' SELECT * FROM q3_trips_by_hour;

INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_results/q4_trips_by_day'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' SELECT * FROM q4_trips_by_day;

INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_results/q5_fare_by_time_of_day'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' SELECT * FROM q5_fare_by_time_of_day;

INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_results/q6_rush_hour'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' SELECT * FROM q6_rush_hour;

INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_results/q7_airports'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' SELECT * FROM q7_airports;

INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_results/q8_monthly'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' SELECT * FROM q8_monthly;

INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_results/q9_top_routes'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' SELECT * FROM q9_top_routes;

INSERT OVERWRITE LOCAL DIRECTORY '/tmp/hive_results/q10_borough_weekend'
ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' SELECT * FROM q10_borough_weekend;
