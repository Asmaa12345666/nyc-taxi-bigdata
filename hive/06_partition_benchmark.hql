-- 06_partition_benchmark.hql
-- تجربة فايدة الـ partitioning: نفس الـ query على شهر واحد، مرة على الجدول العادي
-- (trips_clean، بيقرا كل الملفات) ومرة على الجدول المقسم (trips_part، بيقرا فولدر مارس بس).
-- ملحوظة للتقرير: trips_part كمان متخزن ORC، فالفرق في الوقت جاي من الاتنين (partitioning + ORC).
-- الدليل على الـ partitioning لوحده هو EXPLAIN DEPENDENCY تحت.
-- سجّلي "Time taken" اللي Hive بيطبعه بعد كل query، وشغّلي كل واحدة 3 مرات وخدي المتوسط.
USE taxi;

-- من غير السطر ده Hive 3 ممكن يجاوب COUNT(*) من الإحصائيات المتخزنة من غير ما يقرا الداتا،
-- فالتجربة متبقاش عادلة.
SET hive.compute.query.using.stats = false;

-- 1) الجدول العادي
SELECT COUNT(*) AS trips, ROUND(AVG(fare_amount), 2) AS avg_fare
FROM trips_clean
WHERE year = 2024 AND month = 3;

-- 2) الجدول المقسم
SELECT COUNT(*) AS trips, ROUND(AVG(fare_amount), 2) AS avg_fare
FROM trips_part
WHERE year = 2024 AND month = 3;

-- 3) الدليل: EXPLAIN DEPENDENCY بيوضح Hive هيقرا إيه
--    trips_clean: الجدول كله. trips_part: partition واحد بس (year=2024/month=3).
EXPLAIN DEPENDENCY
SELECT COUNT(*), AVG(fare_amount) FROM trips_clean WHERE year = 2024 AND month = 3;

EXPLAIN DEPENDENCY
SELECT COUNT(*), AVG(fare_amount) FROM trips_part WHERE year = 2024 AND month = 3;
