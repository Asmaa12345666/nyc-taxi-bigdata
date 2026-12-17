# جزء Hive (منار)

الملفات دي بتتحط في فولدر `hive/` في الـ repo، على branch اسمه `manar-hive`.

| الملف | بيعمل إيه |
|------|-----------|
| 00_create_db.hql | قاعدة بيانات `taxi` |
| 01_dev_raw_one_month.hql | للتطوير: جدول على شهر خام + view بتعمل نفس تنظيف Pig |
| 02_clean_external.hql | جدول External `trips_clean` على ناتج Pig في `/taxi/clean` |
| 03_partitioned.hql | جدول `trips_part` مقسم بـ (year, month) بالـ dynamic partitioning |
| 04_zones.hql | جدول المناطق `zones` من taxi_zone_lookup.csv |
| 05_business_queries.hql | 10 أسئلة business، كل سؤال view + نتيجته |
| 06_partition_benchmark.hql | تجربة سرعة الجدول العادي ضد المقسم + EXPLAIN DEPENDENCY |
| 07_export_results.hql | تصدير النتايج CSV |
| collect_results.sh | يجمع الـ CSV في `hive/results/` بالـ headers |

ترتيب أعمدة الداتا النظيفة متفق عليه في `shared/clean_schema.md`.

كل الملفات اتجربت على Hive 3.1.3 (Hadoop 3.3.6) بداتا تجريبية بنفس شكل داتا أسماء، واشتغلت من غير أخطاء.

---

## الخطوة 1: GitHub (مرة واحدة)

الـ repo: https://github.com/Asmaa12345666/nyc-taxi-bigdata ، وأسماء بعتت دعوة لحساب hilmymanar. افتحي الإيميل أو https://github.com/notifications واعملي Accept.
بعدها على الـ VM:

```bash
git config --global user.name "Manar"
git config --global user.email "الإيميل بتاع GitHub"
git clone https://github.com/Asmaa12345666/nyc-taxi-bigdata.git
cd nyc-taxi-bigdata
git checkout -b manar-hive
mkdir -p hive
# انسخي ملفات الـ .hql والـ README وcollect_results.sh جوه hive/
git add hive/
git commit -m "Hive: DDL, partitioning, business queries"
git push -u origin manar-hive
```

GitHub بيطلب Personal Access Token مكان الباسورد في الـ push:
Settings ← Developer settings ← Personal access tokens ← Tokens (classic) ← Generate (علّمي على `repo`).

كل ما تخلصي خطوة شغالة: `git add hive/ && git commit -m "..." && git push`.
لما الجزء كله يخلص: من صفحة الـ repo اعملي Pull Request من `manar-hive` لـ `main`.

## الخطوة 2: داتا للتطوير (لحد ما أسماء تخلص التنظيف)

لو أسماء رفعت يناير الخام على HDFS خلاص، اتخطي الخطوة دي. لو لأ، استخدمي سكريبتات أسماء نفسها
(في الـ repo: `data_prep/` و `hdfs/`) لشهر واحد بس، عشان الـ CSV يطلع بنفس الـ 11 عمود:

```bash
pip install pandas pyarrow requests
python3 data_prep/download_convert.py 2024 1 1      # يناير بس
hdfs dfs -mkdir -p /taxi/raw/year=2024/month=01 /taxi/zones
hdfs dfs -put ~/taxi_data/raw/yellow_tripdata_2024-01.csv /taxi/raw/year=2024/month=01/
hdfs dfs -put ~/taxi_data/raw/taxi_zone_lookup.csv /taxi/zones/
hdfs dfs -ls -R /taxi
```

## الخطوة 3: التشغيل بالترتيب

من فولدر الـ repo (`hive -f` أو `beeline -u jdbc:hive2://localhost:10000 -f` حسب الـ VM):

**وقت التطوير (شهر خام):**
```bash
hive -f hive/00_create_db.hql
hive -f hive/01_dev_raw_one_month.hql
# في 03_partitioned.hql غيّري FROM trips_clean لـ FROM trips_clean_dev
hive -f hive/03_partitioned.hql
hive -f hive/04_zones.hql
hive -f hive/05_business_queries.hql
```

**لما أسماء تسلّم `/taxi/clean` (الـ 6 شهور):**
```bash
hive -f hive/02_clean_external.hql      # اتأكدي إن مفيش NULLs
# رجّعي FROM trips_clean في 03_partitioned.hql
hive -f hive/03_partitioned.hql         # SHOW PARTITIONS لازم يطلع 6 partitions
# عدد الرحلات المتوقع (من Pig عند أسماء): 1=2,694,780  2=2,693,432  3=3,004,566
#   4=2,955,701  5=3,157,680  6=2,971,495  والإجمالي 17,477,654
hive -f hive/05_business_queries.hql    # بيعرّف الـ 10 أسئلة (views) بس، سريع
hive -f hive/06_partition_benchmark.hql
hive -f hive/07_export_results.hql
bash hive/collect_results.sh            # النتايج في hive/results/*.csv
cat hive/results/q1_top_pickup_zones.csv   # وهكذا لكل سؤال، للسكرين شوت
```

الناتج 10 ملفات: q1_top_pickup_zones, q2_top_dropoff_zones, q3_trips_by_hour, q4_trips_by_day, q5_fare_by_time_of_day, q6_rush_hour, q7_airports, q8_monthly, q9_top_routes, q10_borough_weekend (كل واحد .csv بـ header).
ابعتي `hive/results/` لأمنية (أو اعمليها commit، الملفات صغيرة) عشان الرسومات.

## سكرين شوتس للتقرير

1. `SHOW PARTITIONS trips_part;`
2. `hdfs dfs -ls -R /user/hive/warehouse/taxi.db/trips_part` (الفولدرات year=/month=)
3. نتيجة كل سؤال (`cat hive/results/qN.csv`)، أهمهم Q1, Q3, Q7, Q8
4. الـ Time taken للجدولين في 06 + ناتج EXPLAIN DEPENDENCY
5. `DESCRIBE FORMATTED trips_part;`

## مشاكل متوقعة

- **كل القيم NULL في trips_clean:** ترتيب أعمدة Pig مش زي `shared/clean_schema.md`، أو الفاصل مش `,`.
- **passenger_count كله NULL في الخام:** الـ CSV متحولش بسكريبت أسماء (اللي بيحول 1.0 لـ 1).
- **Dynamic partition strict mode error:** الـ SET لازم تتنفذ في نفس الجلسة قبل الـ INSERT (موجودة في 03).
- **zones فيها 0 صفوف أو كله NULL:** لازم ملف CSV واحد بس في `/taxi/zones`.
