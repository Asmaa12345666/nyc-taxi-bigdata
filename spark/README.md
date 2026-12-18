# spark/ — تحليل Spark وموديل MLlib (أمنية)

| الملف | بيعمل إيه | النتايج (في output/) |
|---|---|---|
| `common.py` | الـ SparkSession + قراءة الداتا من أي مصدر بنفس الأعمدة (schema المتفق عليه مع Pig وHive) | — |
| `01_explore.py` | schema، عدد الرحلات، إحصائيات، nulls، رحلات حسب الشهر/الساعة/اليوم، مثال Spark SQL | `trips_by_*.csv`, `payment_types.csv` |
| `02_tip_analysis.py` | Correlation (Pearson + Spearman) بين المسافة ونسبة البقشيش لرحلات الكارت، والبقشيش حسب طول الرحلة والساعة واليوم | `correlation.csv`, `scatter_sample.csv`, `tip_*.csv` |
| `03_duration_model.py` | موديل يتوقع مدة الرحلة: Baseline vs Linear Regression vs Random Forest، بـ RMSE وMAE وR² | `model_metrics.csv`, `feature_importance.csv`, `rf_*.csv` |
| `04_charts.py` | كل الرسومات PNG: Spark من `output/`، وHive من `hive/results/` بـ `--hive` | `charts/*.png` |

مصادر الداتا (`--source`):
- `parquet`: ملف TLC خام (للتجربة دلوقتي على شهر واحد). السكريبت بيعمل نفس تنظيف وخصائص Pig بنفسه.
- `clean`: ناتج Pig على HDFS `/taxi/clean/` (ده اللي هنستخدمه في النتايج النهائية).
- `hive`: جدول Hive (`--table trips_part`).
- `rawcsv`: الـ CSV الخام على `/taxi/raw/`.

---

## الخطوات بالترتيب

### 1) GitHub (مرة واحدة)
1. اقبلي دعوة الـ repo: افتحي https://github.com/Asmaa12345666/nyc-taxi-bigdata/invitations وأنتِ داخلة بحساب `omnianasr49` واضغطي Accept.
2. اعملي Personal Access Token (GitHub مش بيقبل الباسورد في الـ push):
   GitHub ← Settings ← Developer settings ← Personal access tokens ← Tokens (classic) ← Generate new token، علّمي على `repo`، وانسخي التوكن واحفظيه.
3. على الـ VM:
   ```bash
   git config --global user.name  "Omnia"
   git config --global user.email "الإيميل بتاع حساب GitHub"
   git clone https://github.com/Asmaa12345666/nyc-taxi-bigdata.git
   cd nyc-taxi-bigdata
   git checkout -b omnia-spark
   mkdir -p spark docs/charts
   ```
   حطي الملفات دي كلها جوه `spark/`.

### 2) تسطيب Spark على الـ VM (الـ VM فيها Hadoop 3.3.6 وJava 8 من غير Spark)
**لو استلمتي الـ VM المصدّرة (OVF) من أسماء: Spark 3.5.10 متسطب عليها خلاص ومعاه الداتا النظيفة على HDFS، فاتخطي الخطوة دي واعملي بس `spark-submit --version` و `hdfs dfs -ls /taxi/clean` للتأكد.**

لو VM تانية: Spark 3.5 بيشتغل مع Java 8 وHadoop 3.3، فنسطّبه جنب Hadoop:
```bash
cd ~
wget https://archive.apache.org/dist/spark/spark-3.5.10/spark-3.5.10-bin-hadoop3.tgz   # ~400 MB
tar -xzf spark-3.5.10-bin-hadoop3.tgz
mv spark-3.5.10-bin-hadoop3 ~/spark

cat >> ~/.bashrc <<'B'
export SPARK_HOME=$HOME/spark
export PATH=$SPARK_HOME/bin:$PATH
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop   # عشان Spark يشوف HDFS وYARN
export PYSPARK_PYTHON=python3
B
source ~/.bashrc

spark-submit --version          # لازم يطلع version 3.5.10
python3 --version               # لازم 3.8 أو أحدث
pip3 install --user pandas numpy matplotlib
```
- لو `echo $HADOOP_HOME` طلع فاضي، اكتبي المسار بإيدك (مثلًا `/usr/local/hadoop/etc/hadoop`).
- لو python3 أقدم من 3.8 قوليلي.
- **لو الـ VM بتاعتك غير VM أسماء:** الداتا النظيفة على HDFS عندها. يا إما تشتغلي على الـ VM بتاعتها، يا إما هي تعمل `hdfs dfs -get /taxi/clean ~/clean` وتبعتلك الفولدر (1.6 GB)، وأنتِ ترفعيه: `hdfs dfs -mkdir -p /taxi && hdfs dfs -put ~/clean /taxi/clean`.

### 3) التجربة على شهر واحد خام (من النهارده، من غير ما تستني الداتا النظيفة)
```bash
mkdir -p ~/data && cd ~/data
wget https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
cd ~/nyc-taxi-bigdata/spark
D=file://$HOME/data/yellow_tripdata_2024-01.parquet

spark-submit 01_explore.py       --source parquet --path $D
spark-submit 02_tip_analysis.py  --source parquet --path $D
spark-submit --driver-memory 3g 03_duration_model.py --source parquet --path $D --sample 0.2
python3 04_charts.py
```
النتايج هتطلع في `output/` والرسومات في `charts/`. لو الـ VM بطيئة قللي `--sample` (مثلًا 0.05) أو `--trees 20`.

### 4) أول ما الداتا النظيفة تبقى على HDFS (من أسماء)
```bash
hdfs dfs -ls /taxi/clean/ | head        # اتأكدي إنها موجودة
spark-submit --master yarn 01_explore.py      --source clean --path hdfs:///taxi/clean/
spark-submit --master yarn 02_tip_analysis.py --source clean --path hdfs:///taxi/clean/
spark-submit --master yarn --driver-memory 2g --executor-memory 2g \
    03_duration_model.py --source clean --path hdfs:///taxi/clean/ --sample 0.1
# 17.5 مليون رحلة: --sample 0.1 = حوالي 1.7 مليون للموديل. لو الذاكرة مكفتش نزليها 0.05
python3 04_charts.py
```
أو من جدول Hive بتاع منار: `--source hive --table trips_part`.

لو `--master yarn` علّق أو طلع error في الذاكرة، شغّلي نفس الأمر بـ `--master local[*]` (لسه بيقرا من HDFS)، وخدي سكرين شوت YARN من أي تشغيلة نجحت.

**سكرين شوتس للتقرير** وهي شغالة:
- YARN ResourceManager: http://localhost:8088 (الـ application بتاع Spark وحالته)
- Spark UI: http://localhost:4040 (الـ jobs والـ stages)
- الـ terminal وفيه نتيجة الـ correlation وجدول مقارنة الموديلات.

### 5) رسومات نتايج Hive (من منار)
بعد ما منار تشغّل `bash hive/collect_results.sh` (بيطلع `hive/results/q1...q10.csv` بالـ headers)، كل الرسومات مرة واحدة:
```bash
cd ~/nyc-taxi-bigdata/spark
git pull origin main            # أو اطلبي من منار ملفات results
python3 04_charts.py --hive ../hive/results --charts charts
```
بيطلع 11 رسمة `h01...h10` (أكتر مناطق ركوب ونزول، الساعات، الأيام، الأجرة حسب وقت اليوم، rush hour، المطارات، الشهور، أكتر الطرق، الـ boroughs).
لأي CSV تاني: `python3 04_charts.py --bar file.csv --x col --y col --title "..."`.

### 6) الرفع على GitHub (بعد كل خطوة شغالة)
```bash
cd ~/nyc-taxi-bigdata
cp spark/charts/*.png docs/charts/
git add spark/*.py spark/README.md docs/charts/
git commit -m "Spark: tip correlation analysis"
git push -u origin omnia-spark        # Username = omnianasr49 ، Password = التوكن
```
متعمليش `git add .` عشان ملفات الداتا متترفعش. لما الجزء يخلص: على صفحة الـ repo هيظهر زرار **Compare & pull request** ← افتحي PR من `omnia-spark` على `main`.

---

## هتقولي إيه في التقرير والمناقشة
- **ليه Spark هنا:** بيشيل الداتا في الـ memory (`cache()`)، فالتحليل المتكرر وتدريب الموديل (اللي بيعدي على الداتا كذا مرة) أسرع بكتير من MapReduce. YARN هو اللي بيدّي Spark الـ containers (driver + executors) على الكلاستر.
- **ليه رحلات الكارت بس:** البقشيش الكاش مش بيتسجل في الداتا (بيبان صفر)، فلو دخلناه هيبوظ النسبة.
- **Pearson vs Spearman:** Pearson بيقيس علاقة خطية، Spearman بيقيس علاقة ترتيبية وأقل تأثر بالقيم الشاذة. قيمة قريبة من الصفر = مفيش علاقة تذكر.
- **RMSE:** متوسط حجم الخطأ بالدقايق (أقل = أحسن). **R²:** نسبة التباين في المدة اللي الموديل فسّرها (1 = مثالي، 0 = زي ما نقول المتوسط بس). الـ Baseline بيوضح إن الموديل فعلًا اتعلم حاجة.
- **ليه One-Hot للمناطق في Linear Regression:** رقم المنطقة اسم مش كمية، فمينفعش الموديل يعتبر منطقة 200 "أكبر" من 100. الـ Random Forest بيقسمها لوحده.
