# 4. Data Warehousing and Business Analysis with Hive

*Author: Manar*

## 4.1 Why Hive

After Pig cleaned the data, we needed a way to ask business questions about 17.5 million trips. Hive lets us write familiar SQL (HiveQL) while the data stays in HDFS. Hive turns each query into MapReduce jobs that run on YARN, so we get distributed processing without writing Java MapReduce code. Pig is a step-by-step data-flow language that suits cleaning (ETL). Hive is a declarative SQL layer that suits analysis and reporting. That is why the pipeline uses Pig first and Hive second.

Environment: Hive 3.1.3 on Hadoop 3.3.6 (pseudo-distributed), with an embedded Derby metastore. All HiveQL files are in the `hive/` folder of the GitHub repository.

## 4.2 Tables

| Table | Type | What it holds |
|-------|------|---------------|
| `trips_clean` | EXTERNAL, text (CSV) | Points at Pig's output in `/taxi/clean` (19 columns). Dropping the table does not delete the data. |
| `trips_part` | MANAGED, ORC, partitioned by `(year, month)` | The same trips, reorganised into one folder per month. |
| `zones_raw` | EXTERNAL, OpenCSVSerde | The TLC `taxi_zone_lookup.csv` file (quoted CSV with a header). |
| `zones` | MANAGED | Zone lookup with `location_id` cast to INT, used in JOINs. |
| `q1` … `q10` | VIEWS | One view per business question. |

**Validation.** `SELECT COUNT(*)` on `trips_clean` returned **17,477,654** rows, with **0** NULL fares and **0** NULL months. This matches Pig's output exactly, which shows the column order agreed between Pig and Hive was correct.

## 4.3 Partitioning

`trips_part` is partitioned by `year` and `month` and loaded with **dynamic partitioning**. Hive creates each partition automatically from the values in the data:

```sql
SET hive.exec.dynamic.partition = true;
SET hive.exec.dynamic.partition.mode = nonstrict;

INSERT OVERWRITE TABLE trips_part PARTITION (year, month)
SELECT ..., year, month FROM trips_clean
WHERE year = 2024 AND month BETWEEN 1 AND 6;
```

`SHOW PARTITIONS trips_part` lists 6 partitions, `year=2024/month=1` to `year=2024/month=6`. On HDFS each one is its own folder under `/user/hive/warehouse/taxi.db/trips_part/`. Trips per partition match Pig's monthly counts exactly:

| Month | Trips |
|-------|------:|
| January | 2,694,780 |
| February | 2,693,432 |
| March | 3,004,566 |
| April | 2,955,701 |
| May | 3,157,680 |
| June | 2,971,495 |
| **Total** | **17,477,654** |

**Why it matters.** When a query filters on `month = 3`, Hive reads only the `month=3` folder and skips the other five (*partition pruning*). `EXPLAIN DEPENDENCY` confirms this: the query on `trips_part` lists only the partition `year=2024/month=3` as input, while the same query on `trips_clean` has to scan the whole table.

We also stored `trips_part` as **ORC**, a compressed columnar format. A query reads only the columns it needs instead of whole CSV lines. On our VM, counting all trips in the CSV table took about **24 minutes**, while counting trips per month on the partitioned ORC table took about **2.5 minutes**.

**Benchmark** (`06_partition_benchmark.hql`): the same query, counting March trips and their average fare, on both tables:

| Table | Data read | Time taken |
|---|---|---:|
| `trips_clean` (CSV, not partitioned) | all 6 months, all columns | 761.7 s (≈ 12.7 min) |
| `trips_part` (ORC, partitioned) | March partition only, 2 columns | 113.4 s (≈ 1.9 min) |

The partitioned table answered **6.7 times faster** and returned the same result. The gain comes from two things together: partition pruning (reading 1 month instead of 6) and ORC (reading 2 columns instead of 19).

## 4.4 Business questions and results

All results cover January–June 2024 (17,477,654 trips).

### Q1–Q2. Where is demand highest?

| Rank | Top pickup zones | Trips | Top drop-off zones | Trips |
|---:|---|---:|---|---:|
| 1 | Upper East Side South | 870,621 | Upper East Side North | 831,348 |
| 2 | Midtown Center | 866,374 | Upper East Side South | 782,912 |
| 3 | JFK Airport | 822,019 | Midtown Center | 678,903 |
| 4 | Upper East Side North | 789,245 | Times Sq/Theatre District | 559,560 |
| 5 | Midtown East | 646,332 | Murray Hill | 530,630 |
| 6 | Times Sq/Theatre District | 616,263 | Midtown East | 516,066 |
| 7 | Penn Station/Madison Sq West | 609,694 | Lincoln Square East | 515,730 |
| 8 | LaGuardia Airport | 604,167 | Upper West Side South | 514,101 |
| 9 | Lincoln Square East | 597,383 | Lenox Hill West | 479,076 |
| 10 | Midtown North | 528,690 | East Chelsea | 453,181 |

Demand is concentrated in Manhattan, especially the Upper East Side and Midtown. JFK (3rd) and LaGuardia (8th) are the only top pickup zones outside Manhattan.

### Q3–Q4. When is demand highest?

By hour of pickup:

| Hour | Trips | Avg fare ($) |
|---:|---:|---:|
| 00:00 | 460,273 | 19.20 |
| 01:00 | 302,223 | 17.03 |
| 02:00 | 198,420 | 15.85 |
| 03:00 | 129,202 | 16.92 |
| 04:00 | 80,690 | 22.94 |
| 05:00 | 95,492 | 27.34 |
| 06:00 | 226,385 | 22.63 |
| 07:00 | 465,090 | 18.92 |
| 08:00 | 650,472 | 17.99 |
| 09:00 | 749,925 | 18.13 |
| 10:00 | 820,650 | 18.48 |
| 11:00 | 889,908 | 18.59 |
| 12:00 | 966,839 | 18.90 |
| 13:00 | 999,780 | 19.66 |
| 14:00 | 1,073,545 | 20.32 |
| 15:00 | 1,100,724 | 20.24 |
| 16:00 | 1,115,768 | 20.21 |
| 17:00 | 1,206,324 | 18.74 |
| 18:00 | 1,256,145 | 17.56 |
| 19:00 | 1,102,928 | 17.75 |
| 20:00 | 992,615 | 17.96 |
| 21:00 | 1,006,073 | 18.10 |
| 22:00 | 910,151 | 18.77 |
| 23:00 | 678,032 | 19.94 |

Demand is lowest at **4 AM** (80,690 trips) and peaks at **6 PM** (1,256,145 trips), about 15 times more. Trips build up through the day and stay above one million per hour from 2 PM to 7 PM. The highest average fares are at **5 AM** ($27.34) and 4 AM ($22.94): few trips, but many of them are long airport runs for early flights.

By day of week:

| Day | Trips | Avg fare ($) |
|---|---:|---:|
| Monday | 2,157,956 | 19.71 |
| Tuesday | 2,494,917 | 18.84 |
| Wednesday | 2,659,555 | 18.74 |
| Thursday | **2,809,814** | 19.15 |
| Friday | 2,624,340 | 18.72 |
| Saturday | 2,591,394 | 17.70 |
| Sunday | 2,139,678 | 19.61 |

Thursday is the busiest day. Sunday and Monday are the quietest, but they have the highest average fares, which suggests fewer but longer trips.

### Q5. Fares by time of day

| Time of day | Trips | Avg fare ($) | Avg distance (mi) | Avg duration (min) |
|---|---:|---:|---:|---:|
| Night (0–5) | 1,266,300 | 18.78 | **3.72** | **13.2** |
| Morning (6–11) | 3,802,430 | 18.65 | 3.24 | 16.1 |
| Afternoon (12–16) | 5,256,656 | **19.89** | 3.34 | **18.3** |
| Evening (17–23) | **7,152,268** | 18.30 | 3.25 | 15.2 |

The evening has the most trips (41%). Night trips are the longest but the fastest because roads are empty. Afternoon trips have the highest average fare because traffic makes them take longest.

### Q6. Rush hour vs. normal hours

| Period | Trips | Avg fare ($) | Avg duration (min) | Avg speed (mph) |
|---|---:|---:|---:|---:|
| Rush hour (weekdays 7–9, 16–19) | 5,057,731 | 18.28 | 16.6 | **11.1** |
| Normal | 12,419,923 | 19.14 | 16.0 | **12.8** |

29% of trips happen in rush hour. Taxis move about **13% slower** then (11.1 vs. 12.8 mph), which is the effect of congestion.

### Q7. Airport trips

| Airport | Direction | Trips | Avg fare ($) | Avg distance (mi) | Avg tip % |
|---|---|---:|---:|---:|---:|
| JFK | From airport | 822,019 | 62.08 | 15.75 | 14.3 |
| JFK | To airport | 152,363 | 70.30 | 17.43 | 16.7 |
| LaGuardia | From airport | 604,167 | 42.50 | 9.51 | 21.4 |
| LaGuardia | To airport | 183,982 | 45.90 | 10.37 | 22.3 |
| Newark | From airport | 403 | 80.62 | 3.25 | 19.2 |
| Newark | To airport | 43,988 | 93.73 | 17.81 | 17.0 |

Airport trips cost 2–5 times the average fare. JFK and LaGuardia have far more pickups than drop-offs, because yellow taxis are the main way out of those airports, while travellers reach them in many ways. Newark is in New Jersey, outside the yellow-taxi pickup area, so almost every Newark trip goes *to* the airport. LaGuardia passengers tip the most (over 21%).

*Tip % is tip ÷ fare averaged over all trips; cash tips are not recorded, so the real tip rates are higher.*

### Q8. Month-by-month comparison

| Month | Trips | Revenue ($M) | Avg fare ($) |
|---|---:|---:|---:|
| January | 2,694,780 | 72.82 | 18.10 |
| February | 2,693,432 | 72.82 | 18.08 |
| March | 3,004,566 | 83.99 | 18.82 |
| April | 2,955,701 | 83.71 | 19.11 |
| May | **3,157,680** | **91.39** | **19.63** |
| June | 2,971,495 | 85.06 | 19.41 |
| **Total** | **17,477,654** | **489.79** | |

Demand grows from winter to spring: May had 17% more trips and 25% more revenue than January. Average fares also rose each month from February to May.

### Q9. Top routes

| Pickup zone | Drop-off zone | Trips | Avg fare ($) |
|---|---|---:|---:|
| Upper East Side South | Upper East Side North | 132,641 | 8.84 |
| Upper East Side North | Upper East Side South | 113,791 | 9.31 |
| Upper East Side North | Upper East Side North | 88,379 | 6.80 |
| Upper East Side South | Upper East Side South | 85,922 | 7.42 |
| Midtown Center | Upper East Side South | 63,258 | 10.09 |
| Upper East Side South | Midtown Center | 54,662 | 10.27 |
| Midtown Center | Upper East Side North | 53,101 | 14.10 |
| Lincoln Square East | Upper West Side South | 50,622 | 8.06 |
| Upper West Side South | Lincoln Square East | 50,438 | 7.80 |
| Upper East Side South | Midtown East | 48,944 | 9.49 |

The busiest routes are short trips inside or between neighbouring Manhattan zones, with fares under $15. The Upper East Side appears in 8 of the top 10.

### Q10. Boroughs: weekdays vs. weekends

| Borough | Weekday trips | Weekend trips | Avg fare ($) |
|---|---:|---:|---:|
| Manhattan | 11,433,644 | 4,270,035 | 15.37 |
| Queens | 1,181,788 | 424,734 | 52.20 |
| Brooklyn | 104,705 | 29,435 | 28.30 |
| Bronx | 26,007 | 6,655 | 34.51 |
| EWR (Newark) | 256 | 147 | 80.62 |
| Staten Island | 182 | 66 | 23.02 |

Manhattan accounts for about **90%** of all pickups. Queens trips are few but expensive (average $52.20) because they are mostly airport trips.

## 4.5 Exporting results

Each view was exported to CSV with `INSERT OVERWRITE LOCAL DIRECTORY ... ROW FORMAT DELIMITED FIELDS TERMINATED BY ','` (as in Lecture 7). A small script added header rows and saved them as `hive/results/q1 … q10.csv`, which were used for the charts in the Spark/visualisation section.

## 4.6 Challenges

- **Slow first query.** Counting the CSV table took 24 minutes on a laptop VM with 4 GB RAM and a hard disk. Storing the partitioned table as ORC cut later queries to a few minutes.
- **Column contract.** Hive reads CSV by position, so Pig's output order had to match the Hive table exactly. We agreed a 19-column schema before writing any code, and the zero NULL count confirmed it worked.
- **Zone file format.** The zone lookup file has quoted values and a header, so it needed `OpenCSVSerde` and `skip.header.line.count`, then a cast to INT for the JOIN.
