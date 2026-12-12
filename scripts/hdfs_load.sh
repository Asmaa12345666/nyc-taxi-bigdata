#!/bin/bash
# Upload the raw CSVs to HDFS (run after start-dfs.sh && start-yarn.sh)
hdfs dfs -mkdir -p /taxi/zones
for M in 01 02 03 04 05 06; do
  hdfs dfs -mkdir -p /taxi/raw/year=2024/month=$M
  hdfs dfs -put -f ~/taxi_data/raw/yellow_tripdata_2024-$M.csv /taxi/raw/year=2024/month=$M/
done
hdfs dfs -put -f ~/taxi_data/raw/taxi_zone_lookup.csv /taxi/zones/
hdfs dfs -ls -R /taxi
hdfs dfs -du -h /taxi
