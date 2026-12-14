#!/usr/bin/env bash
# بيجمع ناتج 07_export_results.hql في results/qN.csv مع header لكل ملف.
# التشغيل من فولدر الـ repo:  bash hive/collect_results.sh
set -e
SRC=/tmp/hive_results
OUT="$(dirname "$0")/results"
mkdir -p "$OUT"
declare -A HEAD=(
  [q1_top_pickup_zones]="zone,borough,trips"
  [q2_top_dropoff_zones]="zone,borough,trips"
  [q3_trips_by_hour]="pickup_hour,trips,avg_fare"
  [q4_trips_by_day]="day_of_week,day_name,trips,avg_fare"
  [q5_fare_by_time_of_day]="time_of_day,trips,avg_fare,avg_distance,avg_duration_min"
  [q6_rush_hour]="period,trips,avg_fare,avg_duration_min,avg_speed_mph"
  [q7_airports]="airport,direction,trips,avg_fare,avg_distance,avg_tip_pct"
  [q8_monthly]="year,month,trips,revenue,avg_fare"
  [q9_top_routes]="pickup_zone,dropoff_zone,trips,avg_fare"
  [q10_borough_weekend]="borough,weekday_trips,weekend_trips,avg_fare"
)
for q in "${!HEAD[@]}"; do
  if [ -d "$SRC/$q" ]; then
    { echo "${HEAD[$q]}"; cat "$SRC/$q"/0*; } > "$OUT/$q.csv"
    echo "wrote $OUT/$q.csv"
  else
    echo "missing $SRC/$q (run 07_export_results.hql first)"
  fi
done
