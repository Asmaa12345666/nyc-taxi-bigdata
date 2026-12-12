%default INPUT  '/taxi/raw/year=2024/*/*.csv'
%default OUTPUT '/taxi/clean'
%default START  '2024-01-01 00:00:00'
%default END    '2024-07-01 00:00:00'

raw = LOAD '$INPUT' USING PigStorage(',') AS (
        vendor_id:int, pickup_str:chararray, dropoff_str:chararray,
        passenger_count:int, trip_distance:double,
        pu_location_id:int, do_location_id:int, payment_type:int,
        fare_amount:double, tip_amount:double, total_amount:double);

no_nulls = FILTER raw BY vendor_id IS NOT NULL
        AND pickup_str IS NOT NULL AND dropoff_str IS NOT NULL
        AND passenger_count IS NOT NULL AND trip_distance IS NOT NULL
        AND pu_location_id IS NOT NULL AND do_location_id IS NOT NULL
        AND fare_amount IS NOT NULL AND tip_amount IS NOT NULL AND total_amount IS NOT NULL
        AND pickup_str >= '$START' AND pickup_str < '$END';

with_dates = FOREACH no_nulls GENERATE *,
        ToDate(pickup_str,  'yyyy-MM-dd HH:mm:ss', 'UTC') AS pickup_dt,
        ToDate(dropoff_str, 'yyyy-MM-dd HH:mm:ss', 'UTC') AS dropoff_dt;

with_duration = FOREACH with_dates GENERATE *,
        (double)SecondsBetween(dropoff_dt, pickup_dt) / 60.0 AS trip_duration_min;

clean = FILTER with_duration BY
        passenger_count >= 1 AND passenger_count <= 6
    AND trip_distance > 0.0 AND trip_distance < 100.0
    AND trip_duration_min > 0.0 AND trip_duration_min < 180.0
    AND fare_amount > 0.0 AND fare_amount <= 500.0
    AND tip_amount >= 0.0 AND total_amount > 0.0
    AND pu_location_id >= 1 AND pu_location_id <= 263
    AND do_location_id >= 1 AND do_location_id <= 263
    AND (trip_distance / (trip_duration_min / 60.0)) <= 80.0;

feat = FOREACH clean GENERATE
        vendor_id, pickup_str, dropoff_str, passenger_count, trip_distance,
        pu_location_id, do_location_id, payment_type,
        fare_amount, tip_amount, total_amount, trip_duration_min,
        GetHour(pickup_dt) AS pickup_hour,
        (int)ToString(pickup_dt, 'e') AS day_of_week,
        GetYear(pickup_dt) AS year,
        GetMonth(pickup_dt) AS month;

final = FOREACH feat GENERATE
        vendor_id, pickup_str AS pickup_datetime, dropoff_str AS dropoff_datetime,
        passenger_count, trip_distance, pu_location_id, do_location_id, payment_type,
        fare_amount, tip_amount, total_amount,
        ROUND_TO(trip_duration_min, 2) AS trip_duration_min,
        pickup_hour, day_of_week,
        (day_of_week >= 6 ? 1 : 0) AS is_weekend,
        ((day_of_week <= 5 AND ((pickup_hour >= 7 AND pickup_hour <= 9)
            OR (pickup_hour >= 16 AND pickup_hour <= 19))) ? 1 : 0) AS is_rush_hour,
        ROUND_TO(tip_amount / fare_amount, 4) AS tip_pct,
        year, month;

rmf $OUTPUT
STORE final INTO '$OUTPUT' USING PigStorage(',');

by_month = GROUP final BY (year, month);
stats = FOREACH by_month GENERATE FLATTEN(group) AS (year, month), COUNT(final) AS trips;
rmf $OUTPUT-stats
STORE stats INTO '$OUTPUT-stats' USING PigStorage(',');
