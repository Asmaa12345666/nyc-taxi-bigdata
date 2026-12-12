import os, sys
import requests
import pyarrow.parquet as pq

BASE = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{y}-{m:02d}.parquet"
ZONES = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
OUT = os.path.expanduser("~/taxi_data")
COLS = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
        "passenger_count", "trip_distance", "PULocationID", "DOLocationID",
        "payment_type", "fare_amount", "tip_amount", "total_amount"]
INT_COLS = ["VendorID", "passenger_count", "PULocationID", "DOLocationID", "payment_type"]

def download(url, path):
    if os.path.exists(path):
        print("  already there:", path); return
    print("  downloading", url)
    with requests.get(url, stream=True, timeout=120) as r:
        r.raise_for_status()
        with open(path + ".part", "wb") as f:
            for chunk in r.iter_content(1 << 20):
                f.write(chunk)
    os.rename(path + ".part", path)

def parquet_to_csv(pq_path, csv_path):
    pf = pq.ParquetFile(pq_path); first = True; rows = 0
    with open(csv_path, "w", newline="") as out:
        for batch in pf.iter_batches(batch_size=500_000, columns=COLS):
            df = batch.to_pandas()
            for c in INT_COLS:
                df[c] = df[c].astype("Int64")
            df.to_csv(out, index=False, header=first, date_format="%Y-%m-%d %H:%M:%S")
            first = False; rows += len(df)
    print(f"  wrote {csv_path} ({rows:,} rows)")

year = int(sys.argv[1]) if len(sys.argv) > 1 else 2024
m1 = int(sys.argv[2]) if len(sys.argv) > 2 else 1
m2 = int(sys.argv[3]) if len(sys.argv) > 3 else 6
pq_dir = os.path.join(OUT, "parquet"); csv_dir = os.path.join(OUT, "raw")
os.makedirs(pq_dir, exist_ok=True); os.makedirs(csv_dir, exist_ok=True)
for m in range(m1, m2 + 1):
    print(f"== {year}-{m:02d}")
    p = os.path.join(pq_dir, f"yellow_tripdata_{year}-{m:02d}.parquet")
    c = os.path.join(csv_dir, f"yellow_tripdata_{year}-{m:02d}.csv")
    download(BASE.format(y=year, m=m), p)
    if not os.path.exists(c):
        parquet_to_csv(p, c)
download(ZONES, os.path.join(csv_dir, "taxi_zone_lookup.csv"))
print("Done. Files in", csv_dir)
