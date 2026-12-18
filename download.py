import os
import urllib.request

BASE = "https://d37ci6vzurychx.cloudfront.net"
MONTHS = [1, 2, 3]   # start with 3 months. Change to range(1, 13) later for the full year.

os.makedirs("data/raw", exist_ok=True)

for m in MONTHS:
    name = f"yellow_tripdata_2023-{m:02d}.parquet"
    path = f"data/raw/{name}"
    if not os.path.exists(path):
        print("Downloading", name)
        urllib.request.urlretrieve(f"{BASE}/trip-data/{name}", path)

urllib.request.urlretrieve(f"{BASE}/misc/taxi_zone_lookup.csv",
                           "data/raw/taxi_zone_lookup.csv")
print("Download finished")