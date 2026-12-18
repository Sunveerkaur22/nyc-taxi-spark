import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"

import glob
from functools import reduce
from pyspark.sql import SparkSession, functions as F


spark = (SparkSession.builder.appName("taxi-etl").master("local[*]")
         .config("spark.driver.memory", "4g")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Columns we keep and the type each should have
SCHEMA = {
    "vendorid": "int", "tpep_pickup_datetime": "timestamp",
    "tpep_dropoff_datetime": "timestamp", "passenger_count": "int",
    "trip_distance": "double", "ratecodeid": "int", "payment_type": "int",
    "pulocationid": "int", "dolocationid": "int", "fare_amount": "double",
    "tip_amount": "double", "tolls_amount": "double", "total_amount": "double",
}

def load_file(path):
    df = spark.read.parquet(path)
    df = df.toDF(*[c.lower() for c in df.columns])   # make column names lowercase
    return df.select(*[F.col(c).cast(t).alias(c) for c, t in SCHEMA.items()])

# STEP 1: read all monthly files and combine them
files = sorted(glob.glob("data/raw/yellow_tripdata_*.parquet"))
bronze = reduce(lambda a, b: a.unionByName(b), [load_file(f) for f in files])
bronze.write.mode("overwrite").parquet("data/bronze")
bronze = spark.read.parquet("data/bronze")
raw_count = bronze.count()
print("Rows before cleaning:", raw_count)

# STEP 2: clean bad data
clean = (bronze
    .dropna(subset=["tpep_pickup_datetime", "tpep_dropoff_datetime",
                    "pulocationid", "dolocationid", "fare_amount"])
    .filter(F.year("tpep_pickup_datetime") == 2023) 
    .filter(F.month("tpep_pickup_datetime").between(1, 3))
    .filter(F.col("tpep_dropoff_datetime") > F.col("tpep_pickup_datetime"))
    .filter(F.col("trip_distance").between(0.1, 100))
    .filter((F.col("fare_amount") > 0) & F.col("total_amount").between(1, 1000))
    .withColumn("passenger_count",
        F.when(F.col("passenger_count").isNull() | (F.col("passenger_count") == 0), 1)
         .otherwise(F.col("passenger_count")))
    .dropDuplicates())

# STEP 3: add new columns
minutes = (F.unix_timestamp("tpep_dropoff_datetime")
           - F.unix_timestamp("tpep_pickup_datetime")) / 60
enriched = (clean
    .withColumn("duration_min", minutes)
    .filter(F.col("duration_min").between(1, 300))
    .withColumn("speed_mph", F.col("trip_distance") / (F.col("duration_min") / 60))
    .filter(F.col("speed_mph") < 80)
    .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
    .withColumn("pickup_dow", F.dayofweek("tpep_pickup_datetime"))
    .withColumn("is_weekend", F.col("pickup_dow").isin(1, 7))
    .withColumn("pickup_month", F.date_format("tpep_pickup_datetime", "yyyy-MM"))
    .withColumn("tip_pct", F.col("tip_amount") / F.col("fare_amount") * 100))

# STEP 4: join with the zone names (second data source)
zones = (spark.read.option("header", True).option("inferSchema", True)
         .csv("data/raw/taxi_zone_lookup.csv"))
pu = zones.select(F.col("LocationID").alias("pulocationid"),
                  F.col("Borough").alias("pu_borough"), F.col("Zone").alias("pu_zone"))
do = zones.select(F.col("LocationID").alias("dolocationid"),
                  F.col("Borough").alias("do_borough"), F.col("Zone").alias("do_zone"))
final = (enriched.join(F.broadcast(pu), "pulocationid", "left")
                 .join(F.broadcast(do), "dolocationid", "left"))

# STEP 5: save as Parquet, split into folders by month
final.write.mode("overwrite").partitionBy("pickup_month").parquet("data/silver")

clean_count = spark.read.parquet("data/silver").count()
print("Rows after cleaning:", clean_count)
print(f"Removed: {(raw_count - clean_count) / raw_count:.2%}")