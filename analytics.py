import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"

from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("taxi-analytics").master("local[*]")
         .config("spark.driver.memory", "4g").getOrCreate())
spark.sparkContext.setLogLevel("WARN")
spark.read.parquet("data/silver").createOrReplaceTempView("trips")

queries = {
    "hourly_demand": """
        SELECT pickup_hour, is_weekend, COUNT(*) AS trips
        FROM trips GROUP BY pickup_hour, is_weekend ORDER BY pickup_hour""",
    "top_pickup_zones": """
        SELECT pu_zone, COUNT(*) AS trips, ROUND(SUM(total_amount), 0) AS revenue
        FROM trips WHERE pu_zone IS NOT NULL
        GROUP BY pu_zone ORDER BY revenue DESC LIMIT 15""",
    "borough_summary": """
        SELECT pu_borough, COUNT(*) AS trips, ROUND(AVG(fare_amount), 2) AS avg_fare
        FROM trips WHERE pu_borough IS NOT NULL
        GROUP BY pu_borough ORDER BY trips DESC""",
    "tip_by_payment": """
        SELECT CASE payment_type WHEN 1 THEN 'Credit card' ELSE 'Cash' END AS payment,
               ROUND(AVG(tip_pct), 2) AS avg_tip_pct
        FROM trips WHERE payment_type IN (1, 2) GROUP BY payment_type""",
    "monthly_trend": """
        SELECT pickup_month, COUNT(*) AS trips
        FROM trips GROUP BY pickup_month ORDER BY pickup_month""",
}

for name, sql in queries.items():
    df = spark.sql(sql)
    df.show(10, truncate=False)
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"data/gold/{name}")
print("Analytics finished")