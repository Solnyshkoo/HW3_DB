import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INPUT_DIR = os.path.join(PROJECT_DIR, "output", "processed_bookings")
OUTPUT_DIR = os.path.join(PROJECT_DIR, "output", "revenue_analysis")

spark = (
    SparkSession.builder
    .appName("RevenueAnalysis")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(INPUT_DIR)

confirmed = df.filter(F.col("status") == "Not_Canceled")

revenue_pivot = (
    confirmed
    .groupBy("year")
    .pivot("month", list(range(1, 13)))
    .agg(F.avg("total_revenue"))
    .orderBy("year")
)

revenue_pivot.write.mode("overwrite").parquet(OUTPUT_DIR)

spark.stop()
