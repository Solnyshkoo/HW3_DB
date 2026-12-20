import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

INPUT_DIR = os.path.join(PROJECT_DIR, "output", "processed_bookings")
OUTPUT_DIR = os.path.join(PROJECT_DIR, "output", "lead_time_analysis")


spark = (
    SparkSession.builder
    .appName("LeadTimeAnalysis")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(INPUT_DIR)

confirmed = df.filter(F.col("status") == "Not_Canceled")

monthly_lead_time = (
    confirmed
    .groupBy("year", "month")
    .agg(
        F.avg("lead_time").alias("avg_lead_time")
    )
    .orderBy("year", "month")
)

segment_lead_time = (
    df
    .groupBy("market_segment")
    .agg(
        F.avg("lead_time").alias("avg_lead_time"),
        F.min("lead_time").alias("min_lead_time"),
        F.max("lead_time").alias("max_lead_time"),
        F.stddev("lead_time").alias("stddev_lead_time")
    )
    .orderBy("market_segment")
)

monthly_lead_time.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "monthly_lead_time")
)

segment_lead_time.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "segment_lead_time")
)

spark.stop()

