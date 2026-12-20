import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INPUT_DIR = os.path.join(PROJECT_DIR, "output", "processed_bookings")
OUTPUT_DIR = os.path.join(PROJECT_DIR, "output", "repeat_guest_analysis")

spark = (
    SparkSession.builder
    .appName("RepeatGuestAnalysis")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(INPUT_DIR)

repeated_guests = df.filter(F.col("repeated_guest") == 1)

total_stats = repeated_guests.agg(
    F.count("*").alias("total_bookings"),
    F.sum("total_revenue").alias("total_revenue"),
    F.avg("total_revenue").alias("avg_revenue"),
    F.expr("percentile_approx(total_revenue, 0.5)").alias("median_revenue")
)

total_revenue = repeated_guests.agg(
    F.sum("total_revenue").alias("all_revenue")
)

top_5 = (
    repeated_guests
    .select("ID", "client_ID", "total_revenue")
    .orderBy(F.desc("total_revenue"), F.asc("ID"))
    .limit(5)
)

top_5 = (
    top_5
    .crossJoin(total_revenue)
    .withColumn(
        "revenue_share_percent",
        F.round(F.col("total_revenue") / F.col("all_revenue") * 100, 2)
    )
    .drop("all_revenue")
)

top_5_stats = top_5.agg(
    F.avg("total_revenue").alias("top_5_avg_revenue"),
    F.expr("percentile_approx(total_revenue, 0.5)").alias("top_5_median_revenue")
)

total_stats.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "total_stats")
)

top_5.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "top_5_bookings")
)

top_5_stats.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "top_5_stats")
)

spark.stop()

