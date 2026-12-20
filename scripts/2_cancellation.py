import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

INPUT_DIR = os.path.join(PROJECT_DIR, "output", "processed_bookings")
OUTPUT_DIR = os.path.join(PROJECT_DIR, "output", "cancellation_analysis")

spark = (
    SparkSession.builder
    .appName("CancellationAnalysis")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(INPUT_DIR)

bookings_2025 = df.filter(F.col("year") == 2025)

monthly_cancellations = (
    bookings_2025
    .groupBy("month")
    .agg(
        F.count("*").alias("total_bookings"),
        F.sum("is_canceled").alias("canceled_bookings")
    )
    .withColumn(
        "cancellation_rate",
        F.round(
            F.col("canceled_bookings") / F.col("total_bookings") * 100,
            2
        )
    )
)

top_3 = (
    monthly_cancellations
    .orderBy(
        F.desc("cancellation_rate"),
        F.desc("canceled_bookings")
    )
    .limit(3)
)

top_3.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "top_3_months")
)
spark.stop()

