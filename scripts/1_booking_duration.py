import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

INPUT_DIR = os.path.join(PROJECT_DIR, "output", "processed_bookings")
OUTPUT_DIR = os.path.join(PROJECT_DIR, "output", "booking_duration")


spark = (
    SparkSession.builder
    .appName("BookingDurationAnalysis")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(INPUT_DIR)

confirmed = df.filter(F.col("status") == "Not_Canceled")

monthly_avg = (
    confirmed
    .groupBy("year", "month")
    .agg(
        F.avg("total_nights").alias("avg_duration")
    )
)

window = (
    Window
    .partitionBy("year")
    .orderBy("month")
    .rowsBetween(-2, 0)
)

monthly_avg = monthly_avg.withColumn(
    "rolling_avg_3_months",
    F.avg("avg_duration").over(window)
)

max_month = monthly_avg.orderBy(
    F.desc("avg_duration")
).limit(1)

min_month = monthly_avg.orderBy(
    F.asc("avg_duration")
).limit(1)

room_avg = (
    confirmed
    .groupBy("room_type")
    .agg(
        F.avg("total_nights").alias("avg_duration")
    )
    .orderBy(F.desc("avg_duration"))
)

max_month.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "max_month")
)

min_month.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "min_month")
)

monthly_avg.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "monthly_average")
)

room_avg.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "by_room_type_average")
)

spark.stop()

