
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INPUT_DIR = os.path.join(PROJECT_DIR, "output", "processed_bookings")
OUTPUT_DIR = os.path.join(PROJECT_DIR, "output", "occupancy_analysis")

START_DATE = "2022-01-01"
END_DATE = "2026-12-12"
HOTEL_CAPACITY = 300

spark = (
    SparkSession.builder
    .appName("OccupancyAnalysis")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(INPUT_DIR)

date_stats = df.agg(
    F.min("booking_date").alias("min_date"),
    F.max("booking_date").alias("max_date")
)

confirmed = df.filter(F.col("status") == "Not_Canceled")

bookings = confirmed.filter(
    (F.col("checkin_date") <= F.to_date(F.lit(END_DATE))) &
    (F.col("checkout_date") > F.to_date(F.lit(START_DATE)))
)

daily_bookings = (
    bookings
    .withColumn(
        "start_date",
        F.greatest(F.col("checkin_date"), F.to_date(F.lit(START_DATE)))
    )
    .withColumn(
        "end_date",
        F.least(
            F.date_sub(F.col("checkout_date"), 1),
            F.to_date(F.lit(END_DATE))
        )
    )
    .withColumn(
        "stay_date",
        F.explode(F.sequence(F.col("start_date"), F.col("end_date")))
    )
)

daily_guests = (
    daily_bookings
    .groupBy("stay_date")
    .agg(F.sum("total_guests").alias("guest_count"))
)

calendar = spark.range(1).select(
    F.explode(
        F.sequence(
            F.to_date(F.lit(START_DATE)),
            F.to_date(F.lit(END_DATE))
        )
    ).alias("stay_date")
)

daily_occupancy = (
    calendar
    .join(daily_guests, on="stay_date", how="left")
    .fillna({"guest_count": 0})
    .withColumn(
        "occupancy_percent",
        F.round(F.col("guest_count") / HOTEL_CAPACITY * 100, 2)
    )
    .orderBy("stay_date")
)

occupancy_stats = daily_occupancy.agg(
    F.avg("guest_count").alias("avg_guests"),
    F.avg("occupancy_percent").alias("avg_occupancy_percent"),
    F.max("guest_count").alias("max_guests"),
    F.min("guest_count").alias("min_guests"),
    F.sum(
        F.when(F.col("guest_count") == 0, 1).otherwise(0)
    ).alias("empty_days")
)

top_5_max = (
    daily_occupancy
    .orderBy(F.desc("occupancy_percent"), F.asc("stay_date"))
    .limit(5)
)

top_5_min = (
    daily_occupancy
    .filter(F.col("guest_count") > 0)
    .orderBy(F.asc("occupancy_percent"), F.asc("stay_date"))
    .limit(5)
)

daily_occupancy.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "daily_occupancy")
)

occupancy_stats.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "occupancy_stats")
)

top_5_max.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "top_5_max_occupancy")
)

top_5_min.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "top_5_min_occupancy")
)
date_stats.write.mode("overwrite").parquet(
    os.path.join(OUTPUT_DIR, "date_stats")
)
spark.stop()
