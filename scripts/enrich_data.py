import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

INPUT_DIR = os.path.join(PROJECT_DIR, "output", "joined_bookings")
OUTPUT_DIR = os.path.join(PROJECT_DIR, "output", "processed_bookings")


spark = (
    SparkSession.builder
    .appName("HotelDataEnrichment")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

df = spark.read.parquet(INPUT_DIR)

# 1. Общее количество ночей
df = df.withColumn(
    "total_nights",
    F.col("weekend_nights") + F.col("week_nights")
)

# 2. Дата бронирования
df = df.withColumn(
    "booking_date",
    F.make_date(
        F.col("year"),
        F.col("month"),
        F.col("date")
    )
)

# 3. Дата заезда
df = df.withColumn(
    "checkin_date",
    F.date_add(F.col("booking_date"), F.col("lead_time"))
)

# 4. Дата выезда
df = df.withColumn(
    "checkout_date",
    F.date_add(F.col("checkin_date"), F.col("total_nights"))
)

# 5. Общее количество гостей
df = df.withColumn(
    "total_guests",
    F.col("n_adults") + F.col("n_children")
)

# 6. Стоимость питания за одну ночь
df = df.withColumn(
    "meal_cost_per_night",
    F.col("n_adults") * F.col("price_per_adult")
    + F.col("n_children") * F.col("price_per_child")
)

# 7. Общая выручка
df = df.withColumn(
    "total_revenue",
    (
        F.col("avg_room_price")
        + F.col("meal_cost_per_night")
        + F.col("car_parking_space")
    ) * F.col("total_nights")
)

# 8. Признак отменённого бронирования
df = df.withColumn(
    "is_canceled",
    F.when(F.col("status") == "Canceled", 1).otherwise(0)
)

# 9. Признак подтверждённого бронирования
df = df.withColumn(
    "is_not_canceled",
    F.when(F.col("status") == "Not_Canceled", 1).otherwise(0)
)

# 10. Год и месяц бронирования
df = df.withColumn(
    "year_month",
    F.date_format(F.col("booking_date"), "yyyy-MM")
)

df.write.mode("overwrite").parquet(OUTPUT_DIR)

print("Обогащение данных завершено")
print("Количество строк:", df.count())
print("Количество столбцов:", len(df.columns))

df.select(
    "ID",
    "total_nights",
    "booking_date",
    "checkin_date",
    "checkout_date",
    "total_guests",
    "meal_cost_per_night",
    "total_revenue",
    "is_canceled",
    "is_not_canceled",
    "year_month"
).show(10, truncate=False)

spark.stop()

