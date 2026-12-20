import os
from pyspark.sql import SparkSession

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(PROJECT_DIR, "data")
OUTPUT_DIR = os.path.join(PROJECT_DIR, "output", "joined_bookings")

spark = (
    SparkSession.builder
    .appName("HotelDataPreparation")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

bookings = spark.read.option("header", True).option("inferSchema", True).csv(
    os.path.join(DATA_DIR, "bookings.csv")
)

clients = spark.read.option("header", True).option("inferSchema", True).csv(
    os.path.join(DATA_DIR, "clients.csv")
)

meal_plans = spark.read.option("header", True).option("inferSchema", True).csv(
    os.path.join(DATA_DIR, "meal_plans.csv")
)

room_types = spark.read.option("header", True).option("inferSchema", True).csv(
    os.path.join(DATA_DIR, "room_types.csv")
)

df = (
    bookings
    .join(clients, on="client_ID", how="left")
    .join(meal_plans, on="meal_plan_id", how="left")
    .join(room_types, on="room_type_id", how="left")
)

print("Количество строк после объединения:", df.count())
print("Количество столбцов:", len(df.columns))

df.printSchema()
df.show(5, truncate=False)

df.write.mode("overwrite").parquet(OUTPUT_DIR)
print(f"Объединённые данные сохранены: {OUTPUT_DIR}")
spark.stop()
