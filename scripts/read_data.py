import os
from pyspark.sql import SparkSession

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(PROJECT_DIR, "data")

spark = (
    SparkSession.builder
    .appName("HotelDataCheck")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

files = [
    "bookings",
    "clients",
    "meal_plans",
    "room_types"
]

for file_name in files:
    print(f"\n{'=' * 50}")
    print(f"Таблица: {file_name}")
    print("=" * 50)

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(os.path.join(DATA_DIR, f"{file_name}.csv"))
    )

    df.printSchema()
    print(f"Количество строк: {df.count()}")
    df.show(5, truncate=False)

spark.stop()
