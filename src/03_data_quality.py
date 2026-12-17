from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, count, when, trim, sum as spark_sum
)

spark = SparkSession.builder \
    .appName("ChicagoFoodInspections-DataQuality") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

file_path = "/workspace/chicago-food-inspections/data/raw/food_inspections.csv"

df = spark.read \
    .option("header", True) \
    .option("mode", "PERMISSIVE") \
    .csv(file_path)

total = df.count()

print("\n========== DATA QUALITY REPORT ==========")
print(f"Total Records: {total}")

# 1. Missing values
important_columns = [
    "Inspection ID",
    "DBA Name",
    "Facility Type",
    "Risk",
    "Inspection Date",
    "Inspection Type",
    "Results",
    "Latitude",
    "Longitude"
]

print("\n========== MISSING VALUES ==========")

missing_exprs = [
    spark_sum(
        when(
            col(c).isNull() | (trim(col(c)) == ""),
            1
        ).otherwise(0)
    ).alias(c)
    for c in important_columns
]

df.select(*missing_exprs).show(truncate=False)

# 2. Duplicate Inspection IDs
print("\n========== DUPLICATE INSPECTION IDS ==========")

valid_ids = df.filter(
    col("Inspection ID").isNotNull() &
    (trim(col("Inspection ID")) != "")
)

duplicate_ids = valid_ids.groupBy("Inspection ID") \
    .count() \
    .filter(col("count") > 1)

print(f"Duplicate ID Groups: {duplicate_ids.count()}")

# 3. Invalid coordinates
print("\n========== INVALID COORDINATES ==========")

coordinates = df.select(
    col("Latitude").cast("double").alias("lat"),
    col("Longitude").cast("double").alias("lon")
)

invalid_coordinates = coordinates.filter(
    col("lat").isNull() |
    col("lon").isNull() |
    (col("lat") < 41.6) |
    (col("lat") > 42.1) |
    (col("lon") < -88.0) |
    (col("lon") > -87.5)
)

print(f"Invalid Coordinate Records: {invalid_coordinates.count()}")

print("\n========== INVALID COORDINATE SAMPLES ==========")

invalid_coordinates.show(10, truncate=False)

print("\n========== DATA QUALITY CHECKS COMPLETED ==========")

spark.stop()