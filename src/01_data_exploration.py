from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType,
    LongType, DoubleType
)

# 1. Create Spark Session
spark = (
    SparkSession.builder
    .appName("ChicagoFoodInspections-DataExploration")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Define Explicit Schema
schema = StructType([
    StructField("Inspection ID", LongType(), True),
    StructField("DBA Name", StringType(), True),
    StructField("AKA Name", StringType(), True),
    StructField("License #", StringType(), True),
    StructField("Facility Type", StringType(), True),
    StructField("Risk", StringType(), True),
    StructField("Address", StringType(), True),
    StructField("City", StringType(), True),
    StructField("State", StringType(), True),
    StructField("Zip", StringType(), True),
    StructField("Inspection Date", StringType(), True),
    StructField("Inspection Type", StringType(), True),
    StructField("Results", StringType(), True),
    StructField("Violations", StringType(), True),
    StructField("Latitude", DoubleType(), True),
    StructField("Longitude", DoubleType(), True),
    StructField("Location", StringType(), True)
])

# 3. Load CSV
csv_path = (
    "/workspace/chicago-food-inspections/"
    "data/raw/food_inspections.csv"
)

df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("mode", "PERMISSIVE")
    .schema(schema)
    .load(csv_path)
)

# 4. Basic Exploration
print("\n========== DATASET INFORMATION ==========")

print("Total Rows:", df.count())
print("Total Columns:", len(df.columns))

print("\n========== SCHEMA ==========")
df.printSchema()

print("\n========== SAMPLE RECORDS ==========")
df.show(5, truncate=60)

print("\n========== DATASET STATISTICS ==========")
df.describe("Inspection ID", "Latitude", "Longitude").show()

# 5. Inspection Date Range
from pyspark.sql.functions import min, max

df.select(
    min("Inspection Date").alias("Earliest Inspection"),
    max("Inspection Date").alias("Latest Inspection")
).show()

print("\n========== DATA EXPLORATION COMPLETED ==========")

spark.stop()