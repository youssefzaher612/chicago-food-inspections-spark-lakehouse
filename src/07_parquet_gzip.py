from pyspark.sql import SparkSession
from pyspark.sql.types import *
import time
import os

spark = SparkSession.builder \
    .appName("ChicagoFoodInspections-Gzip") \
    .master("local[2]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

source_path = "/workspace/chicago-food-inspections/data/raw/food_inspections.csv"
target_path = "/workspace/chicago-food-inspections/data/parquet/gzip"

schema = StructType([
    StructField("inspection_id", LongType(), True),
    StructField("dba_name", StringType(), True),
    StructField("aka_name", StringType(), True),
    StructField("license_number", StringType(), True),
    StructField("facility_type", StringType(), True),
    StructField("risk", StringType(), True),
    StructField("address", StringType(), True),
    StructField("city", StringType(), True),
    StructField("state", StringType(), True),
    StructField("zip", StringType(), True),
    StructField("inspection_date", StringType(), True),
    StructField("inspection_type", StringType(), True),
    StructField("results", StringType(), True),
    StructField("violations", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("location", StringType(), True)
])

print("\n" + "=" * 60)
print("       CHICAGO FOOD INSPECTIONS - GZIP PARQUET")
print("=" * 60)

start = time.time()

df = spark.read \
    .option("header", True) \
    .schema(schema) \
    .csv(source_path)

source_count = df.count()

df.write \
    .mode("overwrite") \
    .option("compression", "gzip") \
    .parquet(target_path)

write_time = time.time() - start

parquet_df = spark.read.parquet(target_path)
parquet_count = parquet_df.count()

total_size = 0

for root, dirs, files in os.walk(target_path):
    for file in files:
        if not file.startswith("."):
            total_size += os.path.getsize(os.path.join(root, file))

print("\n" + "-" * 60)
print("                 CONVERSION SUMMARY")
print("-" * 60)

print(f"{'CSV Records':<25}: {source_count:,}")
print(f"{'Parquet Records':<25}: {parquet_count:,}")
print(f"{'Write Time':<25}: {write_time:.2f} seconds")
print(f"{'Parquet Size':<25}: {total_size / (1024*1024):.2f} MB")
print(f"{'Compression':<25}: Gzip")
print(f"{'Data Validation':<25}: {'PASSED' if source_count == parquet_count else 'FAILED'}")

print("\n" + "-" * 60)
print("                 PARQUET SAMPLE")
print("-" * 60)

parquet_df.select(
    "inspection_id",
    "dba_name",
    "facility_type",
    "risk",
    "inspection_date",
    "results"
).show(5, truncate=25, vertical=False)

print("\n" + "=" * 60)
print("          GZIP CONVERSION COMPLETED")
print("=" * 60)

spark.stop()