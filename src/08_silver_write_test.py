from pyspark.sql import SparkSession
import os

spark = SparkSession.builder \
    .appName("Chicago-Silver-Write-Test") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

bronze_path = "/workspace/chicago-food-inspections/data/delta/bronze/food_inspections"

test_path = "/workspace/chicago-food-inspections/data/delta/_silver_write_test"

print("\n========== SILVER WRITE TEST ==========", flush=True)

print("Reading Bronze...", flush=True)

df = spark.read.format("delta").load(bronze_path)

print("Bronze Count:", df.count(), flush=True)

print("Starting Delta Write...", flush=True)

df.write \
    .format("delta") \
    .mode("errorifexists") \
    .save(test_path)

print("Delta Write Successful!", flush=True)

result = spark.read.format("delta").load(test_path)

print("Written Records:", result.count(), flush=True)

print("SILVER WRITE TEST PASSED", flush=True)

spark.stop()