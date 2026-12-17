from pyspark.sql import SparkSession
import shutil
import os

spark = SparkSession.builder \
    .appName("DeltaLake-Compatibility-Test") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

test_path = "/workspace/chicago-food-inspections/data/delta/_delta_test"

if os.path.exists(test_path):
    shutil.rmtree(test_path)

data = [
    (1, "Restaurant A", "Pass"),
    (2, "Restaurant B", "Fail"),
    (3, "Restaurant C", "Pass")
]

columns = ["Inspection_ID", "Restaurant", "Result"]

df = spark.createDataFrame(data, columns)

print("\n========== DELTA WRITE TEST ==========")

df.write.format("delta").mode("overwrite").save(test_path)

print("Delta write successful!")

print("\n========== DELTA READ TEST ==========")

delta_df = spark.read.format("delta").load(test_path)

delta_df.show()

print("Delta read successful!")
print("Record Count:", delta_df.count())

print("\n========== DELTA TEST COMPLETED ==========")

spark.stop()