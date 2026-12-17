from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("InspectSilverSchema").getOrCreate()

path = "/workspace/chicago-food-inspections/data/delta/silver/food_inspections"
df = spark.read.format("delta").load(path)

print("\n========== SILVER SCHEMA ==========")
df.printSchema()

print("\n========== SILVER COLUMNS ==========")
print(df.columns)

print("\n========== SILVER ROW COUNT ==========")
print(df.count())

spark.stop()
