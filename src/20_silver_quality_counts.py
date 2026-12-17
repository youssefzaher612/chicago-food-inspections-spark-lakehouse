from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("SilverQualityCounts").getOrCreate()

path = "/workspace/chicago-food-inspections/data/delta/silver/food_inspections"
df = spark.read.format("delta").load(path)

print("\n========== SILVER QUALITY SUMMARY ==========")
print("Total Records:", df.count())

for field in [
    "missing_inspection_id",
    "invalid_inspection_date",
    "invalid_coordinates",
    "duplicate_inspection_id"
]:
    print(f"{field}: {df.filter(col(field) == True).count()}")

print("\n========== VALIDATION STATUS ==========")
df.groupBy("is_valid_record").count().orderBy("is_valid_record").show()

print("\n========== QUALITY ISSUES ==========")
df.groupBy("quality_issues").count().orderBy(col("count").desc()).show(20, False)

spark.stop()
