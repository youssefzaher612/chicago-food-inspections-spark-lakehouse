from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, lit

spark = (
    SparkSession.builder
    .appName("Inspect-Missing-Inspection-IDs")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

path = "/workspace/chicago-food-inspections/data/delta/silver/food_inspections"

df = spark.read.format("delta").load(path)

missing = df.filter(col("inspection_id").isNull())

print("\n========== MISSING ID RECORDS ==========")
print("Total Missing IDs:", missing.count())

print("\n========== ALL AVAILABLE COLUMNS ==========")
missing.show(10, truncate=False, vertical=True)

print("\n========== NON-NULL VALUES PER COLUMN ==========")

for column in df.columns:
    non_null = missing.filter(col(column).isNotNull()).count()
    if non_null > 0:
        print(f"{column}: {non_null}")

spark.stop()