from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count

spark = SparkSession.builder \
    .appName("Incremental-Duplicate-Check") \
    .master("local[2]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

path = "/workspace/chicago-food-inspections/data/delta/incremental/food_inspections"

df = spark.read.format("delta").load(path)

print("\n========== DUPLICATE KEY ANALYSIS ==========")

duplicates = (
    df.groupBy("record_key")
    .agg(count("*").alias("occurrences"))
    .filter(col("occurrences") > 1)
)

print("Duplicate Key Groups:", duplicates.count())

duplicates.show(20, truncate=False)

print("\n========== DUPLICATE RECORD DETAILS ==========")

details = df.join(
    duplicates.select("record_key"),
    on="record_key",
    how="inner"
)

details.select(
    "record_key",
    "inspection_id",
    "dba_name",
    "address",
    "inspection_date",
    "inspection_type",
    "results"
).show(20, truncate=False)

print("\n========== MISSING ID ANALYSIS ==========")

print(
    "Missing Inspection IDs:",
    df.filter(col("inspection_id").isNull()).count()
)

spark.stop()