from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import current_timestamp, input_file_name

spark = SparkSession.builder \
    .appName("ChicagoFoodInspections-Bronze") \
    .master("local[2]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

source_path = "/workspace/chicago-food-inspections/data/raw/food_inspections.csv"

target_path = "/workspace/chicago-food-inspections/data/delta/bronze/food_inspections"

# Explicit schema using Delta-compatible column names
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

print("\n========== BRONZE LAYER: CSV INGESTION ==========")

df = spark.read \
    .option("header", True) \
    .option("mode", "PERMISSIVE") \
    .schema(schema) \
    .csv(source_path)

source_count = df.count()
print("Source CSV Records:", source_count)

# Add ingestion metadata
bronze_df = df \
    .withColumn("_ingestion_timestamp", current_timestamp()) \
    .withColumn("_source_file", input_file_name())

print("\n========== WRITING BRONZE DELTA ==========")

bronze_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(target_path)

print("Bronze Delta write successful!")

print("\n========== BRONZE VALIDATION ==========")

result = spark.read.format("delta").load(target_path)

print("Bronze Record Count:", result.count())

print("\n========== BRONZE SCHEMA ==========")
result.printSchema()

print("\n========== BRONZE SAMPLE ==========")

result.select(
    "inspection_id",
    "dba_name",
    "facility_type",
    "inspection_date",
    "results",
    "_ingestion_timestamp"
).show(5, truncate=False)

print("\n========== BRONZE LAYER COMPLETED ==========")

spark.stop()