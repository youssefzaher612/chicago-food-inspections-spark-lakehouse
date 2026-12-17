from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, coalesce, min, max, count, when

spark = SparkSession.builder \
    .appName("ChicagoFoodInspections-DateRange") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

file_path = "/workspace/chicago-food-inspections/data/raw/food_inspections.csv"

df = spark.read \
    .option("header", True) \
    .option("mode", "PERMISSIVE") \
    .csv(file_path)

df = df.withColumn(
    "Parsed_Date",
    coalesce(
        to_date(col("Inspection Date"), "MM/dd/yyyy"),
        to_date(col("Inspection Date"), "M/d/yyyy"),
        to_date(col("Inspection Date"), "yyyy-MM-dd")
    )
)

print("\n========== DATE RANGE ANALYSIS ==========")

df.select(
    min("Parsed_Date").alias("Earliest Inspection Date"),
    max("Parsed_Date").alias("Latest Inspection Date"),
    count("Parsed_Date").alias("Valid Dates"),
    count(when(col("Parsed_Date").isNull(), True)).alias("Invalid or Missing Dates")
).show(truncate=False)

print("\n========== SAMPLE DATE VALUES ==========")

df.select("Inspection Date", "Parsed_Date").show(10, truncate=False)

print("\n========== DATE RANGE ANALYSIS COMPLETED ==========")

spark.stop()