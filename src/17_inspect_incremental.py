from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count

spark = SparkSession.builder.appName("InspectIncrementalKeys").master("local[2]").config("spark.driver.memory","2g").config("spark.sql.extensions","io.delta.sql.DeltaSparkSessionExtension").config("spark.sql.catalog.spark_catalog","org.apache.spark.sql.delta.catalog.DeltaCatalog").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

path = "/workspace/chicago-food-inspections/data/delta/incremental/food_inspections"
df = spark.read.format("delta").load(path)

print("TOTAL:", df.count())
print("KEY PREFIXES:")
df.groupBy(when(col("record_key").startswith("ID:"), "ID").when(col("record_key").startswith("EMPTY:"), "EMPTY").when(col("record_key").startswith("HASH:"), "HASH").otherwise("OTHER").alias("prefix")).count().show()
print("NULL INSPECTION IDS:")
df.filter(col("inspection_id").isNull()).select("record_key").show(20, False)

spark.stop()
