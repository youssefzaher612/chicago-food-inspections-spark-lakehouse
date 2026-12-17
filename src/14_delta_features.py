from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = (
    SparkSession.builder
    .appName("Chicago-Food-Inspections-Delta-Features")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

path = (
    "/workspace/chicago-food-inspections/"
    "data/delta/features/delta_features_demo"
)

def stage(message):
    print("\n" + "=" * 60, flush=True)
    print(message, flush=True)
    print("=" * 60, flush=True)


try:

    # STEP 1 - CREATE INITIAL DELTA TABLE

    stage("STEP 1 - INITIAL DELTA TABLE")

    import shutil
    import os

    if os.path.exists(path):
        shutil.rmtree(path)

    data = [
        (1, "Restaurant A", "Pass"),
        (2, "Restaurant B", "Fail"),
        (3, "Restaurant C", "Pass")
    ]

    columns = ["inspection_id", "restaurant", "result"]

    df = spark.createDataFrame(data, columns)

    df.write.format("delta").mode("overwrite").save(path)

    print("Initial Delta table created.")
    spark.read.format("delta").load(path).show()

    # STEP 2 - APPEND

    stage("STEP 2 - DELTA APPEND")

    append_data = [
        (4, "Restaurant D", "Fail")
    ]

    append_df = spark.createDataFrame(append_data, columns)

    append_df.write.format("delta").mode("append").save(path)

    print("APPEND completed.")
    print("Records after APPEND:",
          spark.read.format("delta").load(path).count())

    # STEP 3 - MERGE

    stage("STEP 3 - DELTA MERGE")

    merge_data = [
        (2, "Restaurant B", "Pass"),
        (5, "Restaurant E", "Fail")
    ]

    merge_df = spark.createDataFrame(merge_data, columns)

    merge_df.createOrReplaceTempView("merge_source")

    spark.sql(f"""
        MERGE INTO delta.`{path}` AS target
        USING merge_source AS source
        ON target.inspection_id = source.inspection_id

        WHEN MATCHED THEN
            UPDATE SET *

        WHEN NOT MATCHED THEN
            INSERT *
    """)

    print("MERGE completed.")
    spark.read.format("delta").load(path).orderBy(
        "inspection_id"
    ).show()

    # STEP 4 - TIME TRAVEL

    stage("STEP 4 - DELTA TIME TRAVEL")

    old_df = (
        spark.read.format("delta")
        .option("versionAsOf", 0)
        .load(path)
    )

    print("Records at Version 0:", old_df.count())
    old_df.show()

    # STEP 5 - SCHEMA EVOLUTION

    stage("STEP 5 - SCHEMA EVOLUTION")

    new_data = [
        (6, "Restaurant F", "Pass", "Online Dataset")
    ]

    new_columns = [
        "inspection_id",
        "restaurant",
        "result",
        "inspection_source"
    ]

    new_df = spark.createDataFrame(new_data, new_columns)

    new_df.write \
        .format("delta") \
        .option("mergeSchema", "true") \
        .mode("append") \
        .save(path)

    print("Schema evolution completed.")

    final_df = spark.read.format("delta").load(path)

    final_df.printSchema()
    final_df.orderBy("inspection_id").show(truncate=False)

    # STEP 6 - CONSTRAINT

    stage("STEP 6 - DELTA CONSTRAINT")

    spark.sql(f"""
        ALTER TABLE delta.`{path}`
        ADD CONSTRAINT valid_inspection_id
        CHECK (inspection_id > 0)
    """)

    print("CHECK constraint added successfully.")

    # STEP 7 - HISTORY

    stage("STEP 7 - DELTA HISTORY")

    history = spark.sql(
        f"DESCRIBE HISTORY delta.`{path}`"
    )

    history.select(
        "version",
        "operation",
        "timestamp"
    ).show(truncate=False)

    # FINAL VALIDATION

    stage("FINAL VALIDATION")

    print("Final Record Count:", final_df.count())

    print(
        "Distinct Inspection IDs:",
        final_df.select("inspection_id").distinct().count()
    )

    print("Delta Features Demo Completed Successfully.")

finally:
    spark.stop()