from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, when, concat, sha2, to_json, struct,
    count, row_number, monotonically_increasing_id
)
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("ChicagoFoodInspections-Idempotency-Test")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

silver_path = "/workspace/chicago-food-inspections/data/delta/silver/food_inspections"
target_path = "/workspace/chicago-food-inspections/data/delta/incremental/food_inspections"

try:

    print("\n========== IDEMPOTENCY TEST ==========")

    df = spark.read.format("delta").load(silver_path)
    target = spark.read.format("delta").load(target_path)

    before_count = target.count()

    print(f"Records Before Rerun: {before_count:,}")

    hash_columns = [
        "dba_name", "license_number", "address",
        "inspection_date", "inspection_type",
        "results", "violations", "latitude", "longitude"
    ]

    empty_condition = col("inspection_id").isNull()

    for c in hash_columns:
        empty_condition = empty_condition & col(c).isNull()

    empty_window = Window.partitionBy(
        *hash_columns
    ).orderBy(
        monotonically_increasing_id()
    )

    df = df.withColumn(
        "_empty_row_number",
        when(empty_condition, row_number().over(empty_window))
    )

    df = df.withColumn(
        "record_key",
        when(
            col("inspection_id").isNotNull(),
            concat(lit("ID:"), col("inspection_id").cast("string"))
        ).when(
            empty_condition,
            concat(lit("EMPTY:"), col("_empty_row_number").cast("string"))
        ).otherwise(
            concat(
                lit("HASH:"),
                sha2(to_json(struct(*[
                    col(c) for c in hash_columns
                ])), 256)
            )
        )
    ).drop("_empty_row_number")

    batches = [
        ("BATCH 1 - INITIAL LOAD", "2014-01-01", "2018-12-31"),
        ("BATCH 2 - INCREMENTAL LOAD", "2019-01-01", "2022-12-31"),
        ("BATCH 3 - INCREMENTAL LOAD", "2023-01-01", "2026-12-31")
    ]

    for name, start_date, end_date in batches:

        print(f"\n{name}")

        batch_df = df.filter(
            col("inspection_date").between(start_date, end_date)
        )

        if start_date == "2014-01-01":
            batch_df = df.filter(
                col("inspection_date").between(start_date, end_date)
                | col("inspection_date").isNull()
            )

        print(f"Batch Records: {batch_df.count():,}")

        batch_df.createOrReplaceTempView("idempotency_source")

        spark.sql(f"""
            MERGE INTO delta.`{target_path}` AS target
            USING idempotency_source AS source
            ON target.record_key = source.record_key
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)

        current_count = (
            spark.read.format("delta")
            .load(target_path)
            .count()
        )

        print(f"Records After Batch: {current_count:,}")

    final_df = spark.read.format("delta").load(target_path)

    after_count = final_df.count()
    distinct_keys = final_df.select("record_key").distinct().count()

    print("\n========== FINAL VALIDATION ==========")
    print(f"Records Before Rerun: {before_count:,}")
    print(f"Records After Rerun: {after_count:,}")
    print(f"Distinct Keys: {distinct_keys:,}")
    print(f"Count Unchanged: {before_count == after_count}")
    print(f"No Duplicate Keys: {after_count == distinct_keys}")

    print("\nIDEMPOTENCY TEST COMPLETED")

finally:
    spark.stop()