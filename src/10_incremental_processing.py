from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    when,
    concat,
    sha2,
    to_json,
    struct,
    count,
    row_number,
    monotonically_increasing_id
)
from pyspark.sql.window import Window
import os
import shutil

# ============================================================
# 1. SPARK SESSION
# ============================================================

spark = (
    SparkSession.builder
    .appName("ChicagoFoodInspections-Incremental")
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

silver_path = (
    "/workspace/chicago-food-inspections/"
    "data/delta/silver/food_inspections"
)

incremental_path = (
    "/workspace/chicago-food-inspections/"
    "data/delta/incremental/food_inspections"
)


def stage(message):
    print("\n" + "=" * 60, flush=True)
    print(message, flush=True)
    print("=" * 60, flush=True)


try:

    # ========================================================
    # 2. READ SILVER
    # ========================================================

    stage("STEP 1 - READING SILVER")

    df = spark.read.format("delta").load(silver_path)

    silver_count = df.count()

    print(f"Silver Records: {silver_count:,}", flush=True)

    # ========================================================
    # 3. GENERATE RECORD KEYS
    # ========================================================

    stage("STEP 2 - GENERATING RECORD KEYS")

    hash_columns = [
        "dba_name",
        "license_number",
        "address",
        "inspection_date",
        "inspection_type",
        "results",
        "violations",
        "latitude",
        "longitude"
    ]

    # Completely empty inspection records.
    empty_condition = col("inspection_id").isNull()

    for c in hash_columns:
        empty_condition = empty_condition & col(c).isNull()

    # Generate a separate key for every completely empty row.
    empty_window = Window.partitionBy(
        *hash_columns
    ).orderBy(
        monotonically_increasing_id()
    )

    df = df.withColumn(
        "_empty_row_number",
        when(
            empty_condition,
            row_number().over(empty_window)
        )
    )

    df = df.withColumn(
        "record_key",
        when(
            col("inspection_id").isNotNull(),
            concat(
                lit("ID:"),
                col("inspection_id").cast("string")
            )
        ).when(
            empty_condition,
            concat(
                lit("EMPTY:"),
                col("_empty_row_number").cast("string")
            )
        ).otherwise(
            concat(
                lit("HASH:"),
                sha2(
                    to_json(
                        struct(*[
                            col(c) for c in hash_columns
                        ])
                    ),
                    256
                )
            )
        )
    ).drop("_empty_row_number")

    print("Record keys generated.", flush=True)

    # ========================================================
    # 4. REBUILD INCREMENTAL TARGET
    # ========================================================

    stage("STEP 3 - REBUILDING INCREMENTAL TABLE")

    if os.path.exists(incremental_path):

        shutil.rmtree(incremental_path)

        print(
            "Previous incremental target removed.",
            flush=True
        )

    # ========================================================
    # 5. INITIALIZE EMPTY DELTA TABLE
    # ========================================================

    df.limit(0).write \
        .format("delta") \
        .mode("overwrite") \
        .save(incremental_path)

    print("Empty Delta target initialized.", flush=True)

    # ========================================================
    # 6. DEFINE THREE DATE BATCHES
    # ========================================================

    batches = [
        {
            "name": "BATCH 1 - INITIAL LOAD",
            "start": "2014-01-01",
            "end": "2018-12-31"
        },
        {
            "name": "BATCH 2 - INCREMENTAL LOAD",
            "start": "2019-01-01",
            "end": "2022-12-31"
        },
        {
            "name": "BATCH 3 - INCREMENTAL LOAD",
            "start": "2023-01-01",
            "end": "2026-12-31"
        }
    ]

    # ========================================================
    # 7. PROCESS BATCHES USING DELTA MERGE
    # ========================================================

    for batch in batches:

        stage(batch["name"])

        start_date = batch["start"]
        end_date = batch["end"]

        batch_df = df.filter(
            col("inspection_date").between(
                start_date,
                end_date
            )
        )

        # Include null-date records only in the initial batch.
        if start_date == "2014-01-01":

            batch_df = df.filter(
                col("inspection_date").between(
                    start_date,
                    end_date
                )
                | col("inspection_date").isNull()
            )

        batch_count = batch_df.count()

        print(
            f"Batch Records: {batch_count:,}",
            flush=True
        )

        batch_df.createOrReplaceTempView("incoming_batch")

        spark.sql(f"""
            MERGE INTO delta.`{incremental_path}` AS target

            USING incoming_batch AS source

            ON target.record_key = source.record_key

            WHEN MATCHED THEN
                UPDATE SET *

            WHEN NOT MATCHED THEN
                INSERT *
        """)

        current_df = (
            spark.read
            .format("delta")
            .load(incremental_path)
        )

        current_count = current_df.count()

        print(
            f"Total Records After Batch: {current_count:,}",
            flush=True
        )

        print(
            "Delta MERGE completed.",
            flush=True
        )

    # ========================================================
    # 8. FINAL VALIDATION
    # ========================================================

    stage("STEP 8 - FINAL INCREMENTAL VALIDATION")

    final_df = (
        spark.read
        .format("delta")
        .load(incremental_path)
    )

    final_count = final_df.count()

    distinct_keys = (
        final_df
        .select("record_key")
        .distinct()
        .count()
    )

    duplicate_groups = (
        final_df
        .groupBy("record_key")
        .agg(
            count("*").alias("occurrences")
        )
        .filter(
            col("occurrences") > 1
        )
    )

    duplicate_group_count = duplicate_groups.count()

    print(
        f"Original Silver Records: {silver_count:,}",
        flush=True
    )

    print(
        f"Final Records: {final_count:,}",
        flush=True
    )

    print(
        f"Distinct Record Keys: {distinct_keys:,}",
        flush=True
    )

    print(
        f"Duplicate Key Groups: {duplicate_group_count:,}",
        flush=True
    )

    print(
        f"No Duplicate Keys: {final_count == distinct_keys}",
        flush=True
    )

    print(
        f"Record Count Preserved: {final_count == silver_count}",
        flush=True
    )

    # Show batch distribution.
    stage("BATCH DATE VALIDATION")

    final_df.groupBy(
        "inspection_date"
    ).agg(
        count("*").alias("records")
    ).orderBy(
        "inspection_date"
    ).show(10, truncate=False)

    stage("INCREMENTAL PROCESSING COMPLETED")

finally:

    spark.stop()