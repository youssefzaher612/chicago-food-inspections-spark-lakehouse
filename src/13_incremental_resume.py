from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, when, concat, sha2, to_json, struct, count
)

spark = (
    SparkSession.builder
    .appName("ChicagoFoodInspections-Incremental-Resume")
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

silver_path = "/workspace/chicago-food-inspections/data/delta/silver/food_inspections"
incremental_path = "/workspace/chicago-food-inspections/data/delta/incremental/food_inspections"


def stage(message):
    print("\n" + "=" * 60, flush=True)
    print(message, flush=True)
    print("=" * 60, flush=True)


try:
    stage("STEP 1 - READING EXISTING DATA")

    df = spark.read.format("delta").load(silver_path)

    target = spark.read.format("delta").load(incremental_path)

    print(f"Silver Records: {df.count():,}", flush=True)
    print(f"Existing Incremental Records: {target.count():,}", flush=True)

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

    df = df.withColumn(
        "record_key",
        when(
            col("inspection_id").isNotNull(),
            concat(lit("ID:"), col("inspection_id").cast("string"))
        ).otherwise(
            concat(
                lit("HASH:"),
                sha2(
                    to_json(struct(*[col(c) for c in hash_columns])),
                    256
                )
            )
        )
    )

    batches = [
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

    for batch in batches:
        stage(batch["name"])

        batch_df = df.filter(
            col("inspection_date").between(
                batch["start"], batch["end"]
            )
        )

        batch_count = batch_df.count()
        print(f"Batch Records: {batch_count:,}", flush=True)

        batch_df.createOrReplaceTempView("incoming_batch")

        spark.sql(f"""
            MERGE INTO delta.`{incremental_path}` AS target
            USING incoming_batch AS source
            ON target.record_key = source.record_key
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)

        current_count = (
            spark.read.format("delta")
            .load(incremental_path)
            .count()
        )

        print(f"Total Records After Batch: {current_count:,}", flush=True)
        print("Delta MERGE completed.", flush=True)

    stage("FINAL INCREMENTAL VALIDATION")

    final_df = spark.read.format("delta").load(incremental_path)

    final_count = final_df.count()
    distinct_keys = final_df.select("record_key").distinct().count()

    print(f"Final Records: {final_count:,}", flush=True)
    print(f"Distinct Record Keys: {distinct_keys:,}", flush=True)
    print(f"No Duplicate Keys: {final_count == distinct_keys}", flush=True)
    print(f"Record Count Preserved: {final_count == df.count()}", flush=True)

    stage("INCREMENTAL RESUME COMPLETED")

finally:
    spark.stop()