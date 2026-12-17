from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    trim,
    when,
    to_date,
    coalesce,
    concat_ws,
    lit,
    count,
    sum as spark_sum
)

# ============================================================
# 1. SPARK SESSION
# ============================================================

spark = SparkSession.builder \
    .appName("ChicagoFoodInspections-Silver") \
    .master("local[2]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.shuffle.partitions", "4") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    ) \
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    ) \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

bronze_path = (
    "/workspace/chicago-food-inspections/"
    "data/delta/bronze/food_inspections"
)

silver_path = (
    "/workspace/chicago-food-inspections/"
    "data/delta/silver/food_inspections"
)


def stage(message):
    print("\n" + "=" * 60, flush=True)
    print(message, flush=True)
    print("=" * 60, flush=True)


try:

    # ========================================================
    # 2. READ BRONZE
    # ========================================================

    stage("STEP 1 - READING BRONZE")

    bronze_df = spark.read.format("delta").load(bronze_path)

    source_count = bronze_df.count()

    print(f"Bronze Records: {source_count:,}", flush=True)

    # ========================================================
    # 3. CLEAN TEXT COLUMNS
    # ========================================================

    stage("STEP 2 - CLEANING TEXT COLUMNS")

    text_columns = [
        "dba_name",
        "aka_name",
        "license_number",
        "facility_type",
        "risk",
        "address",
        "city",
        "state",
        "zip",
        "inspection_type",
        "results",
        "violations"
    ]

    silver_df = bronze_df

    for column in text_columns:

        silver_df = silver_df.withColumn(
            column,
            when(
                trim(col(column)) == "",
                None
            ).otherwise(trim(col(column)))
        )

    print("Text cleaning completed.", flush=True)

    # ========================================================
    # 4. PARSE INSPECTION DATE
    # ========================================================

    stage("STEP 3 - PARSING INSPECTION DATE")

    silver_df = silver_df.withColumn(
        "inspection_date",
        coalesce(
            to_date(col("inspection_date"), "MM/dd/yyyy"),
            to_date(col("inspection_date"), "M/d/yyyy"),
            to_date(col("inspection_date"), "yyyy-MM-dd")
        )
    )

    print("Date parsing completed.", flush=True)

    # ========================================================
    # 5. DATA QUALITY FLAGS
    # ========================================================

    stage("STEP 4 - DATA QUALITY VALIDATION")

    silver_df = silver_df.withColumn(
        "missing_inspection_id",
        col("inspection_id").isNull()
    )

    silver_df = silver_df.withColumn(
        "invalid_inspection_date",
        col("inspection_date").isNull()
    )

    silver_df = silver_df.withColumn(
        "invalid_coordinates",
        col("latitude").isNull() |
        col("longitude").isNull() |
        (col("latitude") < 41.6) |
        (col("latitude") > 42.1) |
        (col("longitude") < -88.0) |
        (col("longitude") > -87.5)
    )

    print("Basic quality checks completed.", flush=True)

    # ========================================================
    # 6. DETECT DUPLICATES
    # ========================================================

    stage("STEP 5 - DETECTING DUPLICATES")

    duplicate_ids = (
        silver_df
        .filter(col("inspection_id").isNotNull())
        .groupBy("inspection_id")
        .agg(
            count("*").alias("id_count")
        )
        .filter(col("id_count") > 1)
        .select("inspection_id")
    )

    duplicate_ids = duplicate_ids.withColumn(
        "duplicate_inspection_id",
        lit(True)
    )

    silver_df = silver_df.join(
        duplicate_ids,
        on="inspection_id",
        how="left"
    )

    silver_df = silver_df.withColumn(
        "duplicate_inspection_id",
        coalesce(
            col("duplicate_inspection_id"),
            lit(False)
        )
    )

    print("Duplicate detection completed.", flush=True)

    # ========================================================
    # 7. BUILD QUALITY REPORT
    # ========================================================

    stage("STEP 6 - BUILDING QUALITY REPORT")

    silver_df = silver_df.withColumn(
        "quality_issues",
        concat_ws(
            ", ",
            when(
                col("missing_inspection_id"),
                lit("Missing Inspection ID")
            ),
            when(
                col("invalid_inspection_date"),
                lit("Invalid Inspection Date")
            ),
            when(
                col("invalid_coordinates"),
                lit("Invalid Coordinates")
            ),
            when(
                col("duplicate_inspection_id"),
                lit("Duplicate Inspection ID")
            )
        )
    )

    silver_df = silver_df.withColumn(
        "is_valid_record",
        col("quality_issues") == ""
    )

    print("Quality report prepared.", flush=True)

    # ========================================================
    # 8. PREPARE SILVER DATA
    # ========================================================

    stage("STEP 7 - PREPARING SILVER DATA")

    print("Silver DataFrame prepared.", flush=True)
    print(f"Expected Records: {source_count:,}", flush=True)

    # ========================================================
    # 9. WRITE SILVER DELTA
    # ========================================================

    stage("STEP 8 - WRITING SILVER DELTA")

    silver_df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(silver_path)

    print("Silver Delta write completed.", flush=True)

    # ========================================================
    # 10. VALIDATE SILVER
    # ========================================================

    stage("STEP 9 - VALIDATING SILVER TABLE")

    result = spark.read.format("delta").load(silver_path)

    total_records = result.count()

    print(f"Bronze Records: {source_count:,}", flush=True)
    print(f"Silver Records: {total_records:,}", flush=True)

    if total_records != source_count:
        raise Exception(
            "Silver validation failed: Record count mismatch!"
        )

    print("Record count validation: PASSED", flush=True)

    # ========================================================
    # 11. DATA QUALITY SUMMARY
    # ========================================================

    stage("STEP 10 - DATA QUALITY SUMMARY")

    quality_summary = result.agg(

        spark_sum(
            when(col("missing_inspection_id"), 1).otherwise(0)
        ).alias("Missing IDs"),

        spark_sum(
            when(col("invalid_inspection_date"), 1).otherwise(0)
        ).alias("Invalid Dates"),

        spark_sum(
            when(col("invalid_coordinates"), 1).otherwise(0)
        ).alias("Invalid Coordinates"),

        spark_sum(
            when(col("duplicate_inspection_id"), 1).otherwise(0)
        ).alias("Duplicate IDs"),

        spark_sum(
            when(col("is_valid_record"), 1).otherwise(0)
        ).alias("Valid Records")

    )

    quality_summary.show(truncate=False)

    # ========================================================
    # 12. CLEANED DATA SAMPLE
    # ========================================================

    stage("STEP 11 - CLEANED DATA SAMPLE")

    result.select(
        "inspection_id",
        "dba_name",
        "facility_type",
        "risk",
        "inspection_date",
        "results",
        "is_valid_record",
        "quality_issues"
    ).show(5, truncate=25)

    # ========================================================
    # 13. SILVER SCHEMA
    # ========================================================

    stage("STEP 12 - SILVER SCHEMA")

    for field in result.schema.fields:

        print(
            f"{field.name:<30} {field.dataType}",
            flush=True
        )

    # ========================================================
    # 14. COMPLETION
    # ========================================================

    stage("SILVER LAYER COMPLETED SUCCESSFULLY")

    print(f"Total Records: {total_records:,}", flush=True)
    print("Delta Validation: PASSED", flush=True)

finally:

    spark.stop()