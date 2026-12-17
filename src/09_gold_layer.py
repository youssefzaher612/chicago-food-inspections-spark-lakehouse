from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    year,
    month,
    count,
    sum as spark_sum,
    round as spark_round,
    explode,
    split,
    trim,
    regexp_replace,
    desc,
    when,
    lit
)

# ============================================================
# 1. SPARK SESSION
# ============================================================

spark = SparkSession.builder \
    .appName("ChicagoFoodInspections-Gold") \
    .master("local[2]") \
    .config("spark.driver.memory", "2g") \
    .config("spark.sql.shuffle.partitions", "4") \
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

silver_path = (
    "/workspace/chicago-food-inspections/"
    "data/delta/silver/food_inspections"
)

gold_base = (
    "/workspace/chicago-food-inspections/"
    "data/delta/gold"
)


def stage(message):
    print("\n" + "=" * 65, flush=True)
    print(message, flush=True)
    print("=" * 65, flush=True)


def save_gold(df, table_name):
    path = f"{gold_base}/{table_name}"

    df.write \
        .format("delta") \
        .mode("overwrite") \
        .save(path)

    print(f"{table_name}: Saved successfully.", flush=True)


try:

    # ========================================================
    # 2. READ SILVER
    # ========================================================

    stage("STEP 1 - READING SILVER")

    silver_df = spark.read.format("delta").load(silver_path)

    total_records = silver_df.count()

    print(f"Silver Records: {total_records:,}", flush=True)

    # ========================================================
    # 3. INSPECTION KPIs
    # ========================================================

    stage("STEP 2 - GENERATING MAIN KPIs")

    kpis = silver_df.agg(

        count("*").alias("total_inspections"),

        spark_sum(
            when(col("results") == "Pass", 1).otherwise(0)
        ).alias("pass_inspections"),

        spark_sum(
            when(col("results") == "Fail", 1).otherwise(0)
        ).alias("fail_inspections"),

        spark_sum(
            when(
                col("results") == "Pass w/ Conditions", 1
            ).otherwise(0)
        ).alias("conditional_pass_inspections"),

        spark_sum(
            when(
                col("is_valid_record") == True, 1
            ).otherwise(0)
        ).alias("valid_records"),

        spark_sum(
            when(
                col("is_valid_record") == False, 1
            ).otherwise(0)
        ).alias("invalid_records")

    )

    save_gold(kpis, "inspection_kpis")

    kpis.show(truncate=False)

    # ========================================================
    # 4. INSPECTIONS BY YEAR AND MONTH
    # ========================================================

    stage("STEP 3 - INSPECTIONS BY YEAR AND MONTH")

    monthly = (
        silver_df
        .filter(col("inspection_date").isNotNull())
        .groupBy(
            year("inspection_date").alias("inspection_year"),
            month("inspection_date").alias("inspection_month")
        )
        .agg(
            count("*").alias("total_inspections")
        )
        .orderBy("inspection_year", "inspection_month")
    )

    save_gold(monthly, "inspections_by_month")

    monthly.orderBy(
        desc("total_inspections")
    ).show(10, truncate=False)

    # ========================================================
    # 5. INSPECTION RESULTS DISTRIBUTION
    # ========================================================

    stage("STEP 4 - INSPECTION RESULTS DISTRIBUTION")

    results = (
        silver_df
        .groupBy("results")
        .agg(
            count("*").alias("total_inspections")
        )
        .orderBy(desc("total_inspections"))
    )

    save_gold(results, "inspection_results")

    results.show(20, truncate=False)

    # ========================================================
    # 6. RISK LEVEL ANALYSIS
    # ========================================================

    stage("STEP 5 - RISK LEVEL ANALYSIS")

    risk_analysis = (
        silver_df
        .groupBy("risk")
        .agg(
            count("*").alias("total_inspections"),

            spark_sum(
                when(col("results") == "Fail", 1).otherwise(0)
            ).alias("failed_inspections")
        )
        .withColumn(
            "failure_rate_percent",
            spark_round(
                col("failed_inspections") * 100 /
                col("total_inspections"),
                2
            )
        )
        .orderBy(desc("total_inspections"))
    )

    save_gold(risk_analysis, "risk_analysis")

    risk_analysis.show(20, truncate=False)

    # ========================================================
    # 7. FACILITY TYPE ANALYSIS
    # ========================================================

    stage("STEP 6 - FACILITY TYPE ANALYSIS")

    facility_analysis = (
        silver_df
        .groupBy("facility_type")
        .agg(
            count("*").alias("total_inspections"),

            spark_sum(
                when(col("results") == "Fail", 1).otherwise(0)
            ).alias("failed_inspections")
        )
        .orderBy(desc("total_inspections"))
    )

    save_gold(facility_analysis, "facility_analysis")

    facility_analysis.show(15, truncate=False)

    # ========================================================
    # 8. COMMON VIOLATIONS
    # ========================================================

    stage("STEP 7 - COMMON VIOLATIONS ANALYSIS")

    violations = (
        silver_df
        .filter(
            col("violations").isNotNull() &
            (trim(col("violations")) != "")
        )
        .select(
            explode(
                split(col("violations"), r"\s*\|\s*")
            ).alias("violation")
        )
        .withColumn(
            "violation",
            trim(
                regexp_replace(
                    col("violation"),
                    r"^\s*\d+\.\s*",
                    ""
                )
            )
        )
        .filter(
            (col("violation") != "") &
            col("violation").isNotNull()
        )
        .groupBy("violation")
        .agg(
            count("*").alias("occurrences")
        )
        .orderBy(desc("occurrences"))
    )

    save_gold(violations, "common_violations")

    violations.show(20, truncate=60)

    # ========================================================
    # 9. FINAL VALIDATION
    # ========================================================

    stage("STEP 8 - GOLD LAYER VALIDATION")

    gold_tables = [
        "inspection_kpis",
        "inspections_by_month",
        "inspection_results",
        "risk_analysis",
        "facility_analysis",
        "common_violations"
    ]

    for table_name in gold_tables:

        path = f"{gold_base}/{table_name}"

        check_df = spark.read.format("delta").load(path)

        print(
            f"{table_name:<30} Records: {check_df.count():,}",
            flush=True
        )

    stage("GOLD LAYER COMPLETED SUCCESSFULLY")

    print(f"Source Silver Records: {total_records:,}", flush=True)
    print("All Gold tables saved as Delta.", flush=True)

finally:
    spark.stop()