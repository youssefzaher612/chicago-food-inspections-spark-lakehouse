from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, count
from time import perf_counter
import shutil
import os

spark = (
    SparkSession.builder
    .appName("Chicago-Food-Inspections-Optimization")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.sql.adaptive.enabled", "true")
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

base = "/workspace/chicago-food-inspections/data"
silver_path = f"{base}/delta/silver/food_inspections"

unpartitioned_path = f"{base}/optimization/unpartitioned"
partitioned_path = f"{base}/optimization/partitioned"


def stage(message):
    print("\n" + "=" * 65, flush=True)
    print(message, flush=True)
    print("=" * 65, flush=True)


def measure_query(df, label):
    start = perf_counter()

    result = (
        df.filter(
            col("inspection_year").between(2019, 2022)
        )
        .groupBy("results")
        .agg(count("*").alias("total_inspections"))
    )

    result_count = result.count()
    elapsed = perf_counter() - start

    print(f"{label} Time: {elapsed:.3f} seconds", flush=True)
    print(f"{label} Result Groups: {result_count}", flush=True)

    return elapsed, result


try:

    # ========================================================
    # STEP 1 - READ SILVER
    # ========================================================

    stage("STEP 1 - READING SILVER DATA")

    df = spark.read.format("delta").load(silver_path)

    print(f"Silver Records: {df.count():,}", flush=True)

    benchmark_df = df.withColumn(
        "inspection_year",
        year(col("inspection_date"))
    )

    # ========================================================
    # STEP 2 - CREATE UNPARTITIONED PARQUET
    # ========================================================

    stage("STEP 2 - UNPARTITIONED PARQUET")

    if os.path.exists(unpartitioned_path):
        shutil.rmtree(unpartitioned_path)

    benchmark_df.write \
        .mode("overwrite") \
        .parquet(unpartitioned_path)

    print("Unpartitioned Parquet created.", flush=True)

    # ========================================================
    # STEP 3 - CREATE PARTITIONED PARQUET
    # ========================================================

    stage("STEP 3 - PARTITIONED PARQUET")

    if os.path.exists(partitioned_path):
        shutil.rmtree(partitioned_path)

    benchmark_df.write \
        .mode("overwrite") \
        .partitionBy("inspection_year") \
        .parquet(partitioned_path)

    print("Partitioned Parquet created.", flush=True)

    # ========================================================
    # STEP 4 - PARTITION PRUNING COMPARISON
    # ========================================================

    stage("STEP 4 - PARTITION PRUNING")

    unpartitioned_df = spark.read.parquet(unpartitioned_path)
    partitioned_df = spark.read.parquet(partitioned_path)

    baseline_time, baseline_result = measure_query(
        unpartitioned_df,
        "UNPARTITIONED"
    )

    optimized_time, optimized_result = measure_query(
        partitioned_df,
        "PARTITIONED"
    )

    print("\nPARTITIONED QUERY PLAN:", flush=True)

    (
        partitioned_df
        .filter(col("inspection_year").between(2019, 2022))
        .groupBy("results")
        .agg(count("*").alias("total_inspections"))
        .explain("formatted")
    )

    print("\nPARTITION PRUNING RESULTS", flush=True)
    print(f"Unpartitioned: {baseline_time:.3f} sec", flush=True)
    print(f"Partitioned: {optimized_time:.3f} sec", flush=True)

    if optimized_time > 0:
        print(
            f"Time Difference: {baseline_time - optimized_time:.3f} sec",
            flush=True
        )

    # ========================================================
    # STEP 5 - CACHING
    # ========================================================

    stage("STEP 5 - CACHING OPTIMIZATION")

    cache_df = spark.read.format("delta").load(silver_path)

    cache_df = cache_df.withColumn(
        "inspection_year",
        year(col("inspection_date"))
    )

    # First execution without cache.
    uncached_start = perf_counter()

    uncached_result = (
        cache_df
        .filter(col("inspection_year").between(2019, 2022))
        .groupBy("results")
        .agg(count("*").alias("total_inspections"))
    )

    uncached_count = uncached_result.count()
    uncached_time = perf_counter() - uncached_start

    print(
        f"Uncached Query Time: {uncached_time:.3f} seconds",
        flush=True
    )

    # Cache and materialize data.
    cache_df.cache()
    cache_df.count()

    cached_start = perf_counter()

    cached_result = (
        cache_df
        .filter(col("inspection_year").between(2019, 2022))
        .groupBy("results")
        .agg(count("*").alias("total_inspections"))
    )

    cached_count = cached_result.count()
    cached_time = perf_counter() - cached_start

    print(
        f"Cached Query Time: {cached_time:.3f} seconds",
        flush=True
    )

    print(f"Uncached Groups: {uncached_count}", flush=True)
    print(f"Cached Groups: {cached_count}", flush=True)

    print("\nCACHED QUERY PLAN:", flush=True)
    cached_result.explain("formatted")

    print("\nCACHING RESULTS", flush=True)
    print(f"Uncached: {uncached_time:.3f} sec", flush=True)
    print(f"Cached: {cached_time:.3f} sec", flush=True)

    # ========================================================
    # STEP 6 - FINAL SUMMARY
    # ========================================================

    stage("FINAL OPTIMIZATION SUMMARY")

    print(f"Partitioned Query: {optimized_time:.3f} sec", flush=True)
    print(f"Unpartitioned Query: {baseline_time:.3f} sec", flush=True)
    print(f"Cached Query: {cached_time:.3f} sec", flush=True)
    print(f"Uncached Query: {uncached_time:.3f} sec", flush=True)

    print(
        "Partition pruning and caching experiments completed.",
        flush=True
    )

finally:
    spark.catalog.clearCache()
    spark.stop()