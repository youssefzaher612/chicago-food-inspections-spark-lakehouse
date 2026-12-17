from pyspark.sql import SparkSession
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import os

BASE = "/workspace/chicago-food-inspections"
GOLD = f"{BASE}/data/delta/gold"
OUT = f"{BASE}/screenshots"
os.makedirs(OUT, exist_ok=True)

spark = (
    SparkSession.builder
    .appName("ChicagoFoodInspections-Visualizations")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

def load_table(name):
    return spark.read.format("delta").load(f"{GOLD}/{name}").toPandas()

def save_chart(filename):
    plt.tight_layout()
    plt.savefig(f"{OUT}/{filename}", dpi=200, bbox_inches="tight")
    plt.close()
    print(f"Saved: {filename}", flush=True)

try:
    # 1. Inspection Results Distribution
    df = load_table("inspection_results").dropna(subset=["results"])
    df = df.sort_values("total_inspections", ascending=True)
    plt.figure(figsize=(10, 6))
    plt.barh(df["results"].astype(str), df["total_inspections"])
    plt.title("Chicago Food Inspections - Results Distribution")
    plt.xlabel("Number of Inspections")
    plt.ylabel("Inspection Result")
    save_chart("01_inspection_results.png")

    # 2. Failure Rate by Risk
    df = load_table("risk_analysis").dropna(subset=["risk"])
    df = df.sort_values("failure_rate_percent", ascending=True)
    plt.figure(figsize=(9, 5))
    plt.bar(df["risk"].astype(str), df["failure_rate_percent"])
    plt.title("Inspection Failure Rate by Risk Level")
    plt.xlabel("Risk Level")
    plt.ylabel("Failure Rate (%)")
    save_chart("02_failure_rate_by_risk.png")

    # 3. Monthly Inspections
    df = load_table("inspections_by_month")
    df["period"] = df["inspection_year"].astype(int).astype(str) + "-" + df["inspection_month"].astype(int).astype(str).str.zfill(2)
    df = df.sort_values(["inspection_year", "inspection_month"])
    plt.figure(figsize=(14, 6))
    plt.plot(df["period"], df["total_inspections"], marker=".", linewidth=1)
    plt.title("Monthly Food Inspections (2014-2026)")
    plt.xlabel("Year-Month")
    plt.ylabel("Number of Inspections")
    plt.xticks(range(0, len(df), 12), df["period"].iloc[::12], rotation=45)
    save_chart("03_monthly_inspections.png")

    # 4. Failed Inspections by Facility
    df = load_table("facility_analysis").dropna(subset=["facility_type"])
    df = df.sort_values("failed_inspections", ascending=True).tail(15)
    plt.figure(figsize=(11, 7))
    plt.barh(df["facility_type"].astype(str), df["failed_inspections"])
    plt.title("Top 15 Facility Types by Failed Inspections")
    plt.xlabel("Failed Inspections")
    plt.ylabel("Facility Type")
    save_chart("04_failures_by_facility.png")

    # 5. Top 10 Violations
    df = load_table("common_violations").sort_values("occurrences", ascending=False).head(10)
    df = df.sort_values("occurrences", ascending=True)
    plt.figure(figsize=(12, 7))
    plt.barh(df["violation"].astype(str), df["occurrences"])
    plt.title("Top 10 Most Common Food Inspection Violations")
    plt.xlabel("Number of Occurrences")
    plt.ylabel("Violation")
    save_chart("05_top_violations.png")

    print("\nALL 5 VISUALIZATIONS GENERATED SUCCESSFULLY", flush=True)

finally:
    spark.stop()
