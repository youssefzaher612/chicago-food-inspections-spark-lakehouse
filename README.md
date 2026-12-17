# Chicago Food Inspections Spark Lakehouse

A reproducible Apache Spark and Delta Lake project that transforms Chicago's food inspection records into quality checked Silver data and six Gold analytics tables. This repository contains the pipeline source, Docker Compose configuration, charts, selected terminal evidence, run logs, and final report. The source CSV and generated Parquet/Delta data remain local and are excluded from Git.

## Project results

- Source snapshot: 227,443 rows, 17 fields; inspection dates from 2014-09-30 through 2026-12-16; downloaded 2026-12-17.
- Silver: 216,937 records marked valid and 10,506 flagged by the implemented checks; all 227,443 rows are retained.
- Incremental date batches: 88,104 (2014–2018), 66,979 (2019–2022), and 72,360 (2023–2026).
- Snappy/Gzip and caching/partitioning experiments are documented in [Final_Report.pdf](Final_Report.pdf), with terminal captures in `screenshots/execution/`.
- The local source CSV is 239.31 MiB; captured Parquet outputs were 68.01 MiB (Snappy) and 39.39 MiB (Gzip). The scripts' elapsed timer covers CSV read/count plus output write, rather than an isolated write-only interval.

The report records a material evidence conflict: one incremental capture/log reports 227,439 distinct keys for 227,443 rows, while a later rerun capture reports unchanged row count and 227,443 distinct keys. The five fully blank source rows receive Spark-generated row numbers, which are not stable identifiers across independent evaluations. Treat the later idempotency result as observed for that run, not a production guarantee.

## Architecture

```text
Chicago source CSV (Raw)
        │ explicit 17-column schema
        ▼
Parquet (Snappy and Gzip comparison)
        ▼
Bronze Delta (source fields + ingestion metadata)
        ▼
Silver Delta (trimmed text, parsed date, quality flags, retained rows)
        ▼
Gold Delta (six KPI and analytical tables) ──► charts
```

Raw preserves the downloaded source. Parquet is a columnar conversion and compression experiment. Bronze is the appendable landing layer. Silver standardizes text, parses the inspection date, and adds missing-ID, invalid-date, invalid-coordinate, duplicate-ID, quality-issue, and validity fields. Gold aggregates Silver for reporting. The scripts are in `src/`; paths inside the containers use `/workspace/chicago-food-inspections`.

## Requirements and versions

- Docker Desktop with Docker Compose v2.
- The Compose network `docker-hadoop_default` must already exist. This project attaches to that external network so it can coexist with the Hadoop environment.
- The image pins Apache Spark 3.5.10, Scala 2.12, and Java 11: `apache/spark:3.5.10-scala2.12-java11-python3-r-ubuntu`.
- Delta Lake 3.3.2 is resolved by `spark-submit --packages`.
- Python is provided by the Spark image. Check the container runtime with `docker exec chicago-spark-master python3 --version`.
- Allow network access on first run so Spark can resolve the Delta package from Maven Central.

## Start the Spark containers

From the repository root in PowerShell:

```powershell
# Create the shared external network only if it does not already exist.
docker network inspect docker-hadoop_default *> $null
if ($LASTEXITCODE -ne 0) { docker network create docker-hadoop_default }

docker compose up -d
docker compose ps
docker exec chicago-spark-master /opt/spark/bin/spark-submit --version
docker exec chicago-spark-master python3 --version
```

Compose mounts the project at `/workspace/chicago-food-inspections` in both containers. Master UI: <http://localhost:8092>. Stop the services with `docker compose down`.

## Run the pipeline

1. Place the downloaded source file at `data/raw/food_inspections.csv` (do not commit it).
2. From the repository root, run this PowerShell helper to submit a script in the Spark container with Delta Lake available:

```powershell
function Submit-ChicagoSpark([string]$Script) {
  docker exec chicago-spark-master /opt/spark/bin/spark-submit `
    --packages io.delta:delta-spark_2.12:3.3.2 `
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
    "/workspace/chicago-food-inspections/src/$Script"
}
```

Run the core flow in order:

```powershell
Submit-ChicagoSpark '01_data_exploration.py'
Submit-ChicagoSpark '02_date_range.py'
Submit-ChicagoSpark '03_data_quality.py'
Submit-ChicagoSpark '06_csv_to_parquet.py'
Submit-ChicagoSpark '07_parquet_gzip.py'
Submit-ChicagoSpark '05_bronze_layer.py'
Submit-ChicagoSpark '08_silver_layer.py'
Submit-ChicagoSpark '20_silver_quality_counts.py'
Submit-ChicagoSpark '09_gold_layer.py'
Submit-ChicagoSpark '18_visualizations.py'
```

The remaining numbered scripts are focused experiments/inspection jobs: `04_delta_test.py` and `14_delta_features.py` exercise Delta features; `08_silver_write_test.py` is a write check; `10_incremental_processing.py` rebuilds and loads the three date batches; `11_check_duplicates.py`, `12_inspect_missing_ids.py`, `13_incremental_resume.py`, `16_idempotency_test.py`, and `17_inspect_incremental.py` inspect incremental behavior; `15_performance_optimization.py` runs benchmarks; and `19_inspect_silver.py` inspects Silver. Run `10_incremental_processing.py` before rerun/idempotency checks. Some scripts overwrite their demonstration tables or experiment outputs.

To preserve console evidence, pipe individual commands through `Tee-Object`, for example:

```powershell
Submit-ChicagoSpark '20_silver_quality_counts.py' 2>&1 | Tee-Object results/silver_quality_run.log
```

The scripts set the Delta extension and catalog in their SparkSession builders where Delta is used. These are the required settings:

```text
spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension
spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog
```

## Compression and optimization experiments

- `06_csv_to_parquet.py` writes Snappy Parquet; `07_parquet_gzip.py` writes Gzip Parquet. Both check that input and output row counts match and print elapsed time and output size. Their timer begins before source read/count, so it is not a write-only benchmark. The report records the captured single-run comparison; read speed was not measured. The scripts' “MB” size label is calculated with 1,024 × 1,024 bytes (MiB).
- `15_performance_optimization.py` compares a 2019–2022 aggregate over unpartitioned and year-partitioned Parquet, prints the formatted plan, then times an uncached and cached Silver query and prints the cached plan. The captured partitioned run was slightly slower; no runtime improvement is claimed. The cached run was faster in the captured single measurement.
- `14_delta_features.py` demonstrates APPEND, MERGE, version 0 Time Travel, schema evolution, a CHECK constraint, and `DESCRIBE HISTORY` on a small demonstration table.

## Gold tables

| Delta table | Grain and measures |
|---|---|
| `inspection_kpis` | One summary row: total, Pass, Fail, conditional Pass, valid and invalid record counts. |
| `inspections_by_month` | Year/month: inspection count; null dates excluded. |
| `inspection_results` | Result category: inspection count. |
| `risk_analysis` | Risk category: total, Fail count, failure rate percent. |
| `facility_analysis` | Facility type: total and Fail count. |
| `common_violations` | Parsed violation text: occurrence count after splitting and cleaning descriptions. |

## Expected files and folders

```text
config/                         configuration files (if used)
data/raw/                       source CSV (ignored by Git)
data/parquet/snappy/            generated Snappy Parquet (ignored)
data/parquet/gzip/              generated Gzip Parquet (ignored)
data/delta/bronze/              Bronze Delta (ignored)
data/delta/silver/              Silver Delta (ignored)
data/delta/gold/                six Gold Delta tables (ignored)
data/optimization/              benchmark Parquet (ignored)
src/                             numbered Spark scripts
results/                          retained execution logs
screenshots/                      five charts and selected terminal captures
Final_Report.docx
Final_Report.pdf
```

The source schema has 17 fields: `inspection_id` (long), `dba_name`, `aka_name`, `license_number`, `facility_type`, `risk`, `address`, `city`, `state`, `zip`, `inspection_date`, `inspection_type`, `results`, `violations`, and `location` (strings in the raw schema), plus `latitude` and `longitude` (double). Silver parses `inspection_date` to a date and adds quality metadata.

## Important limitations

- The dataset is a dated snapshot. Re-downloads may change its row count and date range.
- The external `docker-hadoop_default` network must exist before Compose can start.
- The timing results are single-run measurements and are sensitive to cache state, container resources, file-system effects, and Spark startup overhead.
- The initial incremental evidence reports a four-key shortfall; a later rerun capture reports success. The current blank-row key method uses `monotonically_increasing_id` ordering and cannot promise stable identity across separate Spark evaluations. Five completely blank source rows need a deterministic source-row key for a strong idempotency guarantee.
- Screenshots embedded in the supplied earlier report are retained as evidence; the report calls out disagreements with the checked-in logs instead of treating them as reconciled.
- The downloaded CSV and generated Parquet/Delta data are intentionally absent from Git. Recreate them by following the steps above.

## Repository files

- [Final report PDF](Final_Report.pdf)
- [Final report DOCX](Final_Report.docx)
- [Execution logs](results/)
- [Charts and selected terminal captures](screenshots/)
- [Spark scripts](src/)

## Evidence provenance

The five PNG charts in `screenshots/` are generated by `src/18_visualizations.py`. Images in `screenshots/execution/` are terminal captures extracted without modification from the earlier report PDF supplied for this project; their captions in `Final_Report.pdf` identify the outputs they support. The report also cross-checks those captures against the checked-in logs and describes the incremental uniqueness conflict.
