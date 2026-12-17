# Chicago Food Inspections - Spark Lakehouse Pipeline

Apache Spark 3.5.10 and Delta Lake 3.3.2 Lakehouse project.

## Dataset
- Download date: December 17, 2026
- Date range: 2014-09-30 to 2026-12-16
- Records: 227,443
- Columns: 17

## Architecture
Raw CSV -> Parquet -> Bronze Delta -> Silver Delta -> Gold Delta

## Features
- Explicit Spark schema
- Snappy and Gzip compression comparison
- Data quality validation
- Delta APPEND, MERGE, Time Travel, schema evolution and constraints
- Three incremental batches and idempotency validation
- Gold KPIs and analytical tables
- Partition pruning and caching
- Five visualizations

## Technology
- Spark 3.5.10
- Delta Lake 3.3.2
- Scala 2.12
- Java 11
- Python and Docker Compose

## Structure
- src/: Spark scripts
- screenshots/: Visual evidence
- results/: Execution logs
- data/: Local datasets, excluded from Git
- docker-compose.yml: Spark services

## Execution
Start services using: docker compose up -d

