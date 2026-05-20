# Hadoop-Based Batch Analytics Pipeline for Call Detail Records

## Overview
This repository implements a Dockerized batch analytics pipeline for telecommunications call detail records (CDRs). The pipeline uses Apache Airflow for orchestration, Apache Spark for distributed processing, and a Hadoop HDFS service for the required Hadoop ecosystem stack.

## Project Structure
- `docker-compose.yml` - Orchestrates Hadoop, Spark, Airflow, and the generated data service.
- `Dockerfile.airflow` - Builds the Airflow container with Spark installed.
- `Dockerfile` - Root Dockerfile for application packaging and repository validation.
- `run_pipeline.sh` - Query transformation script that maps logical names to Airflow DAGs.
- `data/generate_records.sh` - Generates a 2,000,000+ row CDR file with a whale caller for skew.
- `jobs/` - Spark job implementations for each query.
- `dags/` - Airflow DAG definitions to submit the corresponding Spark jobs.
- `src/` - Optional source code directory containing the same job and pipeline code.
- `output/` - Local output mount for job results.

## Setup
1. Build and start all services:
   ```bash
   docker-compose up --build
   ```
2. Wait for all containers to become healthy.

## Run the pipeline
Trigger a logical query using the root script:

```bash
./run_pipeline.sh top_callers
./run_pipeline.sh tower_heatmap
./run_pipeline.sh anomalous_calls
./run_pipeline.sh revenue_recon
```

## Supported logical queries
- `top_callers` → `top_callers_by_spend_dag`
- `tower_heatmap` → `tower_utilization_heatmap_dag`
- `anomalous_calls` → `anomalous_call_detection_dag`
- `revenue_recon` → `revenue_reconciliation_dag`

## Output locations
Each job writes results under `/output/<job_name>/<run_id>/` inside the shared project volume.

Example:
- `/output/top_callers_by_spend/{run_id}/`
- `/output/tower_utilization_heatmap/{run_id}/`
- `/output/anomalous_call_detection/{run_id}/`
- `/output/revenue_reconciliation/{run_id}/`

Each folder includes:
- result CSV files
- `_MANIFEST.json`

## Validation
- The CDR generator creates at least `2,000,000` rows and guarantees a whale caller with at least `200,000` rows.
- Each Spark job writes results and a manifest file with execution metadata.
- The Airflow DAGs use `spark-submit` to run jobs on `spark://spark-master:7077`.

## Notes
- Airflow is exposed on `http://localhost:8080`.
- The Spark master UI is exposed on `http://localhost:8081`.
- The Hadoop Namenode UI is exposed on `http://localhost:9870`.
