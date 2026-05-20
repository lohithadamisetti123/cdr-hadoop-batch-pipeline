# Hadoop-Based Batch Analytics Pipeline for Call Detail Records

## Overview

This repository contains a production-like batch analytics pipeline for telecommunications Call Detail Records (CDRs).
It is built with Docker Compose, Apache Airflow, Apache Spark, and a Hadoop stack for data processing and orchestration.

The pipeline supports multiple analytics queries, writes structured CSV outputs, and generates a manifest file for every run.

## Goals

- Ingest generated CDR data
- Orchestrate Spark jobs with Airflow
- Run multiple logical queries
- Persist results and metadata to a shared output volume
- Keep the system containerized and reproducible

## Architecture

The pipeline is composed of the following services:

- `namenode`: Hadoop HDFS NameNode service
- `datanode`: Hadoop HDFS DataNode service
- `spark-master`: Spark master node
- `spark-worker`: Spark worker node
- `data-generator`: Generates sample CDR input data
- `airflow`: Runs Airflow scheduler and webserver

The Airflow DAGs submit Spark jobs to the cluster and store outputs under the shared `/output` volume.

## Repository Structure

```
.
├── Dockerfile
├── Dockerfile.airflow
├── README.md
├── docker-compose.yml
├── run_pipeline.sh
├── trigger_all_dags.py
├── dags/
│   ├── anomalous_calls_dag.py
│   ├── revenue_recon_dag.py
│   ├── top_callers_dag.py
│   ├── tower_heatmap_dag.py
│   └── __init__.py
├── data/
│   ├── cdr_data.csv
│   └── generate_records.sh
├── jobs/
│   ├── anomalous_calls.py
│   ├── revenue_recon.py
│   ├── top_callers.py
│   ├── tower_heatmap.py
│   └── utils.py
├── output/
└── screenshots/
    ├── image.png
    ├── image1.png
    ├── image2.png
    └── image3.png
```

## Prerequisites

- Docker Desktop or Docker Engine
- Docker Compose compatible with Compose V2
- A shell that supports Bash or PowerShell for local commands

## Setup

1. Open a terminal in the repository root.
2. Start all containers with Docker Compose:

```bash
docker compose up -d --build
```

3. Verify that all following containers are running:

- `namenode`
- `datanode`
- `spark-master`
- `spark-worker`
- `data-generator`
- `airflow`

4. Confirm Airflow is available at:

```text
http://localhost:8080
```

## How to run a query

Use the provided shell script to trigger a logical query.

```bash
./run_pipeline.sh top_callers
./run_pipeline.sh tower_heatmap
./run_pipeline.sh anomalous_calls
./run_pipeline.sh revenue_recon
```

Each command maps to a specific Airflow DAG and generates a run-specific output folder.

## Logical query mapping

| Logical Name     | DAG ID                           | Output Folder                     |
|------------------|----------------------------------|-----------------------------------|
| `top_callers`    | `top_callers_by_spend_dag`      | `/output/top_callers_by_spend/`   |
| `tower_heatmap`  | `tower_utilization_heatmap_dag`  | `/output/tower_utilization_heatmap/` |
| `anomalous_calls` | `anomalous_call_detection_dag` | `/output/anomalous_call_detection/` |
| `revenue_recon`  | `revenue_reconciliation_dag`     | `/output/revenue_reconciliation/`  |

## Airflow DAGs

Each DAG is defined in the `dags/` folder and executes a Spark job from `jobs/`:

- `top_callers_dag.py`
- `tower_heatmap_dag.py`
- `anomalous_calls_dag.py`
- `revenue_recon_dag.py`

The DAGs use `BashOperator` and `spark-submit` to run jobs on the Spark cluster.

## Spark jobs

The jobs in `jobs/` perform the core analytics over the generated CDR dataset.

- `top_callers.py`: computes top 100 callers by total spend
- `tower_heatmap.py`: computes tower utilization heatmap
- `anomalous_calls.py`: detects anomalous callers based on Z-score
- `revenue_recon.py`: verifies call revenue versus charges

## Data generation

The sample dataset is created by `data/generate_records.sh`.
It generates a large CSV file with a realistic telecom schema and a whale-caller distribution pattern.

The script produces `data/cdr_data.csv`.

## Output format

Each job writes output to a run folder under `/output`.
A completed job folder contains:

- `_SUCCESS`
- one or more `part-*.csv` files
- `_MANIFEST.json`

The manifest captures metadata for validation, including:

- `job_name`
- `run_id`
- `execution_timestamp_utc`
- `input_path`
- `output_path`
- `input_record_count`
- `output_record_count`
- `status`

## Example verify commands

Check successful DAG runs in Airflow:

```bash
docker compose exec airflow sh -c 'airflow dags list-runs -d top_callers_by_spend_dag | tail -n 5'
```

List all manifests in the shared output volume:

```bash
docker compose exec airflow sh -c 'find /output -name "_MANIFEST.json" | sort'
```

## Validation criteria

This project has been validated by running the following flows:

1. Start the Compose stack
2. Initialize Airflow DB if necessary
3. Trigger all supported DAGs
4. Confirm each DAG reaches `success`
5. Confirm `_MANIFEST.json` exists for each completed run

## Known service URLs

- Airflow web UI: `http://localhost:8080`
- Spark master UI: `http://localhost:8081`
- Hadoop Namenode UI: `http://localhost:9870`

## Screenshots

The `screenshots/` folder contains visual proof of the running pipeline.

### Airflow dashboard

![Airflow dashboard](screenshots/image2.png)

### Health Check

![Docker Containers](screenshots/image1.png)

### Generated output manifest

![Manifest file](screenshots/image.png)

### Completed pipeline overview

![Pipeline completed](screenshots/image3.png)

## Notes

- `docker-compose.yml` uses a named volume for `/output` to avoid host mount permission issues.
- Airflow runs as root in the container so local `/output` writes succeed from Spark and Airflow.
- The repository does not keep the generated `data/cdr_data.csv` in git history to avoid GitHub file size limits.

## Troubleshooting

If a DAG does not start:

1. Confirm Airflow is healthy in `docker compose ps`.
2. Confirm the DAG file is present under `dags/`.
3. Check the Airflow scheduler logs in the container.
4. Confirm Spark master is reachable at `spark://spark-master:7077`.

If output writing fails:

- Confirm the shared volume is mounted and writable.
- Confirm the `spark-worker` and `airflow` containers have permission to write to `/output`.

## Final checklist

- [x] Docker Compose stack starts correctly
- [x] Airflow UI is accessible
- [x] Spark jobs are executed by Airflow
- [x] Output files are written under `/output`
- [x] `_MANIFEST.json` files are generated
- [x] Screenshots are available in `screenshots/`
