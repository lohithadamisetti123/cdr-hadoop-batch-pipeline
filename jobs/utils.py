import json
import os
from datetime import datetime, timezone

from pyspark.sql import DataFrame


def load_cdr_csv(spark, input_path: str):
    df = spark.read.option("header", True).option("inferSchema", True).csv(input_path)
    return df


def write_manifest(
    job_name: str,
    run_id: str,
    input_path: str,
    output_path: str,
    input_record_count: int,
    output_record_count: int,
    status: str = "SUCCESS",
):
    os.makedirs(output_path, exist_ok=True)
    manifest_path = os.path.join(output_path, "_MANIFEST.json")
    payload = {
        "job_name": job_name,
        "run_id": run_id,
        "execution_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "input_path": input_path,
        "output_path": output_path,
        "input_record_count": int(input_record_count),
        "output_record_count": int(output_record_count),
        "status": status,
    }
    with open(manifest_path, "w") as f:
        json.dump(payload, f, indent=2)
