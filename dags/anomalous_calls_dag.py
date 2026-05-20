from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="anomalous_call_detection_dag",
    default_args=default_args,
    description="Detect anomalous calls per caller",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    run_anomalies = BashOperator(
        task_id="run_anomalous_calls",
        bash_command=(
            "RUN_ID='{{ dag_run.run_id }}' && "
            "spark-submit "
            "--master spark://spark-master:7077 "
            "--deploy-mode client "
            "/src/jobs/anomalous_calls.py "
            "/data/cdr_data.csv "
            "$RUN_ID"
        ),
    )

    run_anomalies