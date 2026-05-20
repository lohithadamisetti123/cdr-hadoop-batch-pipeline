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
    dag_id="tower_utilization_heatmap_dag",
    default_args=default_args,
    description="Tower utilization heatmap per hour",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    run_heatmap = BashOperator(
        task_id="run_tower_heatmap",
        bash_command=(
            "RUN_ID='{{ dag_run.run_id }}' && "
            "spark-submit "
            "--master spark://spark-master:7077 "
            "--deploy-mode client "
            "/src/jobs/tower_heatmap.py "
            "/data/cdr_data.csv "
            "$RUN_ID"
        ),
    )

    run_heatmap