import subprocess
import datetime

jobs = [
    ('top_callers', 'top_callers_by_spend_dag'),
    ('tower_heatmap', 'tower_utilization_heatmap_dag'),
    ('anomalous_calls', 'anomalous_call_detection_dag'),
    ('revenue_recon', 'revenue_reconciliation_dag'),
]

for name, dag in jobs:
    runid = datetime.datetime.utcnow().strftime('%Y%m%d_%H%M%S')
    print(f'Triggering {name} -> {dag} with run_id={runid}')
    subprocess.run([
        'docker',
        'exec',
        'airflow',
        'airflow',
        'dags',
        'trigger',
        '-r',
        runid,
        '--conf',
        '{"run_id":"' + runid + '"}',
        dag,
    ], check=True)
