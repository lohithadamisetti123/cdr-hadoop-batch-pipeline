#!/usr/bin/env bash
set -e

if [ $# -ne 1 ]; then
  echo "Usage: ./run_pipeline.sh <logical_query_name>"
  echo "Allowed: top_callers | tower_heatmap | anomalous_calls | revenue_recon"
  exit 1
fi

LOGICAL_NAME="$1"

case "$LOGICAL_NAME" in
  top_callers)
    DAG_ID="top_callers_by_spend_dag"
    ;;
  tower_heatmap)
    DAG_ID="tower_utilization_heatmap_dag"
    ;;
  anomalous_calls)
    DAG_ID="anomalous_call_detection_dag"
    ;;
  revenue_recon)
    DAG_ID="revenue_reconciliation_dag"
    ;;
  *)
    echo "Invalid logical query name: $LOGICAL_NAME"
    exit 1
    ;;
esac

RUN_ID=$(date +"%Y%m%d_%H%M%S")

echo "Triggering DAG '$DAG_ID' with RUN_ID=$RUN_ID"

docker exec airflow airflow dags trigger -r "$RUN_ID" --conf "{\"run_id\":\"$RUN_ID\"}" "$DAG_ID"

echo "Triggered. Check Airflow UI (http://localhost:8080) for progress."
