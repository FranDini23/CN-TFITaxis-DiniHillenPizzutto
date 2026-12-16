#!/usr/bin/env bash
# Lanza el pipeline en Dataflow (streaming). Requiere el entorno virtual activo.
set -euo pipefail
: "${PROJECT_ID:?Definí PROJECT_ID primero}"
REGION="${REGION:-us-central1}"
BUCKET="${BUCKET:-${PROJECT_ID}-tfi}"
SA="sa-dataflow-tfi@${PROJECT_ID}.iam.gserviceaccount.com"
JOB="taxis-$(date +%Y%m%d-%H%M)"

python3 "$(dirname "$0")/../pipeline/pipeline_taxis.py" \
  --proyecto="$PROJECT_ID" --bucket="$BUCKET" --suscripcion=taxi-dataflow \
  --runner=DataflowRunner --project="$PROJECT_ID" --region="$REGION" \
  --job_name="$JOB" \
  --temp_location="gs://${BUCKET}/temp" --staging_location="gs://${BUCKET}/staging" \
  --service_account_email="$SA" \
  --enable_streaming_engine \
  --worker_machine_type=n1-standard-2 \
  --autoscaling_algorithm=THROUGHPUT_BASED --num_workers=1 --max_num_workers=3 \
  --no_use_public_ips --labels=tfi=taxis
echo "Trabajo lanzado: $JOB  ->  https://console.cloud.google.com/dataflow/jobs?project=${PROJECT_ID}"
