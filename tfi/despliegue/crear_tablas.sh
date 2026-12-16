#!/usr/bin/env bash
# Crea las tablas y vistas de BigQuery reemplazando PROYECTO por el ID real.
set -euo pipefail
: "${PROJECT_ID:?Definí PROJECT_ID primero}"
sed "s/PROYECTO/${PROJECT_ID}/g" "$(dirname "$0")/../sql/01_tablas.sql" \
  | bq --project_id="${PROJECT_ID}" query --use_legacy_sql=false --location=us-central1
for d in taxi_plata taxi_oro taxi_ops; do bq --project_id="${PROJECT_ID}" ls "$d"; done
