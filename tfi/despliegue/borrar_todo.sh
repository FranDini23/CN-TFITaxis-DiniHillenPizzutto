#!/usr/bin/env bash
# Elimina TODOS los recursos del TFI. Pide confirmación antes de borrar.
# Uso: bash tfi/despliegue/borrar_todo.sh
source "$(dirname "$0")/../comun.sh"

echo "Se van a BORRAR todos los recursos del TFI en el proyecto $PROJECT_ID."
echo "Esto no se puede deshacer. Para confirmar, escribí el ID del proyecto:"
read -r conf
[ "$conf" = "$PROJECT_ID" ] || { echo "No coincide. No se borró nada."; exit 1; }

titulo "1/9 Programaciones de Cloud Scheduler"
for j in $(gcloud scheduler jobs list --location="$REGION" --format="value(name.basename())"); do
  paso "Job $j" gcloud scheduler jobs delete "$j" --location="$REGION" --quiet; done

titulo "2/9 Trabajos de Dataflow activos (cancelar)"
for id in $(gcloud dataflow jobs list --region="$REGION" --status=active --format="value(id)"); do
  paso "Trabajo $id cancelado" gcloud dataflow jobs cancel "$id" --region="$REGION"; done

titulo "3/9 Workflows"
for w in taxis-encender taxis-apagar taxis-lotes; do
  paso "Workflow $w" gcloud workflows delete "$w" --location="$REGION" --quiet; done

titulo "4/9 Pub/Sub (suscripciones propias y tópico propio)"
for s in $(gcloud pubsub subscriptions list --format="value(name.basename())"); do
  paso "Suscripción $s" gcloud pubsub subscriptions delete "$s" --quiet; done
gcloud pubsub topics describe taxi-propio >/dev/null 2>&1 && paso "Tópico taxi-propio" gcloud pubsub topics delete taxi-propio --quiet

titulo "5/9 Monitoring (alertas, canales, SLO y tablero)"
for p in $(gcloud alpha monitoring policies list --format="value(name)"); do
  paso "Alerta $(basename "$p")" gcloud alpha monitoring policies delete "$p" --quiet; done
for c in $(gcloud beta monitoring channels list --format="value(name)"); do
  paso "Canal $(basename "$c")" gcloud beta monitoring channels delete "$c" --force --quiet; done
TOKEN=$(gcloud auth print-access-token)
paso "Servicio y SLO pipeline-taxis" curl -sf -X DELETE -H "Authorization: Bearer $TOKEN" \
  "https://monitoring.googleapis.com/v3/projects/$PROJECT_ID/services/pipeline-taxis"
for d in $(gcloud monitoring dashboards list --format="value(name)"); do
  paso "Tablero $(basename "$d")" gcloud monitoring dashboards delete "$d" --quiet; done

titulo "6/9 BigQuery"
for ds in taxi_plata taxi_oro taxi_ops; do
  paso "Dataset $ds" bq rm -r -f --dataset "$PROJECT_ID:$ds"; done

titulo "7/9 Cloud Storage"
paso "Bucket gs://$BUCKET" gcloud storage rm -r "gs://$BUCKET"

titulo "8/9 Cuentas de servicio"
for sa in "$SA_DF" "$SA_ORQ"; do
  paso "Cuenta $sa" gcloud iam service-accounts delete "$sa" --quiet; done

titulo "9/9 Verificación (todo tiene que salir vacío)"
echo "- Dataflow activos:";   gcloud dataflow jobs list --region="$REGION" --status=active
echo "- Workflows:";          gcloud workflows list --location="$REGION"
echo "- Scheduler:";          gcloud scheduler jobs list --location="$REGION"
echo "- Suscripciones:";      gcloud pubsub subscriptions list --format="value(name)"
echo "- Datasets BigQuery:";  bq ls
echo "- Buckets:";            gcloud storage ls
echo
echo "Queda el dataset de facturación (si existe) para ver el costo final."
echo "Opción definitiva: borrar el proyecto entero con"
echo "  gcloud projects delete $PROJECT_ID"
