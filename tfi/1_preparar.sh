#!/usr/bin/env bash
# PASO 1 - Prepara todo. No prende el pipeline. Se puede correr mas de una vez.
source "$(dirname "$0")/comun.sh"
EV="tfi/evidencias/sesion_final"; mkdir -p "$EV"
existe () { "$@" >/dev/null 2>&1; }

titulo "1/8 APIs y topico propio"
paso "APIs habilitadas" gcloud services enable workflows.googleapis.com workflowexecutions.googleapis.com \
  cloudscheduler.googleapis.com monitoring.googleapis.com logging.googleapis.com pubsub.googleapis.com dataflow.googleapis.com
existe gcloud pubsub topics describe taxi-propio || paso "Topico taxi-propio creado" gcloud pubsub topics create taxi-propio

titulo "2/8 Cuenta de servicio de la orquestacion"
existe gcloud iam service-accounts describe "$SA_ORQ" || \
  { paso "Cuenta creada" gcloud iam service-accounts create sa-orquestador-tfi --display-name="Orquestador TFI"; sleep 15; }
for rol in dataflow.admin pubsub.editor bigquery.dataEditor bigquery.jobUser storage.objectViewer logging.logWriter workflows.invoker; do
  paso "Rol $rol" gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$SA_ORQ" --role="roles/$rol" --condition=None
done
paso "Puede usar la cuenta de Dataflow" gcloud iam service-accounts add-iam-policy-binding "$SA_DF" \
  --member="serviceAccount:$SA_ORQ" --role=roles/iam.serviceAccountUser

titulo "3/8 Tablas, vistas y procedimientos"
sql () { sed "s/PROYECTO/${PROJECT_ID}/g; s/BUCKET/${BUCKET}/g" "$1" | bq query --quiet --use_legacy_sql=false $2; }
paso "Operacion (lotes, calidad, reproceso, mapa)" sql tfi/sql/03_operacion.sql --location=us-central1
paso "Vista de costo por hora" sql tfi/sql/04_costo.sql

titulo "4/8 Plantilla de Dataflow (tarda 1 o 2 minutos)"
paso "Plantilla guardada en el bucket" bash tfi/despliegue/lanzar_dataflow.sh "--template_location=gs://$BUCKET/plantillas/pipeline_taxis"
paso "La plantilla existe" gcloud storage ls "gs://$BUCKET/plantillas/pipeline_taxis"

titulo "5/8 Workflows"
echo "  Espero 60 segundos a que Google aplique los permisos..."; sleep 60
for w in encender apagar lotes; do
  paso "Workflow taxis-$w" gcloud workflows deploy "taxis-$w" --location="$REGION" --source="tfi/orquestacion/$w.yaml" --service-account="$SA_ORQ"
done

titulo "6/8 Cloud Scheduler (queda en pausa)"
programar () {  # nombre, horario
  local uri="https://workflowexecutions.googleapis.com/v1/projects/$PROJECT_ID/locations/$REGION/workflows/$1/executions"
  local accion=create; existe gcloud scheduler jobs describe "$1" --location="$REGION" && accion=update
  paso "$1 ($2)" gcloud scheduler jobs $accion http "$1" --location="$REGION" --schedule="$2" \
    --time-zone="America/Argentina/Buenos_Aires" --uri="$uri" --http-method=POST \
    --message-body='{"argument":"{}"}' --oauth-service-account-email="$SA_ORQ" \
    --oauth-token-scope="https://www.googleapis.com/auth/cloud-platform"
  gcloud scheduler jobs pause "$1" --location="$REGION" >/dev/null 2>&1
}
programar taxis-encender "0 9 * * 1-5"
programar taxis-apagar   "0 12 * * 1-5"
programar taxis-lotes    "5 * * * *"

titulo "7/8 Tablero de Monitoring y objetivos de servicio"
if gcloud monitoring dashboards list --format="value(displayName)" 2>/dev/null | grep -q "TFI Taxis - Salud"; then bien "El tablero ya existia"
else paso "Tablero creado" gcloud monitoring dashboards create --config-from-file=tfi/monitoreo/tablero_monitoring.json; fi
api () {  # url, cuerpo
  local r c; r=$(curl -s -w '\n%{http_code}' -X POST -H "Authorization: Bearer $(gcloud auth print-access-token)" \
    -H "Content-Type: application/json" "https://monitoring.googleapis.com/v3/$1" -d "$2"); c=$(echo "$r" | tail -1)
  [ "$c" = 200 ] || [ "$c" = 409 ] || { echo "$r"; return 1; }
}
paso "Servicio pipeline-taxis" api "projects/$PROJECT_ID/services?serviceId=pipeline-taxis" '{"displayName":"Pipeline de taxis","custom":{}}'
for s in frescura procesamiento; do
  paso "Objetivo de $s" api "projects/$PROJECT_ID/services/pipeline-taxis/serviceLevelObjectives?serviceLevelObjectiveId=$s" "@tfi/monitoreo/slo_$s.json"
done

titulo "8/8 Lote y reproceso sobre la corrida del 16 y 17/12"
mkdir -p "$SIM_DATOS"
[ -n "$(find "$SIM_DATOS" -name '*.gz' 2>/dev/null | head -1)" ] || \
  paso "Hora de datos crudos descargada" gcloud storage cp -r "gs://$BUCKET/reproceso/*" "$SIM_DATOS/"
paso "Reproceso de las 14 h UTC del 17/12 desde los datos crudos" flujo taxis-lotes '{"desde":"2026-12-17 14:00:00","hasta":"2026-12-17 15:00:00","reprocesar_carpeta":"reproceso"}'
paso "Lote y calidad de la corrida completa" flujo taxis-lotes '{"desde":"2026-12-16 16:20:00","hasta":"2026-12-17 23:00:00"}'
echo; echo "Reproceso contra oro:"
consulta "SELECT COUNT(1) AS minutos, SUM(eventos_oro) AS eventos_oro, SUM(eventos_reproceso) AS eventos_reproceso, ROUND(SUM(facturacion_oro),2) AS facturacion_oro, ROUND(SUM(facturacion_reproceso),2) AS facturacion_reproceso, COUNTIF(diferencia_eventos != 0) AS minutos_distintos FROM taxi_oro.v_comparacion_reproceso"
echo "Calidad:"
consulta "SELECT control, valor, limite, estado FROM taxi_ops.calidad_historial WHERE desde = '2026-12-16 16:20:00' QUALIFY ROW_NUMBER() OVER (PARTITION BY control ORDER BY evaluado DESC) = 1 ORDER BY control"

titulo "RESULTADO"
if [ "${FALLOS:-0}" = 0 ]; then echo "Todo bien. Sigan con:  bash tfi/2_arrancar.sh"
else echo "Hubo $FALLOS errores. NO sigan: manden una captura de las lineas [ERROR]."; fi
