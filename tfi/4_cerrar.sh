#!/usr/bin/env bash
# PASO 4 - Guarda las evidencias y APAGA todo.
source "$(dirname "$0")/comun.sh"
EV="tfi/evidencias/sesion_final"; mkdir -p "$EV"
titulo "Evidencias"
guardar () { local f="$EV/$1"; shift; if "$@" > "$f" 2>/tmp/error_ev.txt; then bien "$f"; else mal "$f"; tail -3 /tmp/error_ev.txt; fi; }
J=$(job_activo)
[ -n "$J" ] && guardar contadores.txt gcloud beta dataflow metrics list "$J" --region="$REGION" --source=user --format="table(name.name,scalar)"
guardar trabajos.txt gcloud dataflow jobs list --region="$REGION" --limit=10 --format="table(id,name,state,creationTime)"
guardar registros_estructurados.json gcloud logging read "logName=\"projects/$PROJECT_ID/logs/taxis-pipeline\"" --limit=100 --freshness=1d --format=json
guardar programaciones.txt gcloud scheduler jobs list --location="$REGION"
guardar alertas.txt gcloud alpha monitoring policies list --format="table(displayName,enabled)"
for w in encender lotes; do guardar "ejecuciones_$w.txt" gcloud workflows executions list "taxis-$w" --location="$REGION" --limit=10; done
guardar calidad_historial.csv consulta "SELECT * FROM taxi_ops.calidad_historial ORDER BY evaluado, control" csv
guardar metricas_hora.csv consulta "SELECT * FROM taxi_oro.metricas_hora ORDER BY hora" csv
guardar comparacion_reproceso.csv consulta "SELECT * FROM taxi_oro.v_comparacion_reproceso ORDER BY minuto_inicio" csv
guardar costo_hora.csv consulta "SELECT * FROM facturacion.v_costo_hora WHERE hora >= '2026-12-16' ORDER BY hora, servicio" csv

titulo "Apagado"
pkill -f "simulador.py" && bien "Generador detenido"
gcloud scheduler jobs pause taxis-lotes --location="$REGION" >/dev/null 2>&1 && bien "Lotes en pausa"
gcloud scheduler jobs resume taxis-apagar --location="$REGION" >/dev/null 2>&1
paso "Cloud Scheduler disparo taxis-apagar" gcloud scheduler jobs run taxis-apagar --location="$REGION"
gcloud scheduler jobs pause taxis-apagar --location="$REGION" >/dev/null 2>&1
echo "  Drenando (entre 5 y 15 minutos)..."
for i in $(seq 1 45); do
  J=$(job_activo); S=$(gcloud pubsub subscriptions list --format="value(name)" 2>/dev/null | grep taxi-dataflow)
  [ -z "$J" ] && [ -z "$S" ] && break
  echo "  $(TZ=America/Argentina/Buenos_Aires date +%H:%M:%S) todavia queda algo prendido"; sleep 30
done
if [ -n "$J$S" ]; then
  echo "  No termino solo: lo apago a mano"
  [ -n "$J" ] && gcloud dataflow jobs cancel "$J" --region="$REGION"
  for s in $S; do gcloud pubsub subscriptions delete "$s" --quiet; done
  sleep 60; J=$(job_activo)
fi
guardar ejecuciones_apagar.txt gcloud workflows executions list taxis-apagar --location="$REGION" --limit=10
titulo "Verificacion final (las dos listas tienen que estar vacias)"
echo "Trabajos activos:"; gcloud dataflow jobs list --region="$REGION" --status=active
echo "Suscripciones:"; gcloud pubsub subscriptions list --format="value(name)"
[ -z "$J" ] && bien "Todo apagado" || mal "SIGUE PRENDIDO: $J. Apaguenlo desde la consola de Dataflow."
echo; echo "Suban todo a GitHub:"
echo '  git add tfi && git commit -m "Orquestacion, monitoreo, reproceso y pruebas de falla" && git push'
