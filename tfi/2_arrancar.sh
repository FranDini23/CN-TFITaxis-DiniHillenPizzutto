#!/usr/bin/env bash
# PASO 2 - Prende el generador propio y el pipeline (desde Workflows). EMPIEZA A GASTAR (cerca de USD 1 por hora).
source "$(dirname "$0")/comun.sh"
titulo "Pipeline"
paso "Workflow taxis-encender" flujo taxis-encender "{\"topico\":\"$TOPICO_PROPIO\"}" || exit 1
titulo "Generador de viajes"
if pgrep -f "simulador.py normal" >/dev/null; then bien "Ya estaba corriendo"; else
  nohup python3 tfi/pruebas/simulador.py normal --proyecto "$PROJECT_ID" --datos "$SIM_DATOS" > "$HOME/simulador.log" 2>&1 &
  sleep 20
  if pgrep -f "simulador.py normal" >/dev/null && ! grep -q ERROR "$HOME/simulador.log"; then bien "Generador corriendo"
  else mal "El generador no arranco"; tail -5 "$HOME/simulador.log"; echo "Apaguen con: bash tfi/4_cerrar.sh"; exit 1; fi
fi
gcloud scheduler jobs resume taxis-lotes --location="$REGION" >/dev/null 2>&1 && bien "Lotes cada hora activados"
titulo "Esperando los primeros datos (entre 5 y 12 minutos)"
for i in $(seq 1 50); do
  e=$(valor "SELECT IFNULL(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(minuto_inicio), SECOND), 999999) FROM taxi_oro.v_minuto")
  if [[ "$e" =~ ^-?[0-9]+$ ]] && [ "$e" -le 200 ]; then
    bien "Hay datos frescos en oro"
    consulta "SELECT minuto_inicio, viajes_activos, eventos, disparo FROM taxi_oro.v_minuto ORDER BY minuto_inicio DESC LIMIT 3"
    echo "Esperen 10 minutos mas y sigan con:  bash tfi/3_probar_fallas.sh 1"; exit 0
  fi
  echo "  $(TZ=America/Argentina/Buenos_Aires date +%H:%M:%S) todavia no hay datos nuevos..."; sleep 30
done
mal "Pasaron 25 minutos sin datos. Manden captura. Para no gastar: bash tfi/4_cerrar.sh"
