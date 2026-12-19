#!/usr/bin/env bash
# PASO 3 - Pruebas de falla, de a una:  bash tfi/3_probar_fallas.sh 1   (despues 2 y 3)
#   1 = mensajes invalidos    2 = detener el trabajo    3 = quitar un permiso
source "$(dirname "$0")/comun.sh"
N="$1"; EV="tfi/evidencias/pruebas_falla"; CSV="$EV/resultados.csv"; mkdir -p "$EV"
case "$N" in
  1) NOMBRE="Mensajes invalidos";  ALERTA="TFI - Tasa de mensajes rechazados mayor a 0,5 %"; DEMORA="13 a 20";;
  2) NOMBRE="Trabajo detenido";    ALERTA="TFI - Pipeline detenido (sin metricas 10 min)";   DEMORA="12 a 20";;
  3) NOMBRE="Permiso quitado";     ALERTA="TFI - Retraso del sistema mayor a 5 min";         DEMORA="10 a 25";;
  *) echo "Uso: bash tfi/3_probar_fallas.sh 1|2|3"; exit 1;;
esac
[ -f "$CSV" ] || echo "prueba,inicio_falla,alerta_recibida,correccion,recuperado,min_hasta_alerta,min_de_correccion_a_recuperado,minutos_sin_dato" > "$CSV"
hora () { TZ=America/Argentina/Buenos_Aires date -d "@$1" "+%Y-%m-%d %H:%M:%S"; }
edad () { valor "SELECT IFNULL(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(minuto_inicio), SECOND), 999999) FROM taxi_oro.v_minuto"; }
tasa () { valor "SELECT ROUND(IFNULL(SAFE_DIVIDE(d, d + e), 1), 5) FROM (SELECT (SELECT COUNT(1) FROM taxi_ops.dead_letter WHERE hora_proceso >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 5 MINUTE)) AS d, (SELECT SUM(eventos) FROM taxi_oro.v_minuto WHERE minuto_inicio >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 6 MINUTE)) AS e)"; }
dar_permiso () { gcloud projects add-iam-policy-binding "$PROJECT_ID" --member="serviceAccount:$SA_DF" --role=roles/bigquery.dataEditor --condition=None; }

titulo "Prueba $N: $NOMBRE"
e=$(edad)
if ! [[ "$e" =~ ^-?[0-9]+$ ]] || [ "$e" -gt 200 ]; then
  mal "El pipeline no esta al dia (ultimo dato hace $e segundos). Esperen unos minutos y vuelvan a intentar."; exit 1; fi
bien "El pipeline esta sano: ultimo dato hace $e segundos"
read -r -p "Enter para PROVOCAR la falla (o Ctrl+C para salir) "

T0=$(date +%s)
case "$N" in
  1) python3 tfi/pruebas/simulador.py invalidos --proyecto "$PROJECT_ID" --por_segundo 10 --segundos 3000 > "$HOME/invalidos.log" 2>&1 &
     INY=$!; trap 'kill $INY 2>/dev/null' EXIT; bien "Inyectando 10 mensajes invalidos por segundo";;
  2) J=$(job_activo); paso "Trabajo $J cancelado" gcloud dataflow jobs cancel "$J" --region="$REGION" || exit 1;;
  3) trap 'dar_permiso >/dev/null 2>&1' EXIT      # pase lo que pase, al salir se devuelve el permiso
     paso "Permiso de escritura en BigQuery quitado" gcloud projects remove-iam-policy-binding "$PROJECT_ID" \
       --member="serviceAccount:$SA_DF" --role=roles/bigquery.dataEditor --condition=None || exit 1;;
esac
echo "  Falla provocada a las $(hora "$T0")"
echo; echo "Ahora esperen el mail de la alerta:  $ALERTA"
echo "Suele tardar de $DEMORA minutos. SAQUEN CAPTURA del mail y del tablero 'TFI Taxis - Salud del pipeline'."
while true; do
  read -r -p "Cuando llegue, escriban la hora del mail (ej. 17:42) y Enter: " H
  T1=$(TZ=America/Argentina/Buenos_Aires date -d "$H" +%s 2>/dev/null)
  if [ -n "$H" ] && [ -n "$T1" ] && [ "$T1" -ge $((T0 - 60)) ] && [ "$T1" -le $(( $(date +%s) + 60 )) ]; then break; fi
  echo "  Esa hora no puede ser: tiene que ser entre las $(hora "$T0" | cut -c12-16) y ahora. Formato HH:MM, hora argentina."
done

titulo "Correccion"
T2=$(date +%s)
case "$N" in
  1) kill "$INY" 2>/dev/null; bien "Inyeccion detenida";;
  2) paso "Pipeline relanzado con Workflows" flujo taxis-encender "{\"topico\":\"$TOPICO_PROPIO\"}" || { echo "Reintenten: bash tfi/2_arrancar.sh"; exit 1; };;
  3) paso "Permiso devuelto" dar_permiso || echo "DEVUELVAN EL PERMISO A MANO: rol BigQuery Data Editor a $SA_DF";;
esac
echo "  Esperando la recuperacion (no cierren esta ventana)..."
sleep 60; OK=0
for i in $(seq 1 80); do
  e=$(edad); t=0; [ "$N" = 1 ] && t=$(tasa)
  if [[ "$e" =~ ^-?[0-9]+$ ]] && [ "$e" -le 200 ] && awk "BEGIN{exit !($t < 0.005)}" 2>/dev/null; then OK=1; break; fi
  echo "  $(TZ=America/Argentina/Buenos_Aires date +%H:%M:%S) ultimo dato hace $e s$([ "$N" = 1 ] && echo ", rechazados $t")"; sleep 30
done
[ "$OK" = 1 ] || { mal "No se recupero en 40 minutos. Manden captura."; exit 1; }
T3=$(date +%s)
sleep 120     # deja entrar las ultimas correcciones antes de contar huecos
HUECOS=$(valor "SELECT DIV($T3 - 180, 60) - DIV($T0, 60) + 1 - COUNT(1) FROM taxi_oro.v_minuto WHERE minuto_inicio >= TIMESTAMP_SECONDS(DIV($T0, 60) * 60) AND minuto_inicio <= TIMESTAMP_SECONDS($T3 - 180)")
awk -v n="$NOMBRE" -v a="$(hora "$T0")" -v b="$(hora "$T1")" -v c="$(hora "$T2")" -v d="$(hora "$T3")" -v t0="$T0" -v t1="$T1" -v t2="$T2" -v t3="$T3" -v h="$HUECOS" \
  'BEGIN{printf "%s,%s,%s,%s,%s,%.1f,%.1f,%s\n", n,a,b,c,d,(t1-t0)/60,(t3-t2)/60,h}' >> "$CSV"
J=$(job_activo)
[ -n "$J" ] && gcloud beta dataflow metrics list "$J" --region="$REGION" --source=user --format="table(name.name,scalar)" > "$EV/contadores_prueba_$N.txt" 2>/dev/null
titulo "Recuperado"; cat "$CSV"
if [ "$N" -lt 3 ]; then echo; echo "Esperen 15 minutos (para que la alerta se cierre) y sigan con:  bash tfi/3_probar_fallas.sh $((N+1))"
else echo; echo "Listo. Sigan con:  bash tfi/4_cerrar.sh"; fi
