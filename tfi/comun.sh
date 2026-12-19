# Variables comunes de la sesion final. Lo cargan los demas scripts.
export PROJECT_ID="cn-tfitaxis-dinihillenpizzutto"
export REGION="us-central1"
export BUCKET="${PROJECT_ID}-tfi"
export SA_DF="sa-dataflow-tfi@${PROJECT_ID}.iam.gserviceaccount.com"
export SA_ORQ="sa-orquestador-tfi@${PROJECT_ID}.iam.gserviceaccount.com"
export TOPICO_PROPIO="projects/${PROJECT_ID}/topics/taxi-propio"
export TOPICO_PUBLICO="projects/pubsub-public-data/topics/taxirides-realtime"
export SIM_DATOS="$HOME/sim_datos"
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1     # raiz del repositorio
[ -f "$HOME/venv-beam/bin/activate" ] && source "$HOME/venv-beam/bin/activate"
export PYTHONWARNINGS=ignore
gcloud config set project "$PROJECT_ID" --quiet 2>/dev/null

titulo () { echo; echo "=================== $* ==================="; }
bien ()   { echo "  [OK] $*"; }
mal ()    { echo "  [ERROR] $*"; FALLOS=$((${FALLOS:-0}+1)); }
# paso "descripcion" comando...  -> muestra OK o el error, y sigue
paso () { local d="$1"; shift; local s; if s=$("$@" 2>&1); then bien "$d"; else mal "$d"; echo "$s" | tail -5 | sed 's/^/      /'; return 1; fi; }
consulta () { bq query --quiet --use_legacy_sql=false --format="${2:-pretty}" --max_rows=10000 "$1" 2>/tmp/error_bq.txt || { cat /tmp/error_bq.txt | grep -vi warn; return 1; }; }
valor () { consulta "$1" csv | tail -1; }
job_activo () { gcloud dataflow jobs list --region="$REGION" --status=active --format="value(id)" 2>/dev/null | head -1; }
# flujo NOMBRE DATOS -> ejecuta un workflow, espera y controla que haya terminado bien
flujo () {
  local r; r=$(gcloud workflows run "$1" --location="$REGION" --data="$2" --format=json 2>&1)
  if echo "$r" | grep -q '"state": *"SUCCEEDED"'; then echo "$r" | grep '"result"'; return 0; fi
  echo "$r" | grep -v "^ *$" | grep -iE "payload|context|error|message|state" | cut -c1-600; return 1
}
