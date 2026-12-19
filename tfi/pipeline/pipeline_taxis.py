"""
TFI Computación en la Nube 2026 - Pipeline ETL en streaming (taxis de Nueva York)
Grupo: Dini Domijan Francisco, Hillen Ignacio, Pizzutto Dip Isa Luciano

Flujo (arquitectura medallion):

  Pub/Sub (suscripción propia)
     │  hora del evento = atributo "ts"  (marca de agua = hora real del evento)
     ├──► BRONCE: mensaje crudo, sin tocar ─► GCS gs://BUCKET/bronce/dt=.../hora=.../ (gzip, cada 5 min)
     ▼
  Parseo y validación ──► errores ─► BigQuery taxi_ops.dead_letter
     ▼
  Deduplicación: message_id en la fuente + point_idx por viaje + vista de plata
     ├──► PLATA: solo pickup y dropoff ─► BigQuery taxi_plata.eventos
     ├──► ORO P1/P2: ventanas fijas de 1 min ─► BigQuery taxi_oro.minuto
     └──► ORO P3: ventanas de sesión por ride_id (5 min) ─► BigQuery taxi_oro.viajes

Modo prueba (sin nube): --prueba ARCHIVO.json lee la muestra del muestreo
y escribe los resultados en archivos locales en vez de GCS/BigQuery.
"""

import argparse
import json
import logging
import time
import zlib
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.io.filesystem import CompressionTypes
from apache_beam.io.filesystems import FileSystems
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.pvalue import TaggedOutput
from apache_beam.transforms import trigger, window
from apache_beam.utils.timestamp import Duration, Timestamp

# ---------------------------------------------------------------------------
# Parámetros de negocio (justificados en el ADR-003 con los datos del muestreo)
# ---------------------------------------------------------------------------
VENTANA_FIJA_S = 60            # P1 y P2: "por minuto"
INTERVALO_SESION_S = 300       # P3: hueco máximo medido entre puntos = 196 s (p99 = 31 s)
RETRASO_PERMITIDO_S = 120      # máximo retraso observado = 26 s
VENTANA_BRONCE_S = 300         # un archivo de bronce cada 5 minutos
TARDIO_S = 60                  # un mensaje cuenta como tardío si llega más de 60 s después de su hora

# Caja que contiene a Nueva York (control de calidad)
LAT_MIN, LAT_MAX = 40.45, 40.95
LON_MIN, LON_MAX = -74.30, -73.65
ESTADOS = {"pickup", "enroute", "dropoff"}
CAMPOS = ["ride_id", "point_idx", "latitude", "longitude", "timestamp",
          "meter_reading", "meter_increment", "ride_status", "passenger_count"]


def ahora_rfc3339():
    return datetime.now(timezone.utc).isoformat()


def ts_a_texto(ts):
    """Timestamp de Beam -> texto RFC 3339 que BigQuery acepta."""
    return ts.to_utc_datetime(has_tz=True).isoformat()


# ---------------------------------------------------------------------------
# Registros estructurados en Cloud Logging
# ---------------------------------------------------------------------------
class RegistroEstructurado:
    """Escribe registros con campos propios (jsonPayload) en el registro
    'taxis-pipeline'. Usa la API REST con google-auth, que ya viene en el worker,
    para no instalar librerías (los workers no tienen salida a internet).
    Si el envío falla, deja el mismo JSON en el registro común: un problema de
    registros nunca frena el pipeline."""

    def __init__(self, proyecto):
        self.proyecto = proyecto
        self.sesion = None

    def abrir(self):
        if not self.proyecto:
            return
        try:
            import google.auth
            from google.auth.transport.requests import AuthorizedSession
            cred, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/logging.write"])
            self.sesion = AuthorizedSession(cred)
        except Exception as e:  # pylint: disable=broad-except
            logging.warning("Sin registros estructurados: %s", e)

    def escribir(self, evento, severidad="INFO", **campos):
        datos = {"evento": evento, **campos}
        if self.sesion is not None:
            try:
                resp = self.sesion.post(
                    "https://logging.googleapis.com/v2/entries:write",
                    json={"logName": f"projects/{self.proyecto}/logs/taxis-pipeline",
                          "resource": {"type": "global"},
                          "entries": [{"severity": severidad, "jsonPayload": datos}]},
                    timeout=5)
                if resp.ok:
                    return
            except Exception:  # pylint: disable=broad-except
                pass
        logging.info(json.dumps(datos, ensure_ascii=False))


# ---------------------------------------------------------------------------
# 1. Parseo y validación (con dead-letter)
# ---------------------------------------------------------------------------
class ParsearYValidar(beam.DoFn):
    """Convierte el JSON crudo en un registro limpio.
    Lo que no se puede usar va a la salida 'errores' con el motivo."""

    def __init__(self):
        self.validos = Metrics.counter("calidad", "mensajes_validos")
        self.leidos = Metrics.counter("calidad", "mensajes_leidos")
        self.invalidos = Metrics.counter("calidad", "mensajes_invalidos")
        self.tardios = Metrics.counter("calidad", "mensajes_tardios")
        self.por_motivo = {}

    def _error(self, motivo, crudo, ts):
        if motivo not in self.por_motivo:
            self.por_motivo[motivo] = Metrics.counter("calidad", "error_" + motivo)
        self.por_motivo[motivo].inc()
        self.invalidos.inc()
        return TaggedOutput("errores", {
            "motivo": motivo,
            "mensaje": crudo[:10000],
            "hora_evento": ts_a_texto(ts) if ts is not None else None,
            "hora_proceso": ahora_rfc3339(),
        })

    def process(self, crudo, ts=beam.DoFn.TimestampParam):
        self.leidos.inc()
        if time.time() - ts.micros / 1e6 > TARDIO_S:
            self.tardios.inc()
        texto = crudo.decode("utf-8", errors="replace") if isinstance(crudo, bytes) else crudo
        try:
            r = json.loads(texto)
        except ValueError:
            yield self._error("json_invalido", texto, ts)
            return
        if not isinstance(r, dict) or any(c not in r or r[c] is None for c in CAMPOS):
            yield self._error("campo_faltante", texto, ts)
            return
        try:
            ev = {
                "ride_id": str(r["ride_id"]),
                "point_idx": int(r["point_idx"]),
                "latitude": float(r["latitude"]),
                "longitude": float(r["longitude"]),
                "meter_reading": float(r["meter_reading"]),
                "meter_increment": float(r["meter_increment"]),
                "ride_status": str(r["ride_status"]),
                "passenger_count": int(r["passenger_count"]),
                "hora_evento": ts_a_texto(ts),
                "epoch": float(ts.micros) / 1e6,
            }
        except (TypeError, ValueError):
            yield self._error("tipo_invalido", texto, ts)
            return
        if ev["ride_status"] not in ESTADOS:
            yield self._error("estado_desconocido", texto, ts)
        elif ev["meter_reading"] < 0 or ev["meter_increment"] < 0:
            yield self._error("tarifa_negativa", texto, ts)
        elif not 1 <= ev["passenger_count"] <= 6:
            yield self._error("pasajeros_fuera_de_rango", texto, ts)
        elif not (LAT_MIN <= ev["latitude"] <= LAT_MAX and LON_MIN <= ev["longitude"] <= LON_MAX):
            yield self._error("fuera_de_nueva_york", texto, ts)
        else:
            self.validos.inc()
            yield ev


# ---------------------------------------------------------------------------
# 2. Deduplicación (sin estado propio, en tres niveles)
#   a) Fuente: Dataflow descarta los mensajes que Pub/Sub vuelve a entregar
#      (mismo message_id): es la garantía "exactly-once" de su lector de Pub/Sub.
#   b) Oro P3: el acumulador de cada viaje guarda el conjunto de point_idx, así
#      un punto repetido no se cuenta dos veces.
#   c) Plata: la vista taxi_plata.v_eventos se queda con una fila por
#      (ride_id, point_idx) y el control de calidad cuenta los repetidos.
# La primera versión usaba un DoFn con estado por clave; en Dataflow cada
# lectura de estado iba a Streaming Engine (~7 lecturas por segundo) y el
# pipeline no alcanzaba el ritmo del tópico (incidente 3 de la bitácora).
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Nota de rendimiento (incidente 4 de la bitácora)
# Con CombineFn de Python, Dataflow llama al SDK en cada combinación parcial.
# En la ventana de sesión (que se fusiona a medida que llegan puntos) y en la
# suma global por minuto (una sola clave) eso trababa los workers ("Stuck
# state ... KeyedCombiner::Combine"). Por eso los resúmenes se hacen con
# GroupByKey, que agrupa dentro de Dataflow, y Python procesa cada grupo una
# sola vez al cerrar la ventana.
# ---------------------------------------------------------------------------
FRAGMENTOS_MINUTO = 16    # reparte la clave "minuto" en 16 para no tener una sola clave caliente
FRAGMENTOS_BRONCE = 4     # 4 archivos por ventana de 5 minutos


def fragmento(texto, n):
    """Fragmento estable (crc32), igual en todos los workers (hash() de Python no lo es)."""
    return zlib.crc32(texto.encode("utf-8") if isinstance(texto, str) else texto) % n


def nombre_disparo(pane):
    return {0: "ANTICIPADO", 1: "A_TIEMPO", 2: "TARDIO"}.get(pane.timing, "DESCONOCIDO")


# ---------------------------------------------------------------------------
# 3. Oro P1/P2: resumen por minuto (en dos etapas)
# ---------------------------------------------------------------------------
class ResumirFragmento(beam.DoFn):
    """Etapa 1: un fragmento de viajes dentro de un minuto. Como cada viaje cae
    siempre en el mismo fragmento, los viajes distintos de fragmentos distintos
    no se repiten y se pueden sumar."""

    def process(self, kv, pane=beam.DoFn.PaneInfoParam):
        frag, eventos = kv
        viajes, facturacion, n, pickups, dropoffs = {}, 0.0, 0, 0, 0
        for ride_id, pasajeros, incremento, estado in eventos:
            viajes[ride_id] = pasajeros
            facturacion += incremento
            n += 1
            pickups += estado == "pickup"
            dropoffs += estado == "dropoff"
        yield {"frag": frag, "disparo": pane.index,
               "viajes_activos": len(viajes), "pasajeros": sum(viajes.values()),
               "facturacion": facturacion, "eventos": n, "pickups": pickups, "dropoffs": dropoffs}


class SumarFragmentos(beam.CombineFn):
    """Etapa 2: suma los (a lo sumo 16) resúmenes parciales del minuto. Si un
    fragmento disparó más de una vez (dato tardío, modo acumulativo), se queda
    con su último disparo para no contar dos veces."""

    def create_accumulator(self):
        return {}

    def add_input(self, acc, parcial):
        previo = acc.get(parcial["frag"])
        if previo is None or parcial["disparo"] >= previo["disparo"]:
            acc[parcial["frag"]] = parcial
        return acc

    def merge_accumulators(self, accs):
        total = {}
        for a in accs:
            for parcial in a.values():
                self.add_input(total, parcial)
        return total

    def extract_output(self, acc):
        partes = acc.values()
        return {
            "viajes_activos": sum(x["viajes_activos"] for x in partes),
            "pasajeros": sum(x["pasajeros"] for x in partes),
            "facturacion_usd": round(sum(x["facturacion"] for x in partes), 2),
            "eventos": sum(x["eventos"] for x in partes),
            "pickups": sum(x["pickups"] for x in partes),
            "dropoffs": sum(x["dropoffs"] for x in partes),
        }


class AgregarVentanaMinuto(beam.DoFn):
    def __init__(self, proyecto=None):
        self.registro = RegistroEstructurado(proyecto)
        self.correcciones = Metrics.counter("calidad", "correcciones_por_tardios")

    def setup(self):
        self.registro.abrir()

    def process(self, fila, w=beam.DoFn.WindowParam, pane=beam.DoFn.PaneInfoParam):
        fila = dict(fila)
        fila["minuto_inicio"] = ts_a_texto(w.start)
        fila["disparo"] = nombre_disparo(pane)
        fila["indice_disparo"] = pane.index
        fila["hora_proceso"] = ahora_rfc3339()
        if fila["disparo"] == "TARDIO":
            self.correcciones.inc()
        latencia = round(time.time() - w.end.micros / 1e6, 1)
        self.registro.escribir(
            "minuto_publicado",
            severidad="WARNING" if pane.index == 0 and latencia > 120 else "INFO",
            minuto=fila["minuto_inicio"], disparo=fila["disparo"], latencia_s=latencia,
            eventos=fila["eventos"], viajes_activos=fila["viajes_activos"])
        yield fila


# ---------------------------------------------------------------------------
# 4. Oro P3: resumen por viaje (ventana de sesión + GroupByKey)
# ---------------------------------------------------------------------------
class ResumirViaje(beam.DoFn):
    """Recibe (ride_id, puntos de la sesión). Un punto repetido (mismo
    point_idx) se cuenta una sola vez: deduplicación lógica por viaje."""

    def __init__(self):
        self.duplicados = Metrics.counter("calidad", "duplicados_descartados")

    def process(self, kv, pane=beam.DoFn.PaneInfoParam):
        ride_id, puntos = kv
        vistos, inicio, fin, tarifa, pasajeros, pickup, dropoff = set(), None, None, 0.0, 0, None, None
        for epoch, idx, estado, lat, lon, medidor, pas in puntos:
            if idx in vistos:
                if pane.index == 0:       # las correcciones releen el viaje entero: no contar dos veces
                    self.duplicados.inc()
                continue
            vistos.add(idx)
            inicio = epoch if inicio is None else min(inicio, epoch)
            fin = epoch if fin is None else max(fin, epoch)
            tarifa = max(tarifa, medidor)
            pasajeros = max(pasajeros, pas)
            if estado == "pickup":
                pickup = (lat, lon)
            elif estado == "dropoff":
                dropoff = (lat, lon)
        a_texto = lambda t: datetime.fromtimestamp(t, timezone.utc).isoformat()
        yield {
            "ride_id": ride_id,
            "inicio": a_texto(inicio),
            "fin": a_texto(fin),
            "duracion_s": round(fin - inicio, 1),
            "puntos": len(vistos),
            "tarifa_usd": round(tarifa, 2),
            "pasajeros": pasajeros,
            "pickup_lat": pickup[0] if pickup else None,
            "pickup_lon": pickup[1] if pickup else None,
            "dropoff_lat": dropoff[0] if dropoff else None,
            "dropoff_lon": dropoff[1] if dropoff else None,
            "viaje_completo": bool(pickup and dropoff),
            "disparo": nombre_disparo(pane),
            "indice_disparo": pane.index,
            "hora_proceso": ahora_rfc3339(),
        }


# ---------------------------------------------------------------------------
# 5. Bronce: un archivo comprimido por fragmento y ventana de 5 minutos
# ---------------------------------------------------------------------------
class EscribirBronce(beam.DoFn):
    """Escribe los mensajes crudos tal cual llegaron, en JSON por línea con gzip.
    Ruta particionada por día y hora: bronce/dt=AAAA-MM-DD/hora=HH/...
    El nombre es determinista: si Dataflow reintenta, reescribe el mismo archivo."""

    def __init__(self, destino):
        self.destino = destino
        self.archivos = Metrics.counter("bronce", "archivos_escritos")

    def process(self, kv, w=beam.DoFn.WindowParam, pane=beam.DoFn.PaneInfoParam):
        frag, mensajes = kv
        ini = w.start.to_utc_datetime()
        ruta = (f"{self.destino}/dt={ini:%Y-%m-%d}/hora={ini:%H}/"
                f"taxis-{ini:%H%M}-d{pane.index}-f{frag}.jsonl.gz")
        with FileSystems.create(ruta, compression_type=CompressionTypes.GZIP) as f:
            for m in mensajes:
                f.write(m if isinstance(m, bytes) else m.encode("utf-8"))
                f.write(b"\n")
        self.archivos.inc()
        yield ruta


def disparador():
    """Dispara cuando la marca de agua pasa el fin de la ventana y, después,
    una vez más por cada dato tardío que llegue dentro del retraso permitido."""
    return dict(
        trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
        allowed_lateness=Duration(seconds=RETRASO_PERMITIDO_S),
        accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
    )


# ---------------------------------------------------------------------------
# Armado del pipeline
# ---------------------------------------------------------------------------
def leer_muestra(p, archivo):
    """Modo prueba: lee la muestra del muestreo y usa el atributo ts como hora."""
    with open(archivo, encoding="utf-8") as f:
        mensajes = json.load(f)

    def con_hora(m):
        crudo = json.dumps(m["data"]).encode() if isinstance(m["data"], dict) else str(m["data"]).encode()
        ts_texto = str((m.get("attributes") or {}).get("ts") or m["data"].get("timestamp"))
        if ts_texto.replace(".", "").isdigit():          # milisegundos desde 1970
            segundos = float(ts_texto) / 1000
        else:                                            # texto ISO 8601 / RFC 3339
            segundos = datetime.fromisoformat(ts_texto.replace("Z", "+00:00")).timestamp()
        return window.TimestampedValue(crudo, Timestamp.of(segundos))

    return p | "Muestra local" >> beam.Create(mensajes) | "Hora del evento" >> beam.Map(con_hora)


def escribir(pcoll, nombre, tabla, args):
    if args.prueba:
        return (pcoll | f"{nombre} a JSON" >> beam.Map(json.dumps, ensure_ascii=False)
                      | f"{nombre} a archivo" >> beam.io.WriteToText(f"{args.salida_prueba}/{nombre}",
                                                                    file_name_suffix=".jsonl"))
    # Antes de escribir se vuelve a la ventana global con el disparador por defecto.
    # WriteToBigQuery agrupa internamente en lotes; si hereda el disparador
    # AfterWatermark de las ventanas de oro, dentro de la ventana global esa
    # marca de agua nunca llega y las filas no se escriben jamás (incidente 5).
    return (pcoll
            | f"{nombre}: ventana global" >> beam.WindowInto(
                window.GlobalWindows(), trigger=trigger.DefaultTrigger(),
                accumulation_mode=trigger.AccumulationMode.DISCARDING)
            | f"{nombre} a BigQuery" >> beam.io.WriteToBigQuery(
        table=f"{args.proyecto}:{tabla}",
        create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS))


def construir(p, args):
    # --- Lectura -----------------------------------------------------------
    if args.prueba:
        crudos = leer_muestra(p, args.prueba)
    else:
        crudos = p | "Leer Pub/Sub" >> beam.io.ReadFromPubSub(
            subscription=f"projects/{args.proyecto}/subscriptions/{args.suscripcion}",
            timestamp_attribute="ts")

    # --- BRONCE: todo el crudo, antes de cualquier regla --------------------
    destino_bronce = (f"{args.salida_prueba}/bronce" if args.prueba else f"gs://{args.bucket}/bronce")
    (crudos
     | "Bronce: ventana 5 min" >> beam.WindowInto(
         window.FixedWindows(VENTANA_BRONCE_S),
         trigger=trigger.AfterWatermark(late=trigger.AfterProcessingTime(60)),
         allowed_lateness=Duration(seconds=RETRASO_PERMITIDO_S),
         accumulation_mode=trigger.AccumulationMode.DISCARDING)
     | "Bronce: fragmento" >> beam.Map(lambda b: (fragmento(b, FRAGMENTOS_BRONCE), b))
     | "Bronce: agrupar" >> beam.GroupByKey()
     | "Bronce: escribir gzip" >> beam.ParDo(EscribirBronce(destino_bronce)))

    # --- Validación + dead-letter -------------------------------------------
    resultado = crudos | "Parsear y validar" >> beam.ParDo(ParsearYValidar()).with_outputs("errores", main="validos")
    escribir(resultado.errores, "dead_letter", "taxi_ops.dead_letter", args)

    # --- Deduplicación ------------------------------------------------------
    limpios = resultado.validos     # deduplicación: ver la sección 2

    # --- PLATA: solo inicio y fin de viaje ----------------------------------
    plata = (limpios
             | "Solo pickup y dropoff" >> beam.Filter(lambda e: e["ride_status"] != "enroute")
             | "Formato plata" >> beam.Map(lambda e: {**{k: v for k, v in e.items() if k != "epoch"},
                                                     "hora_proceso": ahora_rfc3339()}))
    escribir(plata, "plata_eventos", "taxi_plata.eventos", args)

    # --- ORO P1/P2: por minuto (fragmentos -> suma) -------------------------
    minuto = (limpios
              | "Ventana fija 1 min" >> beam.WindowInto(window.FixedWindows(VENTANA_FIJA_S), **disparador())
              | "Minuto: fragmento" >> beam.Map(lambda e: (fragmento(e["ride_id"], FRAGMENTOS_MINUTO),
                                                           (e["ride_id"], e["passenger_count"],
                                                            e["meter_increment"], e["ride_status"])))
              | "Minuto: agrupar" >> beam.GroupByKey()
              | "Minuto: resumir fragmento" >> beam.ParDo(ResumirFragmento())
              | "Minuto: sumar fragmentos" >> beam.CombineGlobally(SumarFragmentos()).without_defaults()
              | "Agregar minuto" >> beam.ParDo(AgregarVentanaMinuto(None if args.prueba else args.proyecto)))
    escribir(minuto, "oro_minuto", "taxi_oro.minuto", args)

    # --- ORO P3: por viaje (sesión) -----------------------------------------
    viajes = (limpios
              | "Clave ride_id" >> beam.Map(lambda e: (e["ride_id"], (
                  e["epoch"], e["point_idx"], e["ride_status"], e["latitude"], e["longitude"],
                  e["meter_reading"], e["passenger_count"])))
              | "Ventana de sesión" >> beam.WindowInto(window.Sessions(INTERVALO_SESION_S), **disparador())
              | "Viaje: agrupar" >> beam.GroupByKey()
              | "Viaje: resumir" >> beam.ParDo(ResumirViaje()))
    escribir(viajes, "oro_viajes", "taxi_oro.viajes", args)


def main():
    parser = argparse.ArgumentParser(description="Pipeline TFI taxis")
    parser.add_argument("--proyecto", help="ID del proyecto de Google Cloud")
    parser.add_argument("--bucket", help="Bucket para bronce (sin gs://)")
    parser.add_argument("--suscripcion", default="taxi-dataflow")
    parser.add_argument("--prueba", help="Archivo de muestra para correr sin nube")
    parser.add_argument("--salida_prueba", default="/tmp/prueba_pipeline")
    args, resto = parser.parse_known_args()

    opciones = PipelineOptions(resto, save_main_session=True)
    if not args.prueba:
        if not (args.proyecto and args.bucket):
            parser.error("--proyecto y --bucket son obligatorios fuera del modo prueba")
        opciones.view_as(StandardOptions).streaming = True

    p = beam.Pipeline(options=opciones)
    construir(p, args)
    resultado = p.run()
    if args.prueba:
        resultado.wait_until_finish()   # en Dataflow no esperamos: el trabajo de streaming no termina
        for c in resultado.metrics().query()["counters"]:
            print(f"{c.key.metric.name:28s} {c.committed}")


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    main()
