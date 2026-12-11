"""
TFI Computación en la Nube 2026 - Pipeline ETL en streaming (taxis de Nueva York)
Grupo: Dini Domijan Francisco, Hillen Ignacio, Pizzutto Dip Isa Luciano

Flujo (arquitectura medallion):

  Pub/Sub (suscripción propia)
     │  hora del evento = atributo "ts"  (marca de agua = hora real del evento)
     ├──► BRONCE: mensaje crudo, sin tocar ─► GCS gs://BUCKET/bronce/ (archivos cada 5 min)
     ▼
  Parseo y validación ──► errores ─► BigQuery taxi_ops.dead_letter
     ▼
  Deduplicación por (ride_id, point_idx)
     ├──► PLATA: solo pickup y dropoff ─► BigQuery taxi_plata.eventos
     ├──► ORO P1/P2: ventanas fijas de 1 min ─► BigQuery taxi_oro.minuto
     └──► ORO P3: ventanas de sesión por ride_id (2 min) ─► BigQuery taxi_oro.viajes

Modo prueba (sin nube): --prueba ARCHIVO.json lee la muestra del muestreo
y escribe los resultados en archivos locales en vez de GCS/BigQuery.
"""

import argparse
import json
import logging
from datetime import datetime, timezone

import apache_beam as beam
from apache_beam.coders import BooleanCoder
from apache_beam.io import fileio
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.pvalue import TaggedOutput
from apache_beam.transforms import trigger, window
from apache_beam.transforms.userstate import (ReadModifyWriteStateSpec, TimerSpec,
                                              on_timer)
from apache_beam.transforms.timeutil import TimeDomain
from apache_beam.utils.timestamp import Duration, Timestamp

# ---------------------------------------------------------------------------
# Parámetros de negocio (justificados en el ADR-003 con los datos del muestreo)
# ---------------------------------------------------------------------------
VENTANA_FIJA_S = 60            # P1 y P2: "por minuto"
INTERVALO_SESION_S = 300       # P3: hueco máximo medido = 196 s (p99 = 31 s)
RETRASO_PERMITIDO_S = 120      # máximo retraso observado = 26 s
DEDUP_RETENCION_S = 600        # cuánto tiempo recordamos un (ride_id, point_idx)
VENTANA_BRONCE_S = 300         # un archivo de bronce cada 5 minutos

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
# 1. Parseo y validación (con dead-letter)
# ---------------------------------------------------------------------------
class ParsearYValidar(beam.DoFn):
    """Convierte el JSON crudo en un registro limpio.
    Lo que no se puede usar va a la salida 'errores' con el motivo."""

    def __init__(self):
        self.validos = Metrics.counter("calidad", "mensajes_validos")
        self.leidos = Metrics.counter("calidad", "mensajes_leidos")
        self.por_motivo = {}

    def _error(self, motivo, crudo, ts):
        if motivo not in self.por_motivo:
            self.por_motivo[motivo] = Metrics.counter("calidad", "error_" + motivo)
        self.por_motivo[motivo].inc()
        return TaggedOutput("errores", {
            "motivo": motivo,
            "mensaje": crudo[:10000],
            "hora_evento": ts_a_texto(ts) if ts is not None else None,
            "hora_proceso": ahora_rfc3339(),
        })

    def process(self, crudo, ts=beam.DoFn.TimestampParam):
        self.leidos.inc()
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
# 2. Deduplicación con estado (Pub/Sub entrega "al menos una vez")
# ---------------------------------------------------------------------------
class Deduplicar(beam.DoFn):
    """Recibe (clave, evento). Deja pasar la primera vez que ve la clave y
    descarta las repeticiones durante DEDUP_RETENCION_S segundos."""

    VISTO = ReadModifyWriteStateSpec("visto", BooleanCoder())
    LIMPIEZA = TimerSpec("limpieza", TimeDomain.REAL_TIME)

    def __init__(self):
        self.duplicados = Metrics.counter("calidad", "duplicados_descartados")

    def process(self, elemento, visto=beam.DoFn.StateParam(VISTO),
                limpieza=beam.DoFn.TimerParam(LIMPIEZA)):
        _, ev = elemento
        if visto.read():
            self.duplicados.inc()
            return
        visto.write(True)
        limpieza.set(Timestamp.now() + Duration(seconds=DEDUP_RETENCION_S))
        yield ev

    @on_timer(LIMPIEZA)
    def limpiar(self, visto=beam.DoFn.StateParam(VISTO)):
        visto.clear()   # libera memoria: la clave ya no se va a repetir


# ---------------------------------------------------------------------------
# 3. Oro P1/P2: resumen por minuto
# ---------------------------------------------------------------------------
class ResumenMinuto(beam.CombineFn):
    """Acumulador: {ride_id: pasajeros}, suma de incrementos, contadores."""

    def create_accumulator(self):
        return {"viajes": {}, "facturacion": 0.0, "eventos": 0, "pickups": 0, "dropoffs": 0}

    def add_input(self, acc, ev):
        acc["viajes"][ev["ride_id"]] = ev["passenger_count"]
        acc["facturacion"] += ev["meter_increment"]
        acc["eventos"] += 1
        acc["pickups"] += ev["ride_status"] == "pickup"
        acc["dropoffs"] += ev["ride_status"] == "dropoff"
        return acc

    def merge_accumulators(self, accs):
        total = self.create_accumulator()
        for a in accs:
            total["viajes"].update(a["viajes"])
            for k in ("facturacion", "eventos", "pickups", "dropoffs"):
                total[k] += a[k]
        return total

    def extract_output(self, acc):
        return {
            "viajes_activos": len(acc["viajes"]),
            "pasajeros": sum(acc["viajes"].values()),
            "facturacion_usd": round(acc["facturacion"], 2),
            "eventos": acc["eventos"],
            "pickups": acc["pickups"],
            "dropoffs": acc["dropoffs"],
        }


class AgregarVentanaMinuto(beam.DoFn):
    def process(self, fila, w=beam.DoFn.WindowParam, pane=beam.DoFn.PaneInfoParam):
        fila = dict(fila)
        fila["minuto_inicio"] = ts_a_texto(w.start)
        fila["disparo"] = {0: "ANTICIPADO", 1: "A_TIEMPO", 2: "TARDIO"}.get(pane.timing, "DESCONOCIDO")
        fila["indice_disparo"] = pane.index
        fila["hora_proceso"] = ahora_rfc3339()
        yield fila


# ---------------------------------------------------------------------------
# 4. Oro P3: resumen por viaje (ventana de sesión)
# ---------------------------------------------------------------------------
class ResumenViaje(beam.CombineFn):
    def create_accumulator(self):
        return {"inicio": None, "fin": None, "puntos": 0, "tarifa": 0.0, "pasajeros": 0,
                "pickup": None, "dropoff": None}

    def add_input(self, acc, ev):
        t = ev["epoch"]
        acc["inicio"] = t if acc["inicio"] is None else min(acc["inicio"], t)
        acc["fin"] = t if acc["fin"] is None else max(acc["fin"], t)
        acc["puntos"] += 1
        acc["tarifa"] = max(acc["tarifa"], ev["meter_reading"])
        acc["pasajeros"] = max(acc["pasajeros"], ev["passenger_count"])
        if ev["ride_status"] in ("pickup", "dropoff"):
            acc[ev["ride_status"]] = (ev["latitude"], ev["longitude"])
        return acc

    def merge_accumulators(self, accs):
        total = self.create_accumulator()
        for a in accs:
            if a["inicio"] is None:
                continue
            total["inicio"] = a["inicio"] if total["inicio"] is None else min(total["inicio"], a["inicio"])
            total["fin"] = a["fin"] if total["fin"] is None else max(total["fin"], a["fin"])
            total["puntos"] += a["puntos"]
            total["tarifa"] = max(total["tarifa"], a["tarifa"])
            total["pasajeros"] = max(total["pasajeros"], a["pasajeros"])
            total["pickup"] = total["pickup"] or a["pickup"]
            total["dropoff"] = total["dropoff"] or a["dropoff"]
        return total

    def extract_output(self, acc):
        return acc


class FormatearViaje(beam.DoFn):
    def process(self, kv, pane=beam.DoFn.PaneInfoParam):
        ride_id, a = kv
        a_texto = lambda t: datetime.fromtimestamp(t, timezone.utc).isoformat()
        yield {
            "ride_id": ride_id,
            "inicio": a_texto(a["inicio"]),
            "fin": a_texto(a["fin"]),
            "duracion_s": round(a["fin"] - a["inicio"], 1),
            "puntos": a["puntos"],
            "tarifa_usd": round(a["tarifa"], 2),
            "pasajeros": a["pasajeros"],
            "pickup_lat": a["pickup"][0] if a["pickup"] else None,
            "pickup_lon": a["pickup"][1] if a["pickup"] else None,
            "dropoff_lat": a["dropoff"][0] if a["dropoff"] else None,
            "dropoff_lon": a["dropoff"][1] if a["dropoff"] else None,
            "viaje_completo": bool(a["pickup"] and a["dropoff"]),
            "disparo": {0: "ANTICIPADO", 1: "A_TIEMPO", 2: "TARDIO"}.get(pane.timing, "DESCONOCIDO"),
            "indice_disparo": pane.index,
            "hora_proceso": ahora_rfc3339(),
        }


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
    return pcoll | f"{nombre} a BigQuery" >> beam.io.WriteToBigQuery(
        table=f"{args.proyecto}:{tabla}",
        create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS)


def construir(p, args):
    # --- Lectura -----------------------------------------------------------
    if args.prueba:
        crudos = leer_muestra(p, args.prueba)
    else:
        crudos = p | "Leer Pub/Sub" >> beam.io.ReadFromPubSub(
            subscription=f"projects/{args.proyecto}/subscriptions/{args.suscripcion}",
            timestamp_attribute="ts")

    # --- BRONCE: todo el crudo, antes de cualquier regla --------------------
    bronce = (crudos
              | "Bronce: ventana 5 min" >> beam.WindowInto(window.FixedWindows(VENTANA_BRONCE_S))
              | "Bronce: a texto" >> beam.Map(lambda b: b.decode("utf-8", errors="replace")))
    if args.prueba:
        bronce | "Bronce a archivo" >> beam.io.WriteToText(f"{args.salida_prueba}/bronce", file_name_suffix=".jsonl")
    else:
        bronce | "Bronce a GCS" >> fileio.WriteToFiles(
            path=f"gs://{args.bucket}/bronce/",
            file_naming=fileio.default_file_naming(prefix="taxis", suffix=".jsonl"),
            shards=2)

    # --- Validación + dead-letter -------------------------------------------
    resultado = crudos | "Parsear y validar" >> beam.ParDo(ParsearYValidar()).with_outputs("errores", main="validos")
    escribir(resultado.errores, "dead_letter", "taxi_ops.dead_letter", args)

    # --- Deduplicación ------------------------------------------------------
    limpios = (resultado.validos
               | "Clave ride_id|point_idx" >> beam.Map(lambda e: (f"{e['ride_id']}|{e['point_idx']}", e))
               | "Deduplicar" >> beam.ParDo(Deduplicar()))

    # --- PLATA: solo inicio y fin de viaje ----------------------------------
    plata = (limpios
             | "Solo pickup y dropoff" >> beam.Filter(lambda e: e["ride_status"] != "enroute")
             | "Formato plata" >> beam.Map(lambda e: {**{k: v for k, v in e.items() if k != "epoch"},
                                                     "hora_proceso": ahora_rfc3339()}))
    escribir(plata, "plata_eventos", "taxi_plata.eventos", args)

    # --- ORO P1/P2: por minuto ----------------------------------------------
    minuto = (limpios
              | "Ventana fija 1 min" >> beam.WindowInto(window.FixedWindows(VENTANA_FIJA_S), **disparador())
              | "Resumen por minuto" >> beam.CombineGlobally(ResumenMinuto()).without_defaults()
              | "Agregar minuto" >> beam.ParDo(AgregarVentanaMinuto()))
    escribir(minuto, "oro_minuto", "taxi_oro.minuto", args)

    # --- ORO P3: por viaje (sesión) -----------------------------------------
    viajes = (limpios
              | "Clave ride_id" >> beam.Map(lambda e: (e["ride_id"], e))
              | "Ventana de sesión" >> beam.WindowInto(window.Sessions(INTERVALO_SESION_S), **disparador())
              | "Resumen por viaje" >> beam.CombinePerKey(ResumenViaje())
              | "Formato viaje" >> beam.ParDo(FormatearViaje()))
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
