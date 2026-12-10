#!/usr/bin/env python3
"""TFI Computación en la Nube - Consigna 1: muestreo del tópico taxirides-realtime.

Lee de una suscripción propia durante N segundos y calcula:
  - esquema (campos y atributos presentes)
  - mensajes/s y bytes/s
  - distribución por ride_status
  - retraso entre la hora del evento y la hora de publicación
  - anomalías: duplicados, eventos desordenados y valores fuera de rango
  - intervalo entre puntos de un mismo viaje (para dimensionar la ventana de sesión)

Uso: python3 muestreo_topico.py PROJECT_ID SUSCRIPCION [SEGUNDOS] [ARCHIVO_SALIDA]
"""
import collections
import json
import statistics
import sys
import threading
import time
from datetime import datetime, timezone

from google.cloud import pubsub_v1

PROJECT = sys.argv[1]
SUB = sys.argv[2]
SEGUNDOS = int(sys.argv[3]) if len(sys.argv) > 3 else 600
SALIDA = sys.argv[4] if len(sys.argv) > 4 else "muestreo_resultado.json"

# Caja aproximada de la ciudad de Nueva York (para detectar coordenadas fuera de rango)
NY = {"lat_min": 40.45, "lat_max": 40.95, "lon_min": -74.30, "lon_max": -73.65}
ESTADOS_VALIDOS = {"pickup", "enroute", "dropoff"}

lock = threading.Lock()
msgs_por_seg = collections.Counter()      # clave: segundo de publicación
bytes_por_seg = collections.Counter()
por_estado = collections.Counter()
campos = collections.Counter()
atributos = collections.Counter()
invalidos = collections.Counter()
fuera_rango = collections.Counter()
retrasos = []                             # hora de publicación - hora del evento (segundos)
intervalos = []                           # segundos entre puntos consecutivos de un mismo viaje
vistos = set()                            # hash de (ride_id, point_idx) para detectar duplicados
ultimo_idx = {}                           # ride_id -> mayor point_idx visto
ultimo_ts = {}                            # ride_id -> hora del último evento visto
viajes_con_pickup, viajes_con_dropoff = set(), set()
muestra = []
cont = {"total": 0, "bytes": 0, "duplicados": 0, "desordenados": 0}
MAX_LISTA = 1_500_000


def a_fecha(texto):
    fecha = datetime.fromisoformat(texto.replace("Z", "+00:00"))
    return fecha if fecha.tzinfo else fecha.replace(tzinfo=timezone.utc)


def es_numero(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def procesar(msg):
    datos, publicado = msg.data, msg.publish_time
    seg = int(publicado.timestamp())
    with lock:
        cont["total"] += 1
        cont["bytes"] += len(datos)
        msgs_por_seg[seg] += 1
        bytes_por_seg[seg] += len(datos)
        for clave in msg.attributes:
            atributos[clave] += 1
        try:
            r = json.loads(datos)
        except ValueError:
            invalidos["json_invalido"] += 1
            msg.ack()
            return
        for clave in r:
            campos[clave] += 1
        if len(muestra) < 200:
            muestra.append({"data": r, "attributes": dict(msg.attributes),
                            "publish_time": publicado.isoformat()})
        estado = r.get("ride_status")
        por_estado[estado if estado else "SIN_ESTADO"] += 1

        evento = None
        try:
            evento = a_fecha(r["timestamp"])
            if len(retrasos) < MAX_LISTA:
                retrasos.append((publicado - evento).total_seconds())
        except (KeyError, TypeError, ValueError):
            invalidos["timestamp_invalido"] += 1

        rid, idx = r.get("ride_id"), r.get("point_idx")
        h = hash((rid, idx))
        if h in vistos:
            cont["duplicados"] += 1
        else:
            vistos.add(h)
        if rid is not None and isinstance(idx, int):
            previo = ultimo_idx.get(rid)
            if previo is not None and idx < previo:
                cont["desordenados"] += 1
            ultimo_idx[rid] = idx if previo is None else max(idx, previo)
            if evento is not None:
                ts_prev = ultimo_ts.get(rid)
                if ts_prev is not None and evento > ts_prev and len(intervalos) < MAX_LISTA:
                    intervalos.append((evento - ts_prev).total_seconds())
                if ts_prev is None or evento > ts_prev:
                    ultimo_ts[rid] = evento
        if estado == "pickup":
            viajes_con_pickup.add(rid)
        elif estado == "dropoff":
            viajes_con_dropoff.add(rid)

        lat, lon = r.get("latitude"), r.get("longitude")
        if not (es_numero(lat) and es_numero(lon) and NY["lat_min"] <= lat <= NY["lat_max"]
                and NY["lon_min"] <= lon <= NY["lon_max"]):
            fuera_rango["coordenadas_fuera_de_NY"] += 1
        if not es_numero(r.get("meter_reading")) or r["meter_reading"] < 0:
            fuera_rango["meter_reading_negativo_o_ausente"] += 1
        if es_numero(r.get("meter_increment")) and r["meter_increment"] < 0:
            fuera_rango["meter_increment_negativo"] += 1
        pasajeros = r.get("passenger_count")
        if not isinstance(pasajeros, int) or not 1 <= pasajeros <= 6:
            fuera_rango["passenger_count_fuera_de_1_a_6"] += 1
        if estado not in ESTADOS_VALIDOS:
            fuera_rango["ride_status_desconocido"] += 1
    msg.ack()


def percentiles(valores):
    if not valores:
        return {}
    v = sorted(valores)
    p = lambda q: v[min(len(v) - 1, int(q * len(v)))]
    return {"min": v[0], "p50": p(0.50), "p95": p(0.95), "p99": p(0.99), "max": v[-1],
            "promedio": statistics.fmean(v), "n": len(v)}


def main():
    cliente = pubsub_v1.SubscriberClient()
    ruta = cliente.subscription_path(PROJECT, SUB)
    control = pubsub_v1.types.FlowControl(max_messages=5000)
    futuro = cliente.subscribe(ruta, callback=procesar, flow_control=control)
    inicio = time.time()
    print(f"Muestreando {ruta} durante {SEGUNDOS} s...", flush=True)
    try:
        while time.time() - inicio < SEGUNDOS:
            time.sleep(30)
            with lock:
                print(f"  {int(time.time() - inicio):>4} s | mensajes: {cont['total']:,} | "
                      f"MB: {cont['bytes'] / 1e6:,.1f}", flush=True)
    finally:
        futuro.cancel()
        try:
            futuro.result(timeout=30)
        except Exception:
            pass
        cliente.close()
    duracion = time.time() - inicio

    with lock:
        # Se descartan el primer y el último segundo (incompletos)
        segundos = sorted(msgs_por_seg)[1:-1]
        mps = [msgs_por_seg[s] for s in segundos]
        bps = [bytes_por_seg[s] for s in segundos]
        total = cont["total"]
        resultado = {
            "proyecto": PROJECT, "suscripcion": SUB,
            "inicio_utc": datetime.fromtimestamp(inicio, timezone.utc).isoformat(),
            "duracion_s": round(duracion, 1),
            "mensajes_recibidos": total,
            "mb_recibidos": round(cont["bytes"] / 1e6, 2),
            "tasa_recepcion_msgs_s": round(total / duracion, 1),
            "por_segundo_de_publicacion": {
                "msgs_s": percentiles(mps),
                "bytes_s": percentiles(bps),
                "tamano_medio_mensaje_bytes": round(cont["bytes"] / total, 1) if total else None,
            },
            "esquema": {"campos": dict(campos), "atributos": dict(atributos)},
            "distribucion_ride_status": {k: {"mensajes": n, "porcentaje": round(100 * n / total, 2)}
                                         for k, n in por_estado.most_common()},
            "retraso_publicacion_menos_evento_s": percentiles(retrasos),
            "eventos_con_hora_posterior_a_la_publicacion": sum(1 for x in retrasos if x < 0),
            "intervalo_entre_puntos_de_un_viaje_s": percentiles(intervalos),
            "anomalias": {
                "duplicados_ride_id_point_idx": cont["duplicados"],
                "desordenados_point_idx_menor_al_ya_visto": cont["desordenados"],
                "invalidos": dict(invalidos),
                "fuera_de_rango": dict(fuera_rango),
            },
            "viajes": {
                "distintos": len(ultimo_idx),
                "con_pickup_en_la_muestra": len(viajes_con_pickup),
                "con_dropoff_en_la_muestra": len(viajes_con_dropoff),
                "con_pickup_y_dropoff": len(viajes_con_pickup & viajes_con_dropoff),
            },
            "muestra_mensajes": muestra[:20],
        }
    with open(SALIDA, "w", encoding="utf-8") as f:
        json.dump(resultado, f, ensure_ascii=False, indent=2, default=str)
    with open(SALIDA.replace(".json", "_muestra200.json"), "w", encoding="utf-8") as f:
        json.dump(muestra, f, ensure_ascii=False, indent=2, default=str)
    resumen = {k: v for k, v in resultado.items() if k != "muestra_mensajes"}
    print(json.dumps(resumen, ensure_ascii=False, indent=2, default=str))
    print(f"\nResultado completo en {SALIDA}")


if __name__ == "__main__":
    main()