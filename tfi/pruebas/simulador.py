#!/usr/bin/env python3
"""Generador propio de viajes: reproduce una hora real guardada de bronce en el topico propio.

  simulador.py normal    --proyecto P --topico T --datos CARPETA
  simulador.py invalidos --proyecto P --topico T --por_segundo 10 --segundos 2400

'normal' respeta el ritmo original (unos 400 mensajes por segundo), corre las horas al presente
y cambia los ride_id, para que los viajes no se mezclen con los de la corrida del 16 y 17/12.
Descarta los mensajes que el pipeline rechazaria: asi, en la prueba de mensajes invalidos, todo
rechazo es provocado.
"""
import argparse, glob, gzip, json, re, sys, time, uuid
from collections import Counter
from datetime import datetime, timedelta, timezone

CAJA = (40.45, 40.95, -74.30, -73.65)


def valido(r):
    try:
        return (r["ride_status"] in ("pickup", "enroute", "dropoff") and r["meter_reading"] >= 0
                and r["meter_increment"] >= 0 and 1 <= r["passenger_count"] <= 6
                and CAJA[0] <= r["latitude"] <= CAJA[1] and CAJA[2] <= r["longitude"] <= CAJA[3])
    except (KeyError, TypeError):
        return False


def tandas(carpeta):
    """Devuelve los archivos agrupados por ventana de 5 minutos, en orden."""
    grupos = {}
    for f in glob.glob(f"{carpeta}/**/taxis-*.jsonl.gz", recursive=True):
        grupos.setdefault(re.search(r"taxis-(\d{4})-", f).group(1), []).append(f)
    return [grupos[k] for k in sorted(grupos)]


def leer(archivos):
    filas = []
    for a in archivos:
        with gzip.open(a, "rt", encoding="utf-8") as f:
            for linea in f:
                try:
                    r = json.loads(linea)
                    if valido(r):
                        filas.append((datetime.fromisoformat(r["timestamp"]).timestamp(), r))
                except (ValueError, KeyError, TypeError):
                    continue
    filas.sort(key=lambda x: x[0])
    return filas


def reproducir(args, publicar):
    grupos = tandas(args.datos)
    if not grupos:
        sys.exit(f"No hay archivos taxis-*.jsonl.gz en {args.datos}")
    total, vuelta, aviso = 0, 0, time.time()
    while True:
        vuelta += 1
        marca, corrimiento = f"{int(time.time())}-{vuelta}", None
        for archivos in grupos:
            for t, r in leer(archivos):
                if corrimiento is None:
                    corrimiento = time.time() - t
                espera = t + corrimiento - time.time()
                if espera > 0:
                    time.sleep(min(espera, 30))
                hora = datetime.fromtimestamp(t + corrimiento, timezone.utc).isoformat()
                r["ride_id"] = str(uuid.uuid5(uuid.NAMESPACE_OID, r["ride_id"] + marca))
                r["timestamp"] = hora
                publicar(json.dumps(r).encode(), hora)
                total += 1
                if time.time() - aviso >= 60:
                    print(f"{datetime.now():%H:%M:%S} publicados: {total}", flush=True)
                    aviso = time.time()
                if args.segundos and time.time() - INICIO >= args.segundos:
                    return total


def invalido(i):
    base = {"ride_id": str(uuid.uuid4()), "point_idx": 1, "latitude": 40.75, "longitude": -73.98,
            "timestamp": datetime.now(timezone.utc).isoformat(), "meter_reading": 5.0,
            "meter_increment": 0.1, "ride_status": "enroute", "passenger_count": 1}
    tipo = i % 5
    if tipo == 0:
        return b"{esto no es un json"
    if tipo == 1:
        base.pop("ride_id")
    elif tipo == 2:
        base["meter_reading"] = -10.0
    elif tipo == 3:
        base["latitude"] = 0.0
    else:
        base["ride_status"] = "volando"
    return json.dumps(base).encode()


def inyectar(args, publicar):
    fin, i = INICIO + args.segundos, 0
    while time.time() < fin:
        publicar(invalido(i), datetime.now(timezone.utc).isoformat())
        i += 1
        time.sleep(1 / args.por_segundo)
    return i


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("modo", choices=["normal", "invalidos"])
    p.add_argument("--proyecto"); p.add_argument("--topico", default="taxi-propio")
    p.add_argument("--datos", default="sim_datos")
    p.add_argument("--por_segundo", type=float, default=10)
    p.add_argument("--segundos", type=float, default=0, help="0 = sin limite (solo modo normal)")
    p.add_argument("--simulacro", action="store_true", help="no publica, solo cuenta")
    a = p.parse_args()
    INICIO = time.time()
    if a.modo == "invalidos" and a.segundos <= 0:
        a.segundos = 2400
    if a.simulacro:
        n = (reproducir if a.modo == "normal" else inyectar)(a, lambda d, ts: None)
    else:
        from google.cloud import pubsub_v1
        cliente = pubsub_v1.PublisherClient(pubsub_v1.types.BatchSettings(max_messages=200, max_latency=0.1))
        ruta, errores = cliente.topic_path(a.proyecto, a.topico), Counter()

        def revisar(fut):
            if fut.exception():
                errores[str(fut.exception())[:150]] += 1
                if sum(errores.values()) in (1, 100, 10000):
                    print("ERROR al publicar:", dict(errores), flush=True)

        n = (reproducir if a.modo == "normal" else inyectar)(
            a, lambda d, ts: cliente.publish(ruta, d, ts=ts).add_done_callback(revisar))
        cliente.stop()
    print(f"Terminado: {n} mensajes", flush=True)
