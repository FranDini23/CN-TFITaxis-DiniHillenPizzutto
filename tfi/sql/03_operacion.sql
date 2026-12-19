-- TFI Taxis - Lotes, controles de calidad y reproceso. Los llama Workflows.
-- PROYECTO y BUCKET se reemplazan al ejecutar (ver tfi/1_preparar.sh).

CREATE TABLE IF NOT EXISTS `PROYECTO.taxi_oro.metricas_hora` (
  hora TIMESTAMP, minutos INT64, viajes_promedio FLOAT64, pasajeros_promedio FLOAT64,
  facturacion_usd FLOAT64, eventos INT64, inicios INT64, fines INT64,
  latencia_mediana_s INT64, latencia_maxima_s INT64, calculado TIMESTAMP
) OPTIONS (description = 'Oro: metricas por hora calculadas por lotes');

CREATE TABLE IF NOT EXISTS `PROYECTO.taxi_ops.calidad_historial` (
  desde TIMESTAMP, hasta TIMESTAMP, control STRING, valor FLOAT64,
  limite FLOAT64, criterio STRING, estado STRING, evaluado TIMESTAMP
) OPTIONS (description = 'Resultado de los cinco controles de calidad en cada corrida del lote');

CREATE TABLE IF NOT EXISTS `PROYECTO.taxi_oro.minuto_reproceso` (
  minuto_inicio TIMESTAMP, viajes_activos INT64, pasajeros INT64, facturacion_usd FLOAT64,
  eventos INT64, reprocesado TIMESTAMP
) OPTIONS (description = 'Minutos recalculados desde bronce');

-- 1) Lote horario: se puede repetir sin duplicar (borra y vuelve a escribir el periodo)
CREATE OR REPLACE PROCEDURE `PROYECTO.taxi_oro.lote_horario`(desde TIMESTAMP, hasta TIMESTAMP)
BEGIN
  DELETE FROM `PROYECTO.taxi_oro.metricas_hora` AS t WHERE t.hora >= TIMESTAMP_TRUNC(desde, HOUR) AND t.hora < hasta;
  INSERT INTO `PROYECTO.taxi_oro.metricas_hora`
  SELECT TIMESTAMP_TRUNC(m.minuto_inicio, HOUR) AS hora, COUNT(1) AS minutos,
         ROUND(AVG(m.viajes_activos), 1), ROUND(AVG(m.pasajeros), 1), ROUND(SUM(m.facturacion_usd), 2),
         SUM(m.eventos), SUM(m.pickups), SUM(m.dropoffs),
         APPROX_QUANTILES(l.latencia_s, 100)[OFFSET(50)], MAX(l.latencia_s), CURRENT_TIMESTAMP()
  FROM `PROYECTO.taxi_oro.v_minuto` AS m
  LEFT JOIN (SELECT minuto_inicio, MAX(latencia_s) AS latencia_s
             FROM `PROYECTO.taxi_ops.v_latencia_minuto` GROUP BY minuto_inicio) AS l
    ON l.minuto_inicio = m.minuto_inicio
  WHERE m.minuto_inicio >= desde AND m.minuto_inicio < hasta
  GROUP BY hora;
END;

-- 2) Los cinco controles de calidad de un periodo
CREATE OR REPLACE PROCEDURE `PROYECTO.taxi_ops.control_calidad`(desde TIMESTAMP, hasta TIMESTAMP)
BEGIN
  INSERT INTO `PROYECTO.taxi_ops.calidad_historial`
  WITH m AS (
    SELECT COUNT(1) AS minutos, SUM(eventos) AS eventos, SUM(pickups) AS inicios, SUM(dropoffs) AS fines
    FROM `PROYECTO.taxi_oro.v_minuto` WHERE minuto_inicio >= desde AND minuto_inicio < hasta),
  d AS (
    SELECT COUNT(1) AS rechazados FROM `PROYECTO.taxi_ops.dead_letter`
    WHERE hora_evento >= desde AND hora_evento < hasta),
  p AS (
    SELECT COUNT(1) AS filas, COUNT(DISTINCT CONCAT(ride_id, '|', CAST(point_idx AS STRING))) AS distintas
    FROM `PROYECTO.taxi_plata.eventos` WHERE hora_evento >= desde AND hora_evento < hasta),
  v AS (
    SELECT COUNT(1) AS viajes,
           COUNTIF(duracion_min <= 0 OR duracion_min > 180 OR tarifa_usd <= 0 OR tarifa_usd > 500
                   OR distrito_origen IS NULL) AS raros
    FROM `PROYECTO.taxi_oro.v_viajes_zonas` WHERE inicio >= desde AND inicio < hasta),
  c AS (
    SELECT 'Completitud: minutos con dato' AS control,
           SAFE_DIVIDE(m.minutos, TIMESTAMP_DIFF(hasta, desde, MINUTE)) AS valor, 0.99 AS limite, 'minimo' AS criterio FROM m
    UNION ALL
    SELECT 'Validez: mensajes rechazados', SAFE_DIVIDE(d.rechazados, d.rechazados + m.eventos), 0.005, 'maximo' FROM m, d
    UNION ALL
    SELECT 'Unicidad: duplicados en plata', 1 - SAFE_DIVIDE(p.distintas, p.filas), 0.001, 'maximo' FROM p
    UNION ALL
    SELECT 'Consistencia: inicios contra fines', SAFE_DIVIDE(ABS(m.inicios - m.fines), m.inicios), 0.05, 'maximo' FROM m
    UNION ALL
    SELECT 'Rangos: viajes con valores raros', SAFE_DIVIDE(v.raros, v.viajes), 0.01, 'maximo' FROM v)
  SELECT desde, hasta, control, ROUND(valor, 5), limite, criterio,
         CASE WHEN valor IS NULL THEN 'SIN DATOS'
              WHEN criterio = 'minimo' AND valor >= limite THEN 'OK'
              WHEN criterio = 'maximo' AND valor <= limite THEN 'OK'
              ELSE 'ALERTA' END,
         CURRENT_TIMESTAMP()
  FROM c;
END;

-- 3) Reproceso de una hora desde los datos crudos de bronce, con las mismas reglas del pipeline.
--    Escribe en una tabla aparte; v_comparacion_reproceso la compara contra oro.
CREATE OR REPLACE PROCEDURE `PROYECTO.taxi_oro.reprocesar_hora`(carpeta STRING, inicio TIMESTAMP)
OPTIONS (strict_mode = FALSE)
BEGIN
  DECLARE ruta STRING DEFAULT FORMAT('gs://BUCKET/%s/dt=%s/hora=%s/*.jsonl.gz', carpeta,
    FORMAT_TIMESTAMP('%Y-%m-%d', inicio), FORMAT_TIMESTAMP('%H', inicio));
  EXECUTE IMMEDIATE FORMAT("""
    CREATE OR REPLACE EXTERNAL TABLE `PROYECTO.taxi_ops.bronce_externa` (
      ride_id STRING, point_idx INT64, latitude FLOAT64, longitude FLOAT64, `timestamp` STRING,
      meter_reading FLOAT64, meter_increment FLOAT64, ride_status STRING, passenger_count INT64)
    OPTIONS (format = 'NEWLINE_DELIMITED_JSON', compression = 'GZIP', ignore_unknown_values = TRUE,
             max_bad_records = 100000, uris = ['%s'])""", ruta);
  DELETE FROM `PROYECTO.taxi_oro.minuto_reproceso` AS t
  WHERE t.minuto_inicio >= inicio AND t.minuto_inicio < TIMESTAMP_ADD(inicio, INTERVAL 1 HOUR);
  INSERT INTO `PROYECTO.taxi_oro.minuto_reproceso`
  WITH validos AS (
    SELECT ride_id, meter_increment, passenger_count,
           TIMESTAMP_TRUNC(SAFE_CAST(`timestamp` AS TIMESTAMP), MINUTE) AS minuto
    FROM `PROYECTO.taxi_ops.bronce_externa`
    WHERE ride_id IS NOT NULL AND point_idx IS NOT NULL
      AND ride_status IN ('pickup', 'enroute', 'dropoff')
      AND meter_reading >= 0 AND meter_increment >= 0
      AND passenger_count BETWEEN 1 AND 6
      AND latitude BETWEEN 40.45 AND 40.95 AND longitude BETWEEN -74.30 AND -73.65),
  por_viaje AS (
    SELECT minuto, ride_id, MAX(passenger_count) AS pasajeros, SUM(meter_increment) AS facturacion, COUNT(1) AS eventos
    FROM validos GROUP BY minuto, ride_id)
  SELECT minuto, COUNT(1), SUM(pasajeros), ROUND(SUM(facturacion), 2), SUM(eventos), CURRENT_TIMESTAMP()
  FROM por_viaje
  WHERE minuto >= inicio AND minuto < TIMESTAMP_ADD(inicio, INTERVAL 1 HOUR)
  GROUP BY minuto;
END;

CREATE OR REPLACE VIEW `PROYECTO.taxi_oro.v_comparacion_reproceso` AS
SELECT r.minuto_inicio, o.eventos AS eventos_oro, r.eventos AS eventos_reproceso,
       r.eventos - o.eventos AS diferencia_eventos,
       o.viajes_activos AS viajes_oro, r.viajes_activos AS viajes_reproceso,
       o.facturacion_usd AS facturacion_oro, r.facturacion_usd AS facturacion_reproceso
FROM `PROYECTO.taxi_oro.minuto_reproceso` AS r
LEFT JOIN `PROYECTO.taxi_oro.v_minuto` AS o ON o.minuto_inicio = r.minuto_inicio;

-- 4) Mapa del tablero: puntos de origen agrupados cada 1 km aproximadamente
CREATE OR REPLACE VIEW `PROYECTO.taxi_oro.v_mapa_origenes` AS
SELECT FORMAT('%.2f,%.2f', pickup_lat, pickup_lon) AS origen, COUNT(1) AS viajes,
       ROUND(AVG(duracion_s) / 60, 1) AS duracion_prom_min, ROUND(AVG(tarifa_usd), 2) AS tarifa_prom_usd
FROM `PROYECTO.taxi_oro.v_viajes`
WHERE viaje_completo
GROUP BY origen;
