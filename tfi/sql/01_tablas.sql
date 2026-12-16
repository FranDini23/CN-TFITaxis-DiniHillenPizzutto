-- TFI Taxis - Tablas y vistas de plata, oro y operación.
-- PROYECTO se reemplaza por el ID real al ejecutar (ver tfi/despliegue/crear_tablas.sh).
-- Particionadas por día con vencimiento automático = retención del requerimiento no funcional.

-- PLATA: inicio y fin de cada viaje (retención 30 días)
CREATE TABLE IF NOT EXISTS `PROYECTO.taxi_plata.eventos` (
  ride_id STRING NOT NULL, point_idx INT64, ride_status STRING,
  hora_evento TIMESTAMP, latitude FLOAT64, longitude FLOAT64,
  meter_reading FLOAT64, meter_increment FLOAT64, passenger_count INT64,
  hora_proceso TIMESTAMP
)
PARTITION BY DATE(hora_evento)
CLUSTER BY ride_status
OPTIONS (partition_expiration_days = 30, description = 'Plata: pickups y dropoffs validados y deduplicados');

-- ORO P1/P2: un registro por minuto y por disparo (retención 90 días)
CREATE TABLE IF NOT EXISTS `PROYECTO.taxi_oro.minuto` (
  minuto_inicio TIMESTAMP, viajes_activos INT64, pasajeros INT64,
  facturacion_usd FLOAT64, eventos INT64, pickups INT64, dropoffs INT64,
  disparo STRING, indice_disparo INT64, hora_proceso TIMESTAMP
)
PARTITION BY DATE(minuto_inicio)
OPTIONS (partition_expiration_days = 90, description = 'Oro: viajes en curso, pasajeros y facturación por minuto');

-- ORO P3: un registro por viaje (sesión) y por disparo (retención 90 días)
CREATE TABLE IF NOT EXISTS `PROYECTO.taxi_oro.viajes` (
  ride_id STRING, inicio TIMESTAMP, fin TIMESTAMP, duracion_s FLOAT64, puntos INT64,
  tarifa_usd FLOAT64, pasajeros INT64,
  pickup_lat FLOAT64, pickup_lon FLOAT64, dropoff_lat FLOAT64, dropoff_lon FLOAT64,
  viaje_completo BOOL, disparo STRING, indice_disparo INT64, hora_proceso TIMESTAMP
)
PARTITION BY DATE(inicio)
OPTIONS (partition_expiration_days = 90, description = 'Oro: resumen de cada viaje (ventana de sesión)');

-- OPERACIÓN: dead-letter (retención 7 días)
CREATE TABLE IF NOT EXISTS `PROYECTO.taxi_ops.dead_letter` (
  motivo STRING, mensaje STRING, hora_evento TIMESTAMP, hora_proceso TIMESTAMP
)
PARTITION BY DATE(hora_proceso)
OPTIONS (partition_expiration_days = 7, description = 'Mensajes rechazados por validación, con motivo');

-- Vistas: con disparos acumulativos, el último disparo de cada ventana es el correcto.
CREATE OR REPLACE VIEW `PROYECTO.taxi_oro.v_minuto` AS
SELECT * EXCEPT (rn) FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY minuto_inicio
                               ORDER BY indice_disparo DESC, hora_proceso DESC) AS rn
  FROM `PROYECTO.taxi_oro.minuto`)
WHERE rn = 1;

CREATE OR REPLACE VIEW `PROYECTO.taxi_oro.v_hora` AS
SELECT TIMESTAMP_TRUNC(minuto_inicio, HOUR) AS hora,
       ROUND(SUM(facturacion_usd), 2) AS facturacion_usd,
       SUM(pickups) AS viajes_iniciados, SUM(dropoffs) AS viajes_terminados
FROM `PROYECTO.taxi_oro.v_minuto`
GROUP BY hora;

CREATE OR REPLACE VIEW `PROYECTO.taxi_oro.v_viajes` AS
SELECT * EXCEPT (rn) FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY ride_id, inicio
                               ORDER BY indice_disparo DESC, hora_proceso DESC) AS rn
  FROM `PROYECTO.taxi_oro.viajes`)
WHERE rn = 1;

-- Latencia de punta a punta (insumo del SLO: 95 % de los minutos en menos de 2 minutos)
CREATE OR REPLACE VIEW `PROYECTO.taxi_ops.v_latencia_minuto` AS
SELECT minuto_inicio,
       TIMESTAMP_DIFF(hora_proceso, TIMESTAMP_ADD(minuto_inicio, INTERVAL 1 MINUTE), SECOND) AS latencia_s
FROM `PROYECTO.taxi_oro.minuto`
WHERE indice_disparo = 0;

-- PLATA deduplicada: una fila por (ride_id, point_idx). Pub/Sub entrega "al menos una vez";
-- Dataflow descarta las reentregas con el mismo message_id y esta vista cubre el resto.
CREATE OR REPLACE VIEW `PROYECTO.taxi_plata.v_eventos` AS
SELECT * EXCEPT (rn) FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY ride_id, point_idx ORDER BY hora_proceso) AS rn
  FROM `PROYECTO.taxi_plata.eventos`)
WHERE rn = 1;

-- Control de calidad: duplicados lógicos que llegaron a plata
CREATE OR REPLACE VIEW `PROYECTO.taxi_ops.v_duplicados_plata` AS
SELECT DATE(hora_evento) AS dia, COUNT(1) AS filas,
       COUNT(DISTINCT CONCAT(ride_id, '|', CAST(point_idx AS STRING))) AS distintas,
       COUNT(1) - COUNT(DISTINCT CONCAT(ride_id, '|', CAST(point_idx AS STRING))) AS duplicados
FROM `PROYECTO.taxi_plata.eventos`
GROUP BY dia;
