CREATE OR REPLACE VIEW `PROYECTO.taxi_oro.v_viajes_zonas` AS
WITH v AS (
  SELECT ride_id, inicio, fin, duracion_s, puntos, tarifa_usd, pasajeros,
         pickup_lat, pickup_lon, dropoff_lat, dropoff_lon
  FROM `PROYECTO.taxi_oro.v_viajes`
  WHERE viaje_completo
),
o AS (
  SELECT v.ride_id, v.inicio, z.zone_name AS zona_origen, z.borough AS distrito_origen
  FROM v JOIN `PROYECTO.taxi_oro.zonas` z
    ON ST_CONTAINS(z.geom, ST_GEOGPOINT(v.pickup_lon, v.pickup_lat))
  WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY v.ride_id, v.inicio) = 1
),
d AS (
  SELECT v.ride_id, v.inicio, z.zone_name AS zona_destino, z.borough AS distrito_destino
  FROM v JOIN `PROYECTO.taxi_oro.zonas` z
    ON ST_CONTAINS(z.geom, ST_GEOGPOINT(v.dropoff_lon, v.dropoff_lat))
  WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (PARTITION BY v.ride_id, v.inicio) = 1
)
SELECT v.ride_id, v.inicio, v.fin, v.duracion_s, ROUND(v.duracion_s / 60, 1) AS duracion_min,
       v.puntos, v.tarifa_usd, v.pasajeros,
       o.zona_origen, o.distrito_origen, d.zona_destino, d.distrito_destino
FROM v
LEFT JOIN o USING (ride_id, inicio)
LEFT JOIN d USING (ride_id, inicio);
