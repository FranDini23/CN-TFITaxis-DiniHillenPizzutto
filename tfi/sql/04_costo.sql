-- Costo por hora y servicio. Vive en el dataset de facturacion porque puede estar en otra region.
CREATE OR REPLACE VIEW `PROYECTO.facturacion.v_costo_hora` AS
SELECT TIMESTAMP_TRUNC(usage_start_time, HOUR) AS hora, service.description AS servicio,
       ROUND(SUM(cost), 4) AS costo_usd
FROM `PROYECTO.facturacion.gcp_billing_export_v1_*`
WHERE project.id = 'PROYECTO'
GROUP BY hora, servicio;
