# Pipeline ETL en streaming con observabilidad — TFI Computación en la Nube 2026

**UTN-FRT · Ingeniería en Sistemas de Información · Cátedra Computación en la Nube (Dr. Pedro Bernabé Araujo)**
Grupo: Dini Domijan Francisco · Hillen Ignacio · Pizzutto Dip Isa Luciano

Pipeline en Google Cloud que procesa en tiempo real los viajes de taxi de Nueva York del tópico público
`projects/pubsub-public-data/topics/taxirides-realtime` y responde tres preguntas de negocio en un tablero de Data Studio.

## Resultados principales

| Indicador | Resultado | Objetivo |
|---|---|---|
| Operación continua | 30 h 40 min (16/12 13:20 a 17/12 20:00, hora argentina) | ≥ 24 h |
| Eventos válidos procesados | 178,4 millones | — |
| Minutos en oro antes de 2 min | 97,7 % (mediana 36 s, p95 60 s) | ≥ 95 % |
| Completitud de oro | 100 % | ≥ 99 % |
| Mensajes rechazados | 0,233 % (con motivo en dead-letter) | ≤ 0,5 % |
| Costo | USD 0,94 por hora (USD 28,93 en total) | ≤ USD 2 por hora |
| Pruebas de falla | 3 de 3 detectadas y recuperadas, 0 minutos sin dato | 3 |

## Arquitectura

```
Pub/Sub (taxirides-realtime)
   └─ suscripción taxi-dataflow
        └─ Dataflow (Apache Beam, Python, Streaming Engine, 1-3 workers sin IP pública)
             ├─ Bronce: Cloud Storage, JSON gzip cada 5 min (retención 3 días)
             ├─ Plata:  BigQuery taxi_plata.eventos (pickup y dropoff, 30 días)
             ├─ Oro:    BigQuery taxi_oro.minuto (ventana fija 1 min) y taxi_oro.viajes (sesión 5 min), 90 días
             └─ Errores: BigQuery taxi_ops.dead_letter (7 días)
Orquestación: Workflows (taxis-encender, taxis-apagar, taxis-lotes) + Cloud Scheduler
Observabilidad: Cloud Monitoring (tablero de 12 gráficos, 2 SLO, 7 alertas), Cloud Logging (log taxis-pipeline)
Servicio: Data Studio "TFI Taxis NY - Tiempo Real" sobre las vistas de oro
```

Las decisiones de diseño (ADR-001 a ADR-007) y el análisis completo están en el informe final.

## Estructura del repositorio

| Ruta | Contenido |
|---|---|
| `tfi/pipeline/` | `pipeline_taxis.py` (Apache Beam) y `requirements.txt` |
| `tfi/sql/` | Tablas, vistas, zonas, controles de calidad, lotes, reproceso y costo |
| `tfi/orquestacion/` | Flujos de Workflows: `encender.yaml`, `apagar.yaml`, `lotes.yaml` |
| `tfi/monitoreo/` | 7 alertas, tablero de Monitoring y 2 SLO (JSON) |
| `tfi/despliegue/` | `crear_tablas.sh`, `lanzar_dataflow.sh`, `muestreo_topico.py`, `borrar_todo.sh` |
| `tfi/adr/` | Registro de decisiones de arquitectura (ADR-001 a ADR-007) |
| `tfi/diagramas/` | Diagrama de arquitectura (PNG y Mermaid) y grafo de Dataflow |
| `tfi/pruebas/` | `simulador.py`: generador propio y mensajes inválidos para las pruebas de falla |
| `tfi/evidencias/` | Muestreo, corrida de 24 h, sesión final y pruebas de falla (CSV/JSON) |
| `tfi/1_preparar.sh` … `4_cerrar.sh` | Sesión reproducible de punta a punta |

## Cómo reproducirlo (Cloud Shell)

Requisitos: proyecto de GCP con facturación, región `us-central1`, bucket y datasets creados con
`tfi/despliegue/crear_tablas.sh`, y un entorno de Python con `apache-beam[gcp]` en `~/venv-beam`.

```bash
git clone https://github.com/FranDini23/CN-TFITaxis-DiniHillenPizzutto.git
cd CN-TFITaxis-DiniHillenPizzutto
# Editar PROJECT_ID en tfi/comun.sh si se usa otro proyecto

bash tfi/1_preparar.sh       # APIs, cuenta de servicio, vistas, plantilla, Workflows, Scheduler, alertas, tablero y SLO
bash tfi/2_arrancar.sh       # Lanza el pipeline con taxis-encender y verifica que llegue dato a oro
bash tfi/3_probar_fallas.sh  # Las 3 pruebas de falla (mensajes inválidos, trabajo cancelado, permiso quitado)
bash tfi/4_cerrar.sh         # Drena el pipeline, guarda evidencias y deja todo apagado
```

Para eliminar todos los recursos al terminar: `bash tfi/despliegue/borrar_todo.sh`.

## Costos y seguridad

- Presupuesto de USD 100 con alertas por correo y exportación de facturación a BigQuery.
- Workers de Dataflow sin IP pública, con Private Google Access; reglas SSH y RDP de la red default eliminadas.
- Cuentas de servicio separadas para el pipeline y para la orquestación, con roles mínimos.
- Los programadores de encendido y apagado quedan en pausa fuera de las pruebas.
