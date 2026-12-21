# Diagramas

| Archivo | Qué es |
| --- | --- |
| `arquitectura.png` | Diagrama de arquitectura usado en el informe (Figura 1) |
| `arquitectura.mmd` | Fuente editable del mismo diagrama en Mermaid |
| `grafo_dataflow.png` | Grafo del trabajo `taxis-20261216-1620` en la consola de Dataflow (Figura 2) |

## Arquitectura (Mermaid)

```mermaid
flowchart LR
    PS["Pub/Sub<br/>taxirides-realtime<br/>suscripción taxi-dataflow"] -->|JSON, atributo ts| DF["Dataflow<br/>Apache Beam (Python)<br/>validación y ventanas"]
    DF --> BR["Bronce<br/>Cloud Storage<br/>JSON gzip cada 5 min, 3 días"]
    DF --> PL["Plata<br/>BigQuery taxi_plata<br/>pickup y dropoff, 30 días"]
    DF --> OR["Oro<br/>BigQuery taxi_oro<br/>por minuto y por viaje, 90 días"]
    DF --> DL["Dead-letter<br/>BigQuery taxi_ops<br/>mensaje + motivo, 7 días"]
    OR -->|vistas| DS["Data Studio<br/>P1, P2, P3"]
    BR -.->|reproceso| OR
    WF["Workflows + Cloud Scheduler<br/>encender, apagar, lotes"] -->|lanza y drena| DF
    WF -->|lotes SQL| OR
    subgraph OBS["Observabilidad"]
        MON["Cloud Monitoring<br/>tablero, 7 alertas, 2 SLO"]
        LOG["Cloud Logging<br/>log taxis-pipeline"]
        FAC["Facturación exportada a BigQuery"]
    end
    DF -.-> MON
    DF -.-> LOG
```
