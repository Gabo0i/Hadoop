# Evaluación Final Práctica: Apache Kafka y Spark Structured Streaming

**Asignatura:** Big Data, INACAP
**Estudiante:** Gabriel Ortega
**Usuario GitHub:** Gabo0i

## Descripción

Solución Near Real-Time que consulta la API pública de Citybikes (Bicing, Barcelona), publica cada estación como un mensaje JSON en Kafka, la procesa con Spark Structured Streaming y calcula indicadores de disponibilidad para visualizarlos en Looker Studio.

- **API:** https://api.citybik.es/gbfs/2/bicing/station_status.json
- **Tópico Kafka:** `bicing_estaciones` (3 particiones, factor de replicación 1, clave = `station_id`)

## Dashboard en Looker Studio

https://datastudio.google.com/reporting/08a8e8e5-c65a-420a-a0e4-35cd54cfc450

## Estructura

```
Evaluacion_Kafka/
├── README.md
├── productor_citybikes.py
├── procesamiento_spark.py
├── resultados/indicadores.json
└── evidencias/
    ├── kafka.png
    └── spark.png
```

## Cómo ejecutar

1. Levantar la infraestructura (Kafka, Spark, Hadoop) con `docker compose up -d`.
2. Productor (consulta la API periódicamente y publica en Kafka):
   ```bash
   python3 productor_citybikes.py
   ```
3. Spark Structured Streaming (consume el tópico y guarda los registros con checkpoint propio):
   ```bash
   docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py
   docker exec spark-master /spark/bin/spark-submit --master "local[*]" \
     --packages <PAQUETE_KAFKA> /tmp/procesamiento_spark.py <MODO_STREAMING>
   ```
4. Cálculo de indicadores (lote sobre los registros guardados):
   ```bash
   docker exec spark-master /spark/bin/spark-submit --master "local[*]" \
     /tmp/procesamiento_spark.py indicadores
   docker cp spark-master:/tmp/indicadores_bicing_chile/part-00000 resultados/indicadores.json
   ```

## Resultados (corte del 01/12/2026 19:37:41, hora de Chile)

| Indicador | Valor |
|---|---|
| Estaciones analizadas | 547 |
| Bicicletas disponibles | 4.156 |
| Espacios libres | 9.373 |
| Ocupación | 30,72 % |

Ocupación (%) = bicicletas / (bicicletas + espacios libres) × 100.

## Notas

- Los registros capturados vía Kafka y Spark Structured Streaming contienen observaciones repetidas de las mismas estaciones. Para no contarlas dos veces, Spark conserva la observación más reciente de cada `station_id`, lo que deja 547 estaciones únicas.
- Los indicadores se calcularon por lotes sobre esos registros, lo que la Actividad 5 permite expresamente.
- Los resultados pasaron manualmente a Google Sheets, fuente del dashboard.
- El repositorio no contiene credenciales ni el entorno virtual.
