# Databricks Structured Streaming + Delta Lake Pipeline

Proyecto de Semana 06 enfocado en un pipeline de streaming end-to-end sobre Databricks y Delta Lake. El objetivo fue simular la llegada continua de transacciones financieras, mantener un estado actualizado en Silver mediante `MERGE INTO` y alimentar una tabla Gold optimizada para consultas de fraude.

## Objetivo

Construir un flujo productivo compuesto por:

- Ingesta incremental con Auto Loader.
- Checkpoints para evitar reprocesamiento.
- Deduplicación por `transaction_id`.
- Upsert condicional con `MERGE INTO`.
- Agregación streaming con watermark y ventanas de una hora.
- Tabla Gold optimizada con `OPTIMIZE` y `ZORDER BY`.
- Evidencia técnica mediante Query Profile / Spark UI y benchmarks antes/después.

## Arquitectura

```text
Archivos CSV controlados en Unity Catalog Volume
                         │
                         │ Auto Loader + esquema explícito + checkpoint
                         ▼
bronze.transactions_stream
                         │
                         │ lectura batch + row_number + MERGE INTO
                         ▼
silver.transactions_stream
                         │
                         │ Structured Streaming + watermark + ventanas de 1h
                         ▼
gold.fraude_streaming
                         │
                         │ OPTIMIZE + ZORDER BY (window, category)
                         ▼
Dashboard de fraude
```

## Componentes principales

| Capa | Implementación | Resultado |
| --- | --- | --- |
| Bronze | Auto Loader sobre archivos CSV con checkpoint | 72.000 eventos procesados, 70.000 IDs distintos |
| Silver | Batch sobre Bronze, deduplicación y `MERGE INTO` | 70.000 transacciones únicas, 0 duplicados |
| Gold | Streaming aggregation con watermark y ventanas de 1 hora | 48.534 filas agregadas para dashboard |
| Optimización | `OPTIMIZE ... ZORDER BY (window, category)` | Reducción de 73 archivos a 1 |

## Resultados destacados

- Batch 01: 50.000 eventos iniciales.
- Reinicio de Bronze con el mismo checkpoint: 0 registros reprocesados.
- Batch 02: 22.000 eventos nuevos o actualizados.
- Silver insertó 20.000 transacciones nuevas y actualizó 2.000 existentes.
- Gold representó 72.000 transacciones en ventanas por categoría.
- `OPTIMIZE + ZORDER` redujo la tabla Gold de 73 archivos a 1.
- Benchmark repetido: mejora mediana observada del 41,03 %.

## Decisiones técnicas

### Bronze con Auto Loader y checkpoint

Bronze conserva el historial completo en modo append. El checkpoint permite detener y reiniciar la ingesta sin reprocesar archivos ya consumidos.

### Silver como batch con MERGE

Silver lee Bronze como batch para mantener el estado vigente por transacción. Esto permite deduplicar con `row_number` antes del upsert y aplicar una condición de actualización solo cuando cambia el estado.

### Gold con watermark y output update

La capa Gold agrupa por ventanas de una hora. Como las métricas pueden cambiar mientras una ventana permanece abierta, el pipeline actualiza los resultados existentes mediante `foreachBatch` y `MERGE`.

### ZORDER por `window` y `category`

El dashboard consulta principalmente por rango temporal y categoría. Por eso se aplicó `ZORDER BY (window, category)`, en lugar de columnas métricas como `num_transactions` o `total_amount`.

## Estructura del repositorio

```text
databricks-streaming-delta-lake/
├── notebooks/
│   ├── pipeline_streaming.py
│   └── silver_merge_job_daniel_guzman.py
├── jobs/
│   └── silver_merge_job.example.json
├── docs/
│   └── informe_daniel_guzman.md
├── screenshots/
│   ├── 01_query_profile_gold_streaming_general.png
│   ├── 02_query_profile_gold_watermark_state_store.png
│   ├── 03_optimize_zorder_resultado.png
│   ├── 04_delta_history_zorder.png
│   ├── 05_describe_detail_post_optimize.png
│   ├── 06_benchmark_zorder_comparacion.png
│   ├── 07_silver_job_merge_output.png
│   ├── 08_silver_job_configuration.png
│   ├── 09_silver_job_dedup_output.png
│   └── 10_silver_job_success.png
├── README.md
└── .gitignore
```

## Evidencias

El informe técnico completo está disponible en:

[`docs/informe_daniel_guzman.md`](docs/informe_daniel_guzman.md)

Incluye:

- Arquitectura implementada.
- Validación de checkpoint sin duplicados.
- Resultados del `MERGE INTO` en Silver.
- Evidencia de watermark y State Store.
- Resultado de `OPTIMIZE` y Delta History.
- Benchmark antes/después del ZORDER.

## Nota sobre el entorno

El proyecto fue ejecutado en Databricks Free Edition / Serverless. Por esa razón, algunas ejecuciones prácticas usaron `availableNow` en lugar de un trigger continuo con `processingTime`. La lógica mantiene documentado el patrón requerido para un entorno Enterprise compatible.
