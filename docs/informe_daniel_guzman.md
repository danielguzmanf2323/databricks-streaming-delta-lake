# Proyecto Semana 06 — Pipeline de Streaming con Optimización Documentada

**Estudiante:** Daniel Fernando Guzmán Mejía
**Semana:** 06
**Entorno ejecutado:** Databricks Free Edition — Serverless
**Dataset:** Financial Transactions

## Arquitectura del pipeline

```text
Archivos CSV controlados en Unity Catalog Volume
                         │
                         │ Auto Loader
                         │ esquema explícito + checkpoint
                         ▼
workspace.bronze.transactions_stream_proyecto_daniel_guzman
                         │
                         │ lectura batch
                         │ row_number + MERGE INTO
                         ▼
workspace.silver.transactions_stream_proyecto_daniel_guzman
                         │
                         │ Structured Streaming
                         │ watermark + ventanas de una hora
                         ▼
workspace.gold.fraude_streaming_daniel_guzman
                         │
                         │ OPTIMIZE + ZORDER
                         ▼
Consulta del dashboard de fraude
```

El proyecto utiliza tablas, checkpoints y rutas personales para evitar colisiones con los recursos de otros participantes.

## Adaptación del dataset

El dataset disponible utiliza nombres diferentes a los presentados en el enunciado. Se aplicó la siguiente adaptación:

| Columna original | Columna del pipeline          |
| ---------------- | ----------------------------- |
| `id`             | `transaction_id`              |
| `date`           | `event_time`                  |
| `mcc`            | `category`                    |
| `amount`         | `amount` como `DECIMAL(18,2)` |
| `errors`         | fuente para derivar `status`  |

La columna `status` no existe directamente en la fuente. Se derivó de manera determinística:

* `APPROVED` cuando `errors` es nulo o vacío.
* `DECLINED` cuando la transacción contiene uno o más errores.

Las etiquetas de fraude estaban almacenadas como un mapa JSON con la estructura:

```text
transaction_id → Yes | No
```

El mapa contenía 8.914.963 etiquetas y se materializó una única vez en la tabla:

```text
workspace.silver.fraud_labels_proyecto_daniel_guzman
```

La normalización aplicada fue:

* `Yes` → `is_fraud = 1`
* `No` → `is_fraud = 0`

La tabla auxiliar quedó con 8.914.963 identificadores distintos, cero duplicados y cero etiquetas inválidas.

## Parte 1 — Bronze: ingesta incremental con Auto Loader

### Configuración técnica

La capa Bronze se implementó utilizando:

* Auto Loader con `format("cloudFiles")`;
* archivos CSV como fuente;
* esquema definido explícitamente;
* escritura Delta en modo `append`;
* checkpoint exclusivo del proyecto;
* metadatos del archivo fuente;
* columna de datos rescatados para detectar incompatibilidades de esquema.

La tabla creada fue:

```text
workspace.bronze.transactions_stream_proyecto_daniel_guzman
```

El checkpoint utilizado fue:

```text
/Volumes/workspace/default/daniel_guzman/semana_06/proyecto/pipeline_streaming/checkpoints/bronze
```

El requerimiento original solicita un trigger `processingTime` de 30 segundos. Esa configuración quedó preparada en el notebook para un entorno compatible con ejecución continua.

En el compute Serverless disponible, las pruebas se ejecutaron con `availableNow`, que procesa los archivos pendientes y finaliza automáticamente.

### Simulación de llegada de archivos

Para no copiar continuamente el archivo original de más de 1 GB, se prepararon dos archivos controlados:

#### Batch 01

* 50.000 eventos iniciales.
* 50.000 identificadores distintos.
* Versión del evento: `1`.

#### Batch 02

* 20.000 transacciones nuevas.
* 2.000 actualizaciones de transacciones existentes.
* 22.000 eventos en total.
* Las actualizaciones utilizaron `event_version = 2`.

Bronze conserva todas las versiones en modo `append`. La resolución del estado más reciente se realizará en Silver.

### Primera ejecución

La primera ejecución procesó exclusivamente `batch_01_initial.csv`.

Resultados:

| Métrica                            | Resultado |
| ---------------------------------- | --------: |
| Registros Bronze                   |    50.000 |
| IDs distintos                      |    50.000 |
| IDs duplicados                     |         0 |
| IDs nulos                          |         0 |
| Filas con datos rescatados         |         0 |
| Archivos registrados en checkpoint |         1 |

La consulta terminó con `Query activa = False`, comportamiento esperado para `availableNow`.

### Prueba de parada y reinicio

Auto Loader se inició nuevamente sin publicar archivos nuevos y utilizando exactamente el mismo checkpoint.

Resultados:

| Métrica                                 |  Antes | Después |
| --------------------------------------- | -----: | ------: |
| Registros Bronze                        | 50.000 |  50.000 |
| IDs distintos                           | 50.000 |  50.000 |
| Duplicados                              |      0 |       0 |
| Registros agregados durante el reinicio |      — |       0 |

La validación produjo:

```text
Checkpoint funcional: True
```

Esto demuestra que el archivo inicial fue reconocido como procesado y no volvió a ingerirse después del reinicio.

### Segunda ejecución incremental

Después del reinicio se publicó `batch_02_updates_and_new.csv`.

Auto Loader se ejecutó nuevamente con el mismo checkpoint y procesó solamente el archivo nuevo.

Resultados finales de Bronze:

| Métrica                            | Resultado |
| ---------------------------------- | --------: |
| Eventos antes                      |    50.000 |
| Eventos después                    |    72.000 |
| Eventos agregados                  |    22.000 |
| IDs distintos                      |    70.000 |
| IDs con múltiples eventos          |     2.000 |
| IDs con versión 2                  |     2.000 |
| IDs nulos                          |         0 |
| Filas con datos rescatados         |         0 |
| Archivos registrados en checkpoint |         2 |

Los 2.000 IDs repetidos no son duplicados accidentales. Corresponden a actualizaciones deliberadas que conservan:

* versión 1 con el estado original;
* versión 2 con el estado actualizado.

### Conclusión de Bronze

La capa Bronze cumplió con la ingesta incremental, el almacenamiento histórico en modo `append` y la recuperación mediante checkpoint.

La prueba de reinicio confirmó que Auto Loader no reprocesó archivos ya registrados. La segunda ejecución incorporó únicamente los 22.000 eventos del archivo nuevo.

El estado final de Bronze contiene 72.000 eventos correspondientes a 70.000 transacciones únicas.


## Parte 2 — Silver: deduplicación y MERGE condicional

### Diseño de la capa Silver

La capa Silver mantiene una sola versión vigente por `transaction_id`.

Aunque Bronze se alimenta mediante Auto Loader, Silver se ejecuta como un proceso batch sobre la tabla Bronze. Esta decisión permite aplicar una operación de estado mediante `MERGE INTO`, controlar la deduplicación antes del upsert y ejecutar la transformación como una tarea dependiente dentro de un Databricks Job.

Una lectura streaming directa hacia Silver exigiría mantener una consulta activa y aplicar el `MERGE` mediante `foreachBatch`. Para este proyecto se prefirió separar responsabilidades:

* Bronze recibe y conserva todas las versiones en modo `append`.
* Silver procesa los eventos disponibles como batch.
* El `MERGE` mantiene únicamente el estado más reciente de cada transacción.

En un flujo productivo, la tarea Bronze puede ejecutarse con `availableNow` y, al terminar, activar la tarea batch de Silver.

### Deduplicación del lote

Antes de ejecutar el `MERGE`, cada lote se deduplicó mediante una función de ventana:

```text
row_number() OVER (
    PARTITION BY transaction_id
    ORDER BY
        event_version DESC,
        event_updated_at DESC,
        _ingested_at DESC
)
```

La fila con `row_number = 1` se seleccionó como versión válida para cada `transaction_id`.

Los criterios de orden garantizan que se prefiera:

1. la versión de evento más alta;
2. la actualización más reciente;
3. el último evento ingerido, en caso de empate.

Resultados de la preparación:

| Lote     | Eventos de entrada | Filas deduplicadas | IDs distintos | Duplicados finales |
| -------- | -----------------: | -----------------: | ------------: | -----------------: |
| Batch 01 |             50.000 |             50.000 |        50.000 |                  0 |
| Batch 02 |             22.000 |             22.000 |        22.000 |                  0 |

El Batch 02 fue clasificado de la siguiente manera:

| Clasificación                        | Registros |
| ------------------------------------ | --------: |
| IDs existentes en el Batch 01        |     2.000 |
| IDs realmente nuevos                 |    20.000 |
| Cambios reales de `status`           |     2.000 |
| Coincidencias sin cambio de `status` |         0 |

### Condición del MERGE

El `MERGE` utiliza `transaction_id` como clave de negocio:

```sql
MERGE INTO silver AS target
USING source
ON target.transaction_id = source.transaction_id

WHEN MATCHED
    AND NOT (target.status <=> source.status)
THEN UPDATE SET *

WHEN NOT MATCHED
THEN INSERT *
```

El operador `<=>` realiza una comparación segura frente a valores nulos. La negación de esa comparación significa que una fila coincidente solo se actualiza cuando el estado de la fuente es diferente del estado almacenado.

Esto evita reescrituras innecesarias cuando una transacción llega nuevamente sin un cambio real de `status`.

### Primera ejecución del MERGE

La primera ejecución procesó el `batch_01_initial`.

Como la tabla Silver comenzó vacía, todos los registros fueron insertados.

Resultados:

| Métrica                                | Resultado |
| -------------------------------------- | --------: |
| Filas fuente                           |    50.000 |
| Filas Silver antes                     |         0 |
| Filas Silver después                   |    50.000 |
| IDs distintos                          |    50.000 |
| Duplicados                             |         0 |
| Filas insertadas según Delta History   |    50.000 |
| Filas actualizadas según Delta History |         0 |
| Filas con versión 1                    |    50.000 |
| Filas con versión 2                    |         0 |

El `DESCRIBE HISTORY` registró la operación como `MERGE` y confirmó las 50.000 inserciones.

### Segunda ejecución del MERGE

La segunda ejecución procesó el Batch 02:

* 20.000 transacciones nuevas;
* 2.000 actualizaciones de transacciones existentes.

Resultados finales:

| Métrica                          | Resultado |
| -------------------------------- | --------: |
| Filas Silver antes               |    50.000 |
| Filas Silver después             |    70.000 |
| IDs distintos                    |    70.000 |
| Duplicados                       |         0 |
| Filas con versión 1              |    68.000 |
| Filas con versión 2              |     2.000 |
| Registros nuevos verificados     |    20.000 |
| Actualizaciones verificadas      |     2.000 |
| Insertadas según Delta History   |    20.000 |
| Actualizadas según Delta History |     2.000 |
| Filas fuente según Delta History |    22.000 |

La validación comparó tres estados para las 2.000 actualizaciones:

* estado original del Batch 01;
* estado esperado del Batch 02;
* estado vigente almacenado en Silver.

En todos los casos se comprobó:

* cambio de `event_version` de 1 a 2;
* cambio de `status` desde su valor original;
* coincidencia entre el estado esperado y el almacenado;
* actualización de `errors`;
* procedencia `batch_02_update`.

### Estado final de Silver

La tabla final es:

```text
workspace.silver.transactions_stream_proyecto_daniel_guzman
```

Contiene 70.000 transacciones únicas y cero duplicados por `transaction_id`.

Bronze conserva 72.000 eventos porque mantiene el historial completo. Silver contiene 70.000 registros porque reemplaza las 2.000 versiones anteriores por sus versiones actualizadas.

Esta diferencia demuestra la función de cada capa:

* Bronze conserva eventos históricos en modo `append`.
* Silver mantiene el estado vigente mediante deduplicación y `MERGE`.



## Parte 3 — Gold: agregación streaming con watermark

### Diseño de la capa Gold

La capa Gold alimenta el dashboard de fraude mediante métricas horarias agrupadas por categoría.

La fuente utilizada fue la tabla Bronze:

```text
workspace.bronze.transactions_stream_proyecto_daniel_guzman
```

La salida fue almacenada en:

```text
workspace.gold.fraude_streaming_daniel_guzman
```

La consulta de Structured Streaming aplicó:

* lectura streaming desde Bronze;
* watermark de una hora sobre `event_time`;
* ventanas de una hora;
* agrupación por ventana y categoría;
* modo de salida lógico `update`;
* checkpoint exclusivo para Gold;
* escritura de cada microbatch mediante `foreachBatch` y `MERGE INTO`.

Las métricas calculadas fueron:

* `num_transactions`: cantidad de eventos de la ventana;
* `total_amount`: suma del monto de las transacciones;
* `num_fraudulent`: cantidad de transacciones etiquetadas como fraude.

### Justificación de `outputMode("update")`

Se utilizó `update` porque una ventana todavía abierta puede recibir nuevos eventos en microbatches posteriores.

Mientras el watermark no considere cerrada una ventana, sus métricas pueden cambiar. Por tanto, Gold debe actualizar el resultado existente en lugar de escribir únicamente resultados finales.

El modo `append` no fue utilizado porque solamente emitiría ventanas consideradas definitivas después del avance del watermark. Esto retrasaría la disponibilidad de las métricas para un dashboard cuasi-real.

La tabla Delta fue actualizada mediante `foreachBatch` y `MERGE`, utilizando como clave:

```text
window + window_end + category
```

Cuando la combinación ya existía, sus métricas fueron reemplazadas por los valores acumulados más recientes. Cuando no existía, se insertó una fila nueva.

### Watermark de una hora

El watermark se configuró de la siguiente manera:

```text
withWatermark("event_time", "1 hour")
```

Esto permite que Spark mantenga temporalmente el estado de las ventanas y acepte eventos con retraso de hasta una hora respecto al avance observado del tiempo de evento.

El watermark limita el crecimiento indefinido del estado de la agregación y permite que Spark elimine información de ventanas que ya no deberían recibir eventos válidos.

### Ejecución controlada

En el entorno Serverless disponible se utilizó:

```text
trigger availableNow
```

Este trigger procesó todos los datos pendientes y finalizó automáticamente.

La consulta terminó con:

```text
Query activa: False
```

Este resultado es esperado porque `availableNow` no mantiene una consulta continua después de procesar los datos disponibles.

El checkpoint utilizado fue:

```text
/Volumes/workspace/default/daniel_guzman/semana_06/proyecto/pipeline_streaming/checkpoints/gold
```

El inventario confirmó la creación de los componentes:

* `commits/`
* `offsets/`
* `state/`
* `metadata`

La presencia de `state/` demuestra que la consulta mantuvo estado para la agregación con ventanas y watermark.

### Resultados obtenidos

| Métrica                             | Resultado |
| ----------------------------------- | --------: |
| Filas agregadas en Gold             |    48.534 |
| Ventanas horarias distintas         |    16.003 |
| Categorías distintas                |       107 |
| Transacciones agregadas             |    72.000 |
| Transacciones fraudulentas          |        74 |
| Claves duplicadas                   |         0 |
| Claves nulas                        |         0 |
| Diferencias contra referencia batch |         0 |
| Operaciones MERGE                   |         2 |

Las 48.534 filas no representan transacciones individuales. Cada fila corresponde a una combinación única de:

```text
ventana horaria + categoría
```

La suma de `num_transactions` de todas las filas Gold produjo exactamente 72.000 eventos, igual que la cantidad almacenada en Bronze.

### Validación contra una referencia batch

Para comprobar la precisión de la agregación streaming se construyó una consulta batch independiente sobre Bronze, utilizando las mismas ventanas y categorías.

Se compararon:

* cantidad de transacciones;
* monto total;
* cantidad de transacciones fraudulentas.

El resultado fue:

```text
Diferencias contra batch: 0
```

Esto demuestra que todas las métricas almacenadas en Gold coinciden con el cálculo batch de referencia.

### Operaciones sobre la tabla Gold

El `DESCRIBE HISTORY` mostró dos operaciones `MERGE`.

Estas operaciones corresponden a los microbatches entregados por Structured Streaming a la función `foreachBatch`.

La utilización de `MERGE` permitió mantener una única fila por ventana y categoría, evitando duplicados cuando una ventana recibió más de una actualización.

### Estado final de Gold

La capa Gold quedó disponible para consultas analíticas con:

* 48.534 combinaciones únicas de ventana y categoría;
* 72.000 transacciones representadas;
* cero claves duplicadas;
* cero diferencias frente al cálculo batch;
* checkpoint funcional;
* agregación validada completamente.

Esta tabla constituye la fuente del dashboard de fraude y será optimizada en la siguiente sección mediante `OPTIMIZE` y `ZORDER`.


## Parte 4 — Optimización de Gold con ZORDER

### Patrón de consulta del dashboard

La consulta representativa del dashboard filtra la tabla Gold mediante:

* un intervalo de 30 días sobre la columna `window`;
* cinco categorías frecuentes;
* ordenamiento descendente por ventana y categoría.

El intervalo evaluado fue:

```text
2016-07-10 08:00:00 — 2016-08-09 08:00:00
```

Las categorías seleccionadas fueron:

```text
5411, 5541, 5499, 5812, 5912
```

La consulta devolvió 782 filas.

### Justificación de `ZORDER BY (window, category)`

Las columnas `window` y `category` fueron seleccionadas porque corresponden directamente a los filtros más frecuentes del dashboard.

`window` permite limitar la lectura al intervalo temporal solicitado, mientras que `category` permite recuperar únicamente las categorías comerciales seleccionadas.

El comando ejecutado fue:

```sql
OPTIMIZE workspace.gold.fraude_streaming_daniel_guzman
ZORDER BY (`window`, category);
```

El historial Delta registró la operación como un `OPTIMIZE` manual con:

```text
zOrderBy = ["window", "category"]
auto = false
```

Esto confirma que la optimización no correspondió únicamente a una compactación automática, sino al ZORDER explícito requerido.

### Resultado físico del OPTIMIZE

El resultado del comando indicó:

```text
numFilesRemoved = 73
numFilesAdded = 1
```

`DESCRIBE DETAIL` confirmó el estado posterior:

| Métrica              |         Antes |       Después |            Variación |
| -------------------- | ------------: | ------------: | -------------------: |
| Archivos físicos     |            73 |             1 | reducción de 98,63 % |
| Tamaño físico        | 784.395 bytes | 543.993 bytes | reducción de 30,65 % |
| Filas de la consulta |           782 |           782 |          sin cambios |

La optimización compactó los archivos pequeños y reorganizó los datos alrededor de las columnas utilizadas por el dashboard.

El hecho de que `clusteringColumns` permanezca vacío no representa un error. Esa propiedad corresponde a Liquid Clustering. La aplicación del ZORDER quedó demostrada mediante `operationParameters.zOrderBy` en `DESCRIBE HISTORY`.

### Benchmark de la consulta

Una primera medición individual produjo:

| Momento            |   Duración |
| ------------------ | ---------: |
| Antes del ZORDER   | 1,167780 s |
| Después del ZORDER | 1,332636 s |

Esta ejecución aislada mostró una variación de `-14,12 %`. Debido al tamaño reducido de la tabla y a la variabilidad natural del entorno Serverless, una única ejecución puede estar dominada por tiempos de planificación, inicialización y carga momentánea del compute.

Para obtener una medición más estable se realizaron cinco ejecuciones sobre cada versión Delta:

* versión 3: estado anterior al ZORDER;
* versión 4: estado posterior al ZORDER.

El orden de ejecución fue alternado para reducir el sesgo temporal.

Resultados:

| Ejecución |      Antes |    Después |
| --------: | ---------: | ---------: |
|         1 | 1,214110 s | 0,690037 s |
|         2 | 1,040711 s | 0,794229 s |
|         3 | 0,895054 s | 0,555892 s |
|         4 | 0,876967 s | 0,508478 s |
|         5 | 0,942719 s | 0,486514 s |

La comparación mediante la mediana produjo:

| Métrica              |  Resultado |
| -------------------- | ---------: |
| Mediana antes        | 0,942719 s |
| Mediana después      | 0,555892 s |
| Mejora observada     |    41,03 % |
| Filas devueltas      |        782 |
| Resultados idénticos |       True |
| Validación completa  |       True |

La mediana posterior fue menor que la anterior, por lo que el benchmark repetido mostró una mejora de tiempo del 41,03 %.

### Conclusión de la optimización

La operación `OPTIMIZE + ZORDER` mantuvo exactamente los mismos resultados funcionales y produjo una mejora física clara:

* reducción de 73 archivos a 1;
* reducción del tamaño físico en 30,65 %;
* resultados idénticos antes y después;
* mejora observada del 41,03 % en la mediana del benchmark repetido.

La mejora temporal corresponde al efecto conjunto de la compactación de archivos, la reorganización mediante `ZORDER BY (window, category)` y las condiciones de ejecución del compute Serverless. Por esta razón, no se atribuye exclusivamente al ZORDER.

En tablas pequeñas, las mediciones individuales pueden variar debido al overhead fijo del entorno. Sin embargo, la reducción de archivos, la reorganización confirmada en Delta History y el benchmark repetido demuestran que la tabla quedó optimizada para el patrón de consulta del dashboard.


## Parte 5 — Informe técnico y evidencias finales

### 5.1 Arquitectura implementada

```text
Archivos CSV controlados en Unity Catalog Volume
                        |
                        | Auto Loader
                        | esquema explícito
                        | checkpoint Bronze
                        v
workspace.bronze.transactions_stream_proyecto_daniel_guzman
                        |
                        | lectura batch
                        | deduplicación con row_number
                        | MERGE INTO
                        v
workspace.silver.transactions_stream_proyecto_daniel_guzman
                        |
                        | Structured Streaming
                        | watermark de una hora
                        | ventanas de una hora
                        | outputMode("update")
                        | foreachBatch + MERGE
                        v
workspace.gold.fraude_streaming_daniel_guzman
                        |
                        | OPTIMIZE
                        | ZORDER BY (window, category)
                        v
Consulta optimizada del dashboard de fraude
```

Bronze conserva el historial completo de eventos en modo `append`. Silver mantiene una única versión vigente por `transaction_id`. Gold contiene las métricas horarias por categoría que consume el dashboard.

---



### Entorno de ejecución, limitaciones y adaptaciones realizadas

El proyecto fue desarrollado en **Databricks Free Edition**, entorno que proporciona únicamente compute Serverless para notebooks y Jobs. Debido a esto, algunos requisitos del enunciado tuvieron que adaptarse sin modificar su objetivo funcional.

| Requisito o diseño original                       | Implementación realizada                                                      | Justificación                                                                                                                                                                            |
| ------------------------------------------------- | ----------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Ejecutar Bronze con `processingTime="30 seconds"` | Se utilizó `availableNow=True`                                                | Los triggers temporizados `Trigger.ProcessingTime` no están soportados en compute Serverless.                                                                                            |
| Mantener el stream activo y detenerlo manualmente | Se dejó finalizar `availableNow` y se reinició utilizando el mismo checkpoint | `availableNow` procesa los archivos pendientes y finaliza automáticamente. El reinicio con el mismo checkpoint permitió demostrar que los archivos procesados no se volvieron a ingerir. |
| Mostrar Spark UI clásico                          | Se utilizó Query Profile                                                      | El Spark UI clásico no está disponible en Serverless. Query Profile permitió observar duración, filas, archivos, operadores, shuffle, watermark y State Store.                           |
| Ejecutar Silver como Databricks Job               | Se creó un Lakeflow Job Serverless con dos tareas dependientes                | La funcionalidad de Jobs sí está disponible en Free Edition. Se implementaron las tareas `silver_batch_01_reset` y `silver_batch_02_merge`.                                              |
| Utilizar rutas compartidas del enunciado          | Se utilizaron rutas personales dentro de Unity Catalog Volumes                | Las rutas originales no existían en el workspace utilizado. Las rutas personales evitaron colisiones con los recursos de otros participantes.                                            |
| Reutilizar libremente APIs de caché               | Se evitaron `persist`, `cache` y `clearCache`                                 | Estas APIs no están soportadas en compute Serverless. Las mediciones se realizaron mediante ejecuciones repetidas y comparación por mediana.                                             |

#### Adaptación del trigger de Bronze

El diseño productivo solicitado contemplaba:

```python
.trigger(processingTime="30 seconds")
```

Sin embargo, el entorno Serverless no permite ejecutar triggers basados en intervalos de tiempo. Por esta razón, la ejecución funcional se realizó mediante:

```python
.trigger(availableNow=True)
```

La prueba del checkpoint conservó el mismo propósito del requisito:

1. se procesó el primer archivo;
2. la consulta terminó;
3. se inició nuevamente con el mismo checkpoint;
4. se verificó que no se agregaran registros;
5. se publicó un segundo archivo;
6. únicamente el nuevo archivo fue procesado.

Por lo tanto, aunque el stream no pudo permanecer activo con un intervalo de 30 segundos, sí se demostró la recuperación y el control de archivos mediante checkpoint.

#### Adaptación de la evidencia de rendimiento

En compute Serverless no está disponible la interfaz tradicional de Spark UI con las vistas de Jobs y Stages.

Como evidencia equivalente se utilizó **Query Profile**, donde se observaron:

* `Event Time Watermark`;
* `State Store Restore`;
* `State Store Save`;
* `Shuffle Exchange`;
* `Hash Aggregate`;
* filas leídas y escritas;
* archivos leídos y escritos;
* duración total de la consulta.

Esta adaptación permite verificar los operadores físicos y el mantenimiento de estado utilizado por la agregación streaming de Gold.

#### Ejecución de Silver mediante Lakeflow Jobs

A diferencia de las restricciones anteriores, Lakeflow Jobs sí estuvo disponible en Free Edition. Por esta razón se implementó un Job real con dos tareas secuenciales:

```text
silver_batch_01_reset
          |
          | All succeeded
          v
silver_batch_02_merge
```

La primera tarea creó el estado inicial de Silver con 50.000 registros. La segunda procesó 22.000 eventos, insertó 20.000 transacciones nuevas y actualizó 2.000 transacciones existentes.

El Job finalizó completamente en estado `Succeeded`, utilizando compute Serverless.



#### Reproducibilidad y protección de operaciones mutables

Algunas celdas del notebook principal quedaron marcadas como `Skip cell` después de completar correctamente su ejecución.

Estas celdas realizan operaciones que modifican el estado persistente del proyecto, entre ellas:

* publicación de archivos en el landing;
* segunda ejecución incremental de Auto Loader;
* ejecución de `MERGE INTO`;
* creación y actualización de tablas Delta;
* ejecución de `OPTIMIZE ZORDER`.

La marca `Skip cell` evita que una ejecución accidental de `Run all`:

* vuelva a publicar archivos ya procesados;
* intente repetir una carga incremental;
* modifique las métricas originales de Delta History;
* ejecute nuevamente un `MERGE`;
* repita el `OPTIMIZE`;
* altere las evidencias obtenidas.

Las salidas originales permanecen visibles y las celdas posteriores validan el estado persistente de las tablas.

Para demostrar una ejecución reproducible de Silver se creó el notebook independiente y parametrizado:

```text
silver_merge_job_daniel_guzman
```

Este notebook puede ejecutarse mediante Lakeflow Jobs en dos pasos controlados:

```text
batch_01_reset → batch_02_merge
```

La primera tarea reinicia únicamente la tabla Silver utilizada para la evidencia del Job. La segunda tarea depende de la primera y aplica las inserciones y actualizaciones correspondientes al Batch 02.

Por lo tanto, las celdas protegidas del notebook principal conservan la evidencia histórica, mientras que el notebook específico del Job proporciona una ejecución controlada y repetible de la capa Silver.



### 5.2 Decisión técnica 1 — `processingTime` en Bronze y ejecución batch de Silver después de `availableNow`



#### ¿Por qué utilizar `processingTime` en Bronze?

Bronze representa la capa de ingesta continua. En un entorno de producción, un trigger como:

```python
.trigger(processingTime="30 seconds")
```

permite comprobar periódicamente la llegada de archivos nuevos y procesarlos con una latencia controlada.

El intervalo de 30 segundos establece un equilibrio entre:

* disponibilidad rápida de los datos;
* menor cantidad de consultas innecesarias;
* control del número de microbatches;
* reducción de la carga permanente sobre el compute.

La función de Bronze no es mantener el estado final de una transacción, sino registrar cada evento recibido. Por esta razón utiliza escritura `append` y un checkpoint que evita reprocesar archivos ya consumidos.

En el entorno Serverless utilizado durante el proyecto, la ejecución controlada se realizó con `availableNow`, debido a las limitaciones para mantener una consulta continua. Sin embargo, se conservó el diseño solicitado de `processingTime = 30 seconds` como configuración productiva.


#### ¿Cómo se adaptó `availableNow` para la ejecución de Silver?

Silver no utiliza directamente un trigger de Structured Streaming. Su implementación lee la tabla Bronze en modo batch, deduplica los eventos disponibles y ejecuta un `MERGE INTO`.

En el entorno Serverless, `availableNow` se utiliza en Bronze para procesar todos los archivos pendientes y finalizar la consulta. Cuando Bronze termina correctamente, Lakeflow Jobs habilita la ejecución de la tarea Silver.

El flujo implementado es:

```text
Bronze con availableNow
        |
        | procesa archivos pendientes
        | finaliza correctamente
        v
Silver como tarea batch de Lakeflow Jobs
        |
        | lectura de Bronze
        | deduplicación con row_number
        | MERGE INTO
        v
Tabla Silver actualizada
```

Esta separación evita mantener un stream activo innecesariamente en Silver y permite que cada ejecución procese un conjunto acotado de datos.

Silver realiza las siguientes operaciones:

1. lee únicamente los lotes correspondientes a la tarea;
2. deduplica por `transaction_id`;
3. conserva el evento con mayor `event_version` y fecha de actualización;
4. inserta las transacciones nuevas;
5. actualiza las existentes solamente cuando cambia el `status`;
6. valida las cantidades finales;
7. termina la tarea.

En el Job creado, `silver_batch_02_merge` depende de que `silver_batch_01_reset` finalice con estado `Succeeded`. De esta forma, el orden de procesamiento queda controlado explícitamente por Lakeflow Jobs.

Por lo tanto, la adaptación correcta es:

* Bronze utiliza `availableNow` como trigger compatible con Serverless.
* Silver se ejecuta posteriormente como una tarea batch dependiente.
* Silver no utiliza directamente `.trigger(availableNow=True)`.


---

### 5.3 Decisión técnica 2 — `outputMode("update")` en Gold

#### ¿Por qué utilizar `update` y no `append`?

Gold realiza agregaciones por ventanas de una hora.

Mientras una ventana permanezca abierta, pueden llegar eventos adicionales que cambien:

* `num_transactions`;
* `total_amount`;
* `num_fraudulent`.

Por este motivo se utilizó:

```python
.outputMode("update")
```

Este modo emite nuevamente las ventanas cuyas métricas cambiaron durante el microbatch.

El modo `append` solamente escribiría una ventana cuando Spark la considere cerrada de acuerdo con el watermark. Esto retrasaría la disponibilidad de información para un dashboard cuasi-real.

La escritura física se implementó mediante `foreachBatch` y `MERGE`, utilizando como clave:

```text
window + window_end + category
```

Cuando la combinación ya existe, se actualizan sus métricas. Cuando no existe, se inserta una nueva fila.

El watermark de una hora permite aceptar eventos atrasados y, al mismo tiempo, limitar el crecimiento del estado administrado por Spark.

---

### 5.4 Decisión técnica 3 — `ZORDER BY (window, category)`

#### ¿Por qué utilizar `window` y `category`?

La consulta principal del dashboard filtra los datos utilizando:

* un intervalo temporal;
* una o varias categorías.

Por esta razón se ejecutó:

```sql
OPTIMIZE workspace.gold.fraude_streaming_daniel_guzman
ZORDER BY (`window`, category);
```

La columna `window` permite localizar los bloques de datos correspondientes al periodo consultado.

La columna `category` permite reducir la lectura a las categorías solicitadas por el usuario del dashboard.

No se eligieron columnas como `num_transactions`, `total_amount` o `num_fraudulent`, porque son métricas mostradas o agregadas, pero no representan los filtros principales de acceso.

`DESCRIBE HISTORY` confirmó que la operación fue manual y que utilizó:

```text
zOrderBy = ["window", "category"]
auto = false
```

---


### Evidencia adicional — Silver ejecutado con Lakeflow Jobs

Para demostrar la ejecución orquestada de Silver, se creó el notebook parametrizado:

```text
silver_merge_job_daniel_guzman
```

El notebook recibe el parámetro `job_step` y se reutiliza en dos tareas secuenciales dentro del Job:

```text
silver_batch_01_reset
job_step = batch_01_reset
          |
          | dependencia: All succeeded
          v
silver_batch_02_merge
job_step = batch_02_merge
```

Se utilizó una tabla independiente para esta validación:

```text
workspace.silver.transactions_stream_job_daniel_guzman
```

Esto permitió demostrar la ejecución del Job sin modificar la tabla Silver principal previamente validada.

#### Ejecución completa del Job

El Job:

```text
Semana 06 - Silver MERGE Job - Daniel Guzman
```

finalizó con las dos tareas en estado `Succeeded`.

La segunda tarea fue ejecutada únicamente después de la finalización correcta de la primera.

![Ejecución exitosa de Silver con Lakeflow Jobs](../screenshots/10_silver_job_success.png)

#### Parámetros de la segunda tarea

La tarea `silver_batch_02_merge` recibió:

```text
job_step = batch_02_merge
```

y procesó los lotes:

```text
batch_02_new
batch_02_update
```

![Configuración parametrizada del Job de Silver](../screenshots/08_silver_job_configuration.png)

#### Deduplicación del Batch 02

Antes del `MERGE`, el Batch 02 se deduplicó por `transaction_id` mediante `row_number`, conservando el evento de mayor versión y fecha de actualización.

Los resultados fueron:

| Métrica                          | Resultado |
| -------------------------------- | --------: |
| Filas fuente                     |    22.000 |
| IDs distintos                    |    22.000 |
| IDs nulos                        |         0 |
| Filas después de `row_number`    |    22.000 |
| Duplicados después de deduplicar |         0 |
| Validación completa              |      True |

![Deduplicación del Batch 02 ejecutada mediante Job](../screenshots/09_silver_job_dedup_output.png)

#### Resultado del segundo MERGE

El segundo `MERGE` se ejecutó sobre las 50.000 filas creadas por la primera tarea.

La actualización se aplicó solamente cuando el `status` de la transacción entrante era diferente al registrado en Silver.

| Métrica                          | Resultado |
| -------------------------------- | --------: |
| Filas Silver antes               |    50.000 |
| Filas fuente según Delta History |    22.000 |
| Filas insertadas                 |    20.000 |
| Filas actualizadas               |     2.000 |
| Filas Silver después             |    70.000 |
| IDs distintos después            |    70.000 |
| Duplicados después               |         0 |
| Filas con versión 1              |    68.000 |
| Filas con versión 2              |     2.000 |
| Validación completa              |      True |

![Resultado del MERGE de Silver ejecutado mediante Job](../screenshots/07_silver_job_merge_output.png)

Esta ejecución demuestra que Silver:

* funciona como una tarea batch orquestada;
* utiliza deduplicación determinística con `row_number`;
* ejecuta un `MERGE INTO` condicional;
* inserta transacciones nuevas;
* actualiza únicamente las transacciones cuyo estado cambió;
* conserva una sola fila vigente por `transaction_id`.



## 5.5 Evidencia equivalente de ejecución — Query Profile en Serverless

El compute Serverless utilizado en el proyecto no proporciona acceso al Spark UI clásico. Por esta razón, se utilizó Query Profile como evidencia equivalente para analizar la ejecución de Gold.

Las capturas permiten observar las métricas de duración, filas, archivos y bytes procesados, junto con los operadores físicos relacionados con watermark, mantenimiento de estado, shuffle y agregaciones.


### Perfil general del streaming Gold

La ejecución principal de Gold registró:

| Métrica           | Resultado |
| ----------------- | --------: |
| Duración total    |  59,463 s |
| Tasks completadas |     1.245 |
| Filas leídas      |   231.849 |
| Filas escritas    |    79.800 |
| Archivos leídos   |       132 |
| Archivos escritos |       201 |
| Bytes leídos      |   1,66 MB |
| Bytes escritos    |   1,40 MB |

![Perfil general de Gold](../screenshots/01_query_profile_gold_streaming_general.png)

### Watermark, estado y agregación

En una de las ejecuciones del streaming, con una duración de 11,29 segundos, el perfil mostró:

* `Event Time Watermark`;
* `Shuffle Exchange`;
* `Hash Aggregate`;
* `State Store Restore`;
* `State Store Save`.

![Watermark y State Store](../screenshots/02_query_profile_gold_watermark_state_store.png)

`State Store Restore` y `State Store Save` evidencian que Spark mantuvo el estado necesario para actualizar las ventanas entre microbatches.

`Shuffle Exchange` redistribuyó los registros de acuerdo con las claves:

```text
window + category
```

Los operadores `Hash Aggregate` realizaron las agregaciones correspondientes al número de transacciones, monto total y número de operaciones fraudulentas.

---

## 5.6 Evidencia del OPTIMIZE y ZORDER

### Resultado del comando

El comando explícito de optimización produjo:

```text
numFilesRemoved = 73
numFilesAdded = 1
```

![Resultado de OPTIMIZE ZORDER](../screenshots/03_optimize_zorder_resultado.png)

### Confirmación en Delta History

El historial confirmó:

```text
operation = OPTIMIZE
zOrderBy = ["window", "category"]
auto = false
```

![Delta History del ZORDER](../screenshots/04_delta_history_zorder.png)

### Estado físico posterior

`DESCRIBE DETAIL` mostró:

```text
numFiles = 1
sizeInBytes = 543993
```

![Detalle físico posterior](../screenshots/05_describe_detail_post_optimize.png)

La comparación física fue:

| Métrica              |         Antes |       Después |            Variación |
| -------------------- | ------------: | ------------: | -------------------: |
| Archivos             |            73 |             1 | reducción de 98,63 % |
| Tamaño físico        | 784.395 bytes | 543.993 bytes | reducción de 30,65 % |
| Filas de la consulta |           782 |           782 |          sin cambios |

---

## 5.7 Benchmark antes y después del ZORDER

Se realizaron cinco ejecuciones sobre cada versión Delta:

* versión 3: antes del ZORDER explícito;
* versión 4: después del ZORDER explícito.

Resultados:

| Ejecución |      Antes |    Después |
| --------: | ---------: | ---------: |
|         1 | 1,214110 s | 0,690037 s |
|         2 | 1,040711 s | 0,794229 s |
|         3 | 0,895054 s | 0,555892 s |
|         4 | 0,876967 s | 0,508478 s |
|         5 | 0,942719 s | 0,486514 s |

La mediana fue:

| Métrica              |  Resultado |
| -------------------- | ---------: |
| Mediana antes        | 0,942719 s |
| Mediana después      | 0,555892 s |
| Mejora observada     |    41,03 % |
| Filas devueltas      |        782 |
| Resultados idénticos |       True |
| Validación completa  |       True |

![Benchmark repetido del ZORDER](../screenshots/06_benchmark_zorder_comparacion.png)

El uso de la mediana reduce el efecto de variaciones momentáneas del compute Serverless y proporciona una comparación más estable que una sola ejecución.

La mejora observada del **41,03 %** corresponde al efecto conjunto de:

* la compactación realizada por `OPTIMIZE`, que redujo la tabla de 73 archivos a 1;
* la reorganización física mediante `ZORDER BY (window, category)`;
* la reducción del problema de archivos pequeños;
* las condiciones variables del compute Serverless y sus mecanismos internos de optimización.

Por esta razón, la mejora no se atribuye exclusivamente al ZORDER. El resultado demuestra que la operación completa `OPTIMIZE + ZORDER` mejoró el tiempo mediano de la consulta utilizada por el dashboard, manteniendo exactamente las mismas 782 filas y resultados idénticos antes y después.


---

## 5.8 Conclusión final

El pipeline cumplió el flujo completo solicitado:

* Bronze realizó la ingesta mediante Auto Loader y checkpoint.
* El reinicio de Bronze no generó duplicados.
* Silver deduplicó los eventos y mantuvo el estado mediante `MERGE INTO`.
* Gold aplicó watermark, ventanas horarias y agregaciones streaming.
* Query Profile demostró el uso de watermark, mantenimiento de estado,
shuffle y agregaciones durante la ejecución streaming de Gold.
* El ZORDER quedó registrado explícitamente por `window` y `category`.
* La tabla Gold pasó de 73 archivos a 1.
* El benchmark repetido mostró una mejora de mediana del 41,03 %.
* Los resultados permanecieron idénticos antes y después de la optimización.

El resultado final representa un patrón de producción en el que la ingesta, el mantenimiento de estado y la capa analítica se encuentran separados, son reiniciables y disponen de evidencia técnica verificable.


