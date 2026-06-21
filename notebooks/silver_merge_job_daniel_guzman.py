# Databricks notebook source

# ================================================================
# SILVER JOB — CONFIGURACIÓN Y PARÁMETROS
#
# El mismo notebook se utilizará en dos tareas:
# - batch_01_reset: crea la tabla de evidencia y carga Batch 01
# - batch_02_merge: procesa Batch 02 sobre el resultado anterior
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window
from delta.tables import DeltaTable


# ------------------------------------------------
# 1. Parámetro recibido desde Lakeflow Jobs
# ------------------------------------------------

try:
    JOB_STEP = dbutils.widgets.get("job_step")
except Exception:
    dbutils.widgets.dropdown(
        "job_step",
        "batch_01_reset",
        [
            "batch_01_reset",
            "batch_02_merge",
        ],
        "Paso del Job",
    )

    JOB_STEP = dbutils.widgets.get("job_step")


JOB_STEP = JOB_STEP.strip().lower()


VALID_JOB_STEPS = {
    "batch_01_reset",
    "batch_02_merge",
}


if JOB_STEP not in VALID_JOB_STEPS:
    raise ValueError(
        "Parámetro job_step inválido. "
        f"Valor recibido={JOB_STEP}. "
        f"Valores permitidos={sorted(VALID_JOB_STEPS)}."
    )


# ------------------------------------------------
# 2. Tablas del proyecto
# ------------------------------------------------

BRONZE_TABLE = (
    "workspace.bronze."
    "transactions_stream_proyecto_daniel_guzman"
)

JOB_SILVER_TABLE = (
    "workspace.silver."
    "transactions_stream_job_daniel_guzman"
)


if not spark.catalog.tableExists(BRONZE_TABLE):
    raise RuntimeError(
        f"No existe la tabla Bronze requerida: {BRONZE_TABLE}"
    )


# ------------------------------------------------
# 3. Configuración esperada por cada tarea
# ------------------------------------------------

if JOB_STEP == "batch_01_reset":

    SOURCE_BATCHES = [
        "batch_01_initial",
    ]

    EXPECTED_SOURCE_ROWS = 50_000
    EXPECTED_FINAL_ROWS = 50_000
    EXPECTED_INSERTS = 50_000
    EXPECTED_UPDATES = 0

else:

    SOURCE_BATCHES = [
        "batch_02_new",
        "batch_02_update",
    ]

    EXPECTED_SOURCE_ROWS = 22_000
    EXPECTED_FINAL_ROWS = 70_000
    EXPECTED_INSERTS = 20_000
    EXPECTED_UPDATES = 2_000


# ------------------------------------------------
# 4. Resumen visible de configuración
# ------------------------------------------------

configuration_rows = [
    (
        "Paso recibido",
        JOB_STEP,
    ),
    (
        "Tabla Bronze",
        BRONZE_TABLE,
    ),
    (
        "Tabla Silver del Job",
        JOB_SILVER_TABLE,
    ),
    (
        "Source batches",
        ", ".join(SOURCE_BATCHES),
    ),
    (
        "Filas fuente esperadas",
        str(EXPECTED_SOURCE_ROWS),
    ),
    (
        "Filas finales esperadas",
        str(EXPECTED_FINAL_ROWS),
    ),
    (
        "Inserciones esperadas",
        str(EXPECTED_INSERTS),
    ),
    (
        "Actualizaciones esperadas",
        str(EXPECTED_UPDATES),
    ),
]


df_job_configuration = spark.createDataFrame(
    configuration_rows,
    schema=T.StructType([
        T.StructField(
            "configuration",
            T.StringType(),
            False,
        ),
        T.StructField(
            "value",
            T.StringType(),
            False,
        ),
    ]),
)


print("=" * 80)
print("SILVER JOB — CONFIGURACIÓN VALIDADA")
print("=" * 80)
print(f"Paso recibido              : {JOB_STEP}")
print(f"Tabla Bronze               : {BRONZE_TABLE}")
print(f"Tabla Silver de evidencia  : {JOB_SILVER_TABLE}")
print(f"Lotes fuente               : {SOURCE_BATCHES}")
print(f"Filas fuente esperadas     : {EXPECTED_SOURCE_ROWS:,}")
print(f"Filas finales esperadas    : {EXPECTED_FINAL_ROWS:,}")
print(f"Inserciones esperadas      : {EXPECTED_INSERTS:,}")
print(f"Actualizaciones esperadas  : {EXPECTED_UPDATES:,}")
print("=" * 80)


display(
    df_job_configuration
)



# COMMAND ----------

# ================================================================
# SILVER JOB — LECTURA Y DEDUPLICACIÓN DEL LOTE
#
# Esta celda:
# - lee únicamente los source_batch correspondientes al paso
# - deduplica por transaction_id
# - conserva la versión más reciente
# - valida cantidades antes del MERGE
# ================================================================


# ------------------------------------------------
# 1. Validar las columnas necesarias
# ------------------------------------------------

required_columns = {
    "transaction_id",
    "event_time",
    "event_version",
    "event_updated_at",
    "status",
    "errors",
    "is_fraud",
    "source_batch",
    "_ingested_at",
}


bronze_columns = set(
    spark.table(BRONZE_TABLE).columns
)


missing_columns = sorted(
    required_columns - bronze_columns
)


if missing_columns:
    raise RuntimeError(
        "La tabla Bronze no contiene todas las columnas requeridas. "
        f"Columnas faltantes={missing_columns}"
    )


# ------------------------------------------------
# 2. Leer el lote correspondiente al paso del Job
# ------------------------------------------------

df_job_source_raw = (
    spark.table(BRONZE_TABLE)
    .filter(
        F.col("source_batch").isin(
            SOURCE_BATCHES
        )
    )
)


source_rows = (
    df_job_source_raw.count()
)


source_distinct_ids = (
    df_job_source_raw
    .select("transaction_id")
    .distinct()
    .count()
)


source_null_ids = (
    df_job_source_raw
    .filter(
        F.col("transaction_id").isNull()
    )
    .count()
)


# ------------------------------------------------
# 3. Deduplicación con row_number
# ------------------------------------------------

deduplication_window = (
    Window
    .partitionBy("transaction_id")
    .orderBy(
        F.col("event_version").desc_nulls_last(),
        F.col("event_updated_at").desc_nulls_last(),
        F.col("_ingested_at").desc_nulls_last(),
    )
)


df_job_source_deduplicated = (
    df_job_source_raw
    .withColumn(
        "_row_number",
        F.row_number().over(
            deduplication_window
        ),
    )
    .filter(
        F.col("_row_number") == 1
    )
    .drop("_row_number")
)


deduplicated_rows = (
    df_job_source_deduplicated.count()
)


deduplicated_distinct_ids = (
    df_job_source_deduplicated
    .select("transaction_id")
    .distinct()
    .count()
)


duplicates_after_deduplication = (
    deduplicated_rows
    - deduplicated_distinct_ids
)


# ------------------------------------------------
# 4. Validación del lote
# ------------------------------------------------

source_validation_passed = (
    source_rows == EXPECTED_SOURCE_ROWS
    and source_distinct_ids == EXPECTED_SOURCE_ROWS
    and source_null_ids == 0
    and deduplicated_rows == EXPECTED_SOURCE_ROWS
    and deduplicated_distinct_ids == EXPECTED_SOURCE_ROWS
    and duplicates_after_deduplication == 0
)


if not source_validation_passed:
    raise RuntimeError(
        "La validación de lectura y deduplicación falló. "
        f"Paso={JOB_STEP}, "
        f"filas fuente={source_rows:,}, "
        f"IDs fuente={source_distinct_ids:,}, "
        f"IDs nulos={source_null_ids:,}, "
        f"filas deduplicadas={deduplicated_rows:,}, "
        f"IDs deduplicados={deduplicated_distinct_ids:,}, "
        f"duplicados finales={duplicates_after_deduplication:,}."
    )


# ------------------------------------------------
# 5. Resumen visible
# ------------------------------------------------

deduplication_summary_rows = [
    (
        "Paso ejecutado",
        JOB_STEP,
    ),
    (
        "Filas fuente",
        str(source_rows),
    ),
    (
        "IDs distintos en fuente",
        str(source_distinct_ids),
    ),
    (
        "IDs nulos",
        str(source_null_ids),
    ),
    (
        "Filas deduplicadas",
        str(deduplicated_rows),
    ),
    (
        "IDs distintos deduplicados",
        str(deduplicated_distinct_ids),
    ),
    (
        "Duplicados después de row_number",
        str(duplicates_after_deduplication),
    ),
    (
        "Validación completa",
        str(source_validation_passed),
    ),
]


df_job_deduplication_summary = (
    spark.createDataFrame(
        deduplication_summary_rows,
        schema=T.StructType([
            T.StructField(
                "metric",
                T.StringType(),
                False,
            ),
            T.StructField(
                "value",
                T.StringType(),
                False,
            ),
        ]),
    )
)


print("=" * 80)
print("SILVER JOB — LOTE LEÍDO Y DEDUPLICADO")
print("=" * 80)
print(f"Paso ejecutado                   : {JOB_STEP}")
print(f"Lotes leídos                     : {SOURCE_BATCHES}")
print(f"Filas fuente                     : {source_rows:,}")
print(f"IDs distintos en fuente          : {source_distinct_ids:,}")
print(f"IDs nulos                        : {source_null_ids:,}")
print(f"Filas después de row_number      : {deduplicated_rows:,}")
print(f"IDs distintos deduplicados       : {deduplicated_distinct_ids:,}")
print(f"Duplicados después de deduplicar : {duplicates_after_deduplication:,}")
print(f"Validación completa              : {source_validation_passed}")
print("=" * 80)


display(
    df_job_deduplication_summary
)


print("\nMUESTRA DEL LOTE DEDUPLICADO")


display(
    df_job_source_deduplicated
    .select(
        "transaction_id",
        "event_version",
        "event_updated_at",
        "status",
        "errors",
        "is_fraud",
        "source_batch",
    )
    .orderBy(
        "transaction_id"
    )
    .limit(20)
)



# COMMAND ----------


# ================================================================
# SILVER JOB — MERGE CONDICIONAL Y VALIDACIÓN
#
# batch_01_reset:
# - reinicia únicamente la tabla Silver de evidencia
# - crea una tabla Delta vacía
# - inserta 50.000 registros mediante MERGE
#
# batch_02_merge:
# - exige que Silver tenga previamente 50.000 registros
# - inserta 20.000 registros
# - actualiza 2.000 cuando status cambia
# ================================================================


# ------------------------------------------------
# 1. Preparar o validar la tabla destino
# ------------------------------------------------

if JOB_STEP == "batch_01_reset":

    # La tabla es exclusiva de esta demostración del Job.
    spark.sql(
        f"DROP TABLE IF EXISTS {JOB_SILVER_TABLE}"
    )

    (
        df_job_source_deduplicated
        .limit(0)
        .write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(JOB_SILVER_TABLE)
    )

    target_rows_before = 0

else:

    if not spark.catalog.tableExists(JOB_SILVER_TABLE):
        raise RuntimeError(
            "La tarea batch_02_merge requiere que la tarea "
            "batch_01_reset haya creado primero la tabla "
            f"{JOB_SILVER_TABLE}."
        )

    target_rows_before = (
        spark.table(JOB_SILVER_TABLE).count()
    )

    target_distinct_ids_before = (
        spark.table(JOB_SILVER_TABLE)
        .select("transaction_id")
        .distinct()
        .count()
    )

    if (
        target_rows_before != 50_000
        or target_distinct_ids_before != 50_000
    ):
        raise RuntimeError(
            "El estado inicial de Silver no corresponde al resultado "
            "esperado de la primera tarea. "
            f"Filas={target_rows_before:,}, "
            f"IDs={target_distinct_ids_before:,}."
        )


# ------------------------------------------------
# 2. Ejecutar MERGE condicional
# ------------------------------------------------

target_delta = DeltaTable.forName(
    spark,
    JOB_SILVER_TABLE,
)


(
    target_delta.alias("target")
    .merge(
        df_job_source_deduplicated.alias("source"),
        "target.transaction_id = source.transaction_id",
    )
    .whenMatchedUpdateAll(
        condition=(
            "NOT (target.status <=> source.status)"
        )
    )
    .whenNotMatchedInsertAll()
    .execute()
)


# ------------------------------------------------
# 3. Recuperar métricas de Delta History
# ------------------------------------------------

df_latest_merge_history = (
    spark.sql(
        f"DESCRIBE HISTORY {JOB_SILVER_TABLE}"
    )
    .filter(
        F.col("operation") == "MERGE"
    )
    .orderBy(
        F.col("version").desc()
    )
    .limit(1)
)


latest_merge_row = (
    df_latest_merge_history.collect()[0]
)


operation_metrics = (
    latest_merge_row["operationMetrics"]
    or {}
)


actual_source_rows = int(
    operation_metrics.get(
        "numSourceRows",
        0,
    )
)

actual_inserted_rows = int(
    operation_metrics.get(
        "numTargetRowsInserted",
        0,
    )
)

actual_updated_rows = int(
    operation_metrics.get(
        "numTargetRowsUpdated",
        0,
    )
)


# ------------------------------------------------
# 4. Validar estado final
# ------------------------------------------------

df_job_silver_final = (
    spark.table(JOB_SILVER_TABLE)
)


target_rows_after = (
    df_job_silver_final.count()
)


target_distinct_ids_after = (
    df_job_silver_final
    .select("transaction_id")
    .distinct()
    .count()
)


target_duplicates_after = (
    target_rows_after
    - target_distinct_ids_after
)


version_1_rows = (
    df_job_silver_final
    .filter(
        F.col("event_version") == 1
    )
    .count()
)


version_2_rows = (
    df_job_silver_final
    .filter(
        F.col("event_version") == 2
    )
    .count()
)


if JOB_STEP == "batch_01_reset":

    expected_version_1_rows = 50_000
    expected_version_2_rows = 0

else:

    expected_version_1_rows = 68_000
    expected_version_2_rows = 2_000


merge_validation_passed = (
    actual_source_rows == EXPECTED_SOURCE_ROWS
    and actual_inserted_rows == EXPECTED_INSERTS
    and actual_updated_rows == EXPECTED_UPDATES
    and target_rows_after == EXPECTED_FINAL_ROWS
    and target_distinct_ids_after == EXPECTED_FINAL_ROWS
    and target_duplicates_after == 0
    and version_1_rows == expected_version_1_rows
    and version_2_rows == expected_version_2_rows
)


if not merge_validation_passed:
    raise RuntimeError(
        "La validación posterior al MERGE falló. "
        f"Paso={JOB_STEP}, "
        f"filas fuente según History={actual_source_rows:,}, "
        f"insertadas={actual_inserted_rows:,}, "
        f"actualizadas={actual_updated_rows:,}, "
        f"filas finales={target_rows_after:,}, "
        f"IDs finales={target_distinct_ids_after:,}, "
        f"duplicados={target_duplicates_after:,}, "
        f"versión 1={version_1_rows:,}, "
        f"versión 2={version_2_rows:,}."
    )


# ------------------------------------------------
# 5. Resumen visible para la evidencia del Job
# ------------------------------------------------

merge_summary_rows = [
    ("Paso ejecutado", JOB_STEP),
    ("Filas Silver antes", str(target_rows_before)),
    ("Filas fuente según Delta History", str(actual_source_rows)),
    ("Filas insertadas", str(actual_inserted_rows)),
    ("Filas actualizadas", str(actual_updated_rows)),
    ("Filas Silver después", str(target_rows_after)),
    ("IDs distintos después", str(target_distinct_ids_after)),
    ("Duplicados después", str(target_duplicates_after)),
    ("Filas versión 1", str(version_1_rows)),
    ("Filas versión 2", str(version_2_rows)),
    ("Validación completa", str(merge_validation_passed)),
]


df_job_merge_summary = spark.createDataFrame(
    merge_summary_rows,
    schema=T.StructType([
        T.StructField(
            "metric",
            T.StringType(),
            False,
        ),
        T.StructField(
            "value",
            T.StringType(),
            False,
        ),
    ]),
)


print("=" * 80)
print("SILVER JOB — MERGE FINALIZADO Y VALIDADO")
print("=" * 80)
print(f"Paso ejecutado                    : {JOB_STEP}")
print(f"Filas Silver antes                : {target_rows_before:,}")
print(f"Filas fuente según Delta History  : {actual_source_rows:,}")
print(f"Filas insertadas                  : {actual_inserted_rows:,}")
print(f"Filas actualizadas                : {actual_updated_rows:,}")
print(f"Filas Silver después              : {target_rows_after:,}")
print(f"IDs distintos después             : {target_distinct_ids_after:,}")
print(f"Duplicados después                : {target_duplicates_after:,}")
print(f"Filas con versión 1               : {version_1_rows:,}")
print(f"Filas con versión 2               : {version_2_rows:,}")
print(f"Validación completa               : {merge_validation_passed}")
print("=" * 80)


display(
    df_job_merge_summary
)


print("\nDELTA HISTORY DEL MERGE")


display(
    df_latest_merge_history.select(
        "version",
        "timestamp",
        "operation",
        "operationParameters",
        "operationMetrics",
    )
)


print("\nMUESTRA DEL ESTADO FINAL DE SILVER")


display(
    df_job_silver_final
    .select(
        "transaction_id",
        "event_version",
        "event_updated_at",
        "status",
        "errors",
        "is_fraud",
        "source_batch",
    )
    .orderBy(
        "transaction_id"
    )
    .limit(20)
)

