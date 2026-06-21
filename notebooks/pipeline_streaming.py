# Databricks notebook source
# MAGIC %md
# MAGIC # Proyecto Semana 06 — Pipeline de Streaming con Optimización Documentada
# MAGIC
# MAGIC **Estudiante:** Daniel Fernando Guzmán Mejía
# MAGIC **Semana:** 06
# MAGIC **Entorno:** Databricks Free Edition — Serverless
# MAGIC **Dataset:** Financial Transactions
# MAGIC
# MAGIC ## Arquitectura implementada
# MAGIC
# MAGIC ```text
# MAGIC Archivos CSV controlados en Volume personal
# MAGIC                   │
# MAGIC                   │ Auto Loader + esquema explícito
# MAGIC                   ▼
# MAGIC Bronze — ingesta incremental con checkpoint
# MAGIC                   │
# MAGIC                   │ Lectura batch + deduplicación + MERGE
# MAGIC                   ▼
# MAGIC Silver — estado actualizado por transacción
# MAGIC                   │
# MAGIC                   │ Streaming + watermark + ventanas de 1 hora
# MAGIC                   ▼
# MAGIC Gold — agregaciones para dashboard de fraude
# MAGIC                   │
# MAGIC                   │ OPTIMIZE + ZORDER
# MAGIC                   ▼
# MAGIC Consultas analíticas optimizadas
# MAGIC ```
# MAGIC
# MAGIC El proyecto utiliza nombres de tablas y rutas personales para evitar colisiones con los recursos de otros participantes.
# MAGIC
# MAGIC Debido a que el compute disponible es Serverless, las variantes temporizadas con `processingTime` quedarán preparadas para un entorno compatible. Las ejecuciones prácticas acotadas se realizarán mediante `availableNow`.
# MAGIC

# COMMAND ----------


# ================================================================
# PROYECTO SEMANA 06
# CONFIGURACIÓN E INVENTARIO INICIAL
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T


# ------------------------------------------------
# 1. Identidad y recursos principales
# ------------------------------------------------

USER_SLUG = "daniel_guzman"

CATALOG_NAME = "workspace"
VOLUME_SCHEMA = "default"
VOLUME_NAME = "daniel_guzman"

VOLUME_ROOT = (
    f"/Volumes/{CATALOG_NAME}/"
    f"{VOLUME_SCHEMA}/{VOLUME_NAME}"
)

PROJECT_VOLUME_ROOT = (
    f"{VOLUME_ROOT}/semana_06/"
    "proyecto/pipeline_streaming"
)


# ------------------------------------------------
# 2. Rutas exclusivas del proyecto
# ------------------------------------------------

LANDING_ROOT = (
    f"{PROJECT_VOLUME_ROOT}/landing"
)

LANDING_STAGING = (
    f"{LANDING_ROOT}/staging"
)

LANDING_INBOX = (
    f"{LANDING_ROOT}/inbox"
)

CHECKPOINT_ROOT = (
    f"{PROJECT_VOLUME_ROOT}/checkpoints"
)

BRONZE_CHECKPOINT = (
    f"{CHECKPOINT_ROOT}/bronze"
)

GOLD_CHECKPOINT = (
    f"{CHECKPOINT_ROOT}/gold"
)

SCHEMA_ROOT = (
    f"{PROJECT_VOLUME_ROOT}/schemas"
)

BRONZE_SCHEMA_LOCATION = (
    f"{SCHEMA_ROOT}/bronze"
)

EVIDENCE_OUTPUT_ROOT = (
    f"{PROJECT_VOLUME_ROOT}/outputs"
)


# ------------------------------------------------
# 3. Fuentes disponibles de semanas anteriores
# ------------------------------------------------

TRANSACTIONS_SOURCE_TABLE = (
    "workspace.bronze.transactions"
)

FRAUD_LABELS_CANDIDATE_TABLE = (
    "workspace.bronze.fraud_labels"
)

FINANCIAL_DATASET_VOLUME_PATH = (
    f"{VOLUME_ROOT}/semana_02/"
    "financial_transaction_dataset"
)


# ------------------------------------------------
# 4. Tablas personales del proyecto
# ------------------------------------------------

BRONZE_TABLE = (
    "workspace.bronze."
    "transactions_stream_proyecto_daniel_guzman"
)

SILVER_TABLE = (
    "workspace.silver."
    "transactions_stream_proyecto_daniel_guzman"
)

GOLD_TABLE = (
    "workspace.gold."
    "fraude_streaming_daniel_guzman"
)


# ------------------------------------------------
# 5. Configuración del trigger
#
# processingTime queda preparado para Enterprise.
# availableNow será la variante ejecutada en Serverless.
# ------------------------------------------------

BRONZE_PROCESSING_TIME_INTERVAL = "30 seconds"

RUN_PROCESSING_TIME = False

EXECUTED_TRIGGER_MODE = (
    "availableNow"
)


# ------------------------------------------------
# 6. Funciones auxiliares seguras
# ------------------------------------------------

def path_exists(path: str) -> bool:
    """
    Comprueba si una ruta puede ser consultada.
    No elimina ni modifica archivos.
    """
    try:
        dbutils.fs.ls(path)
        return True
    except Exception:
        return False


def create_project_directory(path: str) -> bool:
    """
    Crea una carpeta si todavía no existe.
    """
    try:
        return bool(
            dbutils.fs.mkdirs(path)
        )
    except Exception as error:
        print(
            f"No fue posible crear {path}: "
            f"{str(error)[:250]}"
        )
        return False


def list_volume_files(path: str):
    """
    Lista archivos sin leer su contenido.
    """
    try:
        return dbutils.fs.ls(path)
    except Exception:
        return []


# ------------------------------------------------
# 7. Crear únicamente las carpetas del proyecto
# ------------------------------------------------

project_directories = [
    PROJECT_VOLUME_ROOT,
    LANDING_ROOT,
    LANDING_STAGING,
    LANDING_INBOX,
    CHECKPOINT_ROOT,
    BRONZE_CHECKPOINT,
    GOLD_CHECKPOINT,
    SCHEMA_ROOT,
    BRONZE_SCHEMA_LOCATION,
    EVIDENCE_OUTPUT_ROOT,
]

directory_creation_results = []

for directory_path in project_directories:
    creation_result = create_project_directory(
        directory_path
    )

    directory_creation_results.append(
        (
            directory_path,
            bool(creation_result),
            bool(path_exists(directory_path)),
        )
    )


directory_schema = T.StructType([
    T.StructField(
        "path",
        T.StringType(),
        False,
    ),
    T.StructField(
        "mkdir_result",
        T.BooleanType(),
        False,
    ),
    T.StructField(
        "path_available",
        T.BooleanType(),
        False,
    ),
])


df_project_directories = (
    spark.createDataFrame(
        directory_creation_results,
        schema=directory_schema,
    )
)


# ------------------------------------------------
# 8. Inventariar catálogos, schemas y Volumes
# ------------------------------------------------

df_catalogs = (
    spark.sql(
        "SHOW CATALOGS"
    )
    .orderBy(
        "catalog"
    )
)


df_schemas = (
    spark.sql(
        f"SHOW SCHEMAS IN {CATALOG_NAME}"
    )
    .orderBy(
        "databaseName"
    )
)


df_volumes = (
    spark.sql(
        f"SHOW VOLUMES IN "
        f"{CATALOG_NAME}.{VOLUME_SCHEMA}"
    )
)


# ------------------------------------------------
# 9. Inventariar tablas relevantes
# ------------------------------------------------

df_bronze_tables = (
    spark.sql(
        f"SHOW TABLES IN {CATALOG_NAME}.bronze"
    )
)


df_silver_tables = (
    spark.sql(
        f"SHOW TABLES IN {CATALOG_NAME}.silver"
    )
)


df_gold_tables = (
    spark.sql(
        f"SHOW TABLES IN {CATALOG_NAME}.gold"
    )
)


df_relevant_bronze_tables = (
    df_bronze_tables
    .filter(
        F.lower(
            F.col("tableName")
        ).rlike(
            "transaction|fraud"
        )
    )
    .orderBy(
        "tableName"
    )
)


# ------------------------------------------------
# 10. Validar fuente principal
# ------------------------------------------------

transactions_source_exists = (
    spark.catalog.tableExists(
        TRANSACTIONS_SOURCE_TABLE
    )
)

fraud_labels_source_exists = (
    spark.catalog.tableExists(
        FRAUD_LABELS_CANDIDATE_TABLE
    )
)


if not transactions_source_exists:
    raise RuntimeError(
        "No existe la tabla fuente esperada: "
        f"{TRANSACTIONS_SOURCE_TABLE}"
    )


df_transactions_schema = (
    spark.sql(
        f"DESCRIBE TABLE "
        f"{TRANSACTIONS_SOURCE_TABLE}"
    )
    .filter(
        """
        col_name IS NOT NULL
        AND col_name <> ''
        AND col_name NOT LIKE '#%'
        """
    )
)


df_transactions_detail = (
    spark.sql(
        f"DESCRIBE DETAIL "
        f"{TRANSACTIONS_SOURCE_TABLE}"
    )
)


detail_columns = [
    column_name
    for column_name in [
        "format",
        "location",
        "numFiles",
        "sizeInBytes",
        "partitionColumns",
    ]
    if column_name
    in df_transactions_detail.columns
]


# ------------------------------------------------
# 11. Inventariar archivos del dataset original
# ------------------------------------------------

financial_dataset_files = (
    list_volume_files(
        FINANCIAL_DATASET_VOLUME_PATH
    )
)


financial_files_rows = [
    (
        file_info.name,
        file_info.path,
        int(file_info.size),
        bool(file_info.isDir()),
    )
    for file_info
    in financial_dataset_files
]


financial_files_schema = T.StructType([
    T.StructField(
        "file_name",
        T.StringType(),
        False,
    ),
    T.StructField(
        "file_path",
        T.StringType(),
        False,
    ),
    T.StructField(
        "size_bytes",
        T.LongType(),
        False,
    ),
    T.StructField(
        "is_directory",
        T.BooleanType(),
        False,
    ),
])


df_financial_dataset_files = (
    spark.createDataFrame(
        financial_files_rows,
        schema=financial_files_schema,
    )
    if financial_files_rows
    else spark.createDataFrame(
        [],
        schema=financial_files_schema,
    )
)


# ------------------------------------------------
# 12. Resumen de configuración
# ------------------------------------------------

configuration_rows = [
    (
        "Usuario",
        USER_SLUG,
        True,
    ),
    (
        "Volume personal",
        VOLUME_ROOT,
        path_exists(VOLUME_ROOT),
    ),
    (
        "Ruta del proyecto",
        PROJECT_VOLUME_ROOT,
        path_exists(PROJECT_VOLUME_ROOT),
    ),
    (
        "Fuente de transacciones",
        TRANSACTIONS_SOURCE_TABLE,
        transactions_source_exists,
    ),
    (
        "Fuente candidata de fraude",
        FRAUD_LABELS_CANDIDATE_TABLE,
        fraud_labels_source_exists,
    ),
    (
        "Tabla Bronze",
        BRONZE_TABLE,
        True,
    ),
    (
        "Tabla Silver",
        SILVER_TABLE,
        True,
    ),
    (
        "Tabla Gold",
        GOLD_TABLE,
        True,
    ),
    (
        "Trigger solicitado",
        BRONZE_PROCESSING_TIME_INTERVAL,
        True,
    ),
    (
        "Trigger ejecutado",
        EXECUTED_TRIGGER_MODE,
        True,
    ),
]


configuration_schema = T.StructType([
    T.StructField(
        "resource",
        T.StringType(),
        False,
    ),
    T.StructField(
        "value",
        T.StringType(),
        False,
    ),
    T.StructField(
        "available",
        T.BooleanType(),
        False,
    ),
])


df_configuration_summary = (
    spark.createDataFrame(
        configuration_rows,
        schema=configuration_schema,
    )
)


# ------------------------------------------------
# 13. Resultados visibles
# ------------------------------------------------

print("=" * 80)
print("CONFIGURACIÓN DEL PROYECTO SEMANA 06")
print("=" * 80)
print(
    f"Usuario                  : {USER_SLUG}"
)
print(
    f"Volume personal          : {VOLUME_ROOT}"
)
print(
    f"Ruta del proyecto        : {PROJECT_VOLUME_ROOT}"
)
print(
    f"Landing inbox            : {LANDING_INBOX}"
)
print(
    f"Checkpoint Bronze        : {BRONZE_CHECKPOINT}"
)
print(
    f"Checkpoint Gold          : {GOLD_CHECKPOINT}"
)
print(
    f"Schema location Bronze   : {BRONZE_SCHEMA_LOCATION}"
)
print("-" * 80)
print(
    f"Fuente de transacciones  : {TRANSACTIONS_SOURCE_TABLE}"
)
print(
    f"Fuente de fraude existe  : {fraud_labels_source_exists}"
)
print("-" * 80)
print(
    f"Tabla Bronze             : {BRONZE_TABLE}"
)
print(
    f"Tabla Silver             : {SILVER_TABLE}"
)
print(
    f"Tabla Gold               : {GOLD_TABLE}"
)
print("-" * 80)
print(
    f"processingTime solicitado: "
    f"{BRONZE_PROCESSING_TIME_INTERVAL}"
)
print(
    f"Trigger ejecutable actual: "
    f"{EXECUTED_TRIGGER_MODE}"
)
print("=" * 80)


print("\nRESUMEN DE CONFIGURACIÓN")

display(
    df_configuration_summary
)


print("\nDIRECTORIOS DEL PROYECTO")

display(
    df_project_directories
)


print("\nVOLUMES DISPONIBLES")

display(
    df_volumes
)


print("\nTABLAS BRONZE RELACIONADAS CON TRANSACCIONES O FRAUDE")

display(
    df_relevant_bronze_tables
    .limit(50)
)


print("\nESQUEMA DE LA FUENTE DE TRANSACCIONES")

display(
    df_transactions_schema
)


print("\nDETALLE FÍSICO DE LA FUENTE")

display(
    df_transactions_detail
    .select(
        *detail_columns
    )
)


print("\nARCHIVOS DEL DATASET FINANCIAL TRANSACTIONS")

display(
    df_financial_dataset_files
    .orderBy(
        F.desc("size_bytes")
    )
    .limit(20)
)



# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 0 — Validación del modelo fuente y adaptación del dataset
# MAGIC
# MAGIC El enunciado utiliza nombres de negocio como `transaction_id`, `category`, `status` y `num_fraudulent`. El dataset disponible utiliza nombres diferentes y debe adaptarse antes de construir el pipeline.
# MAGIC
# MAGIC En esta sección se valida:
# MAGIC
# MAGIC * el encabezado real del archivo CSV de transacciones;
# MAGIC * el esquema de la tabla de etiquetas de fraude;
# MAGIC * el formato de `amount`;
# MAGIC * el contenido de `errors`;
# MAGIC * la relación entre los identificadores de transacciones y las etiquetas de fraude.
# MAGIC
# MAGIC La adaptación definitiva se realizará únicamente después de comprobar estas estructuras.
# MAGIC

# COMMAND ----------

# ================================================================
# VALIDACIÓN DEL MODELO FUENTE
# TRANSACCIONES, ESTADO Y ETIQUETAS DE FRAUDE
# ================================================================

from pyspark.sql import functions as F


# ------------------------------------------------
# 1. Archivos fuente
# ------------------------------------------------

RAW_TRANSACTIONS_FILE = (
    f"{FINANCIAL_DATASET_VOLUME_PATH}/"
    "transactions_data.csv"
)

RAW_FRAUD_LABELS_FILE = (
    f"{FINANCIAL_DATASET_VOLUME_PATH}/"
    "train_fraud_labels.json"
)


# ------------------------------------------------
# 2. Validar disponibilidad
# ------------------------------------------------

raw_transactions_available = path_exists(
    RAW_TRANSACTIONS_FILE
)

raw_fraud_labels_available = path_exists(
    RAW_FRAUD_LABELS_FILE
)

if not raw_transactions_available:
    raise RuntimeError(
        "No se encontró el archivo original de transacciones: "
        f"{RAW_TRANSACTIONS_FILE}"
    )


# ------------------------------------------------
# 3. Leer únicamente una muestra del CSV
#
# inferSchema está desactivado.
# Todas las columnas se leen temporalmente como string
# solo para inspeccionar encabezado y formato.
# ------------------------------------------------

df_raw_transactions_preview = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("mode", "PERMISSIVE")
    .load(RAW_TRANSACTIONS_FILE)
    .limit(10)
)


raw_transaction_columns = (
    df_raw_transactions_preview.columns
)


# ------------------------------------------------
# 4. Revisar tabla Delta de transacciones
# ------------------------------------------------

df_transaction_business_preview = (
    spark.table(
        TRANSACTIONS_SOURCE_TABLE
    )
    .select(
        "id",
        "date",
        "client_id",
        "amount",
        "mcc",
        "errors",
    )
    .limit(20)
)


df_amount_examples = (
    spark.table(
        TRANSACTIONS_SOURCE_TABLE
    )
    .select(
        F.col("amount").cast("string").alias("amount_raw")
    )
    .filter(
        F.col("amount_raw").isNotNull()
    )
    .distinct()
    .limit(20)
)


df_error_distribution = (
    spark.table(
        TRANSACTIONS_SOURCE_TABLE
    )
    .groupBy(
        F.when(
            F.col("errors").isNull()
            | (
                F.trim(
                    F.col("errors")
                )
                == ""
            ),
            F.lit("<SIN_ERROR>"),
        )
        .otherwise(
            F.col("errors")
        )
        .alias("errors_value")
    )
    .count()
    .orderBy(
        F.desc("count")
    )
    .limit(20)
)


# ------------------------------------------------
# 5. Revisar etiquetas de fraude
# ------------------------------------------------

if fraud_labels_source_exists:
    df_fraud_labels_schema = (
        spark.sql(
            f"DESCRIBE TABLE "
            f"{FRAUD_LABELS_CANDIDATE_TABLE}"
        )
        .filter(
            """
            col_name IS NOT NULL
            AND col_name <> ''
            AND col_name NOT LIKE '#%'
            """
        )
    )

    df_fraud_labels_preview = (
        spark.table(
            FRAUD_LABELS_CANDIDATE_TABLE
        )
        .limit(20)
    )

    fraud_label_columns = (
        spark.table(
            FRAUD_LABELS_CANDIDATE_TABLE
        )
        .columns
    )
else:
    df_fraud_labels_schema = None
    df_fraud_labels_preview = None
    fraud_label_columns = []


# ------------------------------------------------
# 6. Identificar columnas candidatas
# ------------------------------------------------

transaction_id_candidates = [
    column_name
    for column_name in raw_transaction_columns
    if any(
        keyword in column_name.lower()
        for keyword in [
            "id",
            "transaction",
        ]
    )
]


fraud_id_candidates = [
    column_name
    for column_name in fraud_label_columns
    if any(
        keyword in column_name.lower()
        for keyword in [
            "id",
            "transaction",
        ]
    )
]


fraud_value_candidates = [
    column_name
    for column_name in fraud_label_columns
    if any(
        keyword in column_name.lower()
        for keyword in [
            "fraud",
            "label",
            "target",
            "class",
        ]
    )
]


# ------------------------------------------------
# 7. Mostrar resultados
# ------------------------------------------------

print("=" * 80)
print("VALIDACIÓN DEL MODELO FUENTE")
print("=" * 80)
print(
    f"CSV de transacciones disponible : "
    f"{raw_transactions_available}"
)
print(
    f"JSON de fraude disponible        : "
    f"{raw_fraud_labels_available}"
)
print("-" * 80)
print(
    "Columnas del CSV original:"
)
print(
    raw_transaction_columns
)
print("-" * 80)
print(
    "Columnas de la tabla de fraude:"
)
print(
    fraud_label_columns
)
print("-" * 80)
print(
    "Candidatas a ID en transacciones:"
)
print(
    transaction_id_candidates
)
print(
    "Candidatas a ID en fraude:"
)
print(
    fraud_id_candidates
)
print(
    "Candidatas a etiqueta de fraude:"
)
print(
    fraud_value_candidates
)
print("=" * 80)


print("\nMUESTRA DEL CSV ORIGINAL")

display(
    df_raw_transactions_preview
)


print("\nMUESTRA DE LA TABLA DELTA DE TRANSACCIONES")

display(
    df_transaction_business_preview
)


print("\nFORMATOS OBSERVADOS EN AMOUNT")

display(
    df_amount_examples
)


print("\nDISTRIBUCIÓN PRINCIPAL DE ERRORS")

display(
    df_error_distribution
)


if df_fraud_labels_schema is not None:
    print("\nESQUEMA DE LAS ETIQUETAS DE FRAUDE")

    display(
        df_fraud_labels_schema
    )


if df_fraud_labels_preview is not None:
    print("\nMUESTRA DE LAS ETIQUETAS DE FRAUDE")

    display(
        df_fraud_labels_preview
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ### Adaptación del modelo de datos
# MAGIC
# MAGIC El dataset disponible utiliza los siguientes nombres:
# MAGIC
# MAGIC | Columna original | Columna del pipeline         |
# MAGIC | ---------------- | ---------------------------- |
# MAGIC | `id`             | `transaction_id`             |
# MAGIC | `date`           | `event_time`                 |
# MAGIC | `mcc`            | `category`                   |
# MAGIC | `amount`         | `amount` limpio como decimal |
# MAGIC | `errors`         | fuente para derivar `status` |
# MAGIC
# MAGIC La columna `status` no existe directamente en el dataset. Se derivará de manera determinística:
# MAGIC
# MAGIC * `APPROVED` cuando `errors` sea nulo o vacío;
# MAGIC * `DECLINED` cuando exista uno o más errores.
# MAGIC
# MAGIC Esta decisión permite implementar y probar el `MERGE` condicional solicitado en Silver.
# MAGIC
# MAGIC Las etiquetas de fraude están almacenadas en una estructura genérica formada por `json_key` y `json_value`. Antes de incorporarlas al pipeline se inspeccionará el mapa JSON de forma limitada, evitando mostrar el contenido completo.
# MAGIC

# COMMAND ----------

# ================================================================
# INSPECCIÓN SEGURA DE LAS ETIQUETAS DE FRAUDE
# Evita mostrar el JSON completo almacenado en json_value
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T


# ------------------------------------------------
# 1. Fuente genérica de etiquetas
# ------------------------------------------------

df_fraud_raw = (
    spark.table(
        FRAUD_LABELS_CANDIDATE_TABLE
    )
    .select(
        "json_key",
        "json_value",
        "_ingested_at",
        "_source_path",
        "_source_format",
    )
)


# ------------------------------------------------
# 2. Perfil del contenido sin mostrar el JSON completo
# ------------------------------------------------

df_fraud_content_profile = (
    df_fraud_raw
    .select(
        "json_key",
        F.length(
            F.col("json_value")
        ).alias("json_value_length"),
        F.substring(
            F.col("json_value"),
            1,
            300,
        ).alias("json_value_preview"),
        "_source_format",
        "_source_path",
    )
)


# ------------------------------------------------
# 3. Intentar interpretar json_value como mapa
# ------------------------------------------------

fraud_map_schema = T.MapType(
    T.StringType(),
    T.StringType(),
    True,
)


df_fraud_parsed = (
    df_fraud_raw
    .withColumn(
        "fraud_map",
        F.from_json(
            F.col("json_value"),
            fraud_map_schema,
        ),
    )
    .withColumn(
        "label_count",
        F.when(
            F.col("fraud_map").isNotNull(),
            F.size(
                F.col("fraud_map")
            ),
        ).otherwise(
            F.lit(0)
        ),
    )
)


df_fraud_parse_summary = (
    df_fraud_parsed
    .select(
        "json_key",
        "label_count",
        F.col(
            "fraud_map"
        ).isNotNull().alias(
            "parsed_as_map"
        ),
        F.length(
            F.col("json_value")
        ).alias(
            "json_value_length"
        ),
    )
    .orderBy(
        F.desc("label_count")
    )
)


# ------------------------------------------------
# 4. Seleccionar el mapa principal
# ------------------------------------------------

df_primary_fraud_map = (
    df_fraud_parsed
    .filter(
        F.col("fraud_map").isNotNull()
    )
    .orderBy(
        F.desc("label_count")
    )
    .limit(1)
)


# ------------------------------------------------
# 5. Extraer solamente las primeras 20 entradas
# ------------------------------------------------

df_fraud_sample_entries = (
    df_primary_fraud_map
    .select(
        "json_key",
        F.explode(
            F.slice(
                F.map_entries(
                    F.col("fraud_map")
                ),
                1,
                20,
            )
        ).alias("entry"),
    )
    .select(
        "json_key",
        F.col(
            "entry.key"
        ).alias(
            "transaction_id"
        ),
        F.col(
            "entry.value"
        ).alias(
            "fraud_label"
        ),
    )
)


# ------------------------------------------------
# 6. Muestra limitada para observar los valores posibles
# ------------------------------------------------

df_fraud_label_sample_distribution = (
    df_primary_fraud_map
    .select(
        F.explode(
            F.slice(
                F.map_entries(
                    F.col("fraud_map")
                ),
                1,
                1000,
            )
        ).alias("entry")
    )
    .select(
        F.col(
            "entry.value"
        ).alias(
            "fraud_label"
        )
    )
    .groupBy(
        "fraud_label"
    )
    .count()
    .orderBy(
        F.desc("count")
    )
)


# ------------------------------------------------
# 7. Comprobar que las claves corresponden a transacciones
# ------------------------------------------------

df_source_transaction_ids = (
    spark.table(
        TRANSACTIONS_SOURCE_TABLE
    )
    .select(
        F.col("id")
        .cast("string")
        .alias("transaction_id")
    )
)


df_fraud_sample_validation = (
    df_fraud_sample_entries
    .join(
        df_source_transaction_ids,
        on="transaction_id",
        how="left_semi",
    )
    .withColumn(
        "found_in_transactions",
        F.lit(True),
    )
)


# ------------------------------------------------
# 8. Resultados visibles
# ------------------------------------------------

fraud_raw_row_count = (
    df_fraud_raw.count()
)


print("=" * 80)
print("INSPECCIÓN SEGURA DE ETIQUETAS DE FRAUDE")
print("=" * 80)
print(
    f"Filas físicas en la tabla genérica : "
    f"{fraud_raw_row_count:,}"
)
print(
    "El contenido completo de json_value no se muestra "
    "para evitar exceder el límite visual."
)
print("=" * 80)


print("\nPERFIL DEL CONTENIDO JSON")

display(
    df_fraud_content_profile
)


print("\nRESULTADO DEL PARSEO COMO MAPA")

display(
    df_fraud_parse_summary
)


print("\nPRIMERAS 20 ETIQUETAS")

display(
    df_fraud_sample_entries
)


print("\nDISTRIBUCIÓN EN UNA MUESTRA DE 1.000 ETIQUETAS")

display(
    df_fraud_label_sample_distribution
)


print("\nVALIDACIÓN DE IDS CONTRA LA TABLA DE TRANSACCIONES")

display(
    df_fraud_sample_validation
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Incorporación de la etiqueta de fraude
# MAGIC
# MAGIC La fuente `workspace.bronze.fraud_labels` contiene una única fila con un mapa JSON de 8.914.963 entradas.
# MAGIC
# MAGIC La estructura comprobada es:
# MAGIC
# MAGIC ```text
# MAGIC transaction_id → Yes | No
# MAGIC ```
# MAGIC
# MAGIC Los identificadores observados corresponden a transacciones existentes. La etiqueta se normalizará así:
# MAGIC
# MAGIC * `Yes` → `is_fraud = 1`
# MAGIC * `No` → `is_fraud = 0`
# MAGIC
# MAGIC Debido al tamaño del JSON, no se interpretará repetidamente durante cada micro-batch. El mapa se materializará una sola vez como una tabla Delta personal con las columnas `transaction_id` e `is_fraud`.
# MAGIC
# MAGIC Esta tabla auxiliar permitirá enriquecer los archivos controlados del proyecto y calcular `num_fraudulent` en la capa Gold.
# MAGIC

# COMMAND ----------


# ================================================================
# MATERIALIZACIÓN DE ETIQUETAS DE FRAUDE
# Convierte el mapa JSON en una tabla Delta reutilizable
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T


# ------------------------------------------------
# 1. Tabla auxiliar personal
# ------------------------------------------------

FRAUD_LOOKUP_TABLE = (
    "workspace.silver."
    "fraud_labels_proyecto_daniel_guzman"
)


# ------------------------------------------------
# 2. Esquema del mapa JSON
# ------------------------------------------------

fraud_map_schema = T.MapType(
    T.StringType(),
    T.StringType(),
    True,
)


# ------------------------------------------------
# 3. Interpretar únicamente el objeto target
# ------------------------------------------------

df_fraud_map_source = (
    spark.table(
        FRAUD_LABELS_CANDIDATE_TABLE
    )
    .filter(
        F.col("json_key") == "target"
    )
    .select(
        F.from_json(
            F.col("json_value"),
            fraud_map_schema,
        ).alias("fraud_map")
    )
)


# ------------------------------------------------
# 4. Convertir el mapa en filas
# ------------------------------------------------

df_fraud_lookup_prepared = (
    df_fraud_map_source
    .select(
        F.explode(
            F.map_entries(
                F.col("fraud_map")
            )
        ).alias("entry")
    )
    .select(
        F.col("entry.key")
        .cast("long")
        .alias("transaction_id"),

        F.lower(
            F.trim(
                F.col("entry.value")
            )
        ).alias("fraud_label_normalized"),

        F.col("entry.value")
        .cast("string")
        .alias("fraud_label_raw"),
    )
    .withColumn(
        "is_fraud",
        F.when(
            F.col("fraud_label_normalized") == "yes",
            F.lit(1),
        )
        .when(
            F.col("fraud_label_normalized") == "no",
            F.lit(0),
        )
        .otherwise(
            F.lit(None).cast("int")
        )
        .cast("int")
    )
)


# ------------------------------------------------
# 5. Separar valores válidos y no reconocidos
# ------------------------------------------------

df_fraud_lookup_valid = (
    df_fraud_lookup_prepared
    .filter(
        F.col("transaction_id").isNotNull()
        & F.col("is_fraud").isNotNull()
    )
    .select(
        "transaction_id",
        "is_fraud",
        "fraud_label_raw",
    )
    .dropDuplicates(
        ["transaction_id"]
    )
)


df_fraud_lookup_invalid = (
    df_fraud_lookup_prepared
    .filter(
        F.col("transaction_id").isNull()
        | F.col("is_fraud").isNull()
    )
)


# ------------------------------------------------
# 6. Escribir tabla Delta
#
# Repartition distribuye la salida del mapa grande
# antes de materializarla físicamente.
# ------------------------------------------------

(
    df_fraud_lookup_valid
    .repartition(
        8,
        "transaction_id",
    )
    .write
    .format("delta")
    .mode("overwrite")
    .option(
        "overwriteSchema",
        "true",
    )
    .saveAsTable(
        FRAUD_LOOKUP_TABLE
    )
)


# ------------------------------------------------
# 7. Validaciones de la tabla materializada
# ------------------------------------------------

df_fraud_lookup = (
    spark.table(
        FRAUD_LOOKUP_TABLE
    )
)


fraud_lookup_row_count = (
    df_fraud_lookup.count()
)


fraud_lookup_distinct_ids = (
    df_fraud_lookup
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


invalid_label_count = (
    df_fraud_lookup_invalid.count()
)


df_fraud_lookup_distribution = (
    df_fraud_lookup
    .groupBy(
        "is_fraud",
        "fraud_label_raw",
    )
    .count()
    .withColumn(
        "percentage",
        F.round(
            F.col("count")
            / F.lit(
                fraud_lookup_row_count
            )
            * F.lit(100.0),
            6,
        )
    )
    .orderBy(
        "is_fraud"
    )
)


df_fraud_lookup_detail = (
    spark.sql(
        f"DESCRIBE DETAIL {FRAUD_LOOKUP_TABLE}"
    )
    .select(
        "format",
        "numFiles",
        "sizeInBytes",
        "location",
    )
)


df_fraud_lookup_sample = (
    df_fraud_lookup
    .orderBy(
        "transaction_id"
    )
    .limit(20)
)


# ------------------------------------------------
# 8. Resumen visible
# ------------------------------------------------

print("=" * 80)
print("DIMENSIÓN DELTA DE ETIQUETAS DE FRAUDE")
print("=" * 80)
print(
    f"Tabla creada                  : "
    f"{FRAUD_LOOKUP_TABLE}"
)
print(
    f"Registros materializados      : "
    f"{fraud_lookup_row_count:,}"
)
print(
    f"IDs distintos                 : "
    f"{fraud_lookup_distinct_ids:,}"
)
print(
    f"Etiquetas inválidas descartadas: "
    f"{invalid_label_count:,}"
)
print(
    f"Duplicados por transaction_id : "
    f"{fraud_lookup_row_count - fraud_lookup_distinct_ids:,}"
)
print("=" * 80)


print("\nDISTRIBUCIÓN DE ETIQUETAS")

display(
    df_fraud_lookup_distribution
)


print("\nDETALLE FÍSICO DE LA TABLA DELTA")

display(
    df_fraud_lookup_detail
)


print("\nMUESTRA DE LA DIMENSIÓN")

display(
    df_fraud_lookup_sample
)



# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 1 — Bronze: ingesta incremental con Auto Loader
# MAGIC
# MAGIC ### Simulación controlada de llegada de archivos
# MAGIC
# MAGIC El archivo original de transacciones supera 1 GB. Para ejecutar una prueba reproducible y segura se generarán dos archivos CSV controlados a partir de la tabla Delta fuente.
# MAGIC
# MAGIC La simulación tendrá este comportamiento:
# MAGIC
# MAGIC * **Batch 01:** 50.000 transacciones iniciales con IDs únicos.
# MAGIC * **Reinicio sin archivos nuevos:** el mismo checkpoint debe conservar los 50.000 registros sin duplicarlos.
# MAGIC * **Batch 02:** 20.000 transacciones nuevas y 2.000 eventos de actualización sobre IDs existentes.
# MAGIC
# MAGIC La verificación de ausencia de duplicados se realizará después del reinicio del Batch 01, antes de introducir deliberadamente los eventos actualizados del Batch 02.
# MAGIC
# MAGIC El segundo archivo contendrá actualizaciones intencionales para probar posteriormente el `MERGE` condicional de Silver. Por esta razón, Bronze conservará el historial completo de eventos en modo `append`, mientras Silver mantendrá un único estado por `transaction_id`.
# MAGIC

# COMMAND ----------


# ================================================================
# PREPARACIÓN DE ARCHIVOS CONTROLADOS PARA AUTO LOADER
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window


# ------------------------------------------------
# 1. Configuración de los batches
# ------------------------------------------------

INITIAL_BATCH_ROWS = 50_000
NEW_BATCH_ROWS = 20_000
UPDATE_BATCH_ROWS = 2_000

TOTAL_SOURCE_ROWS_REQUIRED = (
    INITIAL_BATCH_ROWS
    + NEW_BATCH_ROWS
)


BATCH_01_STAGING_DIR = (
    f"{LANDING_STAGING}/batch_01_initial"
)

BATCH_02_STAGING_DIR = (
    f"{LANDING_STAGING}/batch_02_updates_and_new"
)

BATCH_01_INBOX_FILE = (
    f"{LANDING_INBOX}/batch_01_initial.csv"
)

BATCH_02_INBOX_FILE = (
    f"{LANDING_INBOX}/batch_02_updates_and_new.csv"
)


# ------------------------------------------------
# 2. Seleccionar una muestra controlada de la fuente
#
# Primero se limita el volumen y después se ordenan
# únicamente los registros seleccionados.
# ------------------------------------------------

df_project_source_sample = (
    spark.table(
        TRANSACTIONS_SOURCE_TABLE
    )
    .select(
        F.col("id")
        .cast("long")
        .alias("transaction_id"),

        F.col("date")
        .cast("timestamp")
        .alias("event_time"),

        F.col("client_id")
        .cast("int")
        .alias("client_id"),

        F.col("card_id")
        .cast("int")
        .alias("card_id"),

        F.regexp_replace(
            F.col("amount").cast("string"),
            r"[$,]",
            "",
        )
        .cast(
            T.DecimalType(18, 2)
        )
        .alias("amount"),

        F.col("use_chip")
        .cast("string")
        .alias("use_chip"),

        F.col("merchant_id")
        .cast("int")
        .alias("merchant_id"),

        F.col("merchant_city")
        .cast("string")
        .alias("merchant_city"),

        F.col("merchant_state")
        .cast("string")
        .alias("merchant_state"),

        F.col("zip")
        .cast("double")
        .alias("zip"),

        F.col("mcc")
        .cast("int")
        .alias("category"),

        F.col("errors")
        .cast("string")
        .alias("errors"),
    )
    .dropDuplicates(
        ["transaction_id"]
    )
    .limit(
        TOTAL_SOURCE_ROWS_REQUIRED
    )
)


# ------------------------------------------------
# 3. Enriquecer con la dimensión de fraude
# ------------------------------------------------

df_project_source_enriched = (
    df_project_source_sample
    .join(
        spark.table(
            FRAUD_LOOKUP_TABLE
        )
        .select(
            "transaction_id",
            "is_fraud",
        ),
        on="transaction_id",
        how="left",
    )
    .withColumn(
        "is_fraud",
        F.coalesce(
            F.col("is_fraud"),
            F.lit(0),
        ).cast("int")
    )
    .withColumn(
        "status",
        F.when(
            F.col("errors").isNull()
            | (
                F.trim(
                    F.col("errors")
                )
                == ""
            ),
            F.lit("APPROVED"),
        )
        .otherwise(
            F.lit("DECLINED")
        )
    )
)


# ------------------------------------------------
# 4. Asignar posición estable dentro de la muestra
# ------------------------------------------------

sample_order_window = (
    Window.orderBy(
        "transaction_id"
    )
)


df_project_source_numbered = (
    df_project_source_enriched
    .withColumn(
        "project_row_number",
        F.row_number().over(
            sample_order_window
        ),
    )
)


# ------------------------------------------------
# 5. Batch 01: eventos iniciales
# ------------------------------------------------

df_batch_01 = (
    df_project_source_numbered
    .filter(
        F.col("project_row_number")
        <= INITIAL_BATCH_ROWS
    )
    .drop(
        "project_row_number"
    )
    .withColumn(
        "event_version",
        F.lit(1).cast("int")
    )
    .withColumn(
        "event_updated_at",
        F.col("event_time")
    )
    .withColumn(
        "source_batch",
        F.lit("batch_01_initial")
    )
)


# ------------------------------------------------
# 6. Batch 02A: actualizaciones intencionales
#
# Se invierte el estado de 2.000 transacciones
# y se asigna una versión posterior.
# ------------------------------------------------

df_batch_02_updates = (
    df_project_source_numbered
    .filter(
        F.col("project_row_number")
        <= UPDATE_BATCH_ROWS
    )
    .drop(
        "project_row_number"
    )
    .withColumn(
        "errors",
        F.when(
            F.col("status") == "APPROVED",
            F.lit("PROJECT_SIMULATED_DECLINE"),
        )
        .otherwise(
            F.lit(None).cast("string")
        )
    )
    .withColumn(
        "status",
        F.when(
            F.col("status") == "APPROVED",
            F.lit("DECLINED"),
        )
        .otherwise(
            F.lit("APPROVED")
        )
    )
    .withColumn(
        "event_version",
        F.lit(2).cast("int")
    )
    .withColumn(
        "event_updated_at",
        F.expr(
            "event_time + INTERVAL 1 DAY"
        )
    )
    .withColumn(
        "source_batch",
        F.lit("batch_02_update")
    )
)


# ------------------------------------------------
# 7. Batch 02B: transacciones nuevas
# ------------------------------------------------

df_batch_02_new = (
    df_project_source_numbered
    .filter(
        (
            F.col("project_row_number")
            > INITIAL_BATCH_ROWS
        )
        & (
            F.col("project_row_number")
            <= TOTAL_SOURCE_ROWS_REQUIRED
        )
    )
    .drop(
        "project_row_number"
    )
    .withColumn(
        "event_version",
        F.lit(1).cast("int")
    )
    .withColumn(
        "event_updated_at",
        F.col("event_time")
    )
    .withColumn(
        "source_batch",
        F.lit("batch_02_new")
    )
)


# ------------------------------------------------
# 8. Unir actualizaciones y registros nuevos
# ------------------------------------------------

canonical_column_order = [
    "transaction_id",
    "event_time",
    "event_version",
    "event_updated_at",
    "client_id",
    "card_id",
    "amount",
    "use_chip",
    "merchant_id",
    "merchant_city",
    "merchant_state",
    "zip",
    "category",
    "errors",
    "status",
    "is_fraud",
    "source_batch",
]


df_batch_01_output = (
    df_batch_01
    .select(
        *canonical_column_order
    )
)


df_batch_02_output = (
    df_batch_02_updates
    .select(
        *canonical_column_order
    )
    .unionByName(
        df_batch_02_new
        .select(
            *canonical_column_order
        )
    )
)


# ------------------------------------------------
# 9. Esquema explícito que utilizará Auto Loader
# ------------------------------------------------

transactions_stream_schema = T.StructType([
    T.StructField(
        "transaction_id",
        T.LongType(),
        False,
    ),
    T.StructField(
        "event_time",
        T.TimestampType(),
        True,
    ),
    T.StructField(
        "event_version",
        T.IntegerType(),
        False,
    ),
    T.StructField(
        "event_updated_at",
        T.TimestampType(),
        True,
    ),
    T.StructField(
        "client_id",
        T.IntegerType(),
        True,
    ),
    T.StructField(
        "card_id",
        T.IntegerType(),
        True,
    ),
    T.StructField(
        "amount",
        T.DecimalType(18, 2),
        True,
    ),
    T.StructField(
        "use_chip",
        T.StringType(),
        True,
    ),
    T.StructField(
        "merchant_id",
        T.IntegerType(),
        True,
    ),
    T.StructField(
        "merchant_city",
        T.StringType(),
        True,
    ),
    T.StructField(
        "merchant_state",
        T.StringType(),
        True,
    ),
    T.StructField(
        "zip",
        T.DoubleType(),
        True,
    ),
    T.StructField(
        "category",
        T.IntegerType(),
        True,
    ),
    T.StructField(
        "errors",
        T.StringType(),
        True,
    ),
    T.StructField(
        "status",
        T.StringType(),
        False,
    ),
    T.StructField(
        "is_fraud",
        T.IntegerType(),
        False,
    ),
    T.StructField(
        "source_batch",
        T.StringType(),
        False,
    ),
])


# ------------------------------------------------
# 10. Escribir los batches en staging
#
# Cada batch se materializa con un único archivo CSV.
# Todavía no se copia ningún archivo al inbox.
# ------------------------------------------------

csv_write_options = {
    "header": "true",
    "timestampFormat": "yyyy-MM-dd HH:mm:ss",
    "emptyValue": "",
    "nullValue": "",
}


(
    df_batch_01_output
    .coalesce(1)
    .write
    .format("csv")
    .mode("overwrite")
    .options(
        **csv_write_options
    )
    .save(
        BATCH_01_STAGING_DIR
    )
)


(
    df_batch_02_output
    .coalesce(1)
    .write
    .format("csv")
    .mode("overwrite")
    .options(
        **csv_write_options
    )
    .save(
        BATCH_02_STAGING_DIR
    )
)


# ------------------------------------------------
# 11. Localizar los archivos part generados
# ------------------------------------------------

def find_csv_part_file(directory_path: str) -> str:
    csv_files = [
        file_info.path
        for file_info in dbutils.fs.ls(
            directory_path
        )
        if (
            file_info.name.startswith("part-")
            and file_info.name.endswith(".csv")
        )
    ]

    if len(csv_files) != 1:
        raise RuntimeError(
            f"Se esperaba un archivo CSV en {directory_path}, "
            f"pero se encontraron {len(csv_files)}."
        )

    return csv_files[0]


BATCH_01_STAGING_FILE = (
    find_csv_part_file(
        BATCH_01_STAGING_DIR
    )
)

BATCH_02_STAGING_FILE = (
    find_csv_part_file(
        BATCH_02_STAGING_DIR
    )
)


# ------------------------------------------------
# 12. Validaciones
# ------------------------------------------------

batch_01_rows = (
    df_batch_01_output.count()
)

batch_01_distinct_ids = (
    df_batch_01_output
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)

batch_02_rows = (
    df_batch_02_output.count()
)

batch_02_distinct_ids = (
    df_batch_02_output
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)

batch_02_update_rows = (
    df_batch_02_output
    .filter(
        F.col("source_batch")
        == "batch_02_update"
    )
    .count()
)

batch_02_new_rows = (
    df_batch_02_output
    .filter(
        F.col("source_batch")
        == "batch_02_new"
    )
    .count()
)

batch_overlap_ids = (
    df_batch_01_output
    .select(
        "transaction_id"
    )
    .join(
        df_batch_02_output
        .select(
            "transaction_id"
        ),
        on="transaction_id",
        how="inner",
    )
    .distinct()
    .count()
)


validation_rows = [
    (
        "Batch 01",
        int(batch_01_rows),
        int(batch_01_distinct_ids),
        0,
        BATCH_01_STAGING_FILE,
    ),
    (
        "Batch 02",
        int(batch_02_rows),
        int(batch_02_distinct_ids),
        int(batch_overlap_ids),
        BATCH_02_STAGING_FILE,
    ),
]


validation_schema = T.StructType([
    T.StructField(
        "batch",
        T.StringType(),
        False,
    ),
    T.StructField(
        "event_rows",
        T.LongType(),
        False,
    ),
    T.StructField(
        "distinct_transaction_ids",
        T.LongType(),
        False,
    ),
    T.StructField(
        "ids_already_present_in_batch_01",
        T.LongType(),
        False,
    ),
    T.StructField(
        "staging_file",
        T.StringType(),
        False,
    ),
])


df_batch_preparation_summary = (
    spark.createDataFrame(
        validation_rows,
        schema=validation_schema,
    )
)


# ------------------------------------------------
# 13. Resultados visibles
# ------------------------------------------------

print("=" * 80)
print("ARCHIVOS CONTROLADOS PREPARADOS")
print("=" * 80)
print(
    f"Batch 01 — eventos iniciales : "
    f"{batch_01_rows:,}"
)
print(
    f"Batch 01 — IDs distintos     : "
    f"{batch_01_distinct_ids:,}"
)
print("-" * 80)
print(
    f"Batch 02 — eventos totales   : "
    f"{batch_02_rows:,}"
)
print(
    f"Batch 02 — actualizaciones   : "
    f"{batch_02_update_rows:,}"
)
print(
    f"Batch 02 — registros nuevos  : "
    f"{batch_02_new_rows:,}"
)
print(
    f"Batch 02 — IDs repetidos del Batch 01: "
    f"{batch_overlap_ids:,}"
)
print("-" * 80)
print(
    f"Inbox actual                : "
    f"{LANDING_INBOX}"
)
print(
    "Todavía no se copiaron archivos al inbox."
)
print("=" * 80)


display(
    df_batch_preparation_summary
)


print("\nDISTRIBUCIÓN DE STATUS POR BATCH")

display(
    df_batch_01_output
    .groupBy(
        "source_batch",
        "status",
    )
    .count()
    .unionByName(
        df_batch_02_output
        .groupBy(
            "source_batch",
            "status",
        )
        .count()
    )
    .orderBy(
        "source_batch",
        "status",
    )
)


print("\nMUESTRA DEL BATCH 02")

display(
    df_batch_02_output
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
        F.desc("event_version"),
        "transaction_id",
    )
    .limit(20)
)



# COMMAND ----------

# MAGIC %md
# MAGIC ## Ejecución Bronze — primera llegada de archivos
# MAGIC
# MAGIC La capa Bronze utiliza Auto Loader con:
# MAGIC
# MAGIC * formato de entrada CSV;
# MAGIC * esquema definido explícitamente;
# MAGIC * escritura Delta en modo `append`;
# MAGIC * checkpoint exclusivo del proyecto;
# MAGIC * conservación de metadatos del archivo fuente.
# MAGIC
# MAGIC El requerimiento original solicita un trigger `processingTime` de 30 segundos. El código mantiene documentada esa configuración para un entorno compatible con ejecución continua.
# MAGIC
# MAGIC En el compute Serverless disponible, la prueba se ejecuta con `availableNow`. Cada ejecución procesa todos los archivos pendientes y finaliza automáticamente. Posteriormente se inicia una nueva ejecución con el mismo checkpoint para comprobar que el archivo ya procesado no vuelve a ingerirse.
# MAGIC
# MAGIC La primera validación seguirá esta secuencia:
# MAGIC
# MAGIC 1. Copiar únicamente el Batch 01 al inbox.
# MAGIC 2. Ejecutar Auto Loader.
# MAGIC 3. Confirmar 50.000 registros y cero duplicados.
# MAGIC 4. Reiniciar con el mismo checkpoint y sin archivos nuevos.
# MAGIC 5. Confirmar que el conteo continúa en 50.000.
# MAGIC

# COMMAND ----------

# ================================================================
# PUBLICACIÓN CONTROLADA DEL BATCH 01 EN EL LANDING INBOX
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T


# ------------------------------------------------
# 1. Validar que todavía no exista estado Bronze
# ------------------------------------------------

bronze_table_exists_before_load = (
    spark.catalog.tableExists(
        BRONZE_TABLE
    )
)

inbox_files_before_load = [
    file_info
    for file_info in dbutils.fs.ls(
        LANDING_INBOX
    )
    if not file_info.name.startswith(
        "_"
    )
]


if bronze_table_exists_before_load:
    raise RuntimeError(
        "La tabla Bronze ya existe. "
        "No se copiará el Batch 01 para evitar una inicialización accidental."
    )


if inbox_files_before_load:
    raise RuntimeError(
        "El inbox no está vacío. "
        f"Se encontraron {len(inbox_files_before_load)} archivos."
    )


# ------------------------------------------------
# 2. Copiar el archivo preparado al inbox
# ------------------------------------------------

batch_01_copy_result = (
    dbutils.fs.cp(
        BATCH_01_STAGING_FILE,
        BATCH_01_INBOX_FILE,
    )
)


if not batch_01_copy_result:
    raise RuntimeError(
        "No fue posible copiar el Batch 01 al inbox."
    )


# ------------------------------------------------
# 3. Inventariar el inbox después de la copia
# ------------------------------------------------

inbox_files_after_batch_01 = [
    file_info
    for file_info in dbutils.fs.ls(
        LANDING_INBOX
    )
    if not file_info.name.startswith(
        "_"
    )
]


inbox_rows = [
    (
        file_info.name,
        file_info.path,
        int(file_info.size),
        bool(file_info.isDir()),
    )
    for file_info in inbox_files_after_batch_01
]


inbox_schema = T.StructType([
    T.StructField(
        "file_name",
        T.StringType(),
        False,
    ),
    T.StructField(
        "file_path",
        T.StringType(),
        False,
    ),
    T.StructField(
        "size_bytes",
        T.LongType(),
        False,
    ),
    T.StructField(
        "is_directory",
        T.BooleanType(),
        False,
    ),
])


df_inbox_after_batch_01 = (
    spark.createDataFrame(
        inbox_rows,
        schema=inbox_schema,
    )
)


# ------------------------------------------------
# 4. Validar el archivo con el esquema explícito
# ------------------------------------------------

df_batch_01_inbox_validation = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option(
        "timestampFormat",
        "yyyy-MM-dd HH:mm:ss",
    )
    .schema(
        transactions_stream_schema
    )
    .load(
        BATCH_01_INBOX_FILE
    )
)


batch_01_inbox_rows = (
    df_batch_01_inbox_validation.count()
)

batch_01_inbox_distinct_ids = (
    df_batch_01_inbox_validation
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)

batch_01_inbox_null_ids = (
    df_batch_01_inbox_validation
    .filter(
        F.col("transaction_id").isNull()
    )
    .count()
)


# ------------------------------------------------
# 5. Resumen visible
# ------------------------------------------------

print("=" * 80)
print("BATCH 01 PUBLICADO EN EL LANDING INBOX")
print("=" * 80)
print(
    f"Archivo copiado             : {batch_01_copy_result}"
)
print(
    f"Archivo destino             : {BATCH_01_INBOX_FILE}"
)
print(
    f"Archivos visibles en inbox  : {len(inbox_files_after_batch_01)}"
)
print("-" * 80)
print(
    f"Registros leídos            : {batch_01_inbox_rows:,}"
)
print(
    f"IDs distintos               : {batch_01_inbox_distinct_ids:,}"
)
print(
    f"IDs nulos                    : {batch_01_inbox_null_ids:,}"
)
print("=" * 80)


print("\nCONTENIDO DEL INBOX")

display(
    df_inbox_after_batch_01
)


print("\nMUESTRA VALIDADA DEL BATCH 01")

display(
    df_batch_01_inbox_validation
    .select(
        "transaction_id",
        "event_time",
        "event_version",
        "status",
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
# BRONZE — PRIMERA EJECUCIÓN DE AUTO LOADER
# Batch 01 con esquema explícito y checkpoint
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T


# ------------------------------------------------
# 1. Nombre de la consulta
# ------------------------------------------------

BRONZE_QUERY_NAME = (
    "bronze_transactions_stream_proyecto_daniel_guzman"
)


# ------------------------------------------------
# 2. DataFrame streaming de Auto Loader
# ------------------------------------------------

df_bronze_stream = (
    spark.readStream
    .format("cloudFiles")

    # Formato real de los archivos de llegada
    .option(
        "cloudFiles.format",
        "csv",
    )

    # Ruta independiente para información de esquema
    .option(
        "cloudFiles.schemaLocation",
        BRONZE_SCHEMA_LOCATION,
    )

    # La estructura se define manualmente.
    # No se utiliza inferSchema.
    .schema(
        transactions_stream_schema
    )

    # Opciones del CSV
    .option(
        "header",
        "true",
    )
    .option(
        "timestampFormat",
        "yyyy-MM-dd HH:mm:ss",
    )
    .option(
        "mode",
        "PERMISSIVE",
    )
    .option(
        "rescuedDataColumn",
        "_rescued_data",
    )

    # Para esta prueba existe un solo archivo,
    # pero se limita explícitamente el número
    # de archivos por micro-batch.
    .option(
        "cloudFiles.maxFilesPerTrigger",
        1,
    )

    .load(
        LANDING_INBOX
    )
)


# ------------------------------------------------
# 3. Agregar metadata de ingesta
# ------------------------------------------------

df_bronze_stream_enriched = (
    df_bronze_stream

    .withColumn(
        "_ingested_at",
        F.current_timestamp(),
    )

    .withColumn(
        "_source_file_path",
        F.col("_metadata.file_path"),
    )

    .withColumn(
        "_source_file_name",
        F.col("_metadata.file_name"),
    )

    .withColumn(
        "_source_file_size",
        F.col("_metadata.file_size")
        .cast("long"),
    )

    .withColumn(
        "_source_file_modification_time",
        F.col(
            "_metadata.file_modification_time"
        ).cast("timestamp"),
    )

    .withColumn(
        "_bronze_processing_mode",
        F.lit(EXECUTED_TRIGGER_MODE),
    )
)


# ------------------------------------------------
# 4. Preparar escritor streaming
# ------------------------------------------------

bronze_stream_writer = (
    df_bronze_stream_enriched
    .writeStream
    .format("delta")
    .outputMode("append")

    .queryName(
        BRONZE_QUERY_NAME
    )

    .option(
        "checkpointLocation",
        BRONZE_CHECKPOINT,
    )
)


# ------------------------------------------------
# 5. Trigger
#
# processingTime queda implementado para un entorno
# Enterprise compatible.
#
# En el compute Serverless actual se ejecuta
# availableNow de forma explícita.
# ------------------------------------------------

if RUN_PROCESSING_TIME:

    bronze_query = (
        bronze_stream_writer
        .trigger(
            processingTime=(
                BRONZE_PROCESSING_TIME_INTERVAL
            )
        )
        .toTable(
            BRONZE_TABLE
        )
    )

else:

    bronze_query = (
        bronze_stream_writer
        .trigger(
            availableNow=True
        )
        .toTable(
            BRONZE_TABLE
        )
    )


# ------------------------------------------------
# 6. Esperar finalización de availableNow
# ------------------------------------------------

bronze_query.awaitTermination()


# ------------------------------------------------
# 7. Validar la tabla Bronze
# ------------------------------------------------

if not spark.catalog.tableExists(
    BRONZE_TABLE
):
    raise RuntimeError(
        "La tabla Bronze no fue creada."
    )


df_bronze_batch_01 = (
    spark.table(
        BRONZE_TABLE
    )
)


bronze_batch_01_rows = (
    df_bronze_batch_01.count()
)


bronze_batch_01_distinct_ids = (
    df_bronze_batch_01
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


bronze_batch_01_null_ids = (
    df_bronze_batch_01
    .filter(
        F.col("transaction_id").isNull()
    )
    .count()
)


bronze_batch_01_duplicate_ids = (
    bronze_batch_01_rows
    - bronze_batch_01_distinct_ids
)


bronze_batch_01_rescued_rows = (
    df_bronze_batch_01
    .filter(
        F.col("_rescued_data").isNotNull()
    )
    .count()
)


# ------------------------------------------------
# 8. Distribución por archivo y batch
# ------------------------------------------------

df_bronze_file_summary = (
    df_bronze_batch_01
    .groupBy(
        "_source_file_name",
        "source_batch",
        "_bronze_processing_mode",
    )
    .agg(
        F.count(
            "*"
        ).alias(
            "record_count"
        ),

        F.countDistinct(
            "transaction_id"
        ).alias(
            "distinct_transaction_ids"
        ),

        F.min(
            "_ingested_at"
        ).alias(
            "first_ingested_at"
        ),

        F.max(
            "_ingested_at"
        ).alias(
            "last_ingested_at"
        ),
    )
    .orderBy(
        "_source_file_name"
    )
)


# ------------------------------------------------
# 9. Estado de archivos conocido por Auto Loader
# ------------------------------------------------

cloud_files_state_available = True

try:
    df_bronze_cloud_files_state = (
        spark.sql(
            f"""
            SELECT
                path,
                discovery_time,
                processed_time
            FROM cloud_files_state(
                '{BRONZE_CHECKPOINT}'
            )
            ORDER BY path
            """
        )
    )

except Exception as state_error:
    cloud_files_state_available = False

    print(
        "cloud_files_state no está disponible "
        "en este entorno:"
    )
    print(
        str(state_error)[:500]
    )


# ------------------------------------------------
# 10. Detalle físico de Bronze
# ------------------------------------------------

df_bronze_detail = (
    spark.sql(
        f"DESCRIBE DETAIL {BRONZE_TABLE}"
    )
    .select(
        "format",
        "numFiles",
        "sizeInBytes",
        "location",
    )
)


# ------------------------------------------------
# 11. Resumen visible
# ------------------------------------------------

print("=" * 80)
print("BRONZE — PRIMERA EJECUCIÓN FINALIZADA")
print("=" * 80)
print(
    f"Tabla Bronze                : "
    f"{BRONZE_TABLE}"
)
print(
    f"Query ID                    : "
    f"{bronze_query.id}"
)
print(
    f"Query activa                : "
    f"{bronze_query.isActive}"
)
print(
    f"Trigger ejecutado           : "
    f"{EXECUTED_TRIGGER_MODE}"
)
print("-" * 80)
print(
    f"Registros Bronze            : "
    f"{bronze_batch_01_rows:,}"
)
print(
    f"IDs distintos               : "
    f"{bronze_batch_01_distinct_ids:,}"
)
print(
    f"IDs duplicados              : "
    f"{bronze_batch_01_duplicate_ids:,}"
)
print(
    f"IDs nulos                   : "
    f"{bronze_batch_01_null_ids:,}"
)
print(
    f"Filas con datos rescatados  : "
    f"{bronze_batch_01_rescued_rows:,}"
)
print("=" * 80)


print("\nRESUMEN POR ARCHIVO")

display(
    df_bronze_file_summary
)


print("\nDETALLE FÍSICO DE BRONZE")

display(
    df_bronze_detail
)


if cloud_files_state_available:

    print(
        "\nESTADO DE ARCHIVOS REGISTRADO "
        "EN EL CHECKPOINT"
    )

    display(
        df_bronze_cloud_files_state
    )


print("\nMUESTRA DE BRONZE")

display(
    df_bronze_batch_01
    .select(
        "transaction_id",
        "event_time",
        "event_version",
        "status",
        "is_fraud",
        "source_batch",
        "_source_file_name",
        "_ingested_at",
        "_rescued_data",
    )
    .orderBy(
        "transaction_id"
    )
    .limit(20)
)



# COMMAND ----------

# MAGIC %md
# MAGIC ### Reinicio de Bronze con el mismo checkpoint
# MAGIC
# MAGIC La primera ejecución terminó automáticamente después de procesar todos los archivos disponibles.
# MAGIC
# MAGIC Para comprobar la tolerancia a reinicios se inicia una segunda consulta de Auto Loader con:
# MAGIC
# MAGIC * la misma ruta de entrada;
# MAGIC * el mismo esquema explícito;
# MAGIC * la misma tabla Bronze;
# MAGIC * el mismo checkpoint;
# MAGIC * ningún archivo nuevo en el inbox.
# MAGIC
# MAGIC El resultado esperado es que el conteo permanezca en 50.000 registros. Esto demuestra que Auto Loader reconoce `batch_01_initial.csv` como procesado y no vuelve a insertarlo después del reinicio.
# MAGIC

# COMMAND ----------


# ================================================================
# BRONZE — REINICIO SIN ARCHIVOS NUEVOS
# Verificación del checkpoint y ausencia de duplicados
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T


# ------------------------------------------------
# 1. Estado antes del reinicio
# ------------------------------------------------

df_bronze_before_restart = (
    spark.table(
        BRONZE_TABLE
    )
)


bronze_rows_before_restart = (
    df_bronze_before_restart.count()
)


bronze_distinct_ids_before_restart = (
    df_bronze_before_restart
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


inbox_files_before_restart = [
    file_info
    for file_info in dbutils.fs.ls(
        LANDING_INBOX
    )
    if not file_info.name.startswith("_")
]


# ------------------------------------------------
# 2. Reconstruir la lectura Auto Loader
# ------------------------------------------------

df_bronze_restart_stream = (
    spark.readStream
    .format("cloudFiles")
    .option(
        "cloudFiles.format",
        "csv",
    )
    .option(
        "cloudFiles.schemaLocation",
        BRONZE_SCHEMA_LOCATION,
    )
    .schema(
        transactions_stream_schema
    )
    .option(
        "header",
        "true",
    )
    .option(
        "timestampFormat",
        "yyyy-MM-dd HH:mm:ss",
    )
    .option(
        "mode",
        "PERMISSIVE",
    )
    .option(
        "rescuedDataColumn",
        "_rescued_data",
    )
    .option(
        "cloudFiles.maxFilesPerTrigger",
        1,
    )
    .load(
        LANDING_INBOX
    )
)


# ------------------------------------------------
# 3. Agregar las mismas columnas de metadata
# ------------------------------------------------

df_bronze_restart_enriched = (
    df_bronze_restart_stream
    .withColumn(
        "_ingested_at",
        F.current_timestamp(),
    )
    .withColumn(
        "_source_file_path",
        F.col("_metadata.file_path"),
    )
    .withColumn(
        "_source_file_name",
        F.col("_metadata.file_name"),
    )
    .withColumn(
        "_source_file_size",
        F.col("_metadata.file_size")
        .cast("long"),
    )
    .withColumn(
        "_source_file_modification_time",
        F.col(
            "_metadata.file_modification_time"
        ).cast("timestamp"),
    )
    .withColumn(
        "_bronze_processing_mode",
        F.lit(EXECUTED_TRIGGER_MODE),
    )
)


# ------------------------------------------------
# 4. Reiniciar con el mismo checkpoint
# ------------------------------------------------

BRONZE_RESTART_QUERY_NAME = (
    "bronze_transactions_restart_proyecto_daniel_guzman"
)


bronze_restart_query = (
    df_bronze_restart_enriched
    .writeStream
    .format("delta")
    .outputMode("append")
    .queryName(
        BRONZE_RESTART_QUERY_NAME
    )
    .option(
        "checkpointLocation",
        BRONZE_CHECKPOINT,
    )
    .trigger(
        availableNow=True
    )
    .toTable(
        BRONZE_TABLE
    )
)


bronze_restart_query.awaitTermination()


# ------------------------------------------------
# 5. Intentar recuperar métricas de la ejecución
# ------------------------------------------------

restart_num_input_rows = 0
restart_progress_available = False
restart_progress_message = (
    "No se publicó progreso detallado porque "
    "no existían archivos nuevos."
)


try:
    restart_progress = (
        bronze_restart_query.lastProgress
    )

    if restart_progress is not None:
        restart_progress_available = True

        restart_num_input_rows = int(
            restart_progress.get(
                "numInputRows",
                0,
            )
        )

        restart_progress_message = (
            "Progreso recuperado correctamente."
        )

except Exception as progress_error:
    restart_progress_message = (
        "El entorno no expuso lastProgress: "
        f"{str(progress_error)[:250]}"
    )


# ------------------------------------------------
# 6. Estado después del reinicio
# ------------------------------------------------

df_bronze_after_restart = (
    spark.table(
        BRONZE_TABLE
    )
)


bronze_rows_after_restart = (
    df_bronze_after_restart.count()
)


bronze_distinct_ids_after_restart = (
    df_bronze_after_restart
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


bronze_duplicate_ids_after_restart = (
    bronze_rows_after_restart
    - bronze_distinct_ids_after_restart
)


rows_added_during_restart = (
    bronze_rows_after_restart
    - bronze_rows_before_restart
)


checkpoint_restart_valid = (
    bronze_rows_before_restart
    == bronze_rows_after_restart
    and rows_added_during_restart == 0
    and bronze_duplicate_ids_after_restart == 0
)


if not checkpoint_restart_valid:
    raise RuntimeError(
        "La validación del reinicio falló. "
        f"Antes={bronze_rows_before_restart}, "
        f"después={bronze_rows_after_restart}, "
        f"duplicados={bronze_duplicate_ids_after_restart}."
    )


# ------------------------------------------------
# 7. Estado del checkpoint después del reinicio
# ------------------------------------------------

df_cloud_files_state_after_restart = (
    spark.sql(
        f"""
        SELECT
            path,
            discovery_time,
            processed_time
        FROM cloud_files_state(
            '{BRONZE_CHECKPOINT}'
        )
        ORDER BY path
        """
    )
)


checkpoint_registered_files = (
    df_cloud_files_state_after_restart.count()
)


# ------------------------------------------------
# 8. Resumen estructurado
# ------------------------------------------------

restart_summary_rows = [
    (
        "Registros antes",
        int(bronze_rows_before_restart),
    ),
    (
        "Registros después",
        int(bronze_rows_after_restart),
    ),
    (
        "Registros agregados en reinicio",
        int(rows_added_during_restart),
    ),
    (
        "IDs distintos después",
        int(bronze_distinct_ids_after_restart),
    ),
    (
        "Duplicados después",
        int(bronze_duplicate_ids_after_restart),
    ),
    (
        "Archivos registrados en checkpoint",
        int(checkpoint_registered_files),
    ),
]


restart_summary_schema = T.StructType([
    T.StructField(
        "metric",
        T.StringType(),
        False,
    ),
    T.StructField(
        "value",
        T.LongType(),
        False,
    ),
])


df_bronze_restart_summary = (
    spark.createDataFrame(
        restart_summary_rows,
        schema=restart_summary_schema,
    )
)


# ------------------------------------------------
# 9. Resultados visibles
# ------------------------------------------------

print("=" * 80)
print("BRONZE — VERIFICACIÓN DE REINICIO FINALIZADA")
print("=" * 80)
print(
    f"Query ID del reinicio       : "
    f"{bronze_restart_query.id}"
)
print(
    f"Query activa                : "
    f"{bronze_restart_query.isActive}"
)
print(
    f"Archivos visibles en inbox  : "
    f"{len(inbox_files_before_restart)}"
)
print("-" * 80)
print(
    f"Registros antes             : "
    f"{bronze_rows_before_restart:,}"
)
print(
    f"Registros después           : "
    f"{bronze_rows_after_restart:,}"
)
print(
    f"Registros agregados         : "
    f"{rows_added_during_restart:,}"
)
print(
    f"IDs distintos               : "
    f"{bronze_distinct_ids_after_restart:,}"
)
print(
    f"IDs duplicados              : "
    f"{bronze_duplicate_ids_after_restart:,}"
)
print("-" * 80)
print(
    f"Filas de entrada reportadas : "
    f"{restart_num_input_rows:,}"
)
print(
    f"Checkpoint funcional        : "
    f"{checkpoint_restart_valid}"
)
print(
    f"Detalle de progreso         : "
    f"{restart_progress_message}"
)
print("=" * 80)


print("\nRESUMEN DEL REINICIO")

display(
    df_bronze_restart_summary
)


print("\nESTADO DEL CHECKPOINT DESPUÉS DEL REINICIO")

display(
    df_cloud_files_state_after_restart
)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Segunda llegada de archivos
# MAGIC
# MAGIC Después de demostrar que el reinicio no reprocesó el primer archivo, se publica el Batch 02.
# MAGIC
# MAGIC Este archivo contiene:
# MAGIC
# MAGIC * 20.000 transacciones nuevas;
# MAGIC * 2.000 actualizaciones intencionales de transacciones existentes;
# MAGIC * 22.000 eventos en total.
# MAGIC
# MAGIC Bronze conserva los 22.000 eventos en modo `append`. Por tanto, después de la segunda ingesta se esperan:
# MAGIC
# MAGIC * 72.000 eventos totales;
# MAGIC * 70.000 `transaction_id` distintos;
# MAGIC * 2.000 IDs con más de una versión.
# MAGIC
# MAGIC Estas repeticiones no representan un fallo del checkpoint. Son cambios de estado creados deliberadamente para validar la deduplicación y el `MERGE` de Silver.
# MAGIC

# COMMAND ----------


# ================================================================
# PUBLICACIÓN CORREGIDA DEL BATCH 02
#
# Garantiza:
# - 2.000 actualizaciones tomadas directamente de Bronze
# - 20.000 IDs que no existen en Bronze
# - 22.000 IDs distintos en el archivo
# Compatible con Databricks Serverless: no usa cache/persist
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T


# ------------------------------------------------
# 1. Validar el estado actual de Bronze
# ------------------------------------------------

if not spark.catalog.tableExists(BRONZE_TABLE):
    raise RuntimeError(
        "La tabla Bronze no existe."
    )


df_bronze_current = (
    spark.table(BRONZE_TABLE)
)


bronze_rows_before_batch_02 = (
    df_bronze_current.count()
)


bronze_distinct_ids_before_batch_02 = (
    df_bronze_current
    .select("transaction_id")
    .distinct()
    .count()
)


if (
    bronze_rows_before_batch_02 != 50_000
    or bronze_distinct_ids_before_batch_02 != 50_000
):
    raise RuntimeError(
        "Bronze no conserva el estado esperado de "
        "50.000 eventos con 50.000 IDs distintos antes del Batch 02. "
        f"Eventos={bronze_rows_before_batch_02:,}, "
        f"IDs={bronze_distinct_ids_before_batch_02:,}."
    )

# ------------------------------------------------
# 2. Eliminar solamente el Batch 02 anterior
#
# Se inspeccionan las carpetas padre para evitar
# errores visibles por rutas inexistentes.
# ------------------------------------------------

inbox_file_names = {
    file_info.name.rstrip("/")
    for file_info in dbutils.fs.ls(
        LANDING_INBOX
    )
}

if "batch_02_updates_and_new.csv" in inbox_file_names:
    dbutils.fs.rm(
        BATCH_02_INBOX_FILE,
        True,
    )


staging_directory_names = {
    file_info.name.rstrip("/")
    for file_info in dbutils.fs.ls(
        LANDING_STAGING
    )
}

if "batch_02_updates_and_new" in staging_directory_names:
    dbutils.fs.rm(
        BATCH_02_STAGING_DIR,
        True,
    )


# ------------------------------------------------
# 3. Obtener 2.000 actualizaciones reales desde Bronze
#
# Los IDs se toman directamente de Bronze para garantizar
# que las 2.000 filas sean actualizaciones verdaderas.
# ------------------------------------------------

df_batch_02_updates_corrected = (
    df_bronze_current

    .orderBy(
        "transaction_id"
    )

    .limit(
        UPDATE_BATCH_ROWS
    )

    .select(
        "transaction_id",
        "event_time",
        "event_version",
        "event_updated_at",
        "client_id",
        "card_id",
        "amount",
        "use_chip",
        "merchant_id",
        "merchant_city",
        "merchant_state",
        "zip",
        "category",
        "errors",
        "status",
        "is_fraud",
    )

    .withColumn(
        "_original_status",
        F.col("status"),
    )

    .withColumn(
        "errors",
        F.when(
            F.col("_original_status") == "APPROVED",
            F.lit("PROJECT_SIMULATED_DECLINE"),
        )
        .otherwise(
            F.lit(None).cast("string")
        ),
    )

    .withColumn(
        "status",
        F.when(
            F.col("_original_status") == "APPROVED",
            F.lit("DECLINED"),
        )
        .otherwise(
            F.lit("APPROVED")
        ),
    )

    .withColumn(
        "event_version",
        (
            F.coalesce(
                F.col("event_version"),
                F.lit(1),
            )
            + F.lit(1)
        ).cast("int"),
    )

    .withColumn(
        "event_updated_at",
        F.expr(
            """
            COALESCE(event_updated_at, event_time)
            + INTERVAL 1 DAY
            """
        ),
    )

    .withColumn(
        "source_batch",
        F.lit("batch_02_update"),
    )

    .drop(
        "_original_status"
    )
)


# ------------------------------------------------
# 4. Obtener los IDs que ya existen en Bronze
# ------------------------------------------------

df_bronze_transaction_ids = (
    df_bronze_current
    .select(
        "transaction_id"
    )
    .distinct()
)


# ------------------------------------------------
# 5. Seleccionar 20.000 transacciones realmente nuevas
#
# left_anti excluye cualquier ID ya presente en Bronze.
# ------------------------------------------------

df_new_source_candidates = (
    spark.table(
        TRANSACTIONS_SOURCE_TABLE
    )

    .select(
        F.col("id")
        .cast("long")
        .alias("transaction_id"),

        F.col("date")
        .cast("timestamp")
        .alias("event_time"),

        F.col("client_id")
        .cast("int")
        .alias("client_id"),

        F.col("card_id")
        .cast("int")
        .alias("card_id"),

        F.regexp_replace(
            F.col("amount").cast("string"),
            r"[$,]",
            "",
        )
        .cast(
            T.DecimalType(18, 2)
        )
        .alias("amount"),

        F.col("use_chip")
        .cast("string")
        .alias("use_chip"),

        F.col("merchant_id")
        .cast("int")
        .alias("merchant_id"),

        F.col("merchant_city")
        .cast("string")
        .alias("merchant_city"),

        F.col("merchant_state")
        .cast("string")
        .alias("merchant_state"),

        F.col("zip")
        .cast("double")
        .alias("zip"),

        F.col("mcc")
        .cast("int")
        .alias("category"),

        F.col("errors")
        .cast("string")
        .alias("errors"),
    )

    .filter(
        F.col("transaction_id").isNotNull()
    )

    .dropDuplicates(
        ["transaction_id"]
    )

    .join(
        df_bronze_transaction_ids,
        on="transaction_id",
        how="left_anti",
    )

    .orderBy(
        "transaction_id"
    )

    .limit(
        NEW_BATCH_ROWS
    )
)


# ------------------------------------------------
# 6. Enriquecer las nuevas transacciones con fraude
# ------------------------------------------------

df_batch_02_new_corrected = (
    df_new_source_candidates

    .join(
        spark.table(
            FRAUD_LOOKUP_TABLE
        )
        .select(
            "transaction_id",
            "is_fraud",
        ),
        on="transaction_id",
        how="left",
    )

    .withColumn(
        "is_fraud",
        F.coalesce(
            F.col("is_fraud"),
            F.lit(0),
        ).cast("int"),
    )

    .withColumn(
        "status",
        F.when(
            F.col("errors").isNull()
            | (
                F.trim(
                    F.col("errors")
                )
                == ""
            ),
            F.lit("APPROVED"),
        )
        .otherwise(
            F.lit("DECLINED")
        ),
    )

    .withColumn(
        "event_version",
        F.lit(1).cast("int"),
    )

    .withColumn(
        "event_updated_at",
        F.col("event_time"),
    )

    .withColumn(
        "source_batch",
        F.lit("batch_02_new"),
    )
)


# ------------------------------------------------
# 7. Construir el Batch 02 corregido
#
# No se utiliza cache() ni persist(), porque no están
# soportados en Databricks Serverless.
# ------------------------------------------------

df_batch_02_corrected = (
    df_batch_02_updates_corrected
    .select(
        *canonical_column_order
    )
    .unionByName(
        df_batch_02_new_corrected
        .select(
            *canonical_column_order
        )
    )
)


# ------------------------------------------------
# 8. Validar la estructura lógica antes de escribir
# ------------------------------------------------

corrected_batch_02_rows = (
    df_batch_02_corrected.count()
)


corrected_batch_02_distinct_ids = (
    df_batch_02_corrected
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


corrected_update_rows = (
    df_batch_02_corrected
    .filter(
        F.col("source_batch")
        == "batch_02_update"
    )
    .count()
)


corrected_new_rows = (
    df_batch_02_corrected
    .filter(
        F.col("source_batch")
        == "batch_02_new"
    )
    .count()
)


if not (
    corrected_batch_02_rows == 22_000
    and corrected_batch_02_distinct_ids == 22_000
    and corrected_update_rows == 2_000
    and corrected_new_rows == 20_000
):
    raise RuntimeError(
        "El Batch 02 corregido no tiene la estructura esperada. "
        f"Eventos={corrected_batch_02_rows:,}, "
        f"IDs={corrected_batch_02_distinct_ids:,}, "
        f"updates={corrected_update_rows:,}, "
        f"nuevos={corrected_new_rows:,}."
    )


# ------------------------------------------------
# 9. Escribir nuevamente el archivo de staging
# ------------------------------------------------

(
    df_batch_02_corrected
    .coalesce(1)
    .write
    .format("csv")
    .mode("overwrite")
    .options(
        **csv_write_options
    )
    .save(
        BATCH_02_STAGING_DIR
    )
)


BATCH_02_STAGING_FILE_CORRECTED = (
    find_csv_part_file(
        BATCH_02_STAGING_DIR
    )
)


# ------------------------------------------------
# 10. Copiar el archivo corregido al inbox
# ------------------------------------------------

batch_02_copy_result = (
    dbutils.fs.cp(
        BATCH_02_STAGING_FILE_CORRECTED,
        BATCH_02_INBOX_FILE,
    )
)


if not batch_02_copy_result:
    raise RuntimeError(
        "No fue posible copiar el Batch 02 corregido."
    )


# ------------------------------------------------
# 11. Leer el archivo realmente publicado
# ------------------------------------------------

df_batch_02_published = (
    spark.read
    .format("csv")
    .option(
        "header",
        "true",
    )
    .option(
        "timestampFormat",
        "yyyy-MM-dd HH:mm:ss",
    )
    .schema(
        transactions_stream_schema
    )
    .load(
        BATCH_02_INBOX_FILE
    )
)


# ------------------------------------------------
# 12. Validaciones finales sobre el archivo publicado
# ------------------------------------------------

published_total_rows = (
    df_batch_02_published.count()
)


published_distinct_ids = (
    df_batch_02_published
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


published_update_rows = (
    df_batch_02_published
    .filter(
        F.col("source_batch")
        == "batch_02_update"
    )
    .count()
)


published_new_rows = (
    df_batch_02_published
    .filter(
        F.col("source_batch")
        == "batch_02_new"
    )
    .count()
)


published_null_ids = (
    df_batch_02_published
    .filter(
        F.col("transaction_id").isNull()
    )
    .count()
)


published_existing_ids = (
    df_batch_02_published
    .select(
        "transaction_id"
    )
    .join(
        df_bronze_transaction_ids,
        on="transaction_id",
        how="inner",
    )
    .distinct()
    .count()
)


published_new_ids_already_in_bronze = (
    df_batch_02_published
    .filter(
        F.col("source_batch")
        == "batch_02_new"
    )
    .select(
        "transaction_id"
    )
    .join(
        df_bronze_transaction_ids,
        on="transaction_id",
        how="inner",
    )
    .distinct()
    .count()
)


published_update_ids_missing_in_bronze = (
    df_batch_02_published
    .filter(
        F.col("source_batch")
        == "batch_02_update"
    )
    .select(
        "transaction_id"
    )
    .join(
        df_bronze_transaction_ids,
        on="transaction_id",
        how="left_anti",
    )
    .distinct()
    .count()
)


publication_valid = (
    published_total_rows == 22_000
    and published_distinct_ids == 22_000
    and published_update_rows == 2_000
    and published_new_rows == 20_000
    and published_existing_ids == 2_000
    and published_new_ids_already_in_bronze == 0
    and published_update_ids_missing_in_bronze == 0
    and published_null_ids == 0
)


if not publication_valid:
    raise RuntimeError(
        "La validación final del Batch 02 corregido falló. "
        f"Eventos={published_total_rows:,}, "
        f"IDs={published_distinct_ids:,}, "
        f"updates={published_update_rows:,}, "
        f"nuevos={published_new_rows:,}, "
        f"existentes={published_existing_ids:,}, "
        f"nuevos existentes={published_new_ids_already_in_bronze:,}, "
        f"updates inexistentes={published_update_ids_missing_in_bronze:,}, "
        f"nulos={published_null_ids:,}."
    )


# ------------------------------------------------
# 13. Inventariar el inbox
# ------------------------------------------------

inbox_files_after_batch_02 = [
    file_info
    for file_info in dbutils.fs.ls(
        LANDING_INBOX
    )
    if not file_info.name.startswith("_")
]


inbox_rows_after_batch_02 = [
    (
        file_info.name,
        file_info.path,
        int(file_info.size),
        bool(file_info.isDir()),
    )
    for file_info in inbox_files_after_batch_02
]


inbox_schema_after_batch_02 = T.StructType([
    T.StructField(
        "file_name",
        T.StringType(),
        False,
    ),
    T.StructField(
        "file_path",
        T.StringType(),
        False,
    ),
    T.StructField(
        "size_bytes",
        T.LongType(),
        False,
    ),
    T.StructField(
        "is_directory",
        T.BooleanType(),
        False,
    ),
])


df_inbox_after_batch_02 = (
    spark.createDataFrame(
        inbox_rows_after_batch_02,
        schema=inbox_schema_after_batch_02,
    )
)


# ------------------------------------------------
# 14. Resumen visible
# ------------------------------------------------

print("=" * 80)
print("BATCH 02 CORREGIDO Y PUBLICADO")
print("=" * 80)
print(
    f"Archivo copiado                   : "
    f"{batch_02_copy_result}"
)
print(
    f"Archivos visibles en inbox        : "
    f"{len(inbox_files_after_batch_02)}"
)
print("-" * 80)
print(
    f"Eventos del Batch 02              : "
    f"{published_total_rows:,}"
)
print(
    f"IDs distintos                     : "
    f"{published_distinct_ids:,}"
)
print(
    f"Actualizaciones reales            : "
    f"{published_update_rows:,}"
)
print(
    f"Transacciones realmente nuevas    : "
    f"{published_new_rows:,}"
)
print(
    f"IDs existentes en Bronze          : "
    f"{published_existing_ids:,}"
)
print(
    f"Nuevos que ya existían en Bronze  : "
    f"{published_new_ids_already_in_bronze:,}"
)
print(
    f"Actualizaciones ausentes en Bronze: "
    f"{published_update_ids_missing_in_bronze:,}"
)
print(
    f"IDs nulos                         : "
    f"{published_null_ids:,}"
)
print(
    f"Publicación validada              : "
    f"{publication_valid}"
)
print("=" * 80)


print("\nCONTENIDO ACTUAL DEL INBOX")

display(
    df_inbox_after_batch_02
    .orderBy(
        "file_name"
    )
)


print("\nDISTRIBUCIÓN DEL BATCH 02 CORREGIDO")

display(
    df_batch_02_published
    .groupBy(
        "source_batch",
        "event_version",
        "status",
    )
    .count()
    .orderBy(
        "source_batch",
        "event_version",
        "status",
    )
)


print("\nMUESTRA DE ACTUALIZACIONES REALES")

display(
    df_batch_02_published
    .filter(
        F.col("source_batch")
        == "batch_02_update"
    )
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

# MAGIC %md
# MAGIC ### Segunda ejecución de Auto Loader
# MAGIC
# MAGIC El Batch 02 ya se encuentra disponible en el inbox. Auto Loader se ejecutará nuevamente utilizando el mismo checkpoint de Bronze.
# MAGIC
# MAGIC El checkpoint ya contiene el estado del archivo `batch_01_initial.csv`, por lo que la nueva ejecución debe procesar únicamente `batch_02_updates_and_new.csv`.
# MAGIC
# MAGIC Después de esta ejecución se esperan:
# MAGIC
# MAGIC * 72.000 eventos almacenados en Bronze;
# MAGIC * 70.000 identificadores de transacción distintos;
# MAGIC * 2.000 identificadores con dos versiones;
# MAGIC * dos archivos registrados por Auto Loader;
# MAGIC * cero filas con datos rescatados.
# MAGIC
# MAGIC Las 2.000 repeticiones corresponden a actualizaciones intencionales y no a un reprocesamiento accidental del primer archivo.
# MAGIC

# COMMAND ----------

# MAGIC %skip
# MAGIC
# MAGIC # ================================================================
# MAGIC # BRONZE — SEGUNDA EJECUCIÓN DE AUTO LOADER
# MAGIC # Procesa únicamente el Batch 02 usando el mismo checkpoint
# MAGIC # ================================================================
# MAGIC
# MAGIC from pyspark.sql import functions as F
# MAGIC from pyspark.sql import types as T
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 1. Estado antes de la segunda ejecución
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_bronze_before_batch_02 = (
# MAGIC     spark.table(
# MAGIC         BRONZE_TABLE
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_rows_before_second_run = (
# MAGIC     df_bronze_before_batch_02.count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_distinct_ids_before_second_run = (
# MAGIC     df_bronze_before_batch_02
# MAGIC     .select(
# MAGIC         "transaction_id"
# MAGIC     )
# MAGIC     .distinct()
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if (
# MAGIC     bronze_rows_before_second_run != 50_000
# MAGIC     or bronze_distinct_ids_before_second_run != 50_000
# MAGIC ):
# MAGIC     raise RuntimeError(
# MAGIC         "Bronze no conserva el estado esperado antes de "
# MAGIC         "procesar el Batch 02. "
# MAGIC         f"Eventos={bronze_rows_before_second_run:,}, "
# MAGIC         f"IDs={bronze_distinct_ids_before_second_run:,}."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 2. Reconstruir la lectura streaming de Auto Loader
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_bronze_second_stream = (
# MAGIC     spark.readStream
# MAGIC     .format(
# MAGIC         "cloudFiles"
# MAGIC     )
# MAGIC     .option(
# MAGIC         "cloudFiles.format",
# MAGIC         "csv",
# MAGIC     )
# MAGIC     .option(
# MAGIC         "cloudFiles.schemaLocation",
# MAGIC         BRONZE_SCHEMA_LOCATION,
# MAGIC     )
# MAGIC     .schema(
# MAGIC         transactions_stream_schema
# MAGIC     )
# MAGIC     .option(
# MAGIC         "header",
# MAGIC         "true",
# MAGIC     )
# MAGIC     .option(
# MAGIC         "timestampFormat",
# MAGIC         "yyyy-MM-dd HH:mm:ss",
# MAGIC     )
# MAGIC     .option(
# MAGIC         "mode",
# MAGIC         "PERMISSIVE",
# MAGIC     )
# MAGIC     .option(
# MAGIC         "rescuedDataColumn",
# MAGIC         "_rescued_data",
# MAGIC     )
# MAGIC     .option(
# MAGIC         "cloudFiles.maxFilesPerTrigger",
# MAGIC         1,
# MAGIC     )
# MAGIC     .load(
# MAGIC         LANDING_INBOX
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 3. Agregar las mismas columnas de metadata
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_bronze_second_stream_enriched = (
# MAGIC     df_bronze_second_stream
# MAGIC
# MAGIC     .withColumn(
# MAGIC         "_ingested_at",
# MAGIC         F.current_timestamp(),
# MAGIC     )
# MAGIC
# MAGIC     .withColumn(
# MAGIC         "_source_file_path",
# MAGIC         F.col(
# MAGIC             "_metadata.file_path"
# MAGIC         ),
# MAGIC     )
# MAGIC
# MAGIC     .withColumn(
# MAGIC         "_source_file_name",
# MAGIC         F.col(
# MAGIC             "_metadata.file_name"
# MAGIC         ),
# MAGIC     )
# MAGIC
# MAGIC     .withColumn(
# MAGIC         "_source_file_size",
# MAGIC         F.col(
# MAGIC             "_metadata.file_size"
# MAGIC         ).cast("long"),
# MAGIC     )
# MAGIC
# MAGIC     .withColumn(
# MAGIC         "_source_file_modification_time",
# MAGIC         F.col(
# MAGIC             "_metadata.file_modification_time"
# MAGIC         ).cast("timestamp"),
# MAGIC     )
# MAGIC
# MAGIC     .withColumn(
# MAGIC         "_bronze_processing_mode",
# MAGIC         F.lit(
# MAGIC             EXECUTED_TRIGGER_MODE
# MAGIC         ),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 4. Ejecutar availableNow con el mismo checkpoint
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC BRONZE_SECOND_QUERY_NAME = (
# MAGIC     "bronze_transactions_batch_02_proyecto_daniel_guzman"
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_second_query = (
# MAGIC     df_bronze_second_stream_enriched
# MAGIC     .writeStream
# MAGIC     .format(
# MAGIC         "delta"
# MAGIC     )
# MAGIC     .outputMode(
# MAGIC         "append"
# MAGIC     )
# MAGIC     .queryName(
# MAGIC         BRONZE_SECOND_QUERY_NAME
# MAGIC     )
# MAGIC     .option(
# MAGIC         "checkpointLocation",
# MAGIC         BRONZE_CHECKPOINT,
# MAGIC     )
# MAGIC     .trigger(
# MAGIC         availableNow=True
# MAGIC     )
# MAGIC     .toTable(
# MAGIC         BRONZE_TABLE
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_second_query.awaitTermination()
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 5. Validar el estado final de Bronze
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_bronze_after_batch_02 = (
# MAGIC     spark.table(
# MAGIC         BRONZE_TABLE
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_rows_after_second_run = (
# MAGIC     df_bronze_after_batch_02.count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_distinct_ids_after_second_run = (
# MAGIC     df_bronze_after_batch_02
# MAGIC     .select(
# MAGIC         "transaction_id"
# MAGIC     )
# MAGIC     .distinct()
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_events_added_second_run = (
# MAGIC     bronze_rows_after_second_run
# MAGIC     - bronze_rows_before_second_run
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_repeated_event_rows = (
# MAGIC     bronze_rows_after_second_run
# MAGIC     - bronze_distinct_ids_after_second_run
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_null_ids_after_second_run = (
# MAGIC     df_bronze_after_batch_02
# MAGIC     .filter(
# MAGIC         F.col("transaction_id").isNull()
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_rescued_rows_after_second_run = (
# MAGIC     df_bronze_after_batch_02
# MAGIC     .filter(
# MAGIC         F.col("_rescued_data").isNotNull()
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 6. Identificar IDs con múltiples versiones
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_bronze_version_distribution = (
# MAGIC     df_bronze_after_batch_02
# MAGIC     .groupBy(
# MAGIC         "transaction_id"
# MAGIC     )
# MAGIC     .agg(
# MAGIC         F.count("*").alias(
# MAGIC             "event_count"
# MAGIC         ),
# MAGIC         F.countDistinct(
# MAGIC             "event_version"
# MAGIC         ).alias(
# MAGIC             "version_count"
# MAGIC         ),
# MAGIC         F.min(
# MAGIC             "event_version"
# MAGIC         ).alias(
# MAGIC             "minimum_version"
# MAGIC         ),
# MAGIC         F.max(
# MAGIC             "event_version"
# MAGIC         ).alias(
# MAGIC             "maximum_version"
# MAGIC         ),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_ids_with_multiple_events = (
# MAGIC     df_bronze_version_distribution
# MAGIC     .filter(
# MAGIC         F.col("event_count") > 1
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC bronze_ids_with_version_2 = (
# MAGIC     df_bronze_version_distribution
# MAGIC     .filter(
# MAGIC         F.col("maximum_version") == 2
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 7. Resumen por archivo y batch
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_bronze_second_file_summary = (
# MAGIC     df_bronze_after_batch_02
# MAGIC     .groupBy(
# MAGIC         "_source_file_name",
# MAGIC         "source_batch",
# MAGIC         "event_version",
# MAGIC         "_bronze_processing_mode",
# MAGIC     )
# MAGIC     .agg(
# MAGIC         F.count("*").alias(
# MAGIC             "record_count"
# MAGIC         ),
# MAGIC         F.countDistinct(
# MAGIC             "transaction_id"
# MAGIC         ).alias(
# MAGIC             "distinct_transaction_ids"
# MAGIC         ),
# MAGIC         F.min(
# MAGIC             "_ingested_at"
# MAGIC         ).alias(
# MAGIC             "first_ingested_at"
# MAGIC         ),
# MAGIC         F.max(
# MAGIC             "_ingested_at"
# MAGIC         ).alias(
# MAGIC             "last_ingested_at"
# MAGIC         ),
# MAGIC     )
# MAGIC     .orderBy(
# MAGIC         "_source_file_name",
# MAGIC         "source_batch",
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 8. Estado registrado en el checkpoint
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_cloud_files_state_after_batch_02 = (
# MAGIC     spark.sql(
# MAGIC         f"""
# MAGIC         SELECT
# MAGIC             path,
# MAGIC             discovery_time,
# MAGIC             processed_time
# MAGIC         FROM cloud_files_state(
# MAGIC             '{BRONZE_CHECKPOINT}'
# MAGIC         )
# MAGIC         ORDER BY path
# MAGIC         """
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC checkpoint_files_after_batch_02 = (
# MAGIC     df_cloud_files_state_after_batch_02.count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 9. Detalle físico de la tabla Bronze
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_bronze_detail_after_batch_02 = (
# MAGIC     spark.sql(
# MAGIC         f"DESCRIBE DETAIL {BRONZE_TABLE}"
# MAGIC     )
# MAGIC     .select(
# MAGIC         "format",
# MAGIC         "numFiles",
# MAGIC         "sizeInBytes",
# MAGIC         "location",
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 10. Validación completa
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC bronze_second_run_valid = (
# MAGIC     bronze_rows_after_second_run == 72_000
# MAGIC     and bronze_distinct_ids_after_second_run == 70_000
# MAGIC     and bronze_events_added_second_run == 22_000
# MAGIC     and bronze_repeated_event_rows == 2_000
# MAGIC     and bronze_ids_with_multiple_events == 2_000
# MAGIC     and bronze_ids_with_version_2 == 2_000
# MAGIC     and bronze_null_ids_after_second_run == 0
# MAGIC     and bronze_rescued_rows_after_second_run == 0
# MAGIC     and checkpoint_files_after_batch_02 == 2
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if not bronze_second_run_valid:
# MAGIC     raise RuntimeError(
# MAGIC         "La segunda ejecución de Bronze no produjo "
# MAGIC         "los resultados esperados. "
# MAGIC         f"Eventos={bronze_rows_after_second_run:,}, "
# MAGIC         f"IDs={bronze_distinct_ids_after_second_run:,}, "
# MAGIC         f"agregados={bronze_events_added_second_run:,}, "
# MAGIC         f"repetidos={bronze_repeated_event_rows:,}, "
# MAGIC         f"IDs múltiples={bronze_ids_with_multiple_events:,}, "
# MAGIC         f"checkpoint={checkpoint_files_after_batch_02:,}."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 11. Resumen estructurado
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC bronze_second_summary_rows = [
# MAGIC     (
# MAGIC         "Eventos antes",
# MAGIC         int(bronze_rows_before_second_run),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Eventos después",
# MAGIC         int(bronze_rows_after_second_run),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Eventos agregados",
# MAGIC         int(bronze_events_added_second_run),
# MAGIC     ),
# MAGIC     (
# MAGIC         "IDs distintos",
# MAGIC         int(bronze_distinct_ids_after_second_run),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Filas adicionales por versiones",
# MAGIC         int(bronze_repeated_event_rows),
# MAGIC     ),
# MAGIC     (
# MAGIC         "IDs con múltiples eventos",
# MAGIC         int(bronze_ids_with_multiple_events),
# MAGIC     ),
# MAGIC     (
# MAGIC         "IDs con versión 2",
# MAGIC         int(bronze_ids_with_version_2),
# MAGIC     ),
# MAGIC     (
# MAGIC         "IDs nulos",
# MAGIC         int(bronze_null_ids_after_second_run),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Filas rescatadas",
# MAGIC         int(bronze_rescued_rows_after_second_run),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Archivos en checkpoint",
# MAGIC         int(checkpoint_files_after_batch_02),
# MAGIC     ),
# MAGIC ]
# MAGIC
# MAGIC
# MAGIC bronze_second_summary_schema = T.StructType([
# MAGIC     T.StructField(
# MAGIC         "metric",
# MAGIC         T.StringType(),
# MAGIC         False,
# MAGIC     ),
# MAGIC     T.StructField(
# MAGIC         "value",
# MAGIC         T.LongType(),
# MAGIC         False,
# MAGIC     ),
# MAGIC ])
# MAGIC
# MAGIC
# MAGIC df_bronze_second_summary = (
# MAGIC     spark.createDataFrame(
# MAGIC         bronze_second_summary_rows,
# MAGIC         schema=bronze_second_summary_schema,
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 12. Resultados visibles
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC print("=" * 80)
# MAGIC print("BRONZE — SEGUNDA EJECUCIÓN FINALIZADA")
# MAGIC print("=" * 80)
# MAGIC print(
# MAGIC     f"Query ID                    : "
# MAGIC     f"{bronze_second_query.id}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Query activa                : "
# MAGIC     f"{bronze_second_query.isActive}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Trigger ejecutado           : "
# MAGIC     f"{EXECUTED_TRIGGER_MODE}"
# MAGIC )
# MAGIC print("-" * 80)
# MAGIC print(
# MAGIC     f"Eventos antes               : "
# MAGIC     f"{bronze_rows_before_second_run:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Eventos después             : "
# MAGIC     f"{bronze_rows_after_second_run:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Eventos agregados           : "
# MAGIC     f"{bronze_events_added_second_run:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"IDs distintos               : "
# MAGIC     f"{bronze_distinct_ids_after_second_run:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Filas adicionales/versiones : "
# MAGIC     f"{bronze_repeated_event_rows:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"IDs con múltiples eventos   : "
# MAGIC     f"{bronze_ids_with_multiple_events:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"IDs con versión 2           : "
# MAGIC     f"{bronze_ids_with_version_2:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"IDs nulos                   : "
# MAGIC     f"{bronze_null_ids_after_second_run:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Filas con datos rescatados  : "
# MAGIC     f"{bronze_rescued_rows_after_second_run:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Archivos en checkpoint      : "
# MAGIC     f"{checkpoint_files_after_batch_02:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Validación completa         : "
# MAGIC     f"{bronze_second_run_valid}"
# MAGIC )
# MAGIC print("=" * 80)
# MAGIC
# MAGIC
# MAGIC print("\nRESUMEN DE LA SEGUNDA EJECUCIÓN")
# MAGIC
# MAGIC display(
# MAGIC     df_bronze_second_summary
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nRESUMEN POR ARCHIVO Y BATCH")
# MAGIC
# MAGIC display(
# MAGIC     df_bronze_second_file_summary
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nESTADO DEL CHECKPOINT")
# MAGIC
# MAGIC display(
# MAGIC     df_cloud_files_state_after_batch_02
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nDETALLE FÍSICO DE BRONZE")
# MAGIC
# MAGIC display(
# MAGIC     df_bronze_detail_after_batch_02
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nMUESTRA DE IDS CON DOS VERSIONES")
# MAGIC
# MAGIC display(
# MAGIC     df_bronze_after_batch_02
# MAGIC     .join(
# MAGIC         df_bronze_version_distribution
# MAGIC         .filter(
# MAGIC             F.col("event_count") > 1
# MAGIC         )
# MAGIC         .select(
# MAGIC             "transaction_id"
# MAGIC         ),
# MAGIC         on="transaction_id",
# MAGIC         how="inner",
# MAGIC     )
# MAGIC     .select(
# MAGIC         "transaction_id",
# MAGIC         "event_version",
# MAGIC         "event_updated_at",
# MAGIC         "status",
# MAGIC         "errors",
# MAGIC         "source_batch",
# MAGIC         "_source_file_name",
# MAGIC     )
# MAGIC     .orderBy(
# MAGIC         "transaction_id",
# MAGIC         "event_version",
# MAGIC     )
# MAGIC     .limit(40)
# MAGIC )
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 2 — Silver: deduplicación y MERGE condicional
# MAGIC
# MAGIC La capa Silver mantiene una única versión vigente por `transaction_id`.
# MAGIC
# MAGIC Aunque Bronze fue construida mediante streaming, Silver se procesa como batch porque el objetivo de esta capa es aplicar una operación de estado mediante `MERGE INTO`.
# MAGIC
# MAGIC El proceso se divide en dos ejecuciones controladas:
# MAGIC
# MAGIC ### Primera ejecución
# MAGIC
# MAGIC Se procesan los eventos de `batch_01_initial`.
# MAGIC
# MAGIC Resultado esperado:
# MAGIC
# MAGIC * 50.000 transacciones insertadas;
# MAGIC * cero actualizaciones;
# MAGIC * 50.000 identificadores únicos en Silver.
# MAGIC
# MAGIC ### Segunda ejecución
# MAGIC
# MAGIC Se procesan los eventos de `batch_02_new` y `batch_02_update`.
# MAGIC
# MAGIC Resultado esperado:
# MAGIC
# MAGIC * 20.000 transacciones nuevas insertadas;
# MAGIC * 2.000 transacciones existentes actualizadas;
# MAGIC * 70.000 identificadores únicos en Silver.
# MAGIC
# MAGIC Antes del `MERGE`, cada lote se deduplica mediante `row_number()` particionado por `transaction_id`.
# MAGIC
# MAGIC La versión preferida se determina utilizando, en orden descendente:
# MAGIC
# MAGIC 1. `event_version`;
# MAGIC 2. `event_updated_at`;
# MAGIC 3. `_ingested_at`.
# MAGIC
# MAGIC El `MERGE` actualizará una fila existente únicamente cuando el valor de `status` sea diferente entre Silver y el evento fuente.
# MAGIC
# MAGIC La ejecución batch evita mantener una consulta continua abierta para una operación de upsert. En un Databricks Job, Bronze puede ejecutarse con `availableNow` y la tarea Silver puede iniciarse después como una tarea batch dependiente.
# MAGIC

# COMMAND ----------


# ================================================================
# SILVER — PREPARACIÓN Y DEDUPLICACIÓN DE LOS LOTES
#
# Todavía no crea ni modifica la tabla Silver.
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window


# ------------------------------------------------
# 1. Validar el estado de Bronze
# ------------------------------------------------

if not spark.catalog.tableExists(BRONZE_TABLE):
    raise RuntimeError(
        f"No existe la tabla Bronze: {BRONZE_TABLE}"
    )


df_silver_bronze_source = (
    spark.table(
        BRONZE_TABLE
    )
)


silver_bronze_rows = (
    df_silver_bronze_source.count()
)


silver_bronze_distinct_ids = (
    df_silver_bronze_source
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


if (
    silver_bronze_rows != 72_000
    or silver_bronze_distinct_ids != 70_000
):
    raise RuntimeError(
        "Bronze no tiene el estado esperado para iniciar Silver. "
        f"Eventos={silver_bronze_rows:,}, "
        f"IDs distintos={silver_bronze_distinct_ids:,}."
    )


# ------------------------------------------------
# 2. Orden de precedencia para la deduplicación
# ------------------------------------------------

silver_deduplication_window = (
    Window
    .partitionBy(
        "transaction_id"
    )
    .orderBy(
        F.col(
            "event_version"
        ).desc_nulls_last(),

        F.col(
            "event_updated_at"
        ).desc_nulls_last(),

        F.col(
            "_ingested_at"
        ).desc_nulls_last(),
    )
)


# ------------------------------------------------
# 3. Columnas que mantendrá Silver
# ------------------------------------------------

SILVER_BUSINESS_COLUMNS = [
    "transaction_id",
    "event_time",
    "event_version",
    "event_updated_at",
    "client_id",
    "card_id",
    "amount",
    "use_chip",
    "merchant_id",
    "merchant_city",
    "merchant_state",
    "zip",
    "category",
    "errors",
    "status",
    "is_fraud",
    "source_batch",
    "_source_file_name",
    "_ingested_at",
]


# ------------------------------------------------
# 4. Preparar el primer lote
# ------------------------------------------------

df_silver_batch_01_events = (
    df_silver_bronze_source
    .filter(
        F.col("source_batch")
        == "batch_01_initial"
    )
)


df_silver_batch_01_ranked = (
    df_silver_batch_01_events
    .withColumn(
        "_silver_row_number",
        F.row_number().over(
            silver_deduplication_window
        ),
    )
)


df_silver_batch_01_source = (
    df_silver_batch_01_ranked
    .filter(
        F.col("_silver_row_number") == 1
    )
    .select(
        *SILVER_BUSINESS_COLUMNS
    )
)


# ------------------------------------------------
# 5. Preparar el segundo lote
#
# Contiene:
# - batch_02_new
# - batch_02_update
# ------------------------------------------------

df_silver_batch_02_events = (
    df_silver_bronze_source
    .filter(
        F.col("source_batch").isin(
            "batch_02_new",
            "batch_02_update",
        )
    )
)


df_silver_batch_02_ranked = (
    df_silver_batch_02_events
    .withColumn(
        "_silver_row_number",
        F.row_number().over(
            silver_deduplication_window
        ),
    )
)


df_silver_batch_02_source = (
    df_silver_batch_02_ranked
    .filter(
        F.col("_silver_row_number") == 1
    )
    .select(
        *SILVER_BUSINESS_COLUMNS
    )
)


# ------------------------------------------------
# 6. Conteos del Batch 01
# ------------------------------------------------

silver_batch_01_event_rows = (
    df_silver_batch_01_events.count()
)


silver_batch_01_deduplicated_rows = (
    df_silver_batch_01_source.count()
)


silver_batch_01_distinct_ids = (
    df_silver_batch_01_source
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


silver_batch_01_duplicates_after_dedup = (
    silver_batch_01_deduplicated_rows
    - silver_batch_01_distinct_ids
)


# ------------------------------------------------
# 7. Conteos del Batch 02
# ------------------------------------------------

silver_batch_02_event_rows = (
    df_silver_batch_02_events.count()
)


silver_batch_02_deduplicated_rows = (
    df_silver_batch_02_source.count()
)


silver_batch_02_distinct_ids = (
    df_silver_batch_02_source
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


silver_batch_02_update_rows = (
    df_silver_batch_02_source
    .filter(
        F.col("source_batch")
        == "batch_02_update"
    )
    .count()
)


silver_batch_02_new_rows = (
    df_silver_batch_02_source
    .filter(
        F.col("source_batch")
        == "batch_02_new"
    )
    .count()
)


silver_batch_02_duplicates_after_dedup = (
    silver_batch_02_deduplicated_rows
    - silver_batch_02_distinct_ids
)


# ------------------------------------------------
# 8. Comparar ambos lotes
# ------------------------------------------------

df_silver_batch_01_ids = (
    df_silver_batch_01_source
    .select(
        "transaction_id"
    )
)


df_silver_batch_02_existing = (
    df_silver_batch_02_source
    .join(
        df_silver_batch_01_ids,
        on="transaction_id",
        how="left_semi",
    )
)


df_silver_batch_02_new_ids = (
    df_silver_batch_02_source
    .join(
        df_silver_batch_01_ids,
        on="transaction_id",
        how="left_anti",
    )
)


silver_batch_02_existing_ids = (
    df_silver_batch_02_existing
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


silver_batch_02_really_new_ids = (
    df_silver_batch_02_new_ids
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


# ------------------------------------------------
# 9. Comparación de las 2.000 actualizaciones
# ------------------------------------------------

df_silver_update_comparison = (
    df_silver_batch_01_source
    .alias("original")

    .join(
        df_silver_batch_02_source
        .alias("incoming"),

        on=(
            F.col("original.transaction_id")
            == F.col("incoming.transaction_id")
        ),

        how="inner",
    )

    .select(
        F.col(
            "original.transaction_id"
        ).alias(
            "transaction_id"
        ),

        F.col(
            "original.event_version"
        ).alias(
            "original_version"
        ),

        F.col(
            "incoming.event_version"
        ).alias(
            "incoming_version"
        ),

        F.col(
            "original.status"
        ).alias(
            "original_status"
        ),

        F.col(
            "incoming.status"
        ).alias(
            "incoming_status"
        ),

        F.col(
            "original.errors"
        ).alias(
            "original_errors"
        ),

        F.col(
            "incoming.errors"
        ).alias(
            "incoming_errors"
        ),

        F.col(
            "incoming.event_updated_at"
        ).alias(
            "incoming_updated_at"
        ),
    )
)


silver_status_changes = (
    df_silver_update_comparison
    .filter(
        ~F.col(
            "original_status"
        ).eqNullSafe(
            F.col(
                "incoming_status"
            )
        )
    )
    .count()
)


silver_same_status_matches = (
    df_silver_update_comparison.count()
    - silver_status_changes
)


# ------------------------------------------------
# 10. Validación completa de las fuentes Silver
# ------------------------------------------------

silver_source_validation = (
    silver_batch_01_event_rows == 50_000
    and silver_batch_01_deduplicated_rows == 50_000
    and silver_batch_01_distinct_ids == 50_000
    and silver_batch_01_duplicates_after_dedup == 0

    and silver_batch_02_event_rows == 22_000
    and silver_batch_02_deduplicated_rows == 22_000
    and silver_batch_02_distinct_ids == 22_000
    and silver_batch_02_update_rows == 2_000
    and silver_batch_02_new_rows == 20_000
    and silver_batch_02_duplicates_after_dedup == 0

    and silver_batch_02_existing_ids == 2_000
    and silver_batch_02_really_new_ids == 20_000
    and silver_status_changes == 2_000
    and silver_same_status_matches == 0
)


if not silver_source_validation:
    raise RuntimeError(
        "La preparación de las fuentes Silver no produjo "
        "los resultados esperados."
    )


# ------------------------------------------------
# 11. Resumen estructurado
# ------------------------------------------------

silver_source_summary_rows = [
    (
        "Batch 01",
        int(silver_batch_01_event_rows),
        int(silver_batch_01_deduplicated_rows),
        int(silver_batch_01_distinct_ids),
        int(silver_batch_01_duplicates_after_dedup),
    ),
    (
        "Batch 02",
        int(silver_batch_02_event_rows),
        int(silver_batch_02_deduplicated_rows),
        int(silver_batch_02_distinct_ids),
        int(silver_batch_02_duplicates_after_dedup),
    ),
]


silver_source_summary_schema = T.StructType([
    T.StructField(
        "batch",
        T.StringType(),
        False,
    ),
    T.StructField(
        "input_events",
        T.LongType(),
        False,
    ),
    T.StructField(
        "deduplicated_rows",
        T.LongType(),
        False,
    ),
    T.StructField(
        "distinct_transaction_ids",
        T.LongType(),
        False,
    ),
    T.StructField(
        "duplicates_after_deduplication",
        T.LongType(),
        False,
    ),
])


df_silver_source_summary = (
    spark.createDataFrame(
        silver_source_summary_rows,
        schema=silver_source_summary_schema,
    )
)


silver_classification_rows = [
    (
        "IDs existentes en Batch 01",
        int(silver_batch_02_existing_ids),
    ),
    (
        "IDs realmente nuevos",
        int(silver_batch_02_really_new_ids),
    ),
    (
        "Cambios de status",
        int(silver_status_changes),
    ),
    (
        "Coincidencias sin cambio de status",
        int(silver_same_status_matches),
    ),
]


silver_classification_schema = T.StructType([
    T.StructField(
        "classification",
        T.StringType(),
        False,
    ),
    T.StructField(
        "record_count",
        T.LongType(),
        False,
    ),
])


df_silver_batch_02_classification = (
    spark.createDataFrame(
        silver_classification_rows,
        schema=silver_classification_schema,
    )
)


# ------------------------------------------------
# 12. Resultados visibles
# ------------------------------------------------

print("=" * 80)
print("SILVER — FUENTES BATCH PREPARADAS")
print("=" * 80)
print(
    f"Bronze — eventos totales           : "
    f"{silver_bronze_rows:,}"
)
print(
    f"Bronze — IDs distintos             : "
    f"{silver_bronze_distinct_ids:,}"
)
print("-" * 80)
print(
    f"Batch 01 — eventos                 : "
    f"{silver_batch_01_event_rows:,}"
)
print(
    f"Batch 01 — filas deduplicadas      : "
    f"{silver_batch_01_deduplicated_rows:,}"
)
print(
    f"Batch 01 — duplicados finales      : "
    f"{silver_batch_01_duplicates_after_dedup:,}"
)
print("-" * 80)
print(
    f"Batch 02 — eventos                 : "
    f"{silver_batch_02_event_rows:,}"
)
print(
    f"Batch 02 — filas deduplicadas      : "
    f"{silver_batch_02_deduplicated_rows:,}"
)
print(
    f"Batch 02 — actualizaciones         : "
    f"{silver_batch_02_update_rows:,}"
)
print(
    f"Batch 02 — registros nuevos        : "
    f"{silver_batch_02_new_rows:,}"
)
print(
    f"Batch 02 — cambios reales de status: "
    f"{silver_status_changes:,}"
)
print("-" * 80)
print(
    f"Validación completa                : "
    f"{silver_source_validation}"
)
print("=" * 80)


print("\nRESUMEN DE DEDUPLICACIÓN")

display(
    df_silver_source_summary
)


print("\nCLASIFICACIÓN DEL BATCH 02")

display(
    df_silver_batch_02_classification
)


print("\nMUESTRA DE CAMBIOS DE ESTADO")

display(
    df_silver_update_comparison
    .orderBy(
        "transaction_id"
    )
    .limit(20)
)



# COMMAND ----------

# ================================================================
# SILVER — PRIMERA EJECUCIÓN DEL MERGE
# Batch 01: 50.000 inserciones iniciales
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T


# ------------------------------------------------
# 1. Recuperar nombres de recursos
# ------------------------------------------------

SILVER_TABLE = (
    "workspace.silver."
    "transactions_stream_proyecto_daniel_guzman"
)


if "df_silver_batch_01_source" not in globals():
    raise RuntimeError(
        "No está disponible df_silver_batch_01_source. "
        "Ejecuta primero la celda "
        "'SILVER — PREPARACIÓN Y DEDUPLICACIÓN DE LOS LOTES'."
    )


# ------------------------------------------------
# 2. Validar la fuente deduplicada
# ------------------------------------------------

silver_merge_01_source_rows = (
    df_silver_batch_01_source.count()
)


silver_merge_01_source_distinct_ids = (
    df_silver_batch_01_source
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


if (
    silver_merge_01_source_rows != 50_000
    or silver_merge_01_source_distinct_ids != 50_000
):
    raise RuntimeError(
        "La fuente del primer MERGE no contiene "
        "50.000 transacciones únicas. "
        f"Filas={silver_merge_01_source_rows:,}, "
        f"IDs={silver_merge_01_source_distinct_ids:,}."
    )


# ------------------------------------------------
# 3. Crear la tabla Silver vacía
#
# Se utiliza el mismo esquema de la fuente deduplicada.
# ------------------------------------------------

silver_table_exists_before_merge = (
    spark.catalog.tableExists(
        SILVER_TABLE
    )
)


if silver_table_exists_before_merge:

    silver_rows_before_merge = (
        spark.table(
            SILVER_TABLE
        ).count()
    )

    if silver_rows_before_merge != 0:
        raise RuntimeError(
            "La tabla Silver ya contiene datos. "
            "No se repetirá el primer MERGE para conservar "
            "la evidencia original. "
            f"Filas existentes={silver_rows_before_merge:,}."
        )

else:

    (
        df_silver_batch_01_source
        .limit(0)
        .write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(
            SILVER_TABLE
        )
    )

    silver_rows_before_merge = 0


# ------------------------------------------------
# 4. Registrar la fuente como vista temporal
# ------------------------------------------------

SILVER_BATCH_01_VIEW = (
    "silver_batch_01_source_daniel_guzman"
)


df_silver_batch_01_source.createOrReplaceTempView(
    SILVER_BATCH_01_VIEW
)


# ------------------------------------------------
# 5. Ejecutar MERGE INTO
#
# La condición de UPDATE cumple el requerimiento:
# actualizar únicamente cuando cambia status.
# ------------------------------------------------

spark.sql(
    f"""
    MERGE INTO {SILVER_TABLE} AS target

    USING {SILVER_BATCH_01_VIEW} AS source

    ON target.transaction_id = source.transaction_id

    WHEN MATCHED
        AND NOT (
            target.status <=> source.status
        )
    THEN UPDATE SET *

    WHEN NOT MATCHED
    THEN INSERT *
    """
)


# ------------------------------------------------
# 6. Estado después del MERGE
# ------------------------------------------------

df_silver_after_merge_01 = (
    spark.table(
        SILVER_TABLE
    )
)


silver_rows_after_merge_01 = (
    df_silver_after_merge_01.count()
)


silver_distinct_ids_after_merge_01 = (
    df_silver_after_merge_01
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


silver_duplicates_after_merge_01 = (
    silver_rows_after_merge_01
    - silver_distinct_ids_after_merge_01
)


silver_version_1_rows_after_merge_01 = (
    df_silver_after_merge_01
    .filter(
        F.col("event_version") == 1
    )
    .count()
)


silver_version_2_rows_after_merge_01 = (
    df_silver_after_merge_01
    .filter(
        F.col("event_version") == 2
    )
    .count()
)


# ------------------------------------------------
# 7. Consultar métricas de Delta History
# ------------------------------------------------

df_silver_merge_01_history = (
    spark.sql(
        f"DESCRIBE HISTORY {SILVER_TABLE}"
    )
    .filter(
        F.col("operation") == "MERGE"
    )
    .orderBy(
        F.col("version").desc()
    )
    .limit(1)
)


silver_merge_01_history_row = (
    df_silver_merge_01_history
    .select(
        "version",
        "timestamp",
        "operation",
        "operationMetrics",
    )
    .first()
)


silver_merge_01_metrics = (
    silver_merge_01_history_row[
        "operationMetrics"
    ]
    if silver_merge_01_history_row
    else {}
)


def metric_as_int(
    metric_map,
    metric_name,
) -> int:
    value = (
        metric_map.get(metric_name)
        if metric_map
        else None
    )

    return int(value) if value is not None else 0


silver_merge_01_inserted_rows = metric_as_int(
    silver_merge_01_metrics,
    "numTargetRowsInserted",
)


silver_merge_01_updated_rows = metric_as_int(
    silver_merge_01_metrics,
    "numTargetRowsUpdated",
)


silver_merge_01_source_metric = metric_as_int(
    silver_merge_01_metrics,
    "numSourceRows",
)


# ------------------------------------------------
# 8. Validación final
# ------------------------------------------------

silver_merge_01_valid = (
    silver_rows_before_merge == 0
    and silver_rows_after_merge_01 == 50_000
    and silver_distinct_ids_after_merge_01 == 50_000
    and silver_duplicates_after_merge_01 == 0
    and silver_version_1_rows_after_merge_01 == 50_000
    and silver_version_2_rows_after_merge_01 == 0
)


if not silver_merge_01_valid:
    raise RuntimeError(
        "El primer MERGE Silver no produjo el estado esperado. "
        f"Antes={silver_rows_before_merge:,}, "
        f"después={silver_rows_after_merge_01:,}, "
        f"IDs={silver_distinct_ids_after_merge_01:,}, "
        f"duplicados={silver_duplicates_after_merge_01:,}."
    )


# ------------------------------------------------
# 9. Resumen estructurado
# ------------------------------------------------

silver_merge_01_summary_rows = [
    (
        "Filas fuente",
        int(silver_merge_01_source_rows),
    ),
    (
        "Filas Silver antes",
        int(silver_rows_before_merge),
    ),
    (
        "Filas Silver después",
        int(silver_rows_after_merge_01),
    ),
    (
        "IDs distintos después",
        int(silver_distinct_ids_after_merge_01),
    ),
    (
        "Duplicados después",
        int(silver_duplicates_after_merge_01),
    ),
    (
        "Filas versión 1",
        int(silver_version_1_rows_after_merge_01),
    ),
    (
        "Filas versión 2",
        int(silver_version_2_rows_after_merge_01),
    ),
    (
        "Insertadas según Delta History",
        int(silver_merge_01_inserted_rows),
    ),
    (
        "Actualizadas según Delta History",
        int(silver_merge_01_updated_rows),
    ),
]


silver_merge_01_summary_schema = T.StructType([
    T.StructField(
        "metric",
        T.StringType(),
        False,
    ),
    T.StructField(
        "value",
        T.LongType(),
        False,
    ),
])


df_silver_merge_01_summary = (
    spark.createDataFrame(
        silver_merge_01_summary_rows,
        schema=silver_merge_01_summary_schema,
    )
)


# ------------------------------------------------
# 10. Resultados visibles
# ------------------------------------------------

print("=" * 80)
print("SILVER — PRIMER MERGE FINALIZADO")
print("=" * 80)
print(
    f"Tabla Silver                       : "
    f"{SILVER_TABLE}"
)
print("-" * 80)
print(
    f"Filas fuente                       : "
    f"{silver_merge_01_source_rows:,}"
)
print(
    f"Filas Silver antes                 : "
    f"{silver_rows_before_merge:,}"
)
print(
    f"Filas Silver después               : "
    f"{silver_rows_after_merge_01:,}"
)
print(
    f"IDs distintos                      : "
    f"{silver_distinct_ids_after_merge_01:,}"
)
print(
    f"Duplicados                         : "
    f"{silver_duplicates_after_merge_01:,}"
)
print("-" * 80)
print(
    f"Insertadas según Delta History     : "
    f"{silver_merge_01_inserted_rows:,}"
)
print(
    f"Actualizadas según Delta History   : "
    f"{silver_merge_01_updated_rows:,}"
)
print(
    f"Filas fuente según Delta History   : "
    f"{silver_merge_01_source_metric:,}"
)
print(
    f"Validación completa                : "
    f"{silver_merge_01_valid}"
)
print("=" * 80)


print("\nRESUMEN DEL PRIMER MERGE")

display(
    df_silver_merge_01_summary
)


print("\nDELTA HISTORY DEL PRIMER MERGE")

display(
    df_silver_merge_01_history
    .select(
        "version",
        "timestamp",
        "operation",
        "operationParameters",
        "operationMetrics",
    )
)


print("\nDISTRIBUCIÓN DE STATUS EN SILVER")

display(
    df_silver_after_merge_01
    .groupBy(
        "status",
        "event_version",
        "source_batch",
    )
    .count()
    .orderBy(
        "status",
        "event_version",
    )
)


print("\nMUESTRA DE SILVER DESPUÉS DEL PRIMER MERGE")

display(
    df_silver_after_merge_01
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

# MAGIC %md
# MAGIC ### Segunda ejecución del MERGE
# MAGIC
# MAGIC La segunda ejecución utiliza el lote deduplicado compuesto por:
# MAGIC
# MAGIC - 20.000 transacciones nuevas;
# MAGIC - 2.000 nuevas versiones de transacciones existentes.
# MAGIC
# MAGIC El `MERGE` compara cada evento con Silver mediante `transaction_id`.
# MAGIC
# MAGIC Cuando el identificador ya existe, la fila se actualiza únicamente si el valor de `status` cambió. Cuando no existe, se inserta como una transacción nueva.
# MAGIC
# MAGIC Resultado esperado:
# MAGIC
# MAGIC - 2.000 filas actualizadas;
# MAGIC - 20.000 filas insertadas;
# MAGIC - 70.000 transacciones finales;
# MAGIC - cero duplicados por `transaction_id`;
# MAGIC - 2.000 filas vigentes con `event_version = 2`.

# COMMAND ----------

# MAGIC %skip
# MAGIC # ================================================================
# MAGIC # SILVER — SEGUNDA EJECUCIÓN DEL MERGE
# MAGIC # Batch 02: 2.000 updates + 20.000 inserts
# MAGIC # ================================================================
# MAGIC
# MAGIC from pyspark.sql import functions as F
# MAGIC from pyspark.sql import types as T
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 1. Recuperar nombre de la tabla
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC SILVER_TABLE = (
# MAGIC     "workspace.silver."
# MAGIC     "transactions_stream_proyecto_daniel_guzman"
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if "df_silver_batch_02_source" not in globals():
# MAGIC     raise RuntimeError(
# MAGIC         "No está disponible df_silver_batch_02_source. "
# MAGIC         "Ejecuta primero la celda de preparación Silver."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC if not spark.catalog.tableExists(SILVER_TABLE):
# MAGIC     raise RuntimeError(
# MAGIC         f"No existe la tabla Silver: {SILVER_TABLE}"
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 2. Validar estado antes del segundo MERGE
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_silver_before_merge_02 = (
# MAGIC     spark.table(SILVER_TABLE)
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_rows_before_merge_02 = (
# MAGIC     df_silver_before_merge_02.count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_distinct_ids_before_merge_02 = (
# MAGIC     df_silver_before_merge_02
# MAGIC     .select("transaction_id")
# MAGIC     .distinct()
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if (
# MAGIC     silver_rows_before_merge_02 != 50_000
# MAGIC     or silver_distinct_ids_before_merge_02 != 50_000
# MAGIC ):
# MAGIC     raise RuntimeError(
# MAGIC         "Silver no conserva el estado esperado antes del "
# MAGIC         "segundo MERGE. "
# MAGIC         f"Filas={silver_rows_before_merge_02:,}, "
# MAGIC         f"IDs={silver_distinct_ids_before_merge_02:,}."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 3. Validar fuente del Batch 02
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC silver_merge_02_source_rows = (
# MAGIC     df_silver_batch_02_source.count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_merge_02_source_distinct_ids = (
# MAGIC     df_silver_batch_02_source
# MAGIC     .select("transaction_id")
# MAGIC     .distinct()
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_merge_02_source_update_rows = (
# MAGIC     df_silver_batch_02_source
# MAGIC     .filter(
# MAGIC         F.col("source_batch") == "batch_02_update"
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_merge_02_source_new_rows = (
# MAGIC     df_silver_batch_02_source
# MAGIC     .filter(
# MAGIC         F.col("source_batch") == "batch_02_new"
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if not (
# MAGIC     silver_merge_02_source_rows == 22_000
# MAGIC     and silver_merge_02_source_distinct_ids == 22_000
# MAGIC     and silver_merge_02_source_update_rows == 2_000
# MAGIC     and silver_merge_02_source_new_rows == 20_000
# MAGIC ):
# MAGIC     raise RuntimeError(
# MAGIC         "La fuente del segundo MERGE no contiene "
# MAGIC         "los conteos esperados."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 4. Guardar evidencia del estado anterior
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_silver_update_ids_before = (
# MAGIC     df_silver_before_merge_02
# MAGIC     .join(
# MAGIC         df_silver_batch_02_source
# MAGIC         .filter(
# MAGIC             F.col("source_batch") == "batch_02_update"
# MAGIC         )
# MAGIC         .select("transaction_id"),
# MAGIC         on="transaction_id",
# MAGIC         how="inner",
# MAGIC     )
# MAGIC     .select(
# MAGIC         "transaction_id",
# MAGIC         F.col("event_version").alias("version_before"),
# MAGIC         F.col("status").alias("status_before"),
# MAGIC         F.col("errors").alias("errors_before"),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_update_matches_before = (
# MAGIC     df_silver_update_ids_before.count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if silver_update_matches_before != 2_000:
# MAGIC     raise RuntimeError(
# MAGIC         "No se encontraron las 2.000 transacciones "
# MAGIC         "existentes que deben actualizarse."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 5. Registrar fuente como vista temporal
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC SILVER_BATCH_02_VIEW = (
# MAGIC     "silver_batch_02_source_daniel_guzman"
# MAGIC )
# MAGIC
# MAGIC
# MAGIC df_silver_batch_02_source.createOrReplaceTempView(
# MAGIC     SILVER_BATCH_02_VIEW
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 6. Ejecutar segundo MERGE
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC spark.sql(
# MAGIC     f"""
# MAGIC     MERGE INTO {SILVER_TABLE} AS target
# MAGIC
# MAGIC     USING {SILVER_BATCH_02_VIEW} AS source
# MAGIC
# MAGIC     ON target.transaction_id = source.transaction_id
# MAGIC
# MAGIC     WHEN MATCHED
# MAGIC         AND NOT (
# MAGIC             target.status <=> source.status
# MAGIC         )
# MAGIC     THEN UPDATE SET *
# MAGIC
# MAGIC     WHEN NOT MATCHED
# MAGIC     THEN INSERT *
# MAGIC     """
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 7. Estado final de Silver
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_silver_after_merge_02 = (
# MAGIC     spark.table(SILVER_TABLE)
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_rows_after_merge_02 = (
# MAGIC     df_silver_after_merge_02.count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_distinct_ids_after_merge_02 = (
# MAGIC     df_silver_after_merge_02
# MAGIC     .select("transaction_id")
# MAGIC     .distinct()
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_duplicates_after_merge_02 = (
# MAGIC     silver_rows_after_merge_02
# MAGIC     - silver_distinct_ids_after_merge_02
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_version_1_rows_after_merge_02 = (
# MAGIC     df_silver_after_merge_02
# MAGIC     .filter(
# MAGIC         F.col("event_version") == 1
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_version_2_rows_after_merge_02 = (
# MAGIC     df_silver_after_merge_02
# MAGIC     .filter(
# MAGIC         F.col("event_version") == 2
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_batch_02_new_rows_final = (
# MAGIC     df_silver_after_merge_02
# MAGIC     .filter(
# MAGIC         F.col("source_batch") == "batch_02_new"
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_batch_02_update_rows_final = (
# MAGIC     df_silver_after_merge_02
# MAGIC     .filter(
# MAGIC         F.col("source_batch") == "batch_02_update"
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 8. Comparar las filas actualizadas antes y después
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_silver_update_validation = (
# MAGIC     df_silver_update_ids_before
# MAGIC     .alias("before")
# MAGIC
# MAGIC     .join(
# MAGIC         df_silver_after_merge_02
# MAGIC         .alias("after"),
# MAGIC
# MAGIC         on=(
# MAGIC             F.col("before.transaction_id")
# MAGIC             == F.col("after.transaction_id")
# MAGIC         ),
# MAGIC
# MAGIC         how="inner",
# MAGIC     )
# MAGIC
# MAGIC     .select(
# MAGIC         F.col(
# MAGIC             "before.transaction_id"
# MAGIC         ).alias(
# MAGIC             "transaction_id"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "before.version_before"
# MAGIC         ).alias(
# MAGIC             "version_before"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "after.event_version"
# MAGIC         ).alias(
# MAGIC             "version_after"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "before.status_before"
# MAGIC         ).alias(
# MAGIC             "status_before"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "after.status"
# MAGIC         ).alias(
# MAGIC             "status_after"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "before.errors_before"
# MAGIC         ).alias(
# MAGIC             "errors_before"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "after.errors"
# MAGIC         ).alias(
# MAGIC             "errors_after"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "after.source_batch"
# MAGIC         ).alias(
# MAGIC             "source_batch_after"
# MAGIC         ),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_rows_changed_to_version_2 = (
# MAGIC     df_silver_update_validation
# MAGIC     .filter(
# MAGIC         (F.col("version_before") == 1)
# MAGIC         & (F.col("version_after") == 2)
# MAGIC         & (
# MAGIC             ~F.col("status_before").eqNullSafe(
# MAGIC                 F.col("status_after")
# MAGIC             )
# MAGIC         )
# MAGIC         & (
# MAGIC             F.col("source_batch_after")
# MAGIC             == "batch_02_update"
# MAGIC         )
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 9. Métricas del segundo MERGE en Delta History
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_silver_merge_02_history = (
# MAGIC     spark.sql(
# MAGIC         f"DESCRIBE HISTORY {SILVER_TABLE}"
# MAGIC     )
# MAGIC     .filter(
# MAGIC         F.col("operation") == "MERGE"
# MAGIC     )
# MAGIC     .orderBy(
# MAGIC         F.col("version").desc()
# MAGIC     )
# MAGIC     .limit(1)
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_merge_02_history_row = (
# MAGIC     df_silver_merge_02_history
# MAGIC     .select(
# MAGIC         "version",
# MAGIC         "timestamp",
# MAGIC         "operation",
# MAGIC         "operationMetrics",
# MAGIC     )
# MAGIC     .first()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_merge_02_metrics = (
# MAGIC     silver_merge_02_history_row["operationMetrics"]
# MAGIC     if silver_merge_02_history_row
# MAGIC     else {}
# MAGIC )
# MAGIC
# MAGIC
# MAGIC def metric_as_int_02(
# MAGIC     metric_map,
# MAGIC     metric_name,
# MAGIC ) -> int:
# MAGIC     value = (
# MAGIC         metric_map.get(metric_name)
# MAGIC         if metric_map
# MAGIC         else None
# MAGIC     )
# MAGIC
# MAGIC     return int(value) if value is not None else 0
# MAGIC
# MAGIC
# MAGIC silver_merge_02_inserted_rows = metric_as_int_02(
# MAGIC     silver_merge_02_metrics,
# MAGIC     "numTargetRowsInserted",
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_merge_02_updated_rows = metric_as_int_02(
# MAGIC     silver_merge_02_metrics,
# MAGIC     "numTargetRowsUpdated",
# MAGIC )
# MAGIC
# MAGIC
# MAGIC silver_merge_02_source_metric = metric_as_int_02(
# MAGIC     silver_merge_02_metrics,
# MAGIC     "numSourceRows",
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 10. Validación completa
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC silver_merge_02_valid = (
# MAGIC     silver_rows_before_merge_02 == 50_000
# MAGIC     and silver_rows_after_merge_02 == 70_000
# MAGIC     and silver_distinct_ids_after_merge_02 == 70_000
# MAGIC     and silver_duplicates_after_merge_02 == 0
# MAGIC     and silver_version_1_rows_after_merge_02 == 68_000
# MAGIC     and silver_version_2_rows_after_merge_02 == 2_000
# MAGIC     and silver_batch_02_new_rows_final == 20_000
# MAGIC     and silver_batch_02_update_rows_final == 2_000
# MAGIC     and silver_rows_changed_to_version_2 == 2_000
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if not silver_merge_02_valid:
# MAGIC     raise RuntimeError(
# MAGIC         "El segundo MERGE no produjo el estado esperado. "
# MAGIC         f"Filas finales={silver_rows_after_merge_02:,}, "
# MAGIC         f"IDs={silver_distinct_ids_after_merge_02:,}, "
# MAGIC         f"versión 2={silver_version_2_rows_after_merge_02:,}, "
# MAGIC         f"actualizaciones verificadas="
# MAGIC         f"{silver_rows_changed_to_version_2:,}."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 11. Resumen estructurado
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC silver_merge_02_summary_rows = [
# MAGIC     (
# MAGIC         "Filas fuente",
# MAGIC         int(silver_merge_02_source_rows),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Filas Silver antes",
# MAGIC         int(silver_rows_before_merge_02),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Filas Silver después",
# MAGIC         int(silver_rows_after_merge_02),
# MAGIC     ),
# MAGIC     (
# MAGIC         "IDs distintos después",
# MAGIC         int(silver_distinct_ids_after_merge_02),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Duplicados después",
# MAGIC         int(silver_duplicates_after_merge_02),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Filas versión 1",
# MAGIC         int(silver_version_1_rows_after_merge_02),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Filas versión 2",
# MAGIC         int(silver_version_2_rows_after_merge_02),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Nuevas insertadas en estado final",
# MAGIC         int(silver_batch_02_new_rows_final),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Actualizadas en estado final",
# MAGIC         int(silver_batch_02_update_rows_final),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Insertadas según Delta History",
# MAGIC         int(silver_merge_02_inserted_rows),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Actualizadas según Delta History",
# MAGIC         int(silver_merge_02_updated_rows),
# MAGIC     ),
# MAGIC ]
# MAGIC
# MAGIC
# MAGIC df_silver_merge_02_summary = (
# MAGIC     spark.createDataFrame(
# MAGIC         silver_merge_02_summary_rows,
# MAGIC         schema=T.StructType([
# MAGIC             T.StructField(
# MAGIC                 "metric",
# MAGIC                 T.StringType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC             T.StructField(
# MAGIC                 "value",
# MAGIC                 T.LongType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC         ]),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 12. Resultados visibles
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC print("=" * 80)
# MAGIC print("SILVER — SEGUNDO MERGE FINALIZADO")
# MAGIC print("=" * 80)
# MAGIC print(
# MAGIC     f"Filas fuente                       : "
# MAGIC     f"{silver_merge_02_source_rows:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Filas Silver antes                 : "
# MAGIC     f"{silver_rows_before_merge_02:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Filas Silver después               : "
# MAGIC     f"{silver_rows_after_merge_02:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"IDs distintos                      : "
# MAGIC     f"{silver_distinct_ids_after_merge_02:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Duplicados                         : "
# MAGIC     f"{silver_duplicates_after_merge_02:,}"
# MAGIC )
# MAGIC print("-" * 80)
# MAGIC print(
# MAGIC     f"Filas con versión 1                : "
# MAGIC     f"{silver_version_1_rows_after_merge_02:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Filas con versión 2                : "
# MAGIC     f"{silver_version_2_rows_after_merge_02:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Updates verificados                : "
# MAGIC     f"{silver_rows_changed_to_version_2:,}"
# MAGIC )
# MAGIC print("-" * 80)
# MAGIC print(
# MAGIC     f"Insertadas según Delta History     : "
# MAGIC     f"{silver_merge_02_inserted_rows:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Actualizadas según Delta History   : "
# MAGIC     f"{silver_merge_02_updated_rows:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Filas fuente según Delta History   : "
# MAGIC     f"{silver_merge_02_source_metric:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Validación completa                : "
# MAGIC     f"{silver_merge_02_valid}"
# MAGIC )
# MAGIC print("=" * 80)
# MAGIC
# MAGIC
# MAGIC print("\nRESUMEN DEL SEGUNDO MERGE")
# MAGIC
# MAGIC display(
# MAGIC     df_silver_merge_02_summary
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nDELTA HISTORY DEL SEGUNDO MERGE")
# MAGIC
# MAGIC display(
# MAGIC     df_silver_merge_02_history
# MAGIC     .select(
# MAGIC         "version",
# MAGIC         "timestamp",
# MAGIC         "operation",
# MAGIC         "operationParameters",
# MAGIC         "operationMetrics",
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nVALIDACIÓN DE LAS 2.000 ACTUALIZACIONES")
# MAGIC
# MAGIC display(
# MAGIC     df_silver_update_validation
# MAGIC     .orderBy("transaction_id")
# MAGIC     .limit(20)
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nDISTRIBUCIÓN FINAL DE SILVER")
# MAGIC
# MAGIC display(
# MAGIC     df_silver_after_merge_02
# MAGIC     .groupBy(
# MAGIC         "source_batch",
# MAGIC         "event_version",
# MAGIC         "status",
# MAGIC     )
# MAGIC     .count()
# MAGIC     .orderBy(
# MAGIC         "source_batch",
# MAGIC         "event_version",
# MAGIC         "status",
# MAGIC     )
# MAGIC )

# COMMAND ----------


# ================================================================
# SILVER — VALIDACIÓN SEGURA DEL SEGUNDO MERGE
#
# Esta celda NO ejecuta nuevamente el MERGE.
# Solo valida el estado final utilizando:
# - Batch 01 como estado original
# - Batch 02 como estado esperado
# - Silver como estado actual
# ================================================================

from pyspark.sql import functions as F
from pyspark.sql import types as T


# ------------------------------------------------
# 1. Recursos requeridos
# ------------------------------------------------

SILVER_TABLE = (
    "workspace.silver."
    "transactions_stream_proyecto_daniel_guzman"
)


required_dataframes = [
    "df_silver_batch_01_source",
    "df_silver_batch_02_source",
]


missing_dataframes = [
    dataframe_name
    for dataframe_name in required_dataframes
    if dataframe_name not in globals()
]


if missing_dataframes:
    raise RuntimeError(
        "Faltan las fuentes preparadas de Silver: "
        f"{missing_dataframes}. "
        "Ejecuta nuevamente solamente la celda "
        "'SILVER — PREPARACIÓN Y DEDUPLICACIÓN DE LOS LOTES'."
    )


if not spark.catalog.tableExists(SILVER_TABLE):
    raise RuntimeError(
        f"No existe la tabla Silver: {SILVER_TABLE}"
    )


# ------------------------------------------------
# 2. Estado final de Silver
# ------------------------------------------------

df_silver_final_validation = (
    spark.table(
        SILVER_TABLE
    )
)


silver_final_rows = (
    df_silver_final_validation.count()
)


silver_final_distinct_ids = (
    df_silver_final_validation
    .select(
        "transaction_id"
    )
    .distinct()
    .count()
)


silver_final_duplicates = (
    silver_final_rows
    - silver_final_distinct_ids
)


silver_final_version_1 = (
    df_silver_final_validation
    .filter(
        F.col("event_version") == 1
    )
    .count()
)


silver_final_version_2 = (
    df_silver_final_validation
    .filter(
        F.col("event_version") == 2
    )
    .count()
)


silver_final_batch_02_new = (
    df_silver_final_validation
    .filter(
        F.col("source_batch") == "batch_02_new"
    )
    .count()
)


silver_final_batch_02_update = (
    df_silver_final_validation
    .filter(
        F.col("source_batch") == "batch_02_update"
    )
    .count()
)


# ------------------------------------------------
# 3. Estado original de las 2.000 actualizaciones
#
# Se obtiene desde Batch 01, no desde una lectura perezosa
# de Silver antes del MERGE.
# ------------------------------------------------

df_expected_updates = (
    df_silver_batch_02_source
    .filter(
        F.col("source_batch") == "batch_02_update"
    )
)


df_update_ids = (
    df_expected_updates
    .select(
        "transaction_id"
    )
)


df_original_updates = (
    df_silver_batch_01_source
    .join(
        df_update_ids,
        on="transaction_id",
        how="inner",
    )
)


# ------------------------------------------------
# 4. Comparar:
# original Batch 01
# incoming Batch 02
# estado actual Silver
# ------------------------------------------------

df_silver_update_validation_corrected = (
    df_original_updates
    .alias("original")

    .join(
        df_expected_updates.alias("incoming"),
        on=(
            F.col("original.transaction_id")
            == F.col("incoming.transaction_id")
        ),
        how="inner",
    )

    .join(
        df_silver_final_validation.alias("actual"),
        on=(
            F.col("incoming.transaction_id")
            == F.col("actual.transaction_id")
        ),
        how="inner",
    )

    .select(
        F.col(
            "incoming.transaction_id"
        ).alias(
            "transaction_id"
        ),

        F.col(
            "original.event_version"
        ).alias(
            "version_before"
        ),

        F.col(
            "incoming.event_version"
        ).alias(
            "version_expected"
        ),

        F.col(
            "actual.event_version"
        ).alias(
            "version_actual"
        ),

        F.col(
            "original.status"
        ).alias(
            "status_before"
        ),

        F.col(
            "incoming.status"
        ).alias(
            "status_expected"
        ),

        F.col(
            "actual.status"
        ).alias(
            "status_actual"
        ),

        F.col(
            "original.errors"
        ).alias(
            "errors_before"
        ),

        F.col(
            "incoming.errors"
        ).alias(
            "errors_expected"
        ),

        F.col(
            "actual.errors"
        ).alias(
            "errors_actual"
        ),

        F.col(
            "actual.source_batch"
        ).alias(
            "source_batch_actual"
        ),
    )
)


silver_updates_compared = (
    df_silver_update_validation_corrected.count()
)


silver_updates_verified = (
    df_silver_update_validation_corrected
    .filter(
        (F.col("version_before") == 1)
        & (F.col("version_expected") == 2)
        & (F.col("version_actual") == 2)

        & (
            ~F.col("status_before").eqNullSafe(
                F.col("status_expected")
            )
        )

        & (
            F.col("status_actual").eqNullSafe(
                F.col("status_expected")
            )
        )

        & (
            F.col("errors_actual").eqNullSafe(
                F.col("errors_expected")
            )
        )

        & (
            F.col("source_batch_actual")
            == "batch_02_update"
        )
    )
    .count()
)


# ------------------------------------------------
# 5. Validar las 20.000 inserciones nuevas
# ------------------------------------------------

df_expected_new_rows = (
    df_silver_batch_02_source
    .filter(
        F.col("source_batch") == "batch_02_new"
    )
    .alias("expected")
)


df_silver_new_validation = (
    df_expected_new_rows
    .join(
        df_silver_final_validation.alias("actual"),
        on=(
            F.col("expected.transaction_id")
            == F.col("actual.transaction_id")
        ),
        how="inner",
    )
)


silver_new_rows_verified = (
    df_silver_new_validation
    .filter(
        (
            F.col("actual.event_version")
            == F.col("expected.event_version")
        )
        & (
            F.col("actual.status").eqNullSafe(
                F.col("expected.status")
            )
        )
        & (
            F.col("actual.source_batch")
            == "batch_02_new"
        )
    )
    .count()
)


# ------------------------------------------------
# 6. Delta History del segundo MERGE
# ------------------------------------------------

df_silver_merge_02_history_validation = (
    spark.sql(
        f"DESCRIBE HISTORY {SILVER_TABLE}"
    )
    .filter(
        F.col("operation") == "MERGE"
    )
    .orderBy(
        F.col("version").desc()
    )
    .limit(1)
)


silver_merge_02_history_row = (
    df_silver_merge_02_history_validation
    .select(
        "operationMetrics"
    )
    .first()
)


silver_merge_02_metrics = (
    silver_merge_02_history_row[
        "operationMetrics"
    ]
    if silver_merge_02_history_row
    else {}
)


def delta_metric_to_int(
    metric_map,
    metric_name,
) -> int:

    value = (
        metric_map.get(metric_name)
        if metric_map
        else None
    )

    return int(value) if value is not None else 0


silver_history_inserted = delta_metric_to_int(
    silver_merge_02_metrics,
    "numTargetRowsInserted",
)


silver_history_updated = delta_metric_to_int(
    silver_merge_02_metrics,
    "numTargetRowsUpdated",
)


silver_history_source_rows = delta_metric_to_int(
    silver_merge_02_metrics,
    "numSourceRows",
)


# ------------------------------------------------
# 7. Validación completa
# ------------------------------------------------

silver_merge_02_validation_corrected = (
    silver_final_rows == 70_000
    and silver_final_distinct_ids == 70_000
    and silver_final_duplicates == 0

    and silver_final_version_1 == 68_000
    and silver_final_version_2 == 2_000

    and silver_final_batch_02_new == 20_000
    and silver_final_batch_02_update == 2_000

    and silver_updates_compared == 2_000
    and silver_updates_verified == 2_000
    and silver_new_rows_verified == 20_000

    and silver_history_inserted == 20_000
    and silver_history_updated == 2_000
)


if not silver_merge_02_validation_corrected:
    raise RuntimeError(
        "La validación corregida del segundo MERGE falló. "
        f"Filas={silver_final_rows:,}, "
        f"IDs={silver_final_distinct_ids:,}, "
        f"updates verificados={silver_updates_verified:,}, "
        f"nuevos verificados={silver_new_rows_verified:,}, "
        f"history inserts={silver_history_inserted:,}, "
        f"history updates={silver_history_updated:,}."
    )


# ------------------------------------------------
# 8. Resumen estructurado
# ------------------------------------------------

silver_merge_02_validation_rows = [
    (
        "Filas finales Silver",
        int(silver_final_rows),
    ),
    (
        "IDs distintos",
        int(silver_final_distinct_ids),
    ),
    (
        "Duplicados",
        int(silver_final_duplicates),
    ),
    (
        "Filas versión 1",
        int(silver_final_version_1),
    ),
    (
        "Filas versión 2",
        int(silver_final_version_2),
    ),
    (
        "Actualizaciones comparadas",
        int(silver_updates_compared),
    ),
    (
        "Actualizaciones verificadas",
        int(silver_updates_verified),
    ),
    (
        "Registros nuevos verificados",
        int(silver_new_rows_verified),
    ),
    (
        "Insertadas según Delta History",
        int(silver_history_inserted),
    ),
    (
        "Actualizadas según Delta History",
        int(silver_history_updated),
    ),
]


df_silver_merge_02_validation_summary = (
    spark.createDataFrame(
        silver_merge_02_validation_rows,
        schema=T.StructType([
            T.StructField(
                "metric",
                T.StringType(),
                False,
            ),
            T.StructField(
                "value",
                T.LongType(),
                False,
            ),
        ]),
    )
)


# ------------------------------------------------
# 9. Resultados visibles
# ------------------------------------------------

print("=" * 80)
print("SILVER — SEGUNDO MERGE VALIDADO")
print("=" * 80)
print(
    f"Filas finales Silver              : "
    f"{silver_final_rows:,}"
)
print(
    f"IDs distintos                     : "
    f"{silver_final_distinct_ids:,}"
)
print(
    f"Duplicados                        : "
    f"{silver_final_duplicates:,}"
)
print("-" * 80)
print(
    f"Filas con versión 1               : "
    f"{silver_final_version_1:,}"
)
print(
    f"Filas con versión 2               : "
    f"{silver_final_version_2:,}"
)
print("-" * 80)
print(
    f"Actualizaciones verificadas       : "
    f"{silver_updates_verified:,}"
)
print(
    f"Registros nuevos verificados      : "
    f"{silver_new_rows_verified:,}"
)
print("-" * 80)
print(
    f"Insertadas según Delta History    : "
    f"{silver_history_inserted:,}"
)
print(
    f"Actualizadas según Delta History  : "
    f"{silver_history_updated:,}"
)
print(
    f"Filas fuente según Delta History  : "
    f"{silver_history_source_rows:,}"
)
print(
    f"Validación completa               : "
    f"{silver_merge_02_validation_corrected}"
)
print("=" * 80)


print("\nRESUMEN CORREGIDO DEL SEGUNDO MERGE")

display(
    df_silver_merge_02_validation_summary
)


print("\nDELTA HISTORY DEL SEGUNDO MERGE")

display(
    df_silver_merge_02_history_validation
    .select(
        "version",
        "timestamp",
        "operation",
        "operationParameters",
        "operationMetrics",
    )
)


print("\nVALIDACIÓN ANTES, ESPERADO Y ACTUAL")

display(
    df_silver_update_validation_corrected
    .orderBy(
        "transaction_id"
    )
    .limit(20)
)


print("\nDISTRIBUCIÓN FINAL DE SILVER")

display(
    df_silver_final_validation
    .groupBy(
        "source_batch",
        "event_version",
        "status",
    )
    .count()
    .orderBy(
        "source_batch",
        "event_version",
        "status",
    )
)



# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 3 — Gold: agregación streaming con watermark
# MAGIC
# MAGIC La capa Gold genera métricas horarias por categoría para alimentar el dashboard de fraude.
# MAGIC
# MAGIC La fuente se lee desde Bronze mediante Structured Streaming y utiliza:
# MAGIC
# MAGIC * watermark de una hora sobre `event_time`;
# MAGIC * ventanas de una hora;
# MAGIC * agrupación por ventana y categoría;
# MAGIC * cantidad total de transacciones;
# MAGIC * monto total;
# MAGIC * cantidad de transacciones fraudulentas.
# MAGIC
# MAGIC La salida lógica utiliza `outputMode("update")`, porque una ventana puede recibir nuevos eventos mientras permanezca abierta y sus métricas pueden cambiar entre microbatches.
# MAGIC
# MAGIC Como una tabla Delta no admite directamente el modo `update` como sink, cada microbatch se escribe mediante `foreachBatch` y `MERGE INTO`. La clave de Gold está compuesta por:
# MAGIC
# MAGIC * inicio de la ventana;
# MAGIC * final de la ventana;
# MAGIC * categoría.
# MAGIC
# MAGIC En el entorno Serverless disponible, la ejecución controlada utiliza `availableNow` para procesar todos los eventos pendientes y finalizar automáticamente. El checkpoint conserva el progreso de la agregación y el estado del watermark.
# MAGIC

# COMMAND ----------

# MAGIC %skip
# MAGIC
# MAGIC # ================================================================
# MAGIC # GOLD — AGREGACIÓN STREAMING CON WATERMARK
# MAGIC #
# MAGIC # - Lectura streaming desde Bronze
# MAGIC # - Watermark de una hora
# MAGIC # - Ventanas de una hora por categoría
# MAGIC # - outputMode("update")
# MAGIC # - foreachBatch + MERGE hacia Delta
# MAGIC # ================================================================
# MAGIC
# MAGIC from pyspark.sql import functions as F
# MAGIC from pyspark.sql import types as T
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 1. Recursos del proyecto
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC BRONZE_TABLE = (
# MAGIC     "workspace.bronze."
# MAGIC     "transactions_stream_proyecto_daniel_guzman"
# MAGIC )
# MAGIC
# MAGIC GOLD_TABLE = (
# MAGIC     "workspace.gold."
# MAGIC     "fraude_streaming_daniel_guzman"
# MAGIC )
# MAGIC
# MAGIC GOLD_CHECKPOINT = (
# MAGIC     "/Volumes/workspace/default/daniel_guzman/"
# MAGIC     "semana_06/proyecto/pipeline_streaming/"
# MAGIC     "checkpoints/gold"
# MAGIC )
# MAGIC
# MAGIC GOLD_QUERY_NAME = (
# MAGIC     "gold_fraude_streaming_daniel_guzman"
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 2. Validar la fuente Bronze
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC if not spark.catalog.tableExists(BRONZE_TABLE):
# MAGIC     raise RuntimeError(
# MAGIC         f"No existe la tabla Bronze: {BRONZE_TABLE}"
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC df_gold_bronze_validation = (
# MAGIC     spark.table(BRONZE_TABLE)
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_bronze_rows = (
# MAGIC     df_gold_bronze_validation.count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_bronze_distinct_ids = (
# MAGIC     df_gold_bronze_validation
# MAGIC     .select("transaction_id")
# MAGIC     .distinct()
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_null_event_time = (
# MAGIC     df_gold_bronze_validation
# MAGIC     .filter(
# MAGIC         F.col("event_time").isNull()
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_null_category = (
# MAGIC     df_gold_bronze_validation
# MAGIC     .filter(
# MAGIC         F.col("category").isNull()
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_null_amount = (
# MAGIC     df_gold_bronze_validation
# MAGIC     .filter(
# MAGIC         F.col("amount").isNull()
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if not (
# MAGIC     gold_bronze_rows == 72_000
# MAGIC     and gold_bronze_distinct_ids == 70_000
# MAGIC     and gold_null_event_time == 0
# MAGIC     and gold_null_category == 0
# MAGIC     and gold_null_amount == 0
# MAGIC ):
# MAGIC     raise RuntimeError(
# MAGIC         "Bronze no tiene el estado requerido para Gold. "
# MAGIC         f"Eventos={gold_bronze_rows:,}, "
# MAGIC         f"IDs={gold_bronze_distinct_ids:,}, "
# MAGIC         f"event_time nulos={gold_null_event_time:,}, "
# MAGIC         f"category nulos={gold_null_category:,}, "
# MAGIC         f"amount nulos={gold_null_amount:,}."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 3. Proteger una ejecución Gold ya completada
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC if spark.catalog.tableExists(GOLD_TABLE):
# MAGIC
# MAGIC     gold_rows_before_stream = (
# MAGIC         spark.table(GOLD_TABLE).count()
# MAGIC     )
# MAGIC
# MAGIC     if gold_rows_before_stream > 0:
# MAGIC         raise RuntimeError(
# MAGIC             "La tabla Gold ya contiene resultados. "
# MAGIC             "No se repetirá la ejecución streaming. "
# MAGIC             f"Filas existentes={gold_rows_before_stream:,}."
# MAGIC         )
# MAGIC
# MAGIC else:
# MAGIC
# MAGIC     gold_rows_before_stream = 0
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 4. Crear la tabla Gold vacía
# MAGIC #
# MAGIC # La columna `window` representa el inicio de la
# MAGIC # ventana horaria. Se conserva window_end para
# MAGIC # delimitar completamente el intervalo.
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC spark.sql(
# MAGIC     f"""
# MAGIC     CREATE TABLE IF NOT EXISTS {GOLD_TABLE}
# MAGIC     (
# MAGIC         `window` TIMESTAMP,
# MAGIC         window_end TIMESTAMP,
# MAGIC         category INT,
# MAGIC         num_transactions BIGINT,
# MAGIC         total_amount DECIMAL(38, 2),
# MAGIC         num_fraudulent BIGINT,
# MAGIC         last_updated_at TIMESTAMP
# MAGIC     )
# MAGIC     USING DELTA
# MAGIC     """
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 5. Construir la lectura streaming desde Bronze
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_gold_stream_source = (
# MAGIC     spark.readStream
# MAGIC     .table(BRONZE_TABLE)
# MAGIC     .select(
# MAGIC         "event_time",
# MAGIC         "category",
# MAGIC         "amount",
# MAGIC         "is_fraud",
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 6. Watermark y agregación horaria
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_gold_stream_aggregation = (
# MAGIC     df_gold_stream_source
# MAGIC
# MAGIC     .withWatermark(
# MAGIC         "event_time",
# MAGIC         "1 hour",
# MAGIC     )
# MAGIC
# MAGIC     .groupBy(
# MAGIC         F.window(
# MAGIC             F.col("event_time"),
# MAGIC             "1 hour",
# MAGIC         ).alias("_window"),
# MAGIC
# MAGIC         F.col("category"),
# MAGIC     )
# MAGIC
# MAGIC     .agg(
# MAGIC         F.count("*")
# MAGIC         .cast("long")
# MAGIC         .alias("num_transactions"),
# MAGIC
# MAGIC         F.sum(
# MAGIC             F.col("amount")
# MAGIC         )
# MAGIC         .cast(
# MAGIC             T.DecimalType(38, 2)
# MAGIC         )
# MAGIC         .alias("total_amount"),
# MAGIC
# MAGIC         F.sum(
# MAGIC             F.coalesce(
# MAGIC                 F.col("is_fraud"),
# MAGIC                 F.lit(0),
# MAGIC             )
# MAGIC             .cast("long")
# MAGIC         )
# MAGIC         .cast("long")
# MAGIC         .alias("num_fraudulent"),
# MAGIC     )
# MAGIC
# MAGIC     .select(
# MAGIC         F.col("_window.start")
# MAGIC         .alias("window"),
# MAGIC
# MAGIC         F.col("_window.end")
# MAGIC         .alias("window_end"),
# MAGIC
# MAGIC         F.col("category")
# MAGIC         .cast("int")
# MAGIC         .alias("category"),
# MAGIC
# MAGIC         F.col("num_transactions"),
# MAGIC
# MAGIC         F.col("total_amount"),
# MAGIC
# MAGIC         F.col("num_fraudulent"),
# MAGIC
# MAGIC         F.current_timestamp()
# MAGIC         .alias("last_updated_at"),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 7. Función de escritura de cada microbatch
# MAGIC #
# MAGIC # outputMode("update") determina qué ventanas
# MAGIC # modificadas llegan a esta función.
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC def merge_gold_microbatch(
# MAGIC     micro_batch_df,
# MAGIC     batch_id,
# MAGIC ):
# MAGIC
# MAGIC     gold_batch_view = (
# MAGIC         "gold_fraude_microbatch_daniel_guzman"
# MAGIC     )
# MAGIC
# MAGIC     micro_batch_df.createOrReplaceTempView(
# MAGIC         gold_batch_view
# MAGIC     )
# MAGIC
# MAGIC     micro_batch_df.sparkSession.sql(
# MAGIC         f"""
# MAGIC         MERGE INTO {GOLD_TABLE} AS target
# MAGIC
# MAGIC         USING {gold_batch_view} AS source
# MAGIC
# MAGIC         ON  target.`window` = source.`window`
# MAGIC         AND target.window_end = source.window_end
# MAGIC         AND target.category <=> source.category
# MAGIC
# MAGIC         WHEN MATCHED THEN
# MAGIC             UPDATE SET
# MAGIC                 target.num_transactions =
# MAGIC                     source.num_transactions,
# MAGIC
# MAGIC                 target.total_amount =
# MAGIC                     source.total_amount,
# MAGIC
# MAGIC                 target.num_fraudulent =
# MAGIC                     source.num_fraudulent,
# MAGIC
# MAGIC                 target.last_updated_at =
# MAGIC                     source.last_updated_at
# MAGIC
# MAGIC         WHEN NOT MATCHED THEN
# MAGIC             INSERT
# MAGIC             (
# MAGIC                 `window`,
# MAGIC                 window_end,
# MAGIC                 category,
# MAGIC                 num_transactions,
# MAGIC                 total_amount,
# MAGIC                 num_fraudulent,
# MAGIC                 last_updated_at
# MAGIC             )
# MAGIC             VALUES
# MAGIC             (
# MAGIC                 source.`window`,
# MAGIC                 source.window_end,
# MAGIC                 source.category,
# MAGIC                 source.num_transactions,
# MAGIC                 source.total_amount,
# MAGIC                 source.num_fraudulent,
# MAGIC                 source.last_updated_at
# MAGIC             )
# MAGIC         """
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 8. Ejecutar Gold con checkpoint
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC gold_stream_query = (
# MAGIC     df_gold_stream_aggregation
# MAGIC     .writeStream
# MAGIC
# MAGIC     .queryName(
# MAGIC         GOLD_QUERY_NAME
# MAGIC     )
# MAGIC
# MAGIC     .outputMode(
# MAGIC         "update"
# MAGIC     )
# MAGIC
# MAGIC     .option(
# MAGIC         "checkpointLocation",
# MAGIC         GOLD_CHECKPOINT,
# MAGIC     )
# MAGIC
# MAGIC     .foreachBatch(
# MAGIC         merge_gold_microbatch
# MAGIC     )
# MAGIC
# MAGIC     .trigger(
# MAGIC         availableNow=True
# MAGIC     )
# MAGIC
# MAGIC     .start()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_stream_query.awaitTermination()
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 9. Estado final de Gold
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_gold_final = (
# MAGIC     spark.table(GOLD_TABLE)
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_final_rows = (
# MAGIC     df_gold_final.count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_distinct_keys = (
# MAGIC     df_gold_final
# MAGIC     .select(
# MAGIC         "window",
# MAGIC         "window_end",
# MAGIC         "category",
# MAGIC     )
# MAGIC     .distinct()
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_duplicate_keys = (
# MAGIC     gold_final_rows
# MAGIC     - gold_distinct_keys
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_total_transactions = (
# MAGIC     df_gold_final
# MAGIC     .agg(
# MAGIC         F.sum(
# MAGIC             "num_transactions"
# MAGIC         ).alias(
# MAGIC             "total_transactions"
# MAGIC         )
# MAGIC     )
# MAGIC     .first()[
# MAGIC         "total_transactions"
# MAGIC     ]
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_total_fraudulent = (
# MAGIC     df_gold_final
# MAGIC     .agg(
# MAGIC         F.sum(
# MAGIC             "num_fraudulent"
# MAGIC         ).alias(
# MAGIC             "total_fraudulent"
# MAGIC         )
# MAGIC     )
# MAGIC     .first()[
# MAGIC         "total_fraudulent"
# MAGIC     ]
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_distinct_categories = (
# MAGIC     df_gold_final
# MAGIC     .select("category")
# MAGIC     .distinct()
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_distinct_windows = (
# MAGIC     df_gold_final
# MAGIC     .select(
# MAGIC         "window",
# MAGIC         "window_end",
# MAGIC     )
# MAGIC     .distinct()
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_null_keys = (
# MAGIC     df_gold_final
# MAGIC     .filter(
# MAGIC         F.col("window").isNull()
# MAGIC         | F.col("window_end").isNull()
# MAGIC         | F.col("category").isNull()
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 10. Construir referencia batch para validar Gold
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_gold_batch_reference = (
# MAGIC     spark.table(BRONZE_TABLE)
# MAGIC
# MAGIC     .groupBy(
# MAGIC         F.window(
# MAGIC             F.col("event_time"),
# MAGIC             "1 hour",
# MAGIC         ).alias("_window"),
# MAGIC
# MAGIC         F.col("category"),
# MAGIC     )
# MAGIC
# MAGIC     .agg(
# MAGIC         F.count("*")
# MAGIC         .cast("long")
# MAGIC         .alias("expected_num_transactions"),
# MAGIC
# MAGIC         F.sum(
# MAGIC             F.col("amount")
# MAGIC         )
# MAGIC         .cast(
# MAGIC             T.DecimalType(38, 2)
# MAGIC         )
# MAGIC         .alias("expected_total_amount"),
# MAGIC
# MAGIC         F.sum(
# MAGIC             F.coalesce(
# MAGIC                 F.col("is_fraud"),
# MAGIC                 F.lit(0),
# MAGIC             )
# MAGIC             .cast("long")
# MAGIC         )
# MAGIC         .cast("long")
# MAGIC         .alias("expected_num_fraudulent"),
# MAGIC     )
# MAGIC
# MAGIC     .select(
# MAGIC         F.col("_window.start")
# MAGIC         .alias("window"),
# MAGIC
# MAGIC         F.col("_window.end")
# MAGIC         .alias("window_end"),
# MAGIC
# MAGIC         F.col("category"),
# MAGIC
# MAGIC         "expected_num_transactions",
# MAGIC         "expected_total_amount",
# MAGIC         "expected_num_fraudulent",
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 11. Comparar referencia batch contra Gold
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_gold_comparison = (
# MAGIC     df_gold_batch_reference
# MAGIC     .alias("expected")
# MAGIC
# MAGIC     .join(
# MAGIC         df_gold_final.alias("actual"),
# MAGIC
# MAGIC         on=(
# MAGIC             F.col("expected.window")
# MAGIC             .eqNullSafe(
# MAGIC                 F.col("actual.window")
# MAGIC             )
# MAGIC
# MAGIC             & F.col("expected.window_end")
# MAGIC             .eqNullSafe(
# MAGIC                 F.col("actual.window_end")
# MAGIC             )
# MAGIC
# MAGIC             & F.col("expected.category")
# MAGIC             .eqNullSafe(
# MAGIC                 F.col("actual.category")
# MAGIC             )
# MAGIC         ),
# MAGIC
# MAGIC         how="full",
# MAGIC     )
# MAGIC
# MAGIC     .select(
# MAGIC         F.coalesce(
# MAGIC             F.col("expected.window"),
# MAGIC             F.col("actual.window"),
# MAGIC         ).alias("window"),
# MAGIC
# MAGIC         F.coalesce(
# MAGIC             F.col("expected.window_end"),
# MAGIC             F.col("actual.window_end"),
# MAGIC         ).alias("window_end"),
# MAGIC
# MAGIC         F.coalesce(
# MAGIC             F.col("expected.category"),
# MAGIC             F.col("actual.category"),
# MAGIC         ).alias("category"),
# MAGIC
# MAGIC         F.col(
# MAGIC             "expected.expected_num_transactions"
# MAGIC         ).alias(
# MAGIC             "expected_num_transactions"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "actual.num_transactions"
# MAGIC         ).alias(
# MAGIC             "actual_num_transactions"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "expected.expected_total_amount"
# MAGIC         ).alias(
# MAGIC             "expected_total_amount"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "actual.total_amount"
# MAGIC         ).alias(
# MAGIC             "actual_total_amount"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "expected.expected_num_fraudulent"
# MAGIC         ).alias(
# MAGIC             "expected_num_fraudulent"
# MAGIC         ),
# MAGIC
# MAGIC         F.col(
# MAGIC             "actual.num_fraudulent"
# MAGIC         ).alias(
# MAGIC             "actual_num_fraudulent"
# MAGIC         ),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_mismatched_rows = (
# MAGIC     df_gold_comparison
# MAGIC     .filter(
# MAGIC         ~F.col(
# MAGIC             "expected_num_transactions"
# MAGIC         ).eqNullSafe(
# MAGIC             F.col(
# MAGIC                 "actual_num_transactions"
# MAGIC             )
# MAGIC         )
# MAGIC
# MAGIC         | ~F.col(
# MAGIC             "expected_total_amount"
# MAGIC         ).eqNullSafe(
# MAGIC             F.col(
# MAGIC                 "actual_total_amount"
# MAGIC             )
# MAGIC         )
# MAGIC
# MAGIC         | ~F.col(
# MAGIC             "expected_num_fraudulent"
# MAGIC         ).eqNullSafe(
# MAGIC             F.col(
# MAGIC                 "actual_num_fraudulent"
# MAGIC             )
# MAGIC         )
# MAGIC     )
# MAGIC     .count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 12. Progreso reportado por Structured Streaming
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC gold_recent_progress = (
# MAGIC     gold_stream_query.recentProgress
# MAGIC     if gold_stream_query.recentProgress
# MAGIC     else []
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_progress_input_rows = sum(
# MAGIC     int(
# MAGIC         progress_item.get(
# MAGIC             "numInputRows",
# MAGIC             0,
# MAGIC         )
# MAGIC         or 0
# MAGIC     )
# MAGIC     for progress_item in gold_recent_progress
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_progress_batches = len(
# MAGIC     gold_recent_progress
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 13. Historial de operaciones MERGE en Gold
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_gold_merge_history = (
# MAGIC     spark.sql(
# MAGIC         f"DESCRIBE HISTORY {GOLD_TABLE}"
# MAGIC     )
# MAGIC     .filter(
# MAGIC         F.col("operation") == "MERGE"
# MAGIC     )
# MAGIC     .orderBy(
# MAGIC         F.col("version").desc()
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_merge_operations = (
# MAGIC     df_gold_merge_history.count()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 14. Inventario del checkpoint Gold
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC gold_checkpoint_files = (
# MAGIC     dbutils.fs.ls(
# MAGIC         GOLD_CHECKPOINT
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC df_gold_checkpoint_inventory = (
# MAGIC     spark.createDataFrame(
# MAGIC         [
# MAGIC             (
# MAGIC                 file_info.name,
# MAGIC                 file_info.path,
# MAGIC                 int(file_info.size),
# MAGIC                 bool(file_info.isDir()),
# MAGIC             )
# MAGIC             for file_info in gold_checkpoint_files
# MAGIC         ],
# MAGIC         schema=T.StructType([
# MAGIC             T.StructField(
# MAGIC                 "name",
# MAGIC                 T.StringType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC             T.StructField(
# MAGIC                 "path",
# MAGIC                 T.StringType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC             T.StructField(
# MAGIC                 "size_bytes",
# MAGIC                 T.LongType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC             T.StructField(
# MAGIC                 "is_directory",
# MAGIC                 T.BooleanType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC         ]),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 15. Validación completa
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC gold_stream_validation = (
# MAGIC     gold_final_rows > 0
# MAGIC     and gold_distinct_keys == gold_final_rows
# MAGIC     and gold_duplicate_keys == 0
# MAGIC     and gold_total_transactions == 72_000
# MAGIC     and gold_null_keys == 0
# MAGIC     and gold_mismatched_rows == 0
# MAGIC     and gold_merge_operations >= 1
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if not gold_stream_validation:
# MAGIC     raise RuntimeError(
# MAGIC         "Gold no produjo el estado esperado. "
# MAGIC         f"Filas={gold_final_rows:,}, "
# MAGIC         f"transacciones={gold_total_transactions:,}, "
# MAGIC         f"duplicados={gold_duplicate_keys:,}, "
# MAGIC         f"diferencias={gold_mismatched_rows:,}, "
# MAGIC         f"MERGE={gold_merge_operations:,}."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 16. Resumen estructurado
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC gold_summary_rows = [
# MAGIC     (
# MAGIC         "Filas agregadas en Gold",
# MAGIC         int(gold_final_rows),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Ventanas distintas",
# MAGIC         int(gold_distinct_windows),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Categorías distintas",
# MAGIC         int(gold_distinct_categories),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Transacciones agregadas",
# MAGIC         int(gold_total_transactions),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Transacciones fraudulentas",
# MAGIC         int(gold_total_fraudulent or 0),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Claves duplicadas",
# MAGIC         int(gold_duplicate_keys),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Claves nulas",
# MAGIC         int(gold_null_keys),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Diferencias contra batch",
# MAGIC         int(gold_mismatched_rows),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Operaciones MERGE",
# MAGIC         int(gold_merge_operations),
# MAGIC     ),
# MAGIC ]
# MAGIC
# MAGIC
# MAGIC df_gold_summary = (
# MAGIC     spark.createDataFrame(
# MAGIC         gold_summary_rows,
# MAGIC         schema=T.StructType([
# MAGIC             T.StructField(
# MAGIC                 "metric",
# MAGIC                 T.StringType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC             T.StructField(
# MAGIC                 "value",
# MAGIC                 T.LongType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC         ]),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 17. Resultados visibles
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC print("=" * 80)
# MAGIC print("GOLD — AGREGACIÓN STREAMING FINALIZADA")
# MAGIC print("=" * 80)
# MAGIC print(
# MAGIC     f"Tabla Gold                    : "
# MAGIC     f"{GOLD_TABLE}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Query ID                      : "
# MAGIC     f"{gold_stream_query.id}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Query activa                  : "
# MAGIC     f"{gold_stream_query.isActive}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Output mode                   : update"
# MAGIC )
# MAGIC print(
# MAGIC     f"Watermark                     : 1 hour"
# MAGIC )
# MAGIC print(
# MAGIC     f"Trigger ejecutado             : availableNow"
# MAGIC )
# MAGIC print("-" * 80)
# MAGIC print(
# MAGIC     f"Filas agregadas en Gold       : "
# MAGIC     f"{gold_final_rows:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Ventanas distintas            : "
# MAGIC     f"{gold_distinct_windows:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Categorías distintas          : "
# MAGIC     f"{gold_distinct_categories:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Transacciones agregadas       : "
# MAGIC     f"{gold_total_transactions:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Transacciones fraudulentas    : "
# MAGIC     f"{(gold_total_fraudulent or 0):,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Claves duplicadas             : "
# MAGIC     f"{gold_duplicate_keys:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Diferencias contra batch      : "
# MAGIC     f"{gold_mismatched_rows:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Operaciones MERGE             : "
# MAGIC     f"{gold_merge_operations:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Validación completa           : "
# MAGIC     f"{gold_stream_validation}"
# MAGIC )
# MAGIC print("=" * 80)
# MAGIC
# MAGIC
# MAGIC print("\nRESUMEN DE GOLD")
# MAGIC
# MAGIC display(
# MAGIC     df_gold_summary
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nMUESTRA DE GOLD")
# MAGIC
# MAGIC display(
# MAGIC     df_gold_final
# MAGIC     .orderBy(
# MAGIC         F.col("window").desc(),
# MAGIC         F.col("category"),
# MAGIC     )
# MAGIC     .limit(30)
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nDELTA HISTORY DE GOLD")
# MAGIC
# MAGIC display(
# MAGIC     df_gold_merge_history
# MAGIC     .select(
# MAGIC         "version",
# MAGIC         "timestamp",
# MAGIC         "operation",
# MAGIC         "operationParameters",
# MAGIC         "operationMetrics",
# MAGIC     )
# MAGIC     .limit(10)
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nINVENTARIO DEL CHECKPOINT GOLD")
# MAGIC
# MAGIC display(
# MAGIC     df_gold_checkpoint_inventory
# MAGIC     .orderBy("name")
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nCOMPARACIÓN CONTRA LA REFERENCIA BATCH")
# MAGIC
# MAGIC display(
# MAGIC     df_gold_comparison
# MAGIC     .orderBy(
# MAGIC         F.col("window").desc(),
# MAGIC         F.col("category"),
# MAGIC     )
# MAGIC     .limit(30)
# MAGIC )
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte 4 — Optimización de Gold con ZORDER
# MAGIC
# MAGIC Se evaluará el patrón de consulta más frecuente del dashboard antes y después de optimizar la tabla Gold.
# MAGIC
# MAGIC La consulta aplica filtros sobre:
# MAGIC
# MAGIC * un intervalo de tiempo basado en `window`;
# MAGIC * un conjunto de categorías frecuentes.
# MAGIC
# MAGIC Estas columnas coinciden con el patrón de acceso esperado del dashboard, por lo que la optimización solicitada será:
# MAGIC
# MAGIC ```sql
# MAGIC OPTIMIZE workspace.gold.fraude_streaming_daniel_guzman
# MAGIC ZORDER BY (`window`, category)
# MAGIC ```
# MAGIC
# MAGIC La evaluación registrará:
# MAGIC
# MAGIC * número de archivos físicos;
# MAGIC * tamaño físico de la tabla;
# MAGIC * duración de la consulta;
# MAGIC * filas devueltas;
# MAGIC * plan y perfil de ejecución;
# MAGIC * métricas del `OPTIMIZE`.
# MAGIC
# MAGIC Para reducir el efecto de decisiones manuales, el intervalo y las categorías del benchmark se seleccionan de manera determinística a partir de los datos disponibles.
# MAGIC

# COMMAND ----------

# MAGIC %skip
# MAGIC
# MAGIC # ================================================================
# MAGIC # GOLD — BENCHMARK ANTES DEL OPTIMIZE
# MAGIC #
# MAGIC # Selecciona automáticamente:
# MAGIC # - últimos 30 días disponibles
# MAGIC # - cinco categorías frecuentes en ese periodo
# MAGIC #
# MAGIC # No modifica la tabla Gold.
# MAGIC # ================================================================
# MAGIC
# MAGIC from datetime import timedelta
# MAGIC from time import perf_counter
# MAGIC
# MAGIC from pyspark.sql import functions as F
# MAGIC from pyspark.sql import types as T
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 1. Recurso Gold
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC GOLD_TABLE = (
# MAGIC     "workspace.gold."
# MAGIC     "fraude_streaming_daniel_guzman"
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if not spark.catalog.tableExists(GOLD_TABLE):
# MAGIC     raise RuntimeError(
# MAGIC         f"No existe la tabla Gold: {GOLD_TABLE}"
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 2. Estado físico antes del OPTIMIZE
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_gold_detail_before_optimize = (
# MAGIC     spark.sql(
# MAGIC         f"DESCRIBE DETAIL {GOLD_TABLE}"
# MAGIC     )
# MAGIC     .select(
# MAGIC         "format",
# MAGIC         "numFiles",
# MAGIC         "sizeInBytes",
# MAGIC         "location",
# MAGIC         "partitionColumns",
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_detail_before_row = (
# MAGIC     df_gold_detail_before_optimize.first()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC GOLD_FILES_BEFORE_OPTIMIZE = int(
# MAGIC     gold_detail_before_row["numFiles"]
# MAGIC )
# MAGIC
# MAGIC
# MAGIC GOLD_BYTES_BEFORE_OPTIMIZE = int(
# MAGIC     gold_detail_before_row["sizeInBytes"]
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 3. Determinar el intervalo del dashboard
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC gold_max_window = (
# MAGIC     spark.table(GOLD_TABLE)
# MAGIC     .agg(
# MAGIC         F.max("window").alias("maximum_window")
# MAGIC     )
# MAGIC     .first()["maximum_window"]
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_min_window = (
# MAGIC     spark.table(GOLD_TABLE)
# MAGIC     .agg(
# MAGIC         F.min("window").alias("minimum_window")
# MAGIC     )
# MAGIC     .first()["minimum_window"]
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if gold_max_window is None:
# MAGIC     raise RuntimeError(
# MAGIC         "La tabla Gold no contiene ventanas."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC DASHBOARD_END_DATETIME = (
# MAGIC     gold_max_window
# MAGIC     + timedelta(hours=1)
# MAGIC )
# MAGIC
# MAGIC
# MAGIC DASHBOARD_START_DATETIME = max(
# MAGIC     gold_min_window,
# MAGIC     DASHBOARD_END_DATETIME
# MAGIC     - timedelta(days=30),
# MAGIC )
# MAGIC
# MAGIC
# MAGIC DASHBOARD_START = (
# MAGIC     DASHBOARD_START_DATETIME
# MAGIC     .strftime("%Y-%m-%d %H:%M:%S")
# MAGIC )
# MAGIC
# MAGIC
# MAGIC DASHBOARD_END = (
# MAGIC     DASHBOARD_END_DATETIME
# MAGIC     .strftime("%Y-%m-%d %H:%M:%S")
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 4. Seleccionar cinco categorías frecuentes
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC dashboard_category_rows = (
# MAGIC     spark.table(GOLD_TABLE)
# MAGIC
# MAGIC     .filter(
# MAGIC         (F.col("window") >= F.lit(DASHBOARD_START_DATETIME))
# MAGIC         & (F.col("window") < F.lit(DASHBOARD_END_DATETIME))
# MAGIC     )
# MAGIC
# MAGIC     .groupBy(
# MAGIC         "category"
# MAGIC     )
# MAGIC
# MAGIC     .agg(
# MAGIC         F.sum(
# MAGIC             "num_transactions"
# MAGIC         ).alias(
# MAGIC             "transaction_count"
# MAGIC         )
# MAGIC     )
# MAGIC
# MAGIC     .orderBy(
# MAGIC         F.col("transaction_count").desc(),
# MAGIC         F.col("category"),
# MAGIC     )
# MAGIC
# MAGIC     .limit(5)
# MAGIC
# MAGIC     .collect()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC DASHBOARD_CATEGORIES = [
# MAGIC     int(row["category"])
# MAGIC     for row in dashboard_category_rows
# MAGIC ]
# MAGIC
# MAGIC
# MAGIC if not DASHBOARD_CATEGORIES:
# MAGIC     raise RuntimeError(
# MAGIC         "No se encontraron categorías para el benchmark."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC DASHBOARD_CATEGORY_SQL = ", ".join(
# MAGIC     str(category)
# MAGIC     for category in DASHBOARD_CATEGORIES
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 5. Consulta representativa del dashboard
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC DASHBOARD_QUERY = f"""
# MAGIC SELECT
# MAGIC     `window`,
# MAGIC     window_end,
# MAGIC     category,
# MAGIC     num_transactions,
# MAGIC     total_amount,
# MAGIC     num_fraudulent
# MAGIC FROM {GOLD_TABLE}
# MAGIC WHERE `window` >= TIMESTAMP('{DASHBOARD_START}')
# MAGIC   AND `window` <  TIMESTAMP('{DASHBOARD_END}')
# MAGIC   AND category IN ({DASHBOARD_CATEGORY_SQL})
# MAGIC ORDER BY
# MAGIC     `window` DESC,
# MAGIC     category
# MAGIC """
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 6. Ejecutar y medir la consulta antes
# MAGIC #
# MAGIC # collect() materializa el resultado y permite medir
# MAGIC # la ejecución completa.
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC dashboard_before_start = perf_counter()
# MAGIC
# MAGIC
# MAGIC df_dashboard_before_optimize = (
# MAGIC     spark.sql(
# MAGIC         DASHBOARD_QUERY
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC dashboard_before_rows_local = (
# MAGIC     df_dashboard_before_optimize.collect()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC DASHBOARD_SECONDS_BEFORE_OPTIMIZE = (
# MAGIC     perf_counter()
# MAGIC     - dashboard_before_start
# MAGIC )
# MAGIC
# MAGIC
# MAGIC DASHBOARD_ROWS_BEFORE_OPTIMIZE = len(
# MAGIC     dashboard_before_rows_local
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if DASHBOARD_ROWS_BEFORE_OPTIMIZE == 0:
# MAGIC     raise RuntimeError(
# MAGIC         "La consulta del dashboard no devolvió resultados."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 7. Crear una muestra sin volver a consultar Gold
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC dashboard_preview_schema = (
# MAGIC     df_dashboard_before_optimize.schema
# MAGIC )
# MAGIC
# MAGIC
# MAGIC df_dashboard_before_preview = (
# MAGIC     spark.createDataFrame(
# MAGIC         dashboard_before_rows_local[:30],
# MAGIC         schema=dashboard_preview_schema,
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 8. Resumen estructurado
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC gold_before_summary_rows = [
# MAGIC     (
# MAGIC         "Archivos físicos",
# MAGIC         str(GOLD_FILES_BEFORE_OPTIMIZE),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Tamaño físico en bytes",
# MAGIC         str(GOLD_BYTES_BEFORE_OPTIMIZE),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Inicio del intervalo",
# MAGIC         DASHBOARD_START,
# MAGIC     ),
# MAGIC     (
# MAGIC         "Final del intervalo",
# MAGIC         DASHBOARD_END,
# MAGIC     ),
# MAGIC     (
# MAGIC         "Categorías filtradas",
# MAGIC         ", ".join(
# MAGIC             str(category)
# MAGIC             for category in DASHBOARD_CATEGORIES
# MAGIC         ),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Filas devueltas",
# MAGIC         str(DASHBOARD_ROWS_BEFORE_OPTIMIZE),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Duración medida en segundos",
# MAGIC         f"{DASHBOARD_SECONDS_BEFORE_OPTIMIZE:.6f}",
# MAGIC     ),
# MAGIC ]
# MAGIC
# MAGIC
# MAGIC df_gold_before_optimize_summary = (
# MAGIC     spark.createDataFrame(
# MAGIC         gold_before_summary_rows,
# MAGIC         schema=T.StructType([
# MAGIC             T.StructField(
# MAGIC                 "metric",
# MAGIC                 T.StringType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC             T.StructField(
# MAGIC                 "value",
# MAGIC                 T.StringType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC         ]),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 9. Resultados visibles
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC print("=" * 80)
# MAGIC print("GOLD — BENCHMARK ANTES DEL OPTIMIZE")
# MAGIC print("=" * 80)
# MAGIC print(
# MAGIC     f"Tabla Gold                 : "
# MAGIC     f"{GOLD_TABLE}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Archivos físicos           : "
# MAGIC     f"{GOLD_FILES_BEFORE_OPTIMIZE:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Tamaño físico              : "
# MAGIC     f"{GOLD_BYTES_BEFORE_OPTIMIZE:,} bytes"
# MAGIC )
# MAGIC print("-" * 80)
# MAGIC print(
# MAGIC     f"Inicio del intervalo       : "
# MAGIC     f"{DASHBOARD_START}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Final del intervalo        : "
# MAGIC     f"{DASHBOARD_END}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Categorías                 : "
# MAGIC     f"{DASHBOARD_CATEGORIES}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Filas devueltas            : "
# MAGIC     f"{DASHBOARD_ROWS_BEFORE_OPTIMIZE:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Duración antes             : "
# MAGIC     f"{DASHBOARD_SECONDS_BEFORE_OPTIMIZE:.6f} s"
# MAGIC )
# MAGIC print("=" * 80)
# MAGIC
# MAGIC print("\nQUERY DEL DASHBOARD")
# MAGIC
# MAGIC print(
# MAGIC     DASHBOARD_QUERY
# MAGIC )
# MAGIC
# MAGIC print("\nRESUMEN ANTES DEL OPTIMIZE")
# MAGIC
# MAGIC display(
# MAGIC     df_gold_before_optimize_summary
# MAGIC )
# MAGIC
# MAGIC print("\nDETALLE FÍSICO ANTES DEL OPTIMIZE")
# MAGIC
# MAGIC display(
# MAGIC     df_gold_detail_before_optimize
# MAGIC )
# MAGIC
# MAGIC print("\nMUESTRA DE LA CONSULTA DEL DASHBOARD")
# MAGIC
# MAGIC display(
# MAGIC     df_dashboard_before_preview
# MAGIC )
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %skip
# MAGIC # ================================================================
# MAGIC # GOLD — RECUPERACIÓN Y VALIDACIÓN POSTERIOR AL OPTIMIZE
# MAGIC #
# MAGIC # Esta celda NO ejecuta OPTIMIZE.
# MAGIC # Recupera la versión anterior y posterior desde Delta History.
# MAGIC # ================================================================
# MAGIC
# MAGIC from datetime import datetime
# MAGIC from time import perf_counter
# MAGIC
# MAGIC from pyspark.sql import functions as F
# MAGIC from pyspark.sql import types as T
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 1. Configuración y evidencia original
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC GOLD_TABLE = (
# MAGIC     "workspace.gold."
# MAGIC     "fraude_streaming_daniel_guzman"
# MAGIC )
# MAGIC
# MAGIC ORIGINAL_FILES_BEFORE = 73
# MAGIC ORIGINAL_BYTES_BEFORE = 784_395
# MAGIC ORIGINAL_ROWS_BEFORE = 782
# MAGIC ORIGINAL_SECONDS_BEFORE = 1.167780
# MAGIC
# MAGIC DASHBOARD_START = "2016-07-10 08:00:00"
# MAGIC DASHBOARD_END = "2016-08-09 08:00:00"
# MAGIC
# MAGIC DASHBOARD_CATEGORIES = [
# MAGIC     5411,
# MAGIC     5541,
# MAGIC     5499,
# MAGIC     5812,
# MAGIC     5912,
# MAGIC ]
# MAGIC
# MAGIC dashboard_start_datetime = datetime.strptime(
# MAGIC     DASHBOARD_START,
# MAGIC     "%Y-%m-%d %H:%M:%S",
# MAGIC )
# MAGIC
# MAGIC dashboard_end_datetime = datetime.strptime(
# MAGIC     DASHBOARD_END,
# MAGIC     "%Y-%m-%d %H:%M:%S",
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if not spark.catalog.tableExists(GOLD_TABLE):
# MAGIC     raise RuntimeError(
# MAGIC         f"No existe la tabla Gold: {GOLD_TABLE}"
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 2. Recuperar la operación OPTIMIZE
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_gold_complete_history = (
# MAGIC     spark.sql(
# MAGIC         f"DESCRIBE HISTORY {GOLD_TABLE}"
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC df_latest_gold_optimize = (
# MAGIC     df_gold_complete_history
# MAGIC     .filter(
# MAGIC         F.col("operation") == "OPTIMIZE"
# MAGIC     )
# MAGIC     .orderBy(
# MAGIC         F.col("version").desc()
# MAGIC     )
# MAGIC     .limit(1)
# MAGIC )
# MAGIC
# MAGIC
# MAGIC latest_optimize_row = (
# MAGIC     df_latest_gold_optimize.first()
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if latest_optimize_row is None:
# MAGIC     raise RuntimeError(
# MAGIC         "No se encontró una operación OPTIMIZE "
# MAGIC         "en Delta History."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC OPTIMIZE_VERSION = int(
# MAGIC     latest_optimize_row["version"]
# MAGIC )
# MAGIC
# MAGIC PRE_OPTIMIZE_VERSION = (
# MAGIC     OPTIMIZE_VERSION - 1
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 3. Leer versiones anterior y posterior
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_gold_pre_optimize_version = (
# MAGIC     spark.read
# MAGIC     .format("delta")
# MAGIC     .option(
# MAGIC         "versionAsOf",
# MAGIC         PRE_OPTIMIZE_VERSION,
# MAGIC     )
# MAGIC     .table(
# MAGIC         GOLD_TABLE
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC df_gold_post_optimize_version = (
# MAGIC     spark.read
# MAGIC     .format("delta")
# MAGIC     .option(
# MAGIC         "versionAsOf",
# MAGIC         OPTIMIZE_VERSION,
# MAGIC     )
# MAGIC     .table(
# MAGIC         GOLD_TABLE
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 4. Función de consulta del dashboard
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC def build_dashboard_query(
# MAGIC     source_df,
# MAGIC ):
# MAGIC     return (
# MAGIC         source_df
# MAGIC
# MAGIC         .filter(
# MAGIC             (
# MAGIC                 F.col("window")
# MAGIC                 >= F.lit(
# MAGIC                     dashboard_start_datetime
# MAGIC                 )
# MAGIC             )
# MAGIC             & (
# MAGIC                 F.col("window")
# MAGIC                 < F.lit(
# MAGIC                     dashboard_end_datetime
# MAGIC                 )
# MAGIC             )
# MAGIC         )
# MAGIC
# MAGIC         .filter(
# MAGIC             F.col("category").isin(
# MAGIC                 DASHBOARD_CATEGORIES
# MAGIC             )
# MAGIC         )
# MAGIC
# MAGIC         .select(
# MAGIC             "window",
# MAGIC             "window_end",
# MAGIC             "category",
# MAGIC             "num_transactions",
# MAGIC             "total_amount",
# MAGIC             "num_fraudulent",
# MAGIC         )
# MAGIC
# MAGIC         .orderBy(
# MAGIC             F.col("window").desc(),
# MAGIC             F.col("category"),
# MAGIC         )
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 5. Medir la versión anterior
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC #spark.catalog.clearCache()
# MAGIC
# MAGIC pre_measurement_start = perf_counter()
# MAGIC
# MAGIC df_dashboard_pre_version = (
# MAGIC     build_dashboard_query(
# MAGIC         df_gold_pre_optimize_version
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC dashboard_pre_rows = (
# MAGIC     df_dashboard_pre_version.collect()
# MAGIC )
# MAGIC
# MAGIC PRE_VERSION_SECONDS = (
# MAGIC     perf_counter()
# MAGIC     - pre_measurement_start
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 6. Medir la versión optimizada
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC #spark.catalog.clearCache()
# MAGIC
# MAGIC post_measurement_start = perf_counter()
# MAGIC
# MAGIC df_dashboard_post_version = (
# MAGIC     build_dashboard_query(
# MAGIC         df_gold_post_optimize_version
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC dashboard_post_rows = (
# MAGIC     df_dashboard_post_version.collect()
# MAGIC )
# MAGIC
# MAGIC POST_OPTIMIZE_SECONDS = (
# MAGIC     perf_counter()
# MAGIC     - post_measurement_start
# MAGIC )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 7. Comparar los resultados
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC PRE_VERSION_ROWS = len(
# MAGIC     dashboard_pre_rows
# MAGIC )
# MAGIC
# MAGIC POST_OPTIMIZE_ROWS = len(
# MAGIC     dashboard_post_rows
# MAGIC )
# MAGIC
# MAGIC RESULTS_IDENTICAL = (
# MAGIC     dashboard_pre_rows
# MAGIC     == dashboard_post_rows
# MAGIC )
# MAGIC
# MAGIC ORIGINAL_IMPROVEMENT_PERCENTAGE = (
# MAGIC     (
# MAGIC         ORIGINAL_SECONDS_BEFORE
# MAGIC         - POST_OPTIMIZE_SECONDS
# MAGIC     )
# MAGIC     / ORIGINAL_SECONDS_BEFORE
# MAGIC ) * 100
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 8. Estado físico posterior
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC df_gold_detail_after_optimize = (
# MAGIC     spark.sql(
# MAGIC         f"DESCRIBE DETAIL {GOLD_TABLE}"
# MAGIC     )
# MAGIC     .select(
# MAGIC         "format",
# MAGIC         "numFiles",
# MAGIC         "sizeInBytes",
# MAGIC         "location",
# MAGIC         "partitionColumns",
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC gold_detail_after_row = (
# MAGIC     df_gold_detail_after_optimize.first()
# MAGIC )
# MAGIC
# MAGIC FILES_AFTER_OPTIMIZE = int(
# MAGIC     gold_detail_after_row["numFiles"]
# MAGIC )
# MAGIC
# MAGIC BYTES_AFTER_OPTIMIZE = int(
# MAGIC     gold_detail_after_row["sizeInBytes"]
# MAGIC )
# MAGIC
# MAGIC FILES_REDUCED = (
# MAGIC     ORIGINAL_FILES_BEFORE
# MAGIC     - FILES_AFTER_OPTIMIZE
# MAGIC )
# MAGIC
# MAGIC FILE_REDUCTION_PERCENTAGE = (
# MAGIC     FILES_REDUCED
# MAGIC     / ORIGINAL_FILES_BEFORE
# MAGIC ) * 100
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 9. Validación
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC post_optimize_validation = (
# MAGIC     PRE_VERSION_ROWS == ORIGINAL_ROWS_BEFORE
# MAGIC     and POST_OPTIMIZE_ROWS == ORIGINAL_ROWS_BEFORE
# MAGIC     and RESULTS_IDENTICAL
# MAGIC     and FILES_AFTER_OPTIMIZE
# MAGIC         <= ORIGINAL_FILES_BEFORE
# MAGIC )
# MAGIC
# MAGIC
# MAGIC if not post_optimize_validation:
# MAGIC     raise RuntimeError(
# MAGIC         "La validación posterior al OPTIMIZE falló. "
# MAGIC         f"Filas anteriores={PRE_VERSION_ROWS:,}, "
# MAGIC         f"filas posteriores={POST_OPTIMIZE_ROWS:,}, "
# MAGIC         f"resultados iguales={RESULTS_IDENTICAL}, "
# MAGIC         f"archivos posteriores="
# MAGIC         f"{FILES_AFTER_OPTIMIZE:,}."
# MAGIC     )
# MAGIC
# MAGIC
# MAGIC # ------------------------------------------------
# MAGIC # 10. Resumen
# MAGIC # ------------------------------------------------
# MAGIC
# MAGIC comparison_rows = [
# MAGIC     (
# MAGIC         "Archivos físicos",
# MAGIC         str(ORIGINAL_FILES_BEFORE),
# MAGIC         str(FILES_AFTER_OPTIMIZE),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Tamaño físico en bytes",
# MAGIC         str(ORIGINAL_BYTES_BEFORE),
# MAGIC         str(BYTES_AFTER_OPTIMIZE),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Filas devueltas",
# MAGIC         str(ORIGINAL_ROWS_BEFORE),
# MAGIC         str(POST_OPTIMIZE_ROWS),
# MAGIC     ),
# MAGIC     (
# MAGIC         "Duración de la query",
# MAGIC         f"{ORIGINAL_SECONDS_BEFORE:.6f}",
# MAGIC         f"{POST_OPTIMIZE_SECONDS:.6f}",
# MAGIC     ),
# MAGIC ]
# MAGIC
# MAGIC
# MAGIC df_post_optimize_comparison = (
# MAGIC     spark.createDataFrame(
# MAGIC         comparison_rows,
# MAGIC         schema=T.StructType([
# MAGIC             T.StructField(
# MAGIC                 "metric",
# MAGIC                 T.StringType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC             T.StructField(
# MAGIC                 "before_optimize",
# MAGIC                 T.StringType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC             T.StructField(
# MAGIC                 "after_optimize",
# MAGIC                 T.StringType(),
# MAGIC                 False,
# MAGIC             ),
# MAGIC         ]),
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("=" * 80)
# MAGIC print("GOLD — OPTIMIZE RECUPERADO Y VALIDADO")
# MAGIC print("=" * 80)
# MAGIC print(
# MAGIC     f"Versión anterior al OPTIMIZE : "
# MAGIC     f"{PRE_OPTIMIZE_VERSION}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Versión del OPTIMIZE         : "
# MAGIC     f"{OPTIMIZE_VERSION}"
# MAGIC )
# MAGIC print("-" * 80)
# MAGIC print(
# MAGIC     f"Archivos antes               : "
# MAGIC     f"{ORIGINAL_FILES_BEFORE:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Archivos después             : "
# MAGIC     f"{FILES_AFTER_OPTIMIZE:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Archivos reducidos           : "
# MAGIC     f"{FILES_REDUCED:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Reducción de archivos        : "
# MAGIC     f"{FILE_REDUCTION_PERCENTAGE:.2f} %"
# MAGIC )
# MAGIC print("-" * 80)
# MAGIC print(
# MAGIC     f"Filas antes                  : "
# MAGIC     f"{PRE_VERSION_ROWS:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Filas después                : "
# MAGIC     f"{POST_OPTIMIZE_ROWS:,}"
# MAGIC )
# MAGIC print(
# MAGIC     f"Resultados idénticos         : "
# MAGIC     f"{RESULTS_IDENTICAL}"
# MAGIC )
# MAGIC print("-" * 80)
# MAGIC print(
# MAGIC     f"Duración original antes      : "
# MAGIC     f"{ORIGINAL_SECONDS_BEFORE:.6f} s"
# MAGIC )
# MAGIC print(
# MAGIC     f"Duración después             : "
# MAGIC     f"{POST_OPTIMIZE_SECONDS:.6f} s"
# MAGIC )
# MAGIC print(
# MAGIC     f"Variación porcentual         : "
# MAGIC     f"{ORIGINAL_IMPROVEMENT_PERCENTAGE:.2f} %"
# MAGIC )
# MAGIC print(
# MAGIC     f"Validación completa          : "
# MAGIC     f"{post_optimize_validation}"
# MAGIC )
# MAGIC print("=" * 80)
# MAGIC
# MAGIC
# MAGIC print("\nCOMPARACIÓN ANTES Y DESPUÉS")
# MAGIC
# MAGIC display(
# MAGIC     df_post_optimize_comparison
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nRESULTADO EN DELTA HISTORY")
# MAGIC
# MAGIC display(
# MAGIC     df_latest_gold_optimize
# MAGIC     .select(
# MAGIC         "version",
# MAGIC         "timestamp",
# MAGIC         "operation",
# MAGIC         "operationParameters",
# MAGIC         "operationMetrics",
# MAGIC     )
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nDETALLE FÍSICO DESPUÉS DEL OPTIMIZE")
# MAGIC
# MAGIC display(
# MAGIC     df_gold_detail_after_optimize
# MAGIC )
# MAGIC
# MAGIC
# MAGIC print("\nMUESTRA POSTERIOR AL OPTIMIZE")
# MAGIC
# MAGIC display(
# MAGIC     spark.createDataFrame(
# MAGIC         dashboard_post_rows[:30],
# MAGIC         schema=df_dashboard_post_version.schema,
# MAGIC     )
# MAGIC )

# COMMAND ----------

# MAGIC %skip
# MAGIC %sql
# MAGIC OPTIMIZE workspace.gold.fraude_streaming_daniel_guzman
# MAGIC ZORDER BY (`window`, category);

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.gold.fraude_streaming_daniel_guzman;

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE DETAIL workspace.gold.fraude_streaming_daniel_guzman;

# COMMAND ----------

from time import perf_counter

DASHBOARD_QUERY_AFTER_ZORDER = """
SELECT
    `window`,
    window_end,
    category,
    num_transactions,
    total_amount,
    num_fraudulent
FROM workspace.gold.fraude_streaming_daniel_guzman
WHERE `window` >= TIMESTAMP('2016-07-10 08:00:00')
  AND `window` <  TIMESTAMP('2016-08-09 08:00:00')
  AND category IN (5411, 5541, 5499, 5812, 5912)
ORDER BY
    `window` DESC,
    category
"""

start_time = perf_counter()

dashboard_after_zorder_rows = (
    spark.sql(DASHBOARD_QUERY_AFTER_ZORDER)
    .collect()
)

seconds_after_zorder = (
    perf_counter() - start_time
)

rows_after_zorder = len(
    dashboard_after_zorder_rows
)

seconds_before_zorder = 1.167780

improvement_percentage = (
    (
        seconds_before_zorder
        - seconds_after_zorder
    )
    / seconds_before_zorder
) * 100

print("=" * 70)
print("BENCHMARK DESPUÉS DEL ZORDER")
print("=" * 70)
print(f"Filas devueltas       : {rows_after_zorder:,}")
print(f"Duración antes        : {seconds_before_zorder:.6f} s")
print(f"Duración después      : {seconds_after_zorder:.6f} s")
print(f"Variación porcentual  : {improvement_percentage:.2f} %")
print(f"Resultados válidos    : {rows_after_zorder == 782}")
print("=" * 70)

# COMMAND ----------

# ================================================================
# BENCHMARK REPETIDO — ANTES Y DESPUÉS DEL ZORDER
#
# Versión 3: antes del ZORDER explícito
# Versión 4: después del ZORDER explícito
#
# No modifica la tabla.
# ================================================================

from time import perf_counter
from statistics import median

from pyspark.sql import functions as F


GOLD_TABLE = (
    "workspace.gold."
    "fraude_streaming_daniel_guzman"
)

PRE_ZORDER_VERSION = 3
POST_ZORDER_VERSION = 4

BENCHMARK_RUNS = 5

DASHBOARD_CATEGORIES = [
    5411,
    5541,
    5499,
    5812,
    5912,
]

DASHBOARD_START = "2016-07-10 08:00:00"
DASHBOARD_END = "2016-08-09 08:00:00"


def dashboard_query_for_version(version_number):

    source_df = (
        spark.read
        .format("delta")
        .option(
            "versionAsOf",
            version_number,
        )
        .table(
            GOLD_TABLE
        )
    )

    return (
        source_df
        .filter(
            (F.col("window") >= F.to_timestamp(F.lit(DASHBOARD_START)))
            & (F.col("window") < F.to_timestamp(F.lit(DASHBOARD_END)))
        )
        .filter(
            F.col("category").isin(
                DASHBOARD_CATEGORIES
            )
        )
        .select(
            "window",
            "window_end",
            "category",
            "num_transactions",
            "total_amount",
            "num_fraudulent",
        )
        .orderBy(
            F.col("window").desc(),
            F.col("category"),
        )
    )


def execute_benchmark(version_number):

    start_time = perf_counter()

    result_rows = (
        dashboard_query_for_version(
            version_number
        )
        .collect()
    )

    elapsed_seconds = (
        perf_counter()
        - start_time
    )

    return result_rows, elapsed_seconds


pre_times = []
post_times = []

pre_reference_rows = None
post_reference_rows = None


for run_number in range(1, BENCHMARK_RUNS + 1):

    # Alternar el orden reduce el sesgo por carga temporal.
    if run_number % 2 == 1:

        pre_rows, pre_seconds = execute_benchmark(
            PRE_ZORDER_VERSION
        )

        post_rows, post_seconds = execute_benchmark(
            POST_ZORDER_VERSION
        )

    else:

        post_rows, post_seconds = execute_benchmark(
            POST_ZORDER_VERSION
        )

        pre_rows, pre_seconds = execute_benchmark(
            PRE_ZORDER_VERSION
        )

    pre_times.append(pre_seconds)
    post_times.append(post_seconds)

    pre_reference_rows = pre_rows
    post_reference_rows = post_rows

    print(
        f"Ejecución {run_number}: "
        f"antes={pre_seconds:.6f} s | "
        f"después={post_seconds:.6f} s"
    )


PRE_MEDIAN_SECONDS = median(pre_times)
POST_MEDIAN_SECONDS = median(post_times)

MEDIAN_VARIATION_PERCENTAGE = (
    (
        PRE_MEDIAN_SECONDS
        - POST_MEDIAN_SECONDS
    )
    / PRE_MEDIAN_SECONDS
) * 100

RESULTS_IDENTICAL = (
    pre_reference_rows
    == post_reference_rows
)

ROWS_RETURNED = len(
    post_reference_rows
)


print("=" * 75)
print("BENCHMARK REPETIDO DEL ZORDER")
print("=" * 75)
print(f"Ejecuciones por versión  : {BENCHMARK_RUNS}")
print(f"Filas devueltas          : {ROWS_RETURNED:,}")
print(f"Mediana antes            : {PRE_MEDIAN_SECONDS:.6f} s")
print(f"Mediana después          : {POST_MEDIAN_SECONDS:.6f} s")
print(f"Variación porcentual     : {MEDIAN_VARIATION_PERCENTAGE:.2f} %")
print(f"Resultados idénticos     : {RESULTS_IDENTICAL}")
print(f"Validación completa      : {ROWS_RETURNED == 782 and RESULTS_IDENTICAL}")
print("=" * 75)