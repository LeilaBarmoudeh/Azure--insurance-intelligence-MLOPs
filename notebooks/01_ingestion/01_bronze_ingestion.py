# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC # Bronze Data Ingestion
# MAGIC
# MAGIC ## Project
# MAGIC Insurance Customer Intelligence & MLOps Platform
# MAGIC
# MAGIC ## Objective
# MAGIC Ingest original insurance source data into the Bronze
# MAGIC layer of the Medallion Architecture.
# MAGIC
# MAGIC ## Input
# MAGIC data_ex.csv
# MAGIC
# MAGIC ## Output
# MAGIC insurance_intelligence.bronze.insurance_raw
# MAGIC
# MAGIC ## Author
# MAGIC Leila Barmoudeh
# MAGIC
# MAGIC ## Processing Steps
# MAGIC 1. Read source data
# MAGIC 2. Inspect source schema
# MAGIC 3. Validate source structure
# MAGIC 4. Add ingestion metadata
# MAGIC 5. Create Bronze Delta table
# MAGIC 6. Verify ingestion results

# COMMAND ----------

# Source configuration
CATALOG = "insurance_intelligence"
SCHEMA = "bronze"
VOLUME = "raw_insurance_data"
FILE_NAME = "data_ex.csv"

# Source file path
SOURCE_PATH = (
    f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/{FILE_NAME}"
)

# Target table configuration
TARGET_TABLE = f"{CATALOG}.{SCHEMA}.insurance_raw"

# Expected source structure
EXPECTED_ROWS = 122935
EXPECTED_COLUMNS = 22

# COMMAND ----------

# Read original source data using PySpark

df_raw = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("delimiter", ";")
    .option("inferSchema", "false")
    .option("mode", "FAILFAST")
    .load(SOURCE_PATH)
)

# COMMAND ----------

# Inspect source schema

df_raw.printSchema()

print("Number of columns:", len(df_raw.columns))
print("Column names:", df_raw.columns)

# COMMAND ----------

# Initial source data profiling

actual_rows = df_raw.count()
actual_columns = len(df_raw.columns)

print("Number of rows:", actual_rows)
print("Number of columns:", actual_columns)

# COMMAND ----------

# Validate source data structure

assert actual_rows == EXPECTED_ROWS, (
    f"Unexpected row count: {actual_rows}"
)

assert actual_columns == EXPECTED_COLUMNS, (
    f"Unexpected column count: {actual_columns}"
)

required_columns = ["PolID", "year", "Retention"]

missing_columns = [
    column for column in required_columns
    if column not in df_raw.columns
]

assert not missing_columns, (
    f"Missing required columns: {missing_columns}"
)

print("Source structure validation: PASSED")

# COMMAND ----------

# Add ingestion metadata

from pyspark.sql.functions import lit, current_timestamp

df_bronze = (
    df_raw
    .withColumn("_source_file", lit(FILE_NAME))
    .withColumn("_source_path", lit(SOURCE_PATH))
    .withColumn("_ingestion_timestamp", current_timestamp())
)

# COMMAND ----------

# Verify ingestion metadata

df_bronze.printSchema()

assert len(df_bronze.columns) == EXPECTED_COLUMNS + 3

df_bronze.select(
    "_source_file",
    "_source_path",
    "_ingestion_timestamp"
).show(3, truncate=False)

print("Metadata validation: PASSED")

# COMMAND ----------

# Create Bronze Delta Table safely

if spark.catalog.tableExists(TARGET_TABLE):
    print(f"Table already exists: {TARGET_TABLE}")
    print("No data has been overwritten.")

else:
    (
        df_bronze.write
        .format("delta")
        .mode("append")
        .saveAsTable(TARGET_TABLE)
    )

    print(f"Bronze table created: {TARGET_TABLE}")

# COMMAND ----------

# Read the persisted Bronze Delta Table

df_bronze_saved = spark.table(TARGET_TABLE)

saved_rows = df_bronze_saved.count()
saved_columns = len(df_bronze_saved.columns)

print("Saved rows:", saved_rows)
print("Saved columns:", saved_columns)

assert saved_rows == EXPECTED_ROWS
assert saved_columns == EXPECTED_COLUMNS + 3

print("Bronze table validation: PASSED")

# COMMAND ----------

# Inspect Delta Table properties

spark.sql(
    f"DESCRIBE DETAIL {TARGET_TABLE}"
).show(truncate=False, vertical=True)

# COMMAND ----------

# Inspect Delta Table transaction history

spark.sql(
    f"DESCRIBE HISTORY {TARGET_TABLE}"
).select(
    "version",
    "timestamp",
    "operation",
    "operationParameters",
    "operationMetrics"
).show(truncate=False, vertical=True)

# COMMAND ----------

#cell 13
# Capture table state before re-execution

rows_before = spark.table(TARGET_TABLE).count()

version_before = (
    spark.sql(f"DESCRIBE HISTORY {TARGET_TABLE}")
    .select("version")
    .first()["version"]
)

print("Rows before:", rows_before)
print("Version before:", version_before)

# COMMAND ----------

#cell 14
# Verify idempotency after re-execution

rows_after = spark.table(TARGET_TABLE).count()

version_after = (
    spark.sql(f"DESCRIBE HISTORY {TARGET_TABLE}")
    .select("version")
    .first()["version"]
)

assert rows_before == rows_after, (
    "Idempotency failed: Row count changed."
)

assert version_before == version_after, (
    "Idempotency failed: Table version changed."
)

print("Rows before:", rows_before)
print("Rows after:", rows_after)

print("Version before:", version_before)
print("Version after:", version_after)

print("Idempotency test: PASSED")

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

