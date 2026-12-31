# Databricks notebook source
# MAGIC %md
# MAGIC # Consolidated Data Quality Report
# MAGIC
# MAGIC ## Project
# MAGIC Azure Insurance Intelligence & MLOps Platform
# MAGIC
# MAGIC ## Purpose
# MAGIC Consolidate individual data quality validation results
# MAGIC into a standardized, traceable and auditable report.
# MAGIC
# MAGIC ## Objectives
# MAGIC - Standardize validation results.
# MAGIC - Generate execution metadata.
# MAGIC - Track source Delta table versions.
# MAGIC - Calculate data quality metrics.
# MAGIC - Support automated quality gate decisions.
# MAGIC - Enable historical data quality monitoring.
# MAGIC
# MAGIC ## Input
# MAGIC insurance_intelligence.bronze.insurance_raw
# MAGIC
# MAGIC ## Planned Output
# MAGIC insurance_intelligence.monitoring.data_quality_report
# MAGIC
# MAGIC ## Validation Categories
# MAGIC - Structural validation
# MAGIC - Completeness
# MAGIC - Uniqueness
# MAGIC - Data type validation
# MAGIC - Domain validation
# MAGIC - Range validation
# MAGIC - Business rules
# MAGIC - Longitudinal consistency
# MAGIC
# MAGIC ## Testing Strategy
# MAGIC - Schema validation
# MAGIC - Metadata validation
# MAGIC - Report transformation testing
# MAGIC - Metric calculation testing
# MAGIC - Integration testing
# MAGIC - Edge case testing

# COMMAND ----------

# Cell 2: Consolidated quality report configuration

CATALOG = "insurance_intelligence"

SOURCE_SCHEMA = "bronze"

MONITORING_SCHEMA = "monitoring"

SOURCE_TABLE = (
    f"{CATALOG}.{SOURCE_SCHEMA}.insurance_raw"
)

QUALITY_REPORT_TABLE = (
    f"{CATALOG}.{MONITORING_SCHEMA}.data_quality_report"
)

EXPECTED_ROWS = 122935

VALID_REPORT_STATUSES = [
    "PASSED",
    "FAILED",
    "NOT_APPLICABLE",
    "DISABLED"
]

VALIDATION_CATEGORIES = [
    "STRUCTURAL",
    "COMPLETENESS",
    "UNIQUENESS",
    "DATA_TYPE",
    "DOMAIN",
    "RANGE",
    "BUSINESS",
    "LONGITUDINAL"
]

print("Configuration initialized successfully.")
print(f"Source table: {SOURCE_TABLE}")
print(f"Report table: {QUALITY_REPORT_TABLE}")
print(f"Validation categories: {len(VALIDATION_CATEGORIES)}")

# COMMAND ----------

# Cell 3: TC-RPT-001 - Configuration validation

# Verify source table exists
assert spark.catalog.tableExists(SOURCE_TABLE), (
    f"Source table does not exist: {SOURCE_TABLE}"
)

# Verify source and destination are different
assert SOURCE_TABLE != QUALITY_REPORT_TABLE

# Verify expected source size is positive
assert EXPECTED_ROWS > 0

# Verify validation categories
EXPECTED_VALIDATION_CATEGORIES = {
    "STRUCTURAL",
    "COMPLETENESS",
    "UNIQUENESS",
    "DATA_TYPE",
    "DOMAIN",
    "RANGE",
    "BUSINESS",
    "LONGITUDINAL"
}

# Verify category names and coverage
assert set(VALIDATION_CATEGORIES) == (
    EXPECTED_VALIDATION_CATEGORIES
), "Unexpected or missing validation categories"

# Verify no duplicate categories
assert len(VALIDATION_CATEGORIES) == len(
    set(VALIDATION_CATEGORIES)
), "Duplicate validation categories detected"

# Verify permitted report statuses
assert set(VALID_REPORT_STATUSES) == {
    "PASSED",
    "FAILED",
    "NOT_APPLICABLE",
    "DISABLED"
}

print("TC-RPT-001: Report Configuration Test PASSED!")

# COMMAND ----------

# Cell 4: Standardized quality report schema

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    DoubleType,
    TimestampType
)

QUALITY_REPORT_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("execution_timestamp", TimestampType(), False),
    StructField("source_table", StringType(), False),
    StructField("source_version", LongType(), False),
    StructField("validation_category", StringType(), False),
    StructField("rule_id", StringType(), False),
    StructField("column_name", StringType(), True),
    StructField("description", StringType(), False),
    StructField("severity", StringType(), False),
    StructField("total_records", LongType(), False),
    StructField("eligible_records", LongType(), False),
    StructField("excluded_records", LongType(), False),
    StructField("valid_count", LongType(), False),
    StructField("invalid_count", LongType(), False),
    StructField("unevaluable_count", LongType(), False),
    StructField("violation_rate_pct", DoubleType(), True),
    StructField("status", StringType(), False)
])

print("Quality report schema defined successfully.")
print(f"Number of fields: {len(QUALITY_REPORT_SCHEMA.fields)}")

print(QUALITY_REPORT_SCHEMA.simpleString())

# COMMAND ----------

# Cell 5: TC-RPT-002 - Quality report schema test

EXPECTED_REPORT_FIELDS = [
    ("run_id", StringType(), False),
    ("execution_timestamp", TimestampType(), False),
    ("source_table", StringType(), False),
    ("source_version", LongType(), False),
    ("validation_category", StringType(), False),
    ("rule_id", StringType(), False),
    ("column_name", StringType(), True),
    ("description", StringType(), False),
    ("severity", StringType(), False),
    ("total_records", LongType(), False),
    ("eligible_records", LongType(), False),
    ("excluded_records", LongType(), False),
    ("valid_count", LongType(), False),
    ("invalid_count", LongType(), False),
    ("unevaluable_count", LongType(), False),
    ("violation_rate_pct", DoubleType(), True),
    ("status", StringType(), False)
]

actual_fields = [
    (field.name, field.dataType, field.nullable)
    for field in QUALITY_REPORT_SCHEMA.fields
]

# Test 1: Verify names, ordering, types and nullability
assert actual_fields == EXPECTED_REPORT_FIELDS, (
    "Quality report schema does not match "
    "the expected specification"
)

# Test 2: Verify unique field names
field_names = QUALITY_REPORT_SCHEMA.fieldNames()

assert len(field_names) == len(set(field_names)), (
    "Duplicate field names detected"
)

# Test 3: Verify nullable fields
nullable_fields = {
    field.name
    for field in QUALITY_REPORT_SCHEMA.fields
    if field.nullable
}

assert nullable_fields == {
    "column_name",
    "violation_rate_pct"
}, "Unexpected nullable fields"

print("Field names: PASSED")
print("Field ordering: PASSED")
print("Data types: PASSED")
print("Nullability: PASSED")
print("Field uniqueness: PASSED")

print("TC-RPT-002: Quality Report Schema Test PASSED!")

# COMMAND ----------

# Cell 6: Execution metadata and source version tracking

from uuid import uuid4
from datetime import datetime, timezone

# Generate a unique execution identifier
RUN_ID = str(uuid4())

# Record execution start time in UTC
EXECUTION_TIMESTAMP = datetime.now(timezone.utc)

# Retrieve the latest Delta table version
source_history = spark.sql(
    f"DESCRIBE HISTORY {SOURCE_TABLE} LIMIT 1"
).first()

SOURCE_VERSION = int(source_history["version"])

# Read the exact Delta table version
df_source = (
    spark.read
    .option("versionAsOf", SOURCE_VERSION)
    .table(SOURCE_TABLE)
)

# Count observations in the selected snapshot
TOTAL_RECORDS = df_source.count()

# Store execution metadata
EXECUTION_METADATA = {
    "run_id": RUN_ID,
    "execution_timestamp": EXECUTION_TIMESTAMP,
    "source_table": SOURCE_TABLE,
    "source_version": SOURCE_VERSION,
    "total_records": TOTAL_RECORDS
}

for key, value in EXECUTION_METADATA.items():
    print(f"{key}: {value}")

# COMMAND ----------

# Cell 7: TC-RPT-003 - Execution metadata validation

from uuid import UUID

EXPECTED_METADATA_KEYS = {
    "run_id",
    "execution_timestamp",
    "source_table",
    "source_version",
    "total_records"
}

# Test 1: Metadata structure
assert set(EXECUTION_METADATA) == EXPECTED_METADATA_KEYS

# Test 2: Valid UUID format
assert UUID(RUN_ID).version == 4

# Test 3: Timestamp validity
assert isinstance(EXECUTION_TIMESTAMP, datetime)

assert EXECUTION_TIMESTAMP.utcoffset() == (
    timezone.utc.utcoffset(EXECUTION_TIMESTAMP)
)

assert EXECUTION_TIMESTAMP <= datetime.now(timezone.utc)

# Test 4: Source table consistency
assert EXECUTION_METADATA["source_table"] == SOURCE_TABLE

# Test 5: Valid Delta version
assert isinstance(SOURCE_VERSION, int)
assert SOURCE_VERSION >= 0

# Test 6: Source snapshot size
assert TOTAL_RECORDS == EXPECTED_ROWS, (
    f"Expected {EXPECTED_ROWS} records, "
    f"but found {TOTAL_RECORDS}"
)

# Test 7: Metadata consistency
assert EXECUTION_METADATA["run_id"] == RUN_ID

assert (
    EXECUTION_METADATA["execution_timestamp"]
    == EXECUTION_TIMESTAMP
)

assert (
    EXECUTION_METADATA["source_version"]
    == SOURCE_VERSION
)

assert (
    EXECUTION_METADATA["total_records"]
    == TOTAL_RECORDS
)

print("Metadata structure: PASSED")
print("Run identifier: PASSED")
print("Execution timestamp: PASSED")
print("Source table: PASSED")
print("Delta version: PASSED")
print("Source snapshot size: PASSED")
print("Metadata consistency: PASSED")

print("TC-RPT-003: Execution Metadata Test PASSED!")

# COMMAND ----------

# MAGIC %run ./00_validation_library

# COMMAND ----------

# Cell 9: TC-RPT-004 - Validation library integration

import inspect

EXPECTED_FUNCTION_SIGNATURES = {
    "calculate_completeness": 1,
    "validate_unique_key": 2,
    "validate_data_types": 2,
    "validate_data_validity": 4,
    "validate_business_rules": 2,
    "validate_longitudinal_rules": 2
}

for function_name, expected_parameters in (
    EXPECTED_FUNCTION_SIGNATURES.items()
):
    function = globals().get(function_name)

    assert callable(function), (
        f"Function unavailable: {function_name}"
    )

    assert len(inspect.signature(function).parameters) == (
        expected_parameters
    )

    print(f"{function_name}: PASSED")

print("\nTC-RPT-004: Validation Library Integration Test PASSED!")

# COMMAND ----------

# MAGIC %run ./00_validation_config

# COMMAND ----------

# Cell 11: TC-RPT-005 - Configuration integration test

REQUIRED_CONFIGURATIONS = [
    "VALIDATION_CONFIG_VERSION",
    "PRIMARY_KEY_COLUMNS",
    "VALID_YEARS",
    "VALID_RETENTION_VALUES",
    "METADATA_COLUMNS",
    "EXPECTED_SCHEMA",
    "DOMAIN_RULES",
    "RANGE_RULES",
    "BUSINESS_RULES",
    "ACTIVE_BUSINESS_RULES",
    "DISABLED_BUSINESS_RULES",
    "LONGITUDINAL_RULES"
]

for config_name in REQUIRED_CONFIGURATIONS:

    assert config_name in globals(), (
        f"Missing configuration: {config_name}"
    )

    print(f"{config_name}: PASSED")

print("\nTC-RPT-005: Configuration Integration Test PASSED!")

# COMMAND ----------

# Cell 12: Prepare source data for validation

business_columns = [
    column
    for column in df_source.columns
    if column not in METADATA_COLUMNS
]

df_business = df_source.select(*business_columns)

df_metadata = df_source.select(*METADATA_COLUMNS)

print(f"Source version: {SOURCE_VERSION}")
print(f"Total records: {TOTAL_RECORDS}")
print(f"Total source columns: {len(df_source.columns)}")
print(f"Business columns: {len(df_business.columns)}")
print(f"Metadata columns: {len(df_metadata.columns)}")

# COMMAND ----------

# Cell 13: TC-RPT-006 - Source preparation test

assert set(df_business.columns) == set(EXPECTED_SCHEMA)
print("Business schema coverage: PASSED")

assert set(df_metadata.columns) == set(METADATA_COLUMNS)
print("Metadata column coverage: PASSED")

assert not (
    set(df_business.columns) & set(df_metadata.columns)
)
print("Column separation: PASSED")

assert (
    set(df_business.columns) | set(df_metadata.columns)
) == set(df_source.columns)
print("Complete source coverage: PASSED")

assert df_business.count() == TOTAL_RECORDS
assert df_metadata.count() == TOTAL_RECORDS
print("Row preservation: PASSED")

print("\nTC-RPT-006: Source Preparation Test PASSED!")

# COMMAND ----------

# Cell 14: Execute completeness validation

completeness_results = calculate_completeness(df_business)

df_completeness = spark.createDataFrame(
    completeness_results,
    schema="""
        column_name STRING,
        total_rows LONG,
        missing_count LONG,
        completeness_pct DOUBLE
    """
)

display(
    df_completeness.orderBy("completeness_pct")
)

# COMMAND ----------

# Cell 15: TC-RPT-007 - Completeness integration test

import math

# Test 1: Number of evaluated columns
assert len(completeness_results) == len(EXPECTED_SCHEMA)

print("Column count: PASSED")


# Test 2: Column coverage
evaluated_columns = [
    result["column_name"]
    for result in completeness_results
]

assert set(evaluated_columns) == set(EXPECTED_SCHEMA)
assert len(evaluated_columns) == len(set(evaluated_columns))

print("Column coverage: PASSED")


# Test 3: Record count consistency
assert all(
    result["total_rows"] == TOTAL_RECORDS
    for result in completeness_results
)

print("Record count consistency: PASSED")


# Test 4: Missing count validity
assert all(
    0 <= result["missing_count"] <= TOTAL_RECORDS
    for result in completeness_results
)

print("Missing count validity: PASSED")


# Test 5: Completeness percentage validity
assert all(
    0 <= result["completeness_pct"] <= 100
    for result in completeness_results
)

print("Completeness percentage validity: PASSED")


# Test 6: Calculation consistency
for result in completeness_results:

    expected_pct = (
        (TOTAL_RECORDS - result["missing_count"])
        / TOTAL_RECORDS
    ) * 100

    assert math.isclose(
        result["completeness_pct"],
        expected_pct,
        rel_tol=0,
        abs_tol=0.01
    )

print("Calculation consistency: PASSED")


print("\nTC-RPT-007: Completeness Integration Test PASSED!")