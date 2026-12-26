# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC # Bronze Data Quality Framework
# MAGIC
# MAGIC ## Project
# MAGIC Insurance Customer Intelligence & MLOps Platform
# MAGIC
# MAGIC ## Objective
# MAGIC Assess and validate the quality of insurance data
# MAGIC before transformation into the Silver layer.
# MAGIC
# MAGIC ## Input
# MAGIC insurance_intelligence.bronze.insurance_raw
# MAGIC
# MAGIC ## Planned Outputs
# MAGIC - Data Quality Report
# MAGIC - Data Quality Issues
# MAGIC - Data Quality Gate Decision
# MAGIC - Quality Monitoring Results
# MAGIC
# MAGIC ## Quality Dimensions
# MAGIC - Completeness
# MAGIC - Uniqueness
# MAGIC - Validity
# MAGIC - Consistency
# MAGIC - Accuracy
# MAGIC - Timeliness
# MAGIC
# MAGIC ## Author
# MAGIC Leila Barmoudeh

# COMMAND ----------

# Data quality configuration

CATALOG = "insurance_intelligence"

SOURCE_SCHEMA = "bronze"
MONITORING_SCHEMA = "monitoring"

SOURCE_TABLE = f"{CATALOG}.{SOURCE_SCHEMA}.insurance_raw"

QUALITY_REPORT_TABLE = (
    f"{CATALOG}.{MONITORING_SCHEMA}.data_quality_report"
)

EXPECTED_ROWS = 122935

PRIMARY_KEY_COLUMNS = ["PolID", "year"]

VALID_YEARS = [1, 2, 3, 4, 5]

VALID_RETENTION_VALUES = [0, 1]

# COMMAND ----------

#cell3
# Load Bronze Delta Table

df_bronze = spark.table(SOURCE_TABLE)

print("Source table:", SOURCE_TABLE)
print("Number of rows:", df_bronze.count())
print("Number of columns:", len(df_bronze.columns))

# COMMAND ----------

# cell 4
# Separate source columns and technical metadata

METADATA_COLUMNS = [
    "_source_file",
    "_source_path",
    "_ingestion_timestamp"
]

business_columns = [
    column for column in df_bronze.columns
    if column not in METADATA_COLUMNS
]

df_business = df_bronze.select(*business_columns)

print("Source columns:", len(business_columns))
print("Metadata columns:", len(METADATA_COLUMNS))
print("Total columns:", len(df_bronze.columns))

# COMMAND ----------

#cell 5
# Import PySpark functions

from pyspark.sql import functions as F


# Reusable completeness profiling function

def calculate_completeness(df):

    expressions = [
        F.count("*").alias("_total_rows")
    ]

    for column in df.columns:

        missing_condition = (
            F.col(column).isNull() |
            (F.trim(F.col(column).cast("string")) == "")
        )

        expressions.append(
            F.count(
                F.when(missing_condition, 1)
            ).alias(column)
        )

    summary = df.agg(*expressions).first()

    total_rows = summary["_total_rows"]

    results = []

    for column in df.columns:

        missing_count = summary[column]

        completeness_pct = (
            100 * (total_rows - missing_count) / total_rows
            if total_rows > 0 else None
        )

        results.append({
            "column_name": column,
            "total_rows": total_rows,
            "missing_count": missing_count,
            "completeness_pct": completeness_pct
        })

    return results

# COMMAND ----------

#cell 6
# Execute completeness profiling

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
    df_completeness.orderBy(
        F.col("completeness_pct").asc()
    )
)

# COMMAND ----------

#cell7
# Exclude the potential source row index

comparison_columns = [
    column for column in business_columns
    if column != "_c0"
]

df_comparison = df_business.select(*comparison_columns)

total_rows = df_comparison.count()

unique_rows = df_comparison.distinct().count()

exact_duplicate_count = total_rows - unique_rows

print("Total rows:", total_rows)
print("Unique rows:", unique_rows)
print("Exact duplicate rows:", exact_duplicate_count)

# COMMAND ----------

#Cell 8
# Reusable composite key validation

def validate_unique_key(df, key_columns):

    missing_condition = F.lit(False)

    for column in key_columns:

        missing_condition = (
            missing_condition |
            F.col(column).isNull() |
            (F.trim(F.col(column).cast("string")) == "")
        )

    missing_key_rows = df.filter(
        missing_condition
    ).count()

    valid_key_df = df.filter(~missing_condition)

    duplicate_keys = (
        valid_key_df
        .groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
    )

    summary = duplicate_keys.agg(
        F.count("*").alias("duplicate_key_groups"),
        F.coalesce(
            F.sum(F.col("count") - 1),
            F.lit(0)
        ).alias("excess_duplicate_rows")
    ).first()

    return {
        "key_columns": key_columns,
        "missing_key_rows": missing_key_rows,
        "duplicate_key_groups": summary["duplicate_key_groups"],
        "excess_duplicate_rows": summary["excess_duplicate_rows"],
        "is_valid": (
            missing_key_rows == 0
            and summary["duplicate_key_groups"] == 0
        )
    }

# COMMAND ----------

#cell 9
# Execute composite key validation

key_validation_results = validate_unique_key(
    df_business,
    PRIMARY_KEY_COLUMNS
)

for key, value in key_validation_results.items():
    print(f"{key}: {value}")

# COMMAND ----------

# Automated uniqueness validation

assert exact_duplicate_count == 0, (
    "Exact duplicate rows detected."
)

assert key_validation_results["missing_key_rows"] == 0, (
    "Missing key values detected."
)

assert key_validation_results["is_valid"], (
    "Composite key validation failed."
)

print("Uniqueness validation: PASSED")

# COMMAND ----------

#cell 11
# Define expected source data types

EXPECTED_SCHEMA = {
    "_c0": "string",
    "PolID": "string",
    "year": "int",
    "gender": "int",
    "Age_client": "int",
    "Client_Seniority": "int",
    "age_of_car_M": "int",
    "Car_power_M": "double",
    "Car_2ndDriver_M": "int",
    "num_policiesC": "int",
    "metro_code": "int",
    "Policy_PaymentMethodA": "int",
    "Policy_PaymentMethodH": "int",
    "Insuredcapital_content_re": "decimal(20, 6)",
    "Insuredcapital_continent_re": "decimal(20, 6)",
    "appartment": "int",
    "Retention": "int",
    "NClaims1": "int",
    "NClaims2": "int",
    "Claims1": "decimal(20, 6)",
    "Claims2": "decimal(20, 6)",
    "Types": "int"
}

print("Defined columns:", len(EXPECTED_SCHEMA))


# COMMAND ----------

#Cell 12
#  Validate data contract coverage

actual_columns = set(df_business.columns)
expected_columns = set(EXPECTED_SCHEMA.keys())

missing_columns = expected_columns - actual_columns
unexpected_columns = actual_columns - expected_columns

print("Missing columns:", missing_columns)
print("Unexpected columns:", unexpected_columns)

assert not missing_columns, (
    f"Missing columns: {missing_columns}"
)

assert not unexpected_columns, (
    f"Unexpected columns: {unexpected_columns}"
)

print("Schema coverage validation: PASSED")

# COMMAND ----------

# Cell 13
# Reusable data type validation function

def validate_data_types(df, expected_schema):

    expressions = [
        F.count("*").alias("_total_rows")
    ]

    for column, expected_type in expected_schema.items():

        original_value = F.col(column)

        converted_value = F.expr(
            f"try_cast(`{column}` AS {expected_type})"
        )

        non_missing = (
            original_value.isNotNull() &
            (F.trim(original_value) != "")
        )

        invalid_condition = (
            non_missing &
            converted_value.isNull()
        )

        expressions.append(
            F.count(
                F.when(invalid_condition, 1)
            ).alias(column)
        )

    summary = df.agg(*expressions).first()

    results = []

    for column, expected_type in expected_schema.items():

        invalid_count = summary[column]

        results.append({
            "column_name": column,
            "expected_type": expected_type,
            "invalid_count": invalid_count,
            "status": (
                "PASSED" if invalid_count == 0
                else "FAILED"
            )
        })

    return results

# COMMAND ----------

#Cell 14
# Execute data type validation

type_validation_results = validate_data_types(
    df_business,
    EXPECTED_SCHEMA
)

df_type_validation = spark.createDataFrame(
    type_validation_results,
    schema="""
        column_name STRING,
        expected_type STRING,
        invalid_count LONG,
        status STRING
    """
)

display(
    df_type_validation.orderBy(
        F.col("invalid_count").desc()
    )
)

# COMMAND ----------

# Cell 15
# Define allowed values for categorical variables

DOMAIN_RULES = {
    "gender": [0, 1],
    "year": VALID_YEARS,
    "Car_2ndDriver_M": [0, 1],
    "metro_code": [0, 1],
    "Policy_PaymentMethodA": [0, 1],
    "Policy_PaymentMethodH": [0, 1],
    "appartment": [0, 1],
    "Retention": VALID_RETENTION_VALUES,
    "Types": [1, 2, 3, 4]
}

print("Domain rules:", len(DOMAIN_RULES))

# COMMAND ----------

# Cell 16
# Define numerical range rules

RANGE_RULES = {
    "Age_client": {"min": 1},
    "Client_Seniority": {"min": 0},
    "age_of_car_M": {"min": 0},
    "Car_power_M": {"min": 0},
    "num_policiesC": {"min": 0},
    "NClaims1": {"min": 0},
    "NClaims2": {"min": 0},
    "Claims1": {"min": 0},
    "Claims2": {"min": 0},
    "Insuredcapital_content_re": {"min": 0},
    "Insuredcapital_continent_re": {"min": 0}
}

print("Range rules:", len(RANGE_RULES))

# COMMAND ----------

# Cell 17
# Reusable data validity validation function

def validate_data_validity(
    df,
    domain_rules,
    range_rules,
    expected_schema
):

    expressions = []
    rule_definitions = []

    # Domain validation
    for column, allowed_values in domain_rules.items():

        value = F.expr(
            f"try_cast(`{column}` AS {expected_schema[column]})"
        )

        invalid_condition = (
            value.isNotNull() &
            (~value.isin(allowed_values))
        )

        rule_id = f"domain_{column}"

        expressions.append(
            F.count(
                F.when(invalid_condition, 1)
            ).alias(rule_id)
        )

        rule_definitions.append(
            (rule_id, column, "domain")
        )

    # Range validation
    for column, limits in range_rules.items():

        value = F.expr(
            f"try_cast(`{column}` AS {expected_schema[column]})"
        )

        invalid_condition = F.lit(False)

        if "min" in limits:
            invalid_condition = (
                invalid_condition |
                (value < limits["min"])
            )

        if "max" in limits:
            invalid_condition = (
                invalid_condition |
                (value > limits["max"])
            )

        rule_id = f"range_{column}"

        expressions.append(
            F.count(
                F.when(
                    value.isNotNull() & invalid_condition,
                    1
                )
            ).alias(rule_id)
        )

        rule_definitions.append(
            (rule_id, column, "range")
        )

    summary = df.agg(*expressions).first()

    results = []

    for rule_id, column, rule_type in rule_definitions:

        invalid_count = summary[rule_id]

        results.append({
            "rule_id": rule_id,
            "column_name": column,
            "rule_type": rule_type,
            "invalid_count": invalid_count,
            "status": (
                "PASSED" if invalid_count == 0
                else "FAILED"
            )
        })

    return results

# COMMAND ----------

# Cell 18
# Execute data validity checks

validity_results = validate_data_validity(
    df_business,
    DOMAIN_RULES,
    RANGE_RULES,
    EXPECTED_SCHEMA
)

df_validity = spark.createDataFrame(
    validity_results,
    schema="""
        rule_id STRING,
        column_name STRING,
        rule_type STRING,
        invalid_count LONG,
        status STRING
    """
)

display(
    df_validity.orderBy(
        F.col("invalid_count").desc()
    )
)