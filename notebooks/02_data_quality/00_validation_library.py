# Databricks notebook source
# MAGIC %md
# MAGIC # Data Quality Validation Library
# MAGIC
# MAGIC ## Project
# MAGIC Azure Insurance Intelligence & MLOps Platform
# MAGIC
# MAGIC ## Purpose
# MAGIC Provide reusable data quality validation functions
# MAGIC for development, testing and operational execution.
# MAGIC
# MAGIC ## Responsibilities
# MAGIC - Completeness validation
# MAGIC - Composite key validation
# MAGIC - Data type validation
# MAGIC - Domain and range validation
# MAGIC - Business rule validation
# MAGIC - Longitudinal consistency validation
# MAGIC
# MAGIC ## Design Principles
# MAGIC - Don't Repeat Yourself (DRY)
# MAGIC - Separation of Concerns
# MAGIC - Reusability
# MAGIC - Testability
# MAGIC - Maintainability
# MAGIC
# MAGIC ## Execution Policy
# MAGIC This notebook defines reusable functions only.
# MAGIC
# MAGIC It does not:
# MAGIC - Read production data automatically.
# MAGIC - Execute validation tests automatically.
# MAGIC - Modify or create Delta tables.
# MAGIC - Generate execution-specific metadata.

# COMMAND ----------

# Cell 2: Required library imports

from pyspark.sql import functions as F
from pyspark.sql.window import Window

print("Validation library dependencies loaded successfully.")

# COMMAND ----------



# COMMAND ----------

# Cell 3 -Cell 5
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

# Cell 4
# Cell 8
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

# Cell 5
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

# Cell 6
# Cell 17: 
# Cell 17: Improved data validity validation

from pyspark.sql import functions as F


def validate_data_validity(
    df,
    domain_rules,
    range_rules,
    expected_schema
):

    expressions = []
    rule_metadata = []

    # Domain validation
    for column, allowed_values in domain_rules.items():

        rule_id = f"DOMAIN_{column}"

        value = F.expr(
            f"TRY_CAST(`{column}` AS {expected_schema[column]})"
        )

        invalid_condition = (
            value.isNull()
            | (~value.isin(allowed_values))
        )

        expressions.append(
            F.count(
                F.when(invalid_condition, 1)
            ).alias(rule_id)
        )

        rule_metadata.append(
            (rule_id, column, "domain")
        )

    # Range validation
    for column, limits in range_rules.items():

        rule_id = f"RANGE_{column}"

        value = F.expr(
            f"TRY_CAST(`{column}` AS {expected_schema[column]})"
        )

        invalid_condition = value.isNull()

        if expected_schema[column].lower() in ("double", "float"):
            invalid_condition = (
                invalid_condition
                | F.isnan(value)
                | (F.abs(value) == float("inf"))
            )

        if limits.get("min") is not None:
            invalid_condition = (
                invalid_condition
                | (value < limits["min"])
            )

        if limits.get("max") is not None:
            invalid_condition = (
                invalid_condition
                | (value > limits["max"])
            )

        expressions.append(
            F.count(
                F.when(invalid_condition, 1)
            ).alias(rule_id)
        )

        rule_metadata.append(
            (rule_id, column, "range")
        )

    # Execute all rules in one aggregation
    counts = df.agg(*expressions).first().asDict()

    # Build structured results
    results = []

    for rule_id, column, rule_type in rule_metadata:

        invalid_count = counts[rule_id]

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

# Cell 7

# Cell 21: Improved business rule validation

from pyspark.sql import functions as F


def validate_business_rules(df, rules):

    expressions = []

    for rule in rules:

        rule_id = rule["rule_id"]
        condition = F.expr(rule["condition"])

        expressions.extend([
            F.count(
                F.when(condition, 1)
            ).alias(f"{rule_id}_invalid"),

            F.count(
                F.when(condition.isNull(), 1)
            ).alias(f"{rule_id}_unevaluable")
        ])

    counts = df.agg(*expressions).first().asDict()

    results = []

    for rule in rules:

        rule_id = rule["rule_id"]

        invalid_count = counts[f"{rule_id}_invalid"]

        unevaluable_count = counts[
            f"{rule_id}_unevaluable"
        ]

        results.append({
            "rule_id": rule_id,
            "description": rule["description"],
            "severity": rule["severity"],
            "invalid_count": invalid_count,
            "unevaluable_count": unevaluable_count,
            "status": (
                "PASSED"
                if invalid_count == 0
                and unevaluable_count == 0
                else "FAILED"
            )
        })

    return results

# COMMAND ----------

# Cell 8
# Cell 35: Longitudinal validation function

def validate_longitudinal_rules(df, rules):

    eligible_df = df.filter(
        F.col("previous_year").isNotNull()
    )

    total_records = df.count()
    eligible_records = eligible_df.count()

    excluded_records = (
        total_records - eligible_records
    )

    expressions = []

    for rule in rules:

        rule_id = rule["rule_id"]
        condition = F.expr(rule["condition"])

        expressions.extend([

            F.count(
                F.when(condition, 1)
            ).alias(f"{rule_id}_invalid"),

            F.count(
                F.when(condition.isNull(), 1)
            ).alias(f"{rule_id}_unevaluable")

        ])

    counts = (
        eligible_df
        .agg(*expressions)
        .first()
        .asDict()
    )

    results = []

    for rule in rules:

        rule_id = rule["rule_id"]

        invalid_count = counts[
            f"{rule_id}_invalid"
        ]

        unevaluable_count = counts[
            f"{rule_id}_unevaluable"
        ]

        valid_count = (
            eligible_records
            - invalid_count
            - unevaluable_count
        )

        if eligible_records == 0:
            status = "NOT_APPLICABLE"

        elif invalid_count == 0 and unevaluable_count == 0:
            status = "PASSED"

        else:
            status = "FAILED"

        results.append({
            "rule_id": rule_id,
            "description": rule["description"],
            "severity": rule["severity"],
            "total_records": total_records,
            "eligible_records": eligible_records,
            "excluded_records": excluded_records,
            "valid_count": valid_count,
            "invalid_count": invalid_count,
            "unevaluable_count": unevaluable_count,
            "status": status
        })

    return results

# COMMAND ----------

# Cell 9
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

    actual_parameters = len(
        inspect.signature(function).parameters
    )

    assert actual_parameters == expected_parameters, (
        f"Unexpected signature: {function_name}"
    )

    print(f"{function_name}: PASSED")

print("\nTC-RPT-004: Validation Library Integration Test PASSED!")