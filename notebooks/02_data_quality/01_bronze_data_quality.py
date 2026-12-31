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

#cell 3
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

#cell 7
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
    "Client_Seniority": "double",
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

# COMMAND ----------

# Cell 19
# Cell 19: Summarize validity test results

from pyspark.sql import functions as F

df_validity_summary = (
    df_validity
    .groupBy("rule_type", "status")
    .agg(
        F.count("*").alias("number_of_rules"),
        F.sum("invalid_count").alias("total_violations")
    )
    .orderBy("rule_type", "status")
)

display(df_validity_summary)

# COMMAND ----------

# Cell 20: Define business rules

BUSINESS_RULES = [
    {
        "rule_id": "BR-DQ-001",
        "description": "Customer seniority must not exceed customer age",
        "condition": """
            TRY_CAST(Client_Seniority AS DOUBLE) >
            TRY_CAST(Age_client AS INT)
        """,
        "severity": "HIGH"
    },
    {
        "rule_id": "BR-DQ-002",
        "description": "Positive motor claim amount with zero motor claims",
        "condition": """
            TRY_CAST(NClaims1 AS INT) = 0
            AND TRY_CAST(Claims1 AS DECIMAL(20,6)) > 0
        """,
        "severity": "MEDIUM"
    },
    {
        "rule_id": "BR-DQ-003",
        "description": "Customer has fewer than two policies",
        "condition": """
            TRY_CAST(num_policiesC AS INT) < 2
        """,
        "severity": "MEDIUM"
    },
    {
        "rule_id": "BR-DQ-004",
        "description": "Positive claim amounts when Types indicates no claims",
        "condition": """
            TRY_CAST(Types AS INT) = 1
            AND (
                TRY_CAST(Claims1 AS DECIMAL(20,6)) > 0
                OR TRY_CAST(Claims2 AS DECIMAL(20,6)) > 0
            )
        """,
        "severity": "MEDIUM"
    }
]

print(f"Business rules defined: {len(BUSINESS_RULES)}")

# COMMAND ----------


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

# Cell 22
# Cell 22: Execute business rule validation

business_rule_results = validate_business_rules(
    df_business,
    BUSINESS_RULES
)

df_business_validation = spark.createDataFrame(
    business_rule_results,
    schema="""
        rule_id STRING,
        description STRING,
        severity STRING,
        invalid_count LONG,
        status STRING
    """
)

display(
    df_business_validation.orderBy("rule_id")
)

# COMMAND ----------

# Cell 23
# Cell 23: Investigate failed business rule

display(
    df_business
    .groupBy("num_policiesC")
    .count()
    .orderBy("num_policiesC")
)

# COMMAND ----------

# Cell 24: Descriptive statistics for number of policies

display(
    df_business
    .selectExpr(
        "TRY_CAST(num_policiesC AS DOUBLE) AS num_policiesC"
    )
    .describe()
)

# COMMAND ----------

# Cell 26: Revise validation rules

DISABLED_BUSINESS_RULES = {
    "BR-DQ-003": {
        "reason": "Unresolved source variable semantics",
        "issue_id": "DQ-002",
        "status": "DISABLED"
    }
}

ACTIVE_BUSINESS_RULES = [
    rule for rule in BUSINESS_RULES
    if rule["rule_id"] not in DISABLED_BUSINESS_RULES
]

# Provisional domain rule based on observed encoding
DOMAIN_RULES["num_policiesC"] = [0, 1]

print(f"Original business rules: {len(BUSINESS_RULES)}")
print(f"Active business rules: {len(ACTIVE_BUSINESS_RULES)}")
print(f"Disabled business rules: {len(DISABLED_BUSINESS_RULES)}")
print(f"Domain rules: {len(DOMAIN_RULES)}")

# COMMAND ----------

# Cell 27: Retest active business rules
business_rule_results = validate_business_rules(
    df_business,
    ACTIVE_BUSINESS_RULES
)

df_business_validation = spark.createDataFrame(
    business_rule_results,
    schema="""
        rule_id STRING,
        description STRING,
        severity STRING,
        invalid_count LONG,
        unevaluable_count LONG,
        status STRING
    """
)

display(
    df_business_validation.orderBy("rule_id")
)

# COMMAND ----------

# Cell 28: Retest domain and range validation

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
    df_validity
    .groupBy("rule_type", "status")
    .agg(
        F.count("*").alias("number_of_rules"),
        F.sum("invalid_count").alias("total_violations")
    )
    .orderBy("rule_type", "status")
)

# COMMAND ----------

# Investigate BR-DQ-001 violations

df_seniority_violations = (
    df_business
    .select(
        "PolID",
        F.expr("TRY_CAST(year AS INT)").alias("year"),
        F.expr("TRY_CAST(Age_client AS INT)").alias("Age_client"),
        F.expr(
            "TRY_CAST(Client_Seniority AS DOUBLE)"
        ).alias("Client_Seniority")
    )
    .filter(
        F.col("Client_Seniority") > F.col("Age_client")
    )
    .withColumn(
        "difference",
        F.col("Client_Seniority") - F.col("Age_client")
    )
)

display(
    df_seniority_violations
    .orderBy(F.desc("difference"))
)

# COMMAND ----------

display(
    df_seniority_violations.agg(
        F.count("*").alias("invalid_records"),
        F.countDistinct("PolID").alias("affected_customers")
    )
)

# COMMAND ----------

# Investigate temporal variation in customer attributes

df_attribute_variation = (
    df_business
    .groupBy("PolID")
    .agg(
        F.countDistinct("year").alias("observed_years"),
        F.countDistinct("Age_client").alias("distinct_ages"),
        F.countDistinct("Client_Seniority").alias(
            "distinct_seniority"
        )
    )
    .filter(F.col("observed_years") > 1)
)

display(
    df_attribute_variation.agg(
        F.count("*").alias("multi_year_customers"),

        F.count(
            F.when(F.col("distinct_ages") == 1, 1)
        ).alias("constant_age_customers"),

        F.count(
            F.when(F.col("distinct_seniority") == 1, 1)
        ).alias("constant_seniority_customers")
    )
)

# COMMAND ----------

# Cell 29: Prepare longitudinal data
# Cell 29: Prepare longitudinal validation dataset

from pyspark.sql import functions as F
from pyspark.sql.window import Window

df_longitudinal = df_business.select(
    F.col("PolID"),

    F.expr(
        "TRY_CAST(year AS INT)"
    ).alias("year"),

    F.expr(
        "TRY_CAST(Age_client AS INT)"
    ).alias("Age_client"),

    F.expr(
        "TRY_CAST(Client_Seniority AS DOUBLE)"
    ).alias("Client_Seniority"),

    F.expr(
        "TRY_CAST(gender AS INT)"
    ).alias("gender"),

    F.expr(
        "TRY_CAST(Retention AS INT)"
    ).alias("Retention")
)

display(df_longitudinal.limit(20))

# COMMAND ----------

# Verify longitudinal dataset

display(
    df_longitudinal.agg(
        F.count("*").alias("total_records"),

        F.countDistinct("PolID").alias(
            "unique_customers"
        ),

        F.count(
            F.when(
                F.col("Client_Seniority").isNull(), 1
            )
        ).alias("null_seniority"),

        F.count(
            F.when(
                F.col("Age_client").isNull(), 1
            )
        ).alias("null_age"),

        F.count(
            F.when(
                F.col("year").isNull(), 1
            )
        ).alias("null_year")
    )
)

# COMMAND ----------

# Verify uniqueness after type conversion

key_validation = validate_unique_key(
    df_longitudinal,
    ["PolID", "year"]
)

print(key_validation)

# COMMAND ----------

# Cell 30: Define customer window

customer_window = (
    Window
    .partitionBy("PolID")
    .orderBy("year")
)

# COMMAND ----------

# Cell 31: Create previous observation variables

df_longitudinal = (
    df_longitudinal

    .withColumn(
        "previous_year",
        F.lag("year").over(customer_window)
    )

    .withColumn(
        "previous_age",
        F.lag("Age_client").over(customer_window)
    )

    .withColumn(
        "previous_seniority",
        F.lag("Client_Seniority").over(customer_window)
    )

    .withColumn(
        "previous_gender",
        F.lag("gender").over(customer_window)
    )

    .withColumn(
        "previous_retention",
        F.lag("Retention").over(customer_window)
    )
)

display(
    df_longitudinal
    .orderBy("PolID", "year")
    .limit(20)
)

# COMMAND ----------

# Cell 32: Calculate longitudinal differences

df_longitudinal = (
    df_longitudinal

    .withColumn(
        "year_difference",
        F.col("year") - F.col("previous_year")
    )

    .withColumn(
        "age_difference",
        F.col("Age_client") - F.col("previous_age")
    )

    .withColumn(
        "seniority_difference",
        F.col("Client_Seniority") -
        F.col("previous_seniority")
    )

    .withColumn(
        "gender_changed",
        F.col("gender") != F.col("previous_gender")
    )
)

display(
    df_longitudinal.select(
        "PolID",
        "year",
        "previous_year",
        "year_difference",
        "age_difference",
        "seniority_difference",
        "gender_changed",
        "previous_retention",
        "Retention"
    )
    .orderBy("PolID", "year")
    .limit(20)
)

# COMMAND ----------

# Cell 33: Longitudinal dataset summary

df_longitudinal_summary = df_longitudinal.agg(

    F.count("*").alias("total_records"),

    F.countDistinct("PolID").alias(
        "unique_customers"
    ),

    F.count(
        F.when(F.col("previous_year").isNull(), 1)
    ).alias("first_observations"),

    F.count(
        F.when(F.col("previous_year").isNotNull(), 1)
    ).alias("subsequent_observations")
)

display(df_longitudinal_summary)

# COMMAND ----------

display(
    df_business
    .groupBy("Client_Seniority")
    .count()
    .orderBy("Client_Seniority")
    .limit(30)
)

# COMMAND ----------

# Investigate all data type validation failures

display(
    df_type_validation
    .filter(F.col("invalid_count") > 0)
    .orderBy(F.desc("invalid_count"))
)

# COMMAND ----------

# Compare alternative data type conversions

display(
    df_business.agg(
        F.count("*").alias("total_records"),

        F.count(
            F.expr("TRY_CAST(Client_Seniority AS INT)")
        ).alias("valid_int"),

        F.count(
            F.expr("TRY_CAST(Client_Seniority AS DOUBLE)")
        ).alias("valid_double"),

        F.count(
            F.expr(
                "TRY_CAST(Client_Seniority AS DECIMAL(20,10))"
            )
        ).alias("valid_decimal")
    )
)

# COMMAND ----------

# Cell 3
# Cell 33: Longitudinal dataset summary

df_longitudinal_summary = df_longitudinal.agg(

    F.count("*").alias("total_records"),

    F.countDistinct("PolID").alias(
        "unique_customers"
    ),

    F.count(
        F.when(F.col("previous_year").isNull(), 1)
    ).alias("first_observations"),

    F.count(
        F.when(F.col("previous_year").isNotNull(), 1)
    ).alias("subsequent_observations")
)

display(df_longitudinal_summary)

# COMMAND ----------

# Cell 34: Define longitudinal validation rules

LONGITUDINAL_RULES = [
    {
        "rule_id": "LG-DQ-001",
        "description": "Customer observation years must be consecutive",
        "condition": "year_difference != 1",
        "severity": "HIGH"
    },
    {
        "rule_id": "LG-DQ-002",
        "description": "Recorded customer age must remain consistent",
        "condition": "age_difference != 0",
        "severity": "MEDIUM"
    },
    {
        "rule_id": "LG-DQ-003",
        "description": "Recorded customer seniority must remain consistent",
        "condition": "ABS(seniority_difference) > 0.00000001",
        "severity": "MEDIUM"
    },
    {
        "rule_id": "LG-DQ-004",
        "description": "Detect changes in recorded gender",
        "condition": "gender_changed = TRUE",
        "severity": "WARNING"
    },
    {
        "rule_id": "LG-DQ-005",
        "description": "Detect subsequent observations after non-renewal",
        "condition": "previous_retention = 0",
        "severity": "HIGH"
    }
]

print(
    f"Number of longitudinal rules: "
    f"{len(LONGITUDINAL_RULES)}"
)

# COMMAND ----------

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

# Cell 36: Execute longitudinal validation

longitudinal_results = validate_longitudinal_rules(
    df_longitudinal,
    LONGITUDINAL_RULES
)

df_longitudinal_validation = spark.createDataFrame(
    longitudinal_results,
    schema="""
        rule_id STRING,
        description STRING,
        severity STRING,
        total_records LONG,
        eligible_records LONG,
        excluded_records LONG,
        valid_count LONG,
        invalid_count LONG,
        unevaluable_count LONG,
        status STRING
    """
)

display(
    df_longitudinal_validation.orderBy("rule_id")
)

# COMMAND ----------

# Cell 37: Synthetic dataset for completeness testing

from pyspark.sql import functions as F

test_completeness_data = [
    ("C001", "1", "45"),
    ("C002", "1", None),
    ("C003", "1", ""),
    ("C004", "1", " "),
    (None, "2", "50")
]

df_test_completeness = spark.createDataFrame(
    test_completeness_data,
    schema="""
        PolID STRING,
        year STRING,
        Age_client STRING
    """
)

display(df_test_completeness)

# COMMAND ----------

# Cell 38: TC-NEG-001 - Completeness negative test

test_results = calculate_completeness(
    df_test_completeness
)

test_results_dict = {
    result["column_name"]: result
    for result in test_results
}

# Verify missing customer identifiers
assert (
    test_results_dict["PolID"]["missing_count"] == 1
), "Incorrect missing PolID count"

# Verify missing year values
assert (
    test_results_dict["year"]["missing_count"] == 0
), "Incorrect missing year count"

# Verify missing age values
assert (
    test_results_dict["Age_client"]["missing_count"] == 3
), "Incorrect missing Age_client count"

# Verify completeness percentages
assert abs(
    test_results_dict["PolID"]["completeness_pct"] - 80.0
) < 1e-8

assert abs(
    test_results_dict["year"]["completeness_pct"] - 100.0
) < 1e-8

assert abs(
    test_results_dict["Age_client"]["completeness_pct"] - 40.0
) < 1e-8

display(spark.createDataFrame(test_results))

print("TC-NEG-001: Completeness Negative Test PASSED!")

# COMMAND ----------

# Cell 39: Synthetic dataset for uniqueness testing

test_uniqueness_data = [
    ("C001", "1"),
    ("C001", "2"),
    ("C002", "1"),
    ("C002", "1"),
    ("C003", "1"),
    ("C003", "1"),
    ("C003", "1"),
    (None, "1"),
    ("C004", None),
    ("", "2")
]

df_test_uniqueness = spark.createDataFrame(
    test_uniqueness_data,
    schema="""
        PolID STRING,
        year STRING
    """
)

display(df_test_uniqueness)

# COMMAND ----------

# Cell 40: TC-NEG-002 - Uniqueness negative test

test_key_results = validate_unique_key(
    df_test_uniqueness,
    ["PolID", "year"]
)

# Verify missing keys
assert (
    test_key_results["missing_key_rows"] == 3
), "Incorrect missing key count"

# Verify duplicate key groups
assert (
    test_key_results["duplicate_key_groups"] == 2
), "Incorrect duplicate key group count"

# Verify excess duplicate records
assert (
    test_key_results["excess_duplicate_rows"] == 3
), "Incorrect excess duplicate count"

# Verify overall validation status
assert (
    test_key_results["is_valid"] == False
), "Invalid keys were incorrectly accepted"

print(test_key_results)

print(
    "TC-NEG-002: Uniqueness Negative Test PASSED!"
)

# COMMAND ----------

# Cell 41: Synthetic dataset for data type testing

test_type_data = [
    ("C001", "1", "45", "10.25"),
    ("C002", "2", "50", "15.75"),
    ("C003", "abc", "40", "8.50"),
    ("C004", "3", "unknown", "12.30"),
    ("C005", "4", "35", "invalid"),
    ("C006", "5", "42.5", "20.45"),
    ("C007", None, None, None)
]

df_test_types = spark.createDataFrame(
    test_type_data,
    schema="""
        PolID STRING,
        year STRING,
        Age_client STRING,
        Client_Seniority STRING
    """
)

TEST_EXPECTED_SCHEMA = {
    "PolID": "string",
    "year": "int",
    "Age_client": "int",
    "Client_Seniority": "double"
}

display(df_test_types)

# COMMAND ----------

# Cell 42: TC-NEG-003 - Data type negative test

test_type_results = validate_data_types(
    df_test_types,
    TEST_EXPECTED_SCHEMA
)

test_type_results_dict = {
    result["column_name"]: result
    for result in test_type_results
}

# Verify valid string identifiers
assert (
    test_type_results_dict["PolID"]["invalid_count"] == 0
), "Incorrect PolID validation"

# Verify invalid year
assert (
    test_type_results_dict["year"]["invalid_count"] == 1
), "Incorrect invalid year count"

# Verify invalid age values
assert (
    test_type_results_dict["Age_client"]["invalid_count"] == 2
), "Incorrect invalid age count"

# Verify invalid seniority
assert (
    test_type_results_dict["Client_Seniority"]["invalid_count"] == 1
), "Incorrect invalid seniority count"

# Verify validation statuses
assert (
    test_type_results_dict["PolID"]["status"] == "PASSED"
)

for column in ["year", "Age_client", "Client_Seniority"]:

    assert (
        test_type_results_dict[column]["status"] == "FAILED"
    ), f"Invalid values in {column} were incorrectly accepted"

# Display results
display(
    spark.createDataFrame(
        test_type_results,
        schema="""
            column_name STRING,
            expected_type STRING,
            invalid_count LONG,
            status STRING
        """
    )
)

print("TC-NEG-003: Data Type Negative Test PASSED!")

# COMMAND ----------

# Cell 42: TC-NEG-003 - Data type negative test

test_type_results = validate_data_types(
    df_test_types,
    TEST_EXPECTED_SCHEMA
)

test_type_results_dict = {
    result["column_name"]: result
    for result in test_type_results
}

# Verify valid string identifiers
assert (
    test_type_results_dict["PolID"]["invalid_count"] == 0
), "Incorrect PolID validation"

# Verify invalid year
assert (
    test_type_results_dict["year"]["invalid_count"] == 1
), "Incorrect invalid year count"

# Verify invalid age values
assert (
    test_type_results_dict["Age_client"]["invalid_count"] == 2
), "Incorrect invalid age count"

# Verify invalid seniority
assert (
    test_type_results_dict["Client_Seniority"]["invalid_count"] == 1
), "Incorrect invalid seniority count"

# Verify validation statuses
assert (
    test_type_results_dict["PolID"]["status"] == "PASSED"
)

for column in ["year", "Age_client", "Client_Seniority"]:

    assert (
        test_type_results_dict[column]["status"] == "FAILED"
    ), f"Invalid values in {column} were incorrectly accepted"

# Display results
display(
    spark.createDataFrame(
        test_type_results,
        schema="""
            column_name STRING,
            expected_type STRING,
            invalid_count LONG,
            status STRING
        """
    )
)

print("TC-NEG-003: Data Type Negative Test PASSED!")

# COMMAND ----------

CHECKPOINT_TABLE = (
    "insurance_intelligence.monitoring."
    "checkpoint_longitudinal"
)

(
    df_longitudinal.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(CHECKPOINT_TABLE)
)

print("Checkpoint saved successfully.")


# COMMAND ----------

display(
    spark.table(CHECKPOINT_TABLE).limit(10)
)

print(
    spark.table(CHECKPOINT_TABLE).count()
)


# COMMAND ----------

# Cell 43: Synthetic dataset for domain testing

test_domain_data = [
    ("C001", "1", "1", "1", "1"),
    ("C002", "2", "0", "0", "2"),
    ("C003", "6", "1", "1", "3"),
    ("C004", "3", "2", "1", "4"),
    ("C005", "4", "0", "3", "1"),
    ("C006", "5", "1", "0", "5"),
    ("C007", "1", None, "1", "2"),
    ("C008", "abc", "1", "0", "3")
]

df_test_domain = spark.createDataFrame(
    test_domain_data,
    schema="""
        PolID STRING,
        year STRING,
        gender STRING,
        Retention STRING,
        Types STRING
    """
)

TEST_DOMAIN_RULES = {
    "year": [1, 2, 3, 4, 5],
    "gender": [0, 1],
    "Retention": [0, 1],
    "Types": [1, 2, 3, 4]
}

TEST_DOMAIN_SCHEMA = {
    "PolID": "string",
    "year": "int",
    "gender": "int",
    "Retention": "int",
    "Types": "int"
}

display(df_test_domain)

# COMMAND ----------

# Cell 44: TC-NEG-004 - Domain negative test

test_domain_results = validate_data_validity(
    df_test_domain,
    domain_rules=TEST_DOMAIN_RULES,
    range_rules={},
    expected_schema=TEST_DOMAIN_SCHEMA
)

test_domain_results_dict = {
    result["column_name"]: result
    for result in test_domain_results
}

# Define expected violation counts
expected_invalid_counts = {
    "year": 2,
    "gender": 2,
    "Retention": 1,
    "Types": 1
}

# Verify number of validation rules
assert len(test_domain_results) == 4, (
    "Incorrect number of domain rules"
)

# Verify each domain rule
for column, expected_count in expected_invalid_counts.items():

    actual_count = test_domain_results_dict[column]["invalid_count"]

    assert actual_count == expected_count, (
        f"{column}: Expected {expected_count} violations, "
        f"but found {actual_count}"
    )

    assert (
        test_domain_results_dict[column]["status"] == "FAILED"
    ), f"Invalid values in {column} were incorrectly accepted"

# Verify total violations
total_violations = sum(
    result["invalid_count"]
    for result in test_domain_results
)

assert total_violations == 6, (
    "Incorrect total violation count"
)

# Display results
display(
    spark.createDataFrame(
        test_domain_results,
        schema="""
            rule_id STRING,
            column_name STRING,
            rule_type STRING,
            invalid_count LONG,
            status STRING
        """
    )
)

print("TC-NEG-004: Domain Negative Test PASSED!")

# COMMAND ----------

# Cell 45: Synthetic dataset for range testing

test_range_data = [
    ("C001", "45", "10.25", "500.00", "100"),
    ("C002", "0", "15.50", "200.00", "120"),
    ("C003", "35", "-2.50", "100.00", "90"),
    ("C004", "50", "20.50", "-100.00", "110"),
    ("C005", "40", "12.50", "0.00", "-20"),
    ("C006", "30", "NaN", "50.00", "100"),
    ("C007", "55", "Infinity", "100.00", "120"),
    ("C008", "60", "25.50", "200.00", "-Infinity"),
    ("C009", None, "10.50", "100.00", "90"),
    ("C010", "45", "invalid", "100.00", "100"),
    ("C011", "35", "0", "0.00", "0"),
    ("C012", "1", "0", "0.00", "0")
]

df_test_range = spark.createDataFrame(
    test_range_data,
    schema="""
        PolID STRING,
        Age_client STRING,
        Client_Seniority STRING,
        Claims1 STRING,
        Car_power_M STRING
    """
)

TEST_RANGE_RULES = {
    "Age_client": {"min": 1},
    "Client_Seniority": {"min": 0},
    "Claims1": {"min": 0},
    "Car_power_M": {"min": 0}
}

TEST_RANGE_SCHEMA = {
    "PolID": "string",
    "Age_client": "int",
    "Client_Seniority": "double",
    "Claims1": "decimal(20,6)",
    "Car_power_M": "double"
}

display(df_test_range)

# COMMAND ----------

# Cell 46: TC-NEG-005 - Range negative test

test_range_results = validate_data_validity(
    df_test_range,
    domain_rules={},
    range_rules=TEST_RANGE_RULES,
    expected_schema=TEST_RANGE_SCHEMA
)

test_range_results_dict = {
    result["column_name"]: result
    for result in test_range_results
}

# Define expected violation counts
expected_range_counts = {
    "Age_client": 2,
    "Client_Seniority": 4,
    "Claims1": 1,
    "Car_power_M": 2
}

# Verify number of rules
assert len(test_range_results) == 4, (
    "Incorrect number of range rules"
)

# Verify each range rule
for column, expected_count in expected_range_counts.items():

    actual_count = (
        test_range_results_dict[column]["invalid_count"]
    )

    assert actual_count == expected_count, (
        f"{column}: Expected {expected_count} violations, "
        f"but found {actual_count}"
    )

    assert (
        test_range_results_dict[column]["status"] == "FAILED"
    ), f"Invalid values in {column} were incorrectly accepted"

# Verify total violations
total_range_violations = sum(
    result["invalid_count"]
    for result in test_range_results
)

assert total_range_violations == 9, (
    "Incorrect total range violation count"
)

# Display results
display(
    spark.createDataFrame(
        test_range_results,
        schema="""
            rule_id STRING,
            column_name STRING,
            rule_type STRING,
            invalid_count LONG,
            status STRING
        """
    )
)

print("TC-NEG-005: Range Negative Test PASSED!")

# COMMAND ----------

# Cell 47: Boundary value test

df_test_boundary = df_test_range.filter(
    F.col("PolID").isin("C011", "C012")
)

boundary_results = validate_data_validity(
    df_test_boundary,
    domain_rules={},
    range_rules=TEST_RANGE_RULES,
    expected_schema=TEST_RANGE_SCHEMA
)

assert len(boundary_results) == 4

for result in boundary_results:

    assert result["invalid_count"] == 0, (
        f"Valid boundary rejected: {result['column_name']}"
    )

    assert result["status"] == "PASSED"

print("Range Boundary Value Test PASSED!")

# COMMAND ----------

# Cell 48: Synthetic dataset for business rule testing

test_business_data = [
    ("C001", "45", "10.25", "1", "500", "0", "0", "2"),
    ("C002", "26", "32.1396", "1", "200", "0", "0", "2"),
    ("C003", "40", "15.75", "0", "300", "0", "0", "2"),
    ("C004", "50", "20.50", "1", "100", "0", "0", "1"),
    ("C005", "35", "12.50", "0", "0", "1", "200", "1"),
    ("C006", "40", "40.00", "0", "0", "0", "0", "1"),
    ("C007", "26", "26.0001", "0", "0", "0", "0", "1"),
    ("C008", "30", "29.9999", "0", "0", "0", "0", "1")
]

df_test_business = spark.createDataFrame(
    test_business_data,
    schema="""
        PolID STRING,
        Age_client STRING,
        Client_Seniority STRING,
        NClaims1 STRING,
        Claims1 STRING,
        NClaims2 STRING,
        Claims2 STRING,
        Types STRING
    """
)

display(df_test_business)

# COMMAND ----------

# Cell 49: TC-NEG-006 - Business rule negative test

test_business_results = validate_business_rules(
    df_test_business,
    ACTIVE_BUSINESS_RULES
)

test_business_results_dict = {
    result["rule_id"]: result
    for result in test_business_results
}

expected_business_counts = {
    "BR-DQ-001": 2,
    "BR-DQ-002": 1,
    "BR-DQ-004": 2
}

# Verify active rules
assert set(test_business_results_dict) == set(
    expected_business_counts
), "Incorrect active business rules"

# Verify individual rule results
for rule_id, expected_count in expected_business_counts.items():

    result = test_business_results_dict[rule_id]

    assert result["invalid_count"] == expected_count, (
        f"{rule_id}: Expected {expected_count} violations, "
        f"but found {result['invalid_count']}"
    )

    assert result["unevaluable_count"] == 0, (
        f"{rule_id}: Unexpected unevaluable conditions"
    )

    assert result["status"] == "FAILED", (
        f"{rule_id}: Invalid records incorrectly accepted"
    )

# Verify total violations
total_business_violations = sum(
    result["invalid_count"]
    for result in test_business_results
)

assert total_business_violations == 5

# Display results
display(
    spark.createDataFrame(
        test_business_results,
        schema="""
            rule_id STRING,
            description STRING,
            severity STRING,
            invalid_count LONG,
            unevaluable_count LONG,
            status STRING
        """
    )
)

print("TC-NEG-006: Business Rule Negative Test PASSED!")

# COMMAND ----------

# Cell 50: Regression test for DEF-003

seniority_rule = [
    rule for rule in ACTIVE_BUSINESS_RULES
    if rule["rule_id"] == "BR-DQ-001"
]

assert len(seniority_rule) == 1

regression_cases = {
    "C002": 1,
    "C006": 0,
    "C007": 1,
    "C008": 0
}

for customer_id, expected_invalid in regression_cases.items():

    df_regression_case = df_test_business.filter(
        F.col("PolID") == customer_id
    )

    assert df_regression_case.count() == 1

    result = validate_business_rules(
        df_regression_case,
        seniority_rule
    )[0]

    assert result["invalid_count"] == expected_invalid, (
        f"DEF-003 regression failure for {customer_id}"
    )

    assert result["unevaluable_count"] == 0

    expected_status = (
        "FAILED" if expected_invalid == 1 else "PASSED"
    )

    assert result["status"] == expected_status

    print(f"{customer_id}: Regression case PASSED")

print("DEF-003: Seniority Regression Test PASSED!")

# COMMAND ----------

# Cell 51: Synthetic dataset for business rule NULL testing

test_business_null_data = [
    ("C001", "45", "10.25", "1", "500", "0", "2"),
    ("C002", "40", None, "1", "200", "0", "2"),
    ("C003", None, "15.50", "1", "100", "0", "2"),
    ("C004", "35", "invalid", "1", "100", "0", "2"),
    ("C005", "50", "20.50", None, "300", "0", "2"),
    ("C006", "40", "15.50", "0", None, "0", "2"),
    ("C007", "35", "10.50", "1", "100", "0", None),
    ("C008", "45", "20.50", "0", "0", None, "1")
]

df_test_business_null = spark.createDataFrame(
    test_business_null_data,
    schema="""
        PolID STRING,
        Age_client STRING,
        Client_Seniority STRING,
        NClaims1 STRING,
        Claims1 STRING,
        Claims2 STRING,
        Types STRING
    """
)

display(df_test_business_null)

# COMMAND ----------

# Cell 52: TC-NEG-007 - Business rule NULL handling

test_business_null_results = validate_business_rules(
    df_test_business_null,
    ACTIVE_BUSINESS_RULES
)

test_business_null_dict = {
    result["rule_id"]: result
    for result in test_business_null_results
}

expected_unevaluable_counts = {
    "BR-DQ-001": 3,
    "BR-DQ-002": 2,
    "BR-DQ-004": 2
}

# Verify active rules
assert set(test_business_null_dict) == set(
    expected_unevaluable_counts
)

# Verify individual rule results
for rule_id, expected_count in expected_unevaluable_counts.items():

    result = test_business_null_dict[rule_id]

    assert result["unevaluable_count"] == expected_count, (
        f"{rule_id}: Expected {expected_count} "
        f"unevaluable conditions, "
        f"but found {result['unevaluable_count']}"
    )

    assert result["invalid_count"] == 0, (
        f"{rule_id}: Unexpected business rule violation"
    )

    assert result["status"] == "FAILED", (
        f"{rule_id}: Unevaluable conditions incorrectly accepted"
    )

# Verify total unevaluable conditions
total_unevaluable = sum(
    result["unevaluable_count"]
    for result in test_business_null_results
)

assert total_unevaluable == 7

# Display results
display(
    spark.createDataFrame(
        test_business_null_results,
        schema="""
            rule_id STRING,
            description STRING,
            severity STRING,
            invalid_count LONG,
            unevaluable_count LONG,
            status STRING
        """
    )
)

print("TC-NEG-007: Business Rule NULL Handling Test PASSED!")

# COMMAND ----------

# Cell 53: Synthetic dataset for longitudinal year gap testing

from pyspark.sql import functions as F
from pyspark.sql.window import Window

test_year_gap_data = [
    ("C001", 1),
    ("C001", 2),
    ("C001", 3),
    ("C002", 1),
    ("C002", 3),
    ("C002", 4),
    ("C003", 1),
    ("C003", 4),
    ("C004", 1),
    ("C005", 1),
    ("C005", 2),
    ("C005", 5)
]

df_test_year_gap = spark.createDataFrame(
    test_year_gap_data,
    schema="PolID STRING, year INT"
)

test_customer_window = (
    Window.partitionBy("PolID").orderBy("year")
)

df_test_year_gap = (
    df_test_year_gap
    .withColumn(
        "previous_year",
        F.lag("year").over(test_customer_window)
    )
    .withColumn(
        "year_difference",
        F.col("year") - F.col("previous_year")
    )
)

display(
    df_test_year_gap.orderBy("PolID", "year")
)

# COMMAND ----------

# Cell 54: TC-NEG-008 - Longitudinal year gap test

year_gap_rule = [
    rule for rule in LONGITUDINAL_RULES
    if rule["rule_id"] == "LG-DQ-001"
]

assert len(year_gap_rule) == 1

test_year_gap_results = validate_longitudinal_rules(
    df_test_year_gap,
    year_gap_rule
)

result = test_year_gap_results[0]

# Verify observation counts
assert result["total_records"] == 12
assert result["eligible_records"] == 7
assert result["excluded_records"] == 5

# Verify validation results
assert result["valid_count"] == 4
assert result["invalid_count"] == 3
assert result["unevaluable_count"] == 0

# Verify validation status
assert result["status"] == "FAILED"

# Verify consistency of reported counts
assert (
    result["valid_count"]
    + result["invalid_count"]
    + result["unevaluable_count"]
    + result["excluded_records"]
    == result["total_records"]
)

print(result)

print("TC-NEG-008: Longitudinal Year Gap Test PASSED!")

# COMMAND ----------

# Cell 55: Synthetic dataset for static attribute testing

from pyspark.sql import functions as F
from pyspark.sql.window import Window

test_static_data = [
    ("C001", 1, 45, 10.25, 1),
    ("C001", 2, 45, 10.25, 1),

    ("C002", 1, 40, 15.50, 0),
    ("C002", 2, 41, 15.50, 0),

    ("C003", 1, 35, 8.25, 1),
    ("C003", 2, 35, 9.25, 1),

    ("C004", 1, 50, 20.50, 0),
    ("C004", 2, 50, 20.50, 1),

    ("C005", 1, 30, 5.25, 0),
    ("C005", 2, 31, 6.25, 1),

    ("C006", 1, 60, 25.50, 1),

    ("C007", 1, 45, 10.25, 1),
    ("C007", 2, 45, 10.250000001, 1)
]

df_test_static = spark.createDataFrame(
    test_static_data,
    schema="""
        PolID STRING,
        year INT,
        Age_client INT,
        Client_Seniority DOUBLE,
        gender INT
    """
)

test_static_window = (
    Window.partitionBy("PolID").orderBy("year")
)

df_test_static = (
    df_test_static
    .withColumn(
        "previous_year",
        F.lag("year").over(test_static_window)
    )
    .withColumn(
        "previous_age",
        F.lag("Age_client").over(test_static_window)
    )
    .withColumn(
        "previous_seniority",
        F.lag("Client_Seniority").over(test_static_window)
    )
    .withColumn(
        "previous_gender",
        F.lag("gender").over(test_static_window)
    )
    .withColumn(
        "age_difference",
        F.col("Age_client") - F.col("previous_age")
    )
    .withColumn(
        "seniority_difference",
        F.col("Client_Seniority") - F.col("previous_seniority")
    )
    .withColumn(
        "gender_changed",
        F.col("gender") != F.col("previous_gender")
    )
)

display(df_test_static.orderBy("PolID", "year"))

# COMMAND ----------

# Cell 56: TC-NEG-009 - Static attribute change test

static_attribute_rules = [
    rule for rule in LONGITUDINAL_RULES
    if rule["rule_id"] in [
        "LG-DQ-002",
        "LG-DQ-003",
        "LG-DQ-004"
    ]
]

assert len(static_attribute_rules) == 3

test_static_results = validate_longitudinal_rules(
    df_test_static,
    static_attribute_rules
)

expected_static_counts = {
    "LG-DQ-002": 2,
    "LG-DQ-003": 2,
    "LG-DQ-004": 2
}

assert {
    result["rule_id"]
    for result in test_static_results
} == set(expected_static_counts)

for result in test_static_results:

    rule_id = result["rule_id"]

    assert result["total_records"] == 13
    assert result["eligible_records"] == 6
    assert result["excluded_records"] == 7

    assert (
        result["invalid_count"]
        == expected_static_counts[rule_id]
    ), f"{rule_id}: Incorrect violation count"

    assert result["valid_count"] == 4
    assert result["unevaluable_count"] == 0
    assert result["status"] == "FAILED"

    assert (
        result["valid_count"]
        + result["invalid_count"]
        + result["unevaluable_count"]
        + result["excluded_records"]
        == result["total_records"]
    )

display(
    spark.createDataFrame(test_static_results)
)

print("TC-NEG-009: Static Attribute Change Test PASSED!")

# COMMAND ----------

# Cell 57: Synthetic dataset for non-renewal testing

from pyspark.sql import functions as F
from pyspark.sql.window import Window

test_retention_data = [
    ("C001", 1, 1),
    ("C001", 2, 1),
    ("C001", 3, 0),

    ("C002", 1, 0),
    ("C002", 2, 1),

    ("C003", 1, 1),
    ("C003", 2, 0),
    ("C003", 3, 0),

    ("C004", 1, 0),

    ("C005", 1, 1),
    ("C005", 2, 1),
    ("C005", 3, 1),

    ("C006", 1, 0),
    ("C006", 2, 0),
    ("C006", 3, 1)
]

df_test_retention = spark.createDataFrame(
    test_retention_data,
    schema="""
        PolID STRING,
        year INT,
        Retention INT
    """
)

test_retention_window = (
    Window.partitionBy("PolID").orderBy("year")
)

df_test_retention = (
    df_test_retention
    .withColumn(
        "previous_year",
        F.lag("year").over(test_retention_window)
    )
    .withColumn(
        "previous_retention",
        F.lag("Retention").over(test_retention_window)
    )
)

display(
    df_test_retention.orderBy("PolID", "year")
)

# COMMAND ----------

# Cell 58: TC-NEG-010 - Non-renewal consistency test

retention_rule = [
    rule for rule in LONGITUDINAL_RULES
    if rule["rule_id"] == "LG-DQ-005"
]

assert len(retention_rule) == 1

test_retention_results = validate_longitudinal_rules(
    df_test_retention,
    retention_rule
)

result = test_retention_results[0]

# Verify observation counts
assert result["total_records"] == 15
assert result["eligible_records"] == 9
assert result["excluded_records"] == 6

# Verify validation results
assert result["valid_count"] == 5
assert result["invalid_count"] == 4
assert result["unevaluable_count"] == 0

# Verify validation status
assert result["status"] == "FAILED"

# Verify consistency of reported counts
assert (
    result["valid_count"]
    + result["invalid_count"]
    + result["unevaluable_count"]
    + result["excluded_records"]
    == result["total_records"]
)

print(result)

print(
    "TC-NEG-010: Non-renewal Consistency Test PASSED!"
)

# COMMAND ----------

# Cell 59: Synthetic dataset for missing longitudinal values

from pyspark.sql import functions as F
from pyspark.sql.window import Window

test_longitudinal_null_data = [
    ("C001", 1, 45, 10.25, 1, 1),
    ("C001", 2, 45, 10.25, 1, 1),

    ("C002", 1, 40, 15.50, 0, 1),
    ("C002", 2, None, 15.50, 0, 1),

    ("C003", 1, 35, None, 1, 1),
    ("C003", 2, 35, 8.25, 1, 1),

    ("C004", 1, 50, 20.50, 0, 1),
    ("C004", 2, 50, 20.50, None, 1),

    ("C005", 1, 30, 5.25, 0, None),
    ("C005", 2, 30, 5.25, 0, 1),

    ("C006", 1, 60, 25.50, 1, 1)
]

df_test_longitudinal_null = spark.createDataFrame(
    test_longitudinal_null_data,
    schema="""
        PolID STRING,
        year INT,
        Age_client INT,
        Client_Seniority DOUBLE,
        gender INT,
        Retention INT
    """
)

test_null_window = (
    Window.partitionBy("PolID").orderBy("year")
)

df_test_longitudinal_null = (
    df_test_longitudinal_null
    .withColumn(
        "previous_year",
        F.lag("year").over(test_null_window)
    )
    .withColumn(
        "previous_age",
        F.lag("Age_client").over(test_null_window)
    )
    .withColumn(
        "previous_seniority",
        F.lag("Client_Seniority").over(test_null_window)
    )
    .withColumn(
        "previous_gender",
        F.lag("gender").over(test_null_window)
    )
    .withColumn(
        "previous_retention",
        F.lag("Retention").over(test_null_window)
    )
    .withColumn(
        "year_difference",
        F.col("year") - F.col("previous_year")
    )
    .withColumn(
        "age_difference",
        F.col("Age_client") - F.col("previous_age")
    )
    .withColumn(
        "seniority_difference",
        F.col("Client_Seniority") - F.col("previous_seniority")
    )
    .withColumn(
        "gender_changed",
        F.col("gender") != F.col("previous_gender")
    )
)

display(
    df_test_longitudinal_null.orderBy("PolID", "year")
)

# COMMAND ----------

# Cell 60: TC-NEG-011 - Missing longitudinal values test

test_longitudinal_null_results = validate_longitudinal_rules(
    df_test_longitudinal_null,
    LONGITUDINAL_RULES
)

expected_null_counts = {
    "LG-DQ-001": 0,
    "LG-DQ-002": 1,
    "LG-DQ-003": 1,
    "LG-DQ-004": 1,
    "LG-DQ-005": 1
}

# Verify rule coverage
assert {
    result["rule_id"]
    for result in test_longitudinal_null_results
} == set(expected_null_counts)

for result in test_longitudinal_null_results:

    rule_id = result["rule_id"]
    expected_null = expected_null_counts[rule_id]

    # Verify observation counts
    assert result["total_records"] == 11
    assert result["eligible_records"] == 5
    assert result["excluded_records"] == 6

    # Verify validation results
    assert result["invalid_count"] == 0

    assert result["unevaluable_count"] == expected_null, (
        f"{rule_id}: Incorrect unevaluable count"
    )

    assert result["valid_count"] == 5 - expected_null

    # Verify validation status
    expected_status = (
        "FAILED" if expected_null > 0 else "PASSED"
    )

    assert result["status"] == expected_status

    # Verify consistency of reported counts
    assert (
        result["valid_count"]
        + result["invalid_count"]
        + result["unevaluable_count"]
        + result["excluded_records"]
        == result["total_records"]
    )

display(
    spark.createDataFrame(
        test_longitudinal_null_results
    ).orderBy("rule_id")
)

print("TC-NEG-011: Missing Longitudinal Values Test PASSED!")

# COMMAND ----------

# Cell 61: Synthetic dataset with no eligible observations

from pyspark.sql import functions as F
from pyspark.sql.window import Window

test_single_observation_data = [
    ("C001", 1, 45, 10.25, 1, 1),
    ("C002", 2, 40, 15.50, 0, 0),
    ("C003", 3, 35, 8.25, 1, 1),
    ("C004", 4, 50, 20.50, 0, 1),
    ("C005", 5, 30, 5.25, 1, 0)
]

df_test_single_observation = spark.createDataFrame(
    test_single_observation_data,
    schema="""
        PolID STRING,
        year INT,
        Age_client INT,
        Client_Seniority DOUBLE,
        gender INT,
        Retention INT
    """
)

test_single_window = (
    Window.partitionBy("PolID").orderBy("year")
)

df_test_single_observation = (
    df_test_single_observation
    .withColumn(
        "previous_year",
        F.lag("year").over(test_single_window)
    )
    .withColumn(
        "previous_age",
        F.lag("Age_client").over(test_single_window)
    )
    .withColumn(
        "previous_seniority",
        F.lag("Client_Seniority").over(test_single_window)
    )
    .withColumn(
        "previous_gender",
        F.lag("gender").over(test_single_window)
    )
    .withColumn(
        "previous_retention",
        F.lag("Retention").over(test_single_window)
    )
    .withColumn(
        "year_difference",
        F.col("year") - F.col("previous_year")
    )
    .withColumn(
        "age_difference",
        F.col("Age_client") - F.col("previous_age")
    )
    .withColumn(
        "seniority_difference",
        F.col("Client_Seniority") - F.col("previous_seniority")
    )
    .withColumn(
        "gender_changed",
        F.col("gender") != F.col("previous_gender")
    )
)

display(df_test_single_observation)

# COMMAND ----------

# Cell 62: TC-NEG-012 - No eligible observations

test_single_results = validate_longitudinal_rules(
    df_test_single_observation,
    LONGITUDINAL_RULES
)

# Verify rule coverage
assert len(test_single_results) == 5

assert {
    result["rule_id"]
    for result in test_single_results
} == {
    rule["rule_id"]
    for rule in LONGITUDINAL_RULES
}

for result in test_single_results:

    rule_id = result["rule_id"]

    # Verify observation counts
    assert result["total_records"] == 5
    assert result["eligible_records"] == 0
    assert result["excluded_records"] == 5

    # Verify validation results
    assert result["valid_count"] == 0
    assert result["invalid_count"] == 0
    assert result["unevaluable_count"] == 0

    # Verify validation status
    assert result["status"] == "NOT_APPLICABLE", (
        f"{rule_id}: Incorrect status when "
        "no eligible observations exist"
    )

    # Verify consistency of reported counts
    assert (
        result["valid_count"]
        + result["invalid_count"]
        + result["unevaluable_count"]
        + result["excluded_records"]
        == result["total_records"]
    )

display(
    spark.createDataFrame(
        test_single_results
    ).orderBy("rule_id")
)

print("TC-NEG-012: No Eligible Observations Test PASSED!")

# COMMAND ----------



# COMMAND ----------

# Cell 63: Consolidated data quality report schema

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

print(
    f"Number of report fields: "
    f"{len(QUALITY_REPORT_SCHEMA.fields)}"
)

# COMMAND ----------

