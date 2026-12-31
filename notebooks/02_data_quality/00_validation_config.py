# Databricks notebook source
# MAGIC %md
# MAGIC # Data Quality Validation Configuration
# MAGIC
# MAGIC ## Project
# MAGIC Azure Insurance Intelligence & MLOps Platform
# MAGIC
# MAGIC ## Purpose
# MAGIC Centralize dataset-specific data quality configurations
# MAGIC and validation rules.
# MAGIC
# MAGIC ## Configuration Components
# MAGIC - Primary key definitions
# MAGIC - Metadata columns
# MAGIC - Expected data types
# MAGIC - Domain validation rules
# MAGIC - Range validation rules
# MAGIC - Business validation rules
# MAGIC - Disabled validation rules
# MAGIC - Longitudinal validation rules
# MAGIC
# MAGIC ## Design Principles
# MAGIC - Configuration-driven validation
# MAGIC - Separation of concerns
# MAGIC - Maintainability
# MAGIC - Traceability
# MAGIC - Reusability
# MAGIC
# MAGIC ## Execution Policy
# MAGIC This notebook defines configurations only.
# MAGIC
# MAGIC It does not:
# MAGIC - Read source data.
# MAGIC - Execute data quality validations.
# MAGIC - Modify Delta tables.
# MAGIC - Generate quality reports.

# COMMAND ----------

# Cell 2
# Cell 2: Fundamental validation configurations

VALIDATION_CONFIG_VERSION = "1.0.0"

PRIMARY_KEY_COLUMNS = ["PolID", "year"]

VALID_YEARS = [1, 2, 3, 4, 5]

VALID_RETENTION_VALUES = [0, 1]

METADATA_COLUMNS = [
    "_source_file",
    "_source_path",
    "_ingestion_timestamp"
]

print("Fundamental validation configurations loaded.")

# COMMAND ----------

# Cell 3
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

# Cell 4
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

# Cell 5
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

# Cell 6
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

# Cell 7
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

# Cell 8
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

# Cell 9: TC-CFG-001 - Configuration integrity test

# Fundamental configurations
assert PRIMARY_KEY_COLUMNS == ["PolID", "year"]
assert VALID_YEARS == [1, 2, 3, 4, 5]
assert VALID_RETENTION_VALUES == [0, 1]
assert len(METADATA_COLUMNS) == 3

print("Fundamental configurations: PASSED")


# Expected schema
assert len(EXPECTED_SCHEMA) == 22
assert EXPECTED_SCHEMA["Client_Seniority"].lower() == "double"

print("Expected schema: PASSED")


# Domain rules
assert len(DOMAIN_RULES) == 10
assert set(DOMAIN_RULES["num_policiesC"]) == {0, 1}
assert set(DOMAIN_RULES).issubset(EXPECTED_SCHEMA)

print("Domain rules: PASSED")


# Range rules
assert len(RANGE_RULES) == 11
assert set(RANGE_RULES).issubset(EXPECTED_SCHEMA)

print("Range rules: PASSED")


# Business rules
assert len(BUSINESS_RULES) == 4
assert len(ACTIVE_BUSINESS_RULES) == 3
assert len(DISABLED_BUSINESS_RULES) == 1

assert "BR-DQ-003" in DISABLED_BUSINESS_RULES

assert all(
    rule["rule_id"] not in DISABLED_BUSINESS_RULES
    for rule in ACTIVE_BUSINESS_RULES
)

print("Business rules: PASSED")


# Longitudinal rules
assert len(LONGITUDINAL_RULES) == 5

print("Longitudinal rules: PASSED")


# Rule identifier uniqueness
rule_ids = [
    rule["rule_id"]
    for rule in BUSINESS_RULES + LONGITUDINAL_RULES
]

assert len(rule_ids) == len(set(rule_ids))

print("Rule identifier uniqueness: PASSED")


print("\nTC-CFG-001: Configuration Integrity Test PASSED!")

# COMMAND ----------

