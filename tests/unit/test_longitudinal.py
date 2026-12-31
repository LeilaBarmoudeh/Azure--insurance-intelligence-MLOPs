from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.data_quality.validators import validate_longitudinal_rules
from config.validation_config import LONGITUDINAL_RULES


COLUMNS = [
    "PolID",
    "year",
    "Age_client",
    "Client_Seniority",
    "gender",
    "Retention",
]


def prepare_longitudinal_data(spark, data):
    """Prepare synthetic longitudinal data for validation."""

    schema = """
        PolID STRING,
        year INT,
        Age_client INT,
        Client_Seniority DOUBLE,
        gender INT,
        Retention INT
    """

    df = spark.createDataFrame(data, schema)

    customer_window = (
        Window.partitionBy("PolID").orderBy("year")
    )

    return (
        df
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
            F.col("Client_Seniority")
            - F.col("previous_seniority")
        )
        .withColumn(
            "gender_changed",
            F.col("gender") != F.col("previous_gender")
        )
    )


def run_validation(df):
    """Return longitudinal results indexed by rule ID."""

    results = validate_longitudinal_rules(
        df,
        LONGITUDINAL_RULES,
    )

    assert len(results) == 5

    return {
        result["rule_id"]: result
        for result in results
    }


def assert_rule_result(
    result,
    eligible,
    excluded,
    valid,
    invalid,
    unevaluable,
    status,
):
    """Verify longitudinal validation metrics."""

    assert result["total_records"] == eligible + excluded
    assert result["eligible_records"] == eligible
    assert result["excluded_records"] == excluded
    assert result["valid_count"] == valid
    assert result["invalid_count"] == invalid
    assert result["unevaluable_count"] == unevaluable
    assert result["status"] == status

    assert valid + invalid + unevaluable == eligible


def test_longitudinal_year_gaps(spark):
    """TC-NEG-008: Detect non-consecutive years."""

    data = [
        ("C001", 1, 40, 10.0, 1, 1),
        ("C001", 2, 40, 10.0, 1, 1),
        ("C001", 4, 40, 10.0, 1, 1),

        ("C002", 1, 35, 5.0, 0, 1),
        ("C002", 3, 35, 5.0, 0, 1),

        ("C003", 1, 50, 15.0, 1, 1),
        ("C003", 2, 50, 15.0, 1, 1),
        ("C003", 3, 50, 15.0, 1, 1),

        ("C004", 1, 45, 8.0, 0, 1),
        ("C004", 4, 45, 8.0, 0, 1),

        ("C005", 1, 30, 3.0, 1, 1),
        ("C005", 2, 30, 3.0, 1, 1),
    ]

    df = prepare_longitudinal_data(spark, data)
    report = run_validation(df)

    assert_rule_result(
        report["LG-DQ-001"],
        eligible=7,
        excluded=5,
        valid=4,
        invalid=3,
        unevaluable=0,
        status="FAILED",
    )


def test_longitudinal_attribute_changes(spark):
    """TC-NEG-009: Detect inconsistent static attributes."""

    data = [
        ("C001", 1, 40, 10.0, 1, 1),
        ("C001", 2, 41, 11.0, 0, 1),

        ("C002", 1, 35, 5.0, 0, 1),
        ("C002", 2, 36, 6.0, 1, 1),

        ("C003", 1, 50, 15.0, 1, 1),
        ("C003", 2, 50, 15.0, 1, 1),

        ("C004", 1, 45, 8.0, 0, 1),
        ("C004", 2, 45, 8.0, 0, 1),

        ("C005", 1, 30, 3.0, 1, 1),
        ("C005", 2, 30, 3.0, 1, 1),

        ("C006", 1, 60, 20.0, 0, 1),

        ("C007", 1, 40, 10.0, 1, 1),
        ("C007", 2, 40, 10.000000001, 1, 1),
    ]

    df = prepare_longitudinal_data(spark, data)
    report = run_validation(df)

    for rule_id in [
        "LG-DQ-002",
        "LG-DQ-003",
        "LG-DQ-004",
    ]:
        assert_rule_result(
            report[rule_id],
            eligible=6,
            excluded=7,
            valid=4,
            invalid=2,
            unevaluable=0,
            status="FAILED",
        )


def test_observations_after_nonrenewal(spark):
    """TC-NEG-010: Detect records after non-renewal."""

    data = [
        ("C001", 1, 40, 10.0, 1, 0),
        ("C001", 2, 40, 10.0, 1, 1),
        ("C001", 3, 40, 10.0, 1, 1),

        ("C002", 1, 35, 5.0, 0, 0),
        ("C002", 2, 35, 5.0, 0, 1),

        ("C003", 1, 50, 15.0, 1, 1),
        ("C003", 2, 50, 15.0, 1, 0),
        ("C003", 3, 50, 15.0, 1, 1),

        ("C004", 1, 45, 8.0, 0, 0),
        ("C004", 2, 45, 8.0, 0, 1),

        ("C005", 1, 30, 3.0, 1, 1),
        ("C005", 2, 30, 3.0, 1, 1),
        ("C005", 3, 30, 3.0, 1, 1),

        ("C006", 1, 60, 20.0, 0, 1),
        ("C006", 2, 60, 20.0, 0, 1),
    ]

    df = prepare_longitudinal_data(spark, data)
    report = run_validation(df)

    assert_rule_result(
        report["LG-DQ-005"],
        eligible=9,
        excluded=6,
        valid=5,
        invalid=4,
        unevaluable=0,
        status="FAILED",
    )


def test_longitudinal_missing_values(spark):
    """TC-NEG-011: Detect unevaluable comparisons."""

    data = [
        ("C001", 1, 40, 10.0, 1, 1),
        ("C001", 2, None, 10.0, 1, 1),

        ("C002", 1, 35, 5.0, 0, 1),
        ("C002", 2, 35, None, 0, 1),

        ("C003", 1, 50, 15.0, 1, 1),
        ("C003", 2, 50, 15.0, None, 1),

        ("C004", 1, 45, 8.0, 0, None),
        ("C004", 2, 45, 8.0, 0, 1),

        ("C005", 1, 30, 3.0, 1, 1),
        ("C005", 2, 30, 3.0, 1, 1),

        ("C006", 1, 60, 20.0, 0, 1),
    ]

    df = prepare_longitudinal_data(spark, data)
    report = run_validation(df)

    assert_rule_result(
        report["LG-DQ-001"],
        eligible=5,
        excluded=6,
        valid=5,
        invalid=0,
        unevaluable=0,
        status="PASSED",
    )

    for rule_id in [
        "LG-DQ-002",
        "LG-DQ-003",
        "LG-DQ-004",
        "LG-DQ-005",
    ]:
        assert_rule_result(
            report[rule_id],
            eligible=5,
            excluded=6,
            valid=4,
            invalid=0,
            unevaluable=1,
            status="FAILED",
        )


def test_no_eligible_longitudinal_observations(spark):
    """TC-NEG-012: Handle single-observation customers."""

    data = [
        ("C001", 1, 40, 10.0, 1, 1),
        ("C002", 1, 35, 5.0, 0, 1),
        ("C003", 1, 50, 15.0, 1, 1),
        ("C004", 1, 45, 8.0, 0, 1),
        ("C005", 1, 30, 3.0, 1, 1),
    ]

    df = prepare_longitudinal_data(spark, data)
    report = run_validation(df)

    for result in report.values():
        assert_rule_result(
            result,
            eligible=0,
            excluded=5,
            valid=0,
            invalid=0,
            unevaluable=0,
            status="NOT_APPLICABLE",
        )