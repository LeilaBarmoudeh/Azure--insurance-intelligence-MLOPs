from src.data_quality.validators import validate_data_validity

from config.validation_config import (
    EXPECTED_SCHEMA,
    DOMAIN_RULES,
    RANGE_RULES,
)


def test_domain_validation(spark):
    """TC-NEG-004: Detect invalid categorical values."""

    data = [
        ("1", "1", "1", "1"),
        ("2", "0", "0", "2"),
        ("3", "2", "1", "3"),
        ("6", "1", "1", "4"),
        ("0", "0", "1", "1"),
        ("4", "-1", "0", "2"),
        ("5", "1", "2", "3"),
        ("1", "0", "1", "5"),
    ]

    columns = ["year", "gender", "Retention", "Types"]

    df = spark.createDataFrame(data, columns)

    domain_rules = {
        col: DOMAIN_RULES[col]
        for col in columns
    }

    schema = {
        col: EXPECTED_SCHEMA[col]
        for col in columns
    }

    results = validate_data_validity(
        df,
        domain_rules,
        {},
        schema,
    )

    report = {
        result["column_name"]: result
        for result in results
    }

    expected = {
        "year": 2,
        "gender": 2,
        "Retention": 1,
        "Types": 1,
    }

    assert len(results) == 4
    assert set(report) == set(expected)

    for column, invalid_count in expected.items():
        assert report[column]["invalid_count"] == invalid_count
        assert report[column]["status"] == "FAILED"


def test_range_validation(spark):
    """TC-NEG-005: Detect invalid numerical values."""

    data = [
        ("35", "10.5", "100", "120"),
        ("0", "5.2", "0", "100"),
        ("-5", "8.3", "50", "90"),
        ("40", "-1", "100", "110"),
        ("50", None, "200", "130"),
        ("29", "NaN", "50", "80"),
        ("61", "Infinity", "100", "140"),
        ("45", "12", "-100", "100"),
        ("38", "8", "0", "-10"),
        ("42", "9", "50", "Infinity"),
        ("30", "0", "0", "0"),
        ("25", "2", "100", "70"),
    ]

    columns = [
        "Age_client",
        "Client_Seniority",
        "Claims1",
        "Car_power_M",
    ]

    df = spark.createDataFrame(data, columns)

    range_rules = {
        col: RANGE_RULES[col]
        for col in columns
    }

    schema = {
        col: EXPECTED_SCHEMA[col]
        for col in columns
    }

    results = validate_data_validity(
        df,
        {},
        range_rules,
        schema,
    )

    report = {
        result["column_name"]: result
        for result in results
    }

    expected = {
        "Age_client": 2,
        "Client_Seniority": 4,
        "Claims1": 1,
        "Car_power_M": 2,
    }

    assert len(results) == 4
    assert set(report) == set(expected)

    for column, invalid_count in expected.items():
        assert report[column]["invalid_count"] == invalid_count
        assert report[column]["status"] == "FAILED"


def test_valid_range_boundaries(spark):
    """Verify that valid minimum values are accepted."""

    data = [
        ("1", "0", "0", "0"),
        ("35", "10.5", "100", "120"),
    ]

    columns = [
        "Age_client",
        "Client_Seniority",
        "Claims1",
        "Car_power_M",
    ]

    df = spark.createDataFrame(data, columns)

    results = validate_data_validity(
        df,
        {},
        {col: RANGE_RULES[col] for col in columns},
        {col: EXPECTED_SCHEMA[col] for col in columns},
    )

    assert len(results) == 4

    for result in results:
        assert result["invalid_count"] == 0
        assert result["status"] == "PASSED"