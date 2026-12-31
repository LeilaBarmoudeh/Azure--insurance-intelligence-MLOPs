from src.data_quality.validators import validate_business_rules
from config.validation_config import ACTIVE_BUSINESS_RULES


COLUMNS = [
    "Age_client",
    "Client_Seniority",
    "NClaims1",
    "Claims1",
    "Claims2",
    "Types",
]


def test_business_rule_violations(spark):
    """TC-NEG-006: Detect inconsistent business information."""

    data = [
        ("26", "32.1396", "1", "100", "0", "2"),
        ("30", "35", "1", "200", "0", "2"),
        ("40", "10", "0", "100", "0", "2"),
        ("45", "15", "1", "100", "0", "1"),
        ("50", "20", "0", "0", "200", "1"),
        ("35", "10", "0", "0", "0", "1"),
        ("60", "30", "1", "200", "100", "4"),
        ("29", "5", "0", "0", "0", "1"),
    ]

    df = spark.createDataFrame(data, COLUMNS)

    results = validate_business_rules(
        df,
        ACTIVE_BUSINESS_RULES,
    )

    report = {
        result["rule_id"]: result
        for result in results
    }

    expected = {
        "BR-DQ-001": 2,
        "BR-DQ-002": 1,
        "BR-DQ-004": 2,
    }

    assert set(report) == set(expected)

    for rule_id, invalid_count in expected.items():
        assert report[rule_id]["invalid_count"] == invalid_count
        assert report[rule_id]["unevaluable_count"] == 0
        assert report[rule_id]["status"] == "FAILED"


def test_business_rules_with_missing_values(spark):
    """TC-NEG-007: Detect unevaluable business conditions."""

    data = [
        (None, "10", "1", "100", "0", "2"),
        ("40", None, "1", "100", "0", "2"),
        (None, None, "1", "100", "0", "2"),
        ("40", "10", None, "100", "0", "2"),
        ("40", "10", "0", None, "0", "2"),
        ("40", "10", "1", "100", "0", None),
        ("40", "10", "1", "0", None, "1"),
        ("40", "10", "0", "0", "0", "1"),
    ]

    df = spark.createDataFrame(data, COLUMNS)

    results = validate_business_rules(
        df,
        ACTIVE_BUSINESS_RULES,
    )

    report = {
        result["rule_id"]: result
        for result in results
    }

    expected = {
        "BR-DQ-001": 3,
        "BR-DQ-002": 2,
        "BR-DQ-004": 2,
    }

    assert set(report) == set(expected)

    for rule_id, unevaluable_count in expected.items():
        assert report[rule_id]["invalid_count"] == 0
        assert report[rule_id]["unevaluable_count"] == unevaluable_count
        assert report[rule_id]["status"] == "FAILED"


def test_fractional_seniority_regression(spark):
    """DEF-003: Verify fractional seniority comparisons."""

    data = [
        ("26", "32.1396"),
        ("40", "40.0"),
        ("26", "26.0001"),
        ("30", "29.9999"),
    ]

    df = spark.createDataFrame(
        data,
        ["Age_client", "Client_Seniority"],
    )

    seniority_rule = [
        rule
        for rule in ACTIVE_BUSINESS_RULES
        if rule["rule_id"] == "BR-DQ-001"
    ]

    assert len(seniority_rule) == 1

    results = validate_business_rules(
        df,
        seniority_rule,
    )

    assert len(results) == 1
    assert results[0]["invalid_count"] == 2
    assert results[0]["unevaluable_count"] == 0
    assert results[0]["status"] == "FAILED"