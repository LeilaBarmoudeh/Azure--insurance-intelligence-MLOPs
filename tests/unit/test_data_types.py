from src.data_quality.validators import validate_data_types
from config.validation_config import EXPECTED_SCHEMA


def test_invalid_data_types(spark):
    """TC-NEG-003: Detect invalid data type conversions."""

    data = [
        ("C001", "1", "35", "10.5"),
        ("C002", "2", "invalid", "5.2"),
        ("C003", "invalid", "42", "8.3"),
        ("C004", "3", "unknown", "12.1"),
        ("C005", "4", "50", "invalid"),
        ("C006", "5", "29", "0.5"),
        ("C007", "1", "61", "20.75"),
    ]

    columns = [
        "PolID",
        "year",
        "Age_client",
        "Client_Seniority"
    ]

    df = spark.createDataFrame(data, columns)

    schema = {
        column: EXPECTED_SCHEMA[column]
        for column in columns
    }

    results = validate_data_types(df, schema)

    report = {
        result["column_name"]: result
        for result in results
    }

    expected = {
        "PolID": 0,
        "year": 1,
        "Age_client": 2,
        "Client_Seniority": 1,
    }

    assert len(results) == 4
    assert set(report) == set(expected)

    for column, invalid_count in expected.items():

        assert report[column]["invalid_count"] == invalid_count

        expected_status = (
            "PASSED" if invalid_count == 0 else "FAILED"
        )

        assert report[column]["status"] == expected_status