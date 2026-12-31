import pytest

from src.data_quality.validators import calculate_completeness


def test_completeness_with_missing_values(spark):
    """TC-NEG-001: Detect missing and empty values."""

    data = [
        ("C001", "1", "35"),
        ("C002", "2", None),
        (None, "3", ""),
        ("C004", "4", " "),
        ("C005", "5", "42"),
    ]

    df = spark.createDataFrame(
        data,
        ["PolID", "year", "Age_client"]
    )

    results = calculate_completeness(df)

    report = {
        result["column_name"]: result
        for result in results
    }

    expected = {
        "PolID": (1, 80.0),
        "year": (0, 100.0),
        "Age_client": (3, 40.0),
    }

    assert len(results) == 3
    assert set(report) == set(expected)

    for column, (missing_count, completeness_pct) in expected.items():

        assert report[column]["total_rows"] == 5

        assert report[column]["missing_count"] == missing_count

        assert report[column]["completeness_pct"] == pytest.approx(
            completeness_pct
        )