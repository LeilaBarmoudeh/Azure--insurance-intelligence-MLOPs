from src.data_quality.validators import validate_unique_key
from config.validation_config import PRIMARY_KEY_COLUMNS


def test_composite_key_violations(spark):
    """TC-NEG-002: Detect missing and duplicate composite keys."""

    data = [
        ("C001", "1"),
        ("C001", "1"),
        ("C001", "1"),
        ("C002", "2"),
        ("C002", "2"),
        ("C003", "1"),
        ("C003", "2"),
        (None, "1"),
        ("C004", None),
        ("", "3"),
    ]

    df = spark.createDataFrame(
        data,
        ["PolID", "year"]
    )

    results = validate_unique_key(
        df,
        PRIMARY_KEY_COLUMNS
    )

    assert results["missing_key_rows"] == 3
    assert results["duplicate_key_groups"] == 2
    assert results["excess_duplicate_rows"] == 3
    assert results["is_valid"] is False