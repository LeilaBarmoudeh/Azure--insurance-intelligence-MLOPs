def test_spark_environment(spark):
    """Verify that the shared Spark session works."""

    data = [
        ("C001", 1, 1),
        ("C002", 1, 0),
        ("C003", 1, 1),
        ("C004", 1, 0),
        ("C005", 1, 1),
    ]

    df = spark.createDataFrame(
        data,
        ["PolID", "year", "Retention"]
    )

    assert df.count() == 5
    assert df.filter("Retention = 0").count() == 2
    assert spark.sparkContext.master == "local[2]"