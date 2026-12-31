import os
import sys

# Ensure Spark uses the virtual environment
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

print("Python interpreter:", sys.executable)

spark = (
    SparkSession.builder
    .appName("InsuranceLocalSparkTest")
    .master("local[2]")
    .config("spark.ui.enabled", "false")
    .config("spark.pyspark.python", sys.executable)
    .config("spark.python.worker.faulthandler.enabled", "true")
    .config("spark.sql.execution.pyspark.udf.faulthandler.enabled", "true")
    .getOrCreate()
)

try:
    print("Spark version:", spark.version)
    print("Spark master:", spark.sparkContext.master)

    # Test 1: Spark JVM execution
    assert spark.range(5).count() == 5
    print("Spark JVM Test PASSED!")

    # Test 2: Python worker execution
    data = [
        ("C001", 1, 1),
        ("C002", 1, 0),
        ("C003", 1, 1),
        ("C004", 1, 0),
        ("C005", 1, 1)
    ]

    columns = ["PolID", "year", "Retention"]

    df = spark.createDataFrame(data, columns)

    df.show()

    total_records = df.count()

    churned_customers = df.filter(
        F.col("Retention") == 0
    ).count()

    assert total_records == 5
    assert churned_customers == 2
    assert spark.sparkContext.master == "local[2]"

    print("Total records:", total_records)
    print("Churned customers:", churned_customers)
    print("Local Spark Environment Test PASSED!")

finally:
    spark.stop()