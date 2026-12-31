
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def create_spark_session():
    builder = (
        SparkSession.builder
        .appName("NeoLedgerDeltaCheck")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )

    return configure_spark_with_delta_pip(builder).getOrCreate()


def main():
    spark = create_spark_session()

    test_path = str(
        Path("data/processed/delta_test").resolve()
    )

    data = [
        (1, "Alice", 1000.00),
        (2, "Bob", 2500.00),
        (3, "Charlie", 1800.00),
    ]

    dataframe = spark.createDataFrame(
        data,
        ["customer_id", "customer_name", "balance"],
    )

    dataframe.write.format("delta").mode("overwrite").save(test_path)

    delta_dataframe = spark.read.format("delta").load(test_path)

    print("\nDELTA TABLE TEST")
    delta_dataframe.show()

    print("Delta table record count:", delta_dataframe.count())
    print("Delta Lake test completed successfully!")

    spark.stop()


if __name__ == "__main__":
    main()
