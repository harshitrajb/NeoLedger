
from pathlib import Path

from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


# Locate the downloaded Azure customers table.
TABLE_PATH = (
    Path(__file__).resolve().parent.parent
    / "data"
    / "azure_validation"
    / "exchange_rates"
)


def main():
    builder = (
        SparkSession.builder
        .appName("NeoLedgerAzureDeltaValidation")
        .master("local[2]")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.driver.memory", "2g")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()

    try:
        print("Reading Azure customers Delta table...")

        customers = spark.read.format("delta").load(
            str(TABLE_PATH)
        )

        print("\nCUSTOMER COUNT:", customers.count())

        print("\nCUSTOMER SCHEMA:")
        customers.printSchema()

        print("\nSAMPLE RECORDS:")
        customers.show(5, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
