import csv
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    xxhash64,
    col,
    sum as spark_sum,
    count
)
from delta import configure_spark_with_delta_pip


BASE_PATH = Path(__file__).resolve().parent.parent

TABLES = ["customers", "transactions", "exchange_rates"]
REPORT_DIR = BASE_PATH / "reports"
REPORT_PATH = REPORT_DIR / "bronze_reconciliation.csv"

def calculate_hash_total(df):
    columns = sorted(df.columns)

    row_hashes = df.select(
        xxhash64(*[col(column) for column in columns])
        .cast("decimal(38,0)")
        .alias("row_hash")
    )

    result = row_hashes.agg(
        spark_sum("row_hash").alias("hash_total")
    )

    return result.first()["hash_total"]


def calculate_amount_total(df):
    result = df.agg(
        count("amount").alias("amount_count"),
        spark_sum("amount").alias("total_amount")
    )

    return result.first()


def main():
    builder = (
        SparkSession.builder
        .appName("NeoLedgerBronzeReconciliation")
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
        report_rows = []
        print("\nBRONZE DATA RECONCILIATION")
        print("=" * 60)

        for table_name in TABLES:

            local_path = (
                BASE_PATH / "data" / "processed" / "bronze" / table_name
            )

            azure_path = (
                BASE_PATH / "data" / "azure_validation"
                / "bronze" / table_name
            )

            local_df = spark.read.format("delta").load(str(local_path))
            azure_df = spark.read.format("delta").load(str(azure_path))

            # 1. Row count reconciliation
            local_count = local_df.count()
            azure_count = azure_df.count()

            count_status = (
                "MATCH" if local_count == azure_count else "MISMATCH"
            )

            # 2. Hash total reconciliation
            local_hash = calculate_hash_total(local_df)
            azure_hash = calculate_hash_total(azure_df)

            hash_status = (
                "MATCH" if local_hash == azure_hash else "MISMATCH"
            )
            report_row = {
                "table_name": table_name,
                "local_count": local_count,
                "azure_count": azure_count,
                "count_status": count_status,
                "local_hash": local_hash,
                "azure_hash": azure_hash,
                "hash_status": hash_status,
                "local_amount": None,
                "azure_amount": None,
                "amount_status": "NOT_APPLICABLE"
            }

            print(f"\nTABLE: {table_name.upper()}")
            print("-" * 60)

            print("\nROW COUNT RECONCILIATION")
            print(f"Local count: {local_count}")
            print(f"Azure count: {azure_count}")
            print(f"Count status: {count_status}")

            print("\nHASH RECONCILIATION")
            print(f"Local hash total: {local_hash}")
            print(f"Azure hash total: {azure_hash}")
            print(f"Hash status: {hash_status}")

            # 3. Amount total reconciliation (transactions only)
            if table_name == "transactions":

                local_amount = calculate_amount_total(local_df)
                azure_amount = calculate_amount_total(azure_df)

                amount_status = (
                    "MATCH"
                    if (
                        local_amount["amount_count"]
                        == azure_amount["amount_count"]
                        and local_amount["total_amount"]
                        == azure_amount["total_amount"]
                    )
                    else "MISMATCH"
                )

                report_row["local_amount"] = local_amount["total_amount"]
                report_row["azure_amount"] = azure_amount["total_amount"]
                report_row["amount_status"] = amount_status

                print("\nAMOUNT RECONCILIATION")
                print(
                    f"Local amount count: "
                    f"{local_amount['amount_count']}"
                )
                print(
                    f"Azure amount count: "
                    f"{azure_amount['amount_count']}"
                )
                print(
                    f"Local total amount: "
                    f"{local_amount['total_amount']}"
                )
                print(
                    f"Azure total amount: "
                    f"{azure_amount['total_amount']}"
                )
                print(f"Amount status: {amount_status}")

            report_rows.append(report_row)
        print("\n" + "=" * 60)
        print("BRONZE RECONCILIATION COMPLETED")

        REPORT_DIR.mkdir(parents=True, exist_ok=True)

        with open(REPORT_PATH, "w", newline="") as csv_file:
            fieldnames = [
                "table_name",
                "local_count",
                "azure_count",
                "count_status",
                "local_hash",
                "azure_hash",
                "hash_status",
                "local_amount",
                "azure_amount",
                "amount_status"
            ]

            writer = csv.DictWriter(csv_file, fieldnames=fieldnames)

            writer.writeheader()
            writer.writerows(report_rows)

        print(f"\nReconciliation report saved to: {REPORT_PATH}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()