from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
from reconciliation_report import save_reconciliation_report

from data_quality import (
    validate_customers,
    validate_transactions,
    build_reconciliation,
    print_reconciliation,
)

from exchange_rate_quality import validate_exchange_rates

from gx_quality import validate_with_gx

from hash_reconciliation import (
    build_hash_reconciliation,
    print_hash_reconciliation,
)


PROJECT_ROOT = Path(__file__).resolve().parent.parent

RAW_DIR = PROJECT_ROOT / "data" / "raw"
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"

CUSTOMERS_FILE = RAW_DIR / "customers.csv"
TRANSACTIONS_FILE = RAW_DIR / "transactions.csv"
EXCHANGE_RATES_FILE = RAW_DIR / "ecb_exchange_rates.csv"


def create_spark_session():
    builder = (
        SparkSession.builder
        .appName("NeoLedger")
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


def write_delta(dataframe, output_path):
    (
        dataframe.write
        .format("delta")
        .mode("overwrite")
        .save(str(output_path))
    )


def read_raw_data(spark):
    customers = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(CUSTOMERS_FILE))
    )

    transactions = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(TRANSACTIONS_FILE))
    )

    transactions = transactions.withColumn(
        "amount",
        F.col("amount").cast(DecimalType(18, 2))
    )

    return customers, transactions


def read_exchange_rates(spark):
    exchange_rates = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(EXCHANGE_RATES_FILE))
    )

    exchange_rates = (
        exchange_rates
        .withColumn(
            "OBS_VALUE",
            F.col("OBS_VALUE").cast(DecimalType(18, 6)),
        )
        .withColumn(
            "TIME_PERIOD",
            F.to_date("TIME_PERIOD"),
        )
    )

    return exchange_rates


def write_bronze(customers, transactions, exchange_rates):
    write_delta(
        customers,
        PROCESSED_DIR / "bronze" / "customers"
    )

    write_delta(
        transactions,
        PROCESSED_DIR / "bronze" / "transactions"
    )

    write_delta(
        exchange_rates,
        PROCESSED_DIR / "bronze" / "exchange_rates"
    )

    print("BRONZE layer created in Delta format")


def write_quarantine(customers, transactions, exchange_rates):
    write_delta(
        customers,
        PROCESSED_DIR / "quarantine" / "customers"
    )

    write_delta(
        transactions,
        PROCESSED_DIR / "quarantine" / "transactions"
    )

    write_delta(
        exchange_rates,
        PROCESSED_DIR / "quarantine" / "exchange_rates"
    )

    print("QUARANTINE records saved in Delta format")


def write_silver(customers, transactions, exchange_rates):
    # Remove synthetic email addresses from Silver.
    clean_customers = customers.drop("email")

    write_delta(
        clean_customers,
        PROCESSED_DIR / "silver" / "customers"
    )

    write_delta(
        transactions,
        PROCESSED_DIR / "silver" / "transactions"
    )

    write_delta(
        exchange_rates,
        PROCESSED_DIR / "silver" / "exchange_rates"
    )

    print("SILVER layer created in Delta format")

    return clean_customers, transactions, exchange_rates


def create_gold(customers, transactions):
    transaction_summary = (
        transactions
        .groupBy("customer_id", "currency")
        .agg(
            F.count("*").alias("transaction_count"),
            F.round(F.sum("amount"), 2).alias(
                "total_transaction_amount"
            ),
            F.countDistinct("transaction_type").alias(
                "transaction_types"
            )
        )
    )

    customer_summary = (
        transaction_summary
        .join(customers, on="customer_id", how="inner")
        .fillna({
            "transaction_count": 0,
            "total_transaction_amount": 0,
            "transaction_types": 0
        })
    )

    write_delta(
        customer_summary,
        PROCESSED_DIR / "gold" / "customer_summary"
    )

    print("GOLD layer created in Delta format")

    return customer_summary


def main():
    print("Starting NeoLedger ETL pipeline...")

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        # 1. Read source data.
        raw_customers, raw_transactions = read_raw_data(spark)
        exchange_rates_raw = read_exchange_rates(spark)

        # 2. Save original source records in Bronze.
        write_bronze(
            raw_customers,
            raw_transactions,
            exchange_rates_raw,
        )

        # 3. Validate customer and transaction records.
        valid_customers, rejected_customers = validate_customers(
            raw_customers
        )

        valid_transactions, rejected_transactions = (
            validate_transactions(
                raw_transactions,
                valid_customers,
            )
        )

        # 4. Validate ECB exchange-rate records.
        valid_exchange_rates, rejected_exchange_rates = (
            validate_exchange_rates(exchange_rates_raw)
        )

        # 5. Save rejected records separately.
        write_quarantine(
            rejected_customers,
            rejected_transactions,
            rejected_exchange_rates,
        )

        # 6. Reconcile customer and transaction records.
        reports = [
            build_reconciliation(
                raw_customers,
                valid_customers,
                rejected_customers,
                "CUSTOMERS",
            ),
            build_reconciliation(
                raw_transactions,
                valid_transactions,
                rejected_transactions,
                "TRANSACTIONS",
                amount_column="amount",
            ),
        ]

        print_reconciliation(reports)

        # 7. Reconcile customer and transaction fingerprints.
        hash_reports = [
            build_hash_reconciliation(
                raw_customers,
                valid_customers,
                rejected_customers,
                "CUSTOMERS",
            ),
            build_hash_reconciliation(
                raw_transactions,
                valid_transactions,
                rejected_transactions,
                "TRANSACTIONS",
            ),
        ]

        print_hash_reconciliation(hash_reports)
        # Save reconciliation results as a JSON report.
        save_reconciliation_report(reports, hash_reports)

        # 8. Run Great Expectations quality gates.
        print("\n" + "=" * 50)
        print("GREAT EXPECTATIONS QUALITY GATES")
        print("=" * 50)

        validate_with_gx(valid_customers, "customers")
        validate_with_gx(valid_transactions, "transactions")
        validate_with_gx(valid_exchange_rates, "exchange_rates")

        print("\nAll Great Expectations quality gates passed.")

        # 9. Write verified records to Silver.
        (
            clean_customers,
            clean_transactions,
            clean_exchange_rates,
        ) = write_silver(
            valid_customers,
            valid_transactions,
            valid_exchange_rates,
        )

        # 10. Build Gold analytics.
        gold_summary = create_gold(
            clean_customers,
            clean_transactions,
        )

        # 11. Print pipeline summary.
        print("\n" + "=" * 40)
        print("NEOLEDGER PIPELINE SUMMARY")
        print("=" * 40)

        print(f"Bronze customers: {raw_customers.count()}")
        print(f"Bronze exchange rates: {exchange_rates_raw.count()}")
        print(f"Bronze transactions: {raw_transactions.count()}")

        print(f"Silver customers: {clean_customers.count()}")
        print(f"Silver transactions: {clean_transactions.count()}")
        print(f"Silver exchange rates: {clean_exchange_rates.count()}")

        print(f"Quarantined exchange rates: {rejected_exchange_rates.count()}")

        print(f"Gold summary records: {gold_summary.count()}")

        print("\nGold customer summary:")
        gold_summary.show(10, truncate=False)

        print("\nNeoLedger ETL completed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()