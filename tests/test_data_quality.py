import sys
from pathlib import Path
from decimal import Decimal

import pytest

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DecimalType
)

# Make the src folder available for imports.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from data_quality import (
    validate_customers,
    validate_transactions,
    build_reconciliation
)


@pytest.fixture(scope="session")
def spark():
    """Create one Spark session for the test suite."""

    session = (
        SparkSession.builder
        .appName("NeoLedgerDataQualityTests")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture
def customer_data(spark):
    """Create valid and invalid customer records."""

    schema = StructType([
        StructField("customer_id", StringType(), True),
        StructField("first_name", StringType(), True),
        StructField("last_name", StringType(), True),
        StructField("country", StringType(), True),
        StructField("email", StringType(), True)
    ])

    records = [
        ("CUST001", "Alice", "Smith", "Italy", "alice@example.com"),
        ("CUST002", "Bob", "Jones", None, "bob@example.com")
    ]

    return spark.createDataFrame(records, schema)


@pytest.fixture
def transaction_data(spark):
    """Create valid and invalid transaction records."""

    schema = StructType([
        StructField("transaction_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("amount", DecimalType(18, 2), True),
        StructField("currency", StringType(), True),
        StructField("transaction_type", StringType(), True),
        StructField("transaction_status", StringType(), True),
        StructField("transaction_timestamp", StringType(), True)
    ])

    records = [
        (
            "TXN001", "CUST001", Decimal("100.00"),
            "EUR", "DEBIT", "SUCCESS", "2026-12-01 10:00:00"
        ),
        (
            "TXN002", "CUST001", Decimal("-50.00"),
            "EUR", "DEBIT", "SUCCESS", "2026-12-01 11:00:00"
        ),
        (
            "TXN003", "CUST001", Decimal("75.00"),
            "EUR", "INVALID_TYPE", "SUCCESS", "2026-12-01 12:00:00"
        ),
        (
            "TXN004", "UNKNOWN", Decimal("25.00"),
            "EUR", "CREDIT", "SUCCESS", "2026-12-01 13:00:00"
        )
    ]

    return spark.createDataFrame(records, schema)


def test_customer_validation(spark, customer_data):
    valid, quarantine = validate_customers(customer_data)

    assert valid.count() == 1
    assert quarantine.count() == 1

    rejected = quarantine.first()

    assert rejected["customer_id"] == "CUST002"
    assert "Missing country" in rejected["rejection_reason"]


def test_transaction_validation(
    spark,
    customer_data,
    transaction_data
):
    valid_customers, _ = validate_customers(customer_data)

    valid, quarantine = validate_transactions(
        transaction_data,
        valid_customers
    )

    assert valid.count() == 1
    assert quarantine.count() == 3

    reasons = [
        row["rejection_reason"]
        for row in quarantine.select("rejection_reason").collect()
    ]

    assert any("Amount must be greater than zero" in r for r in reasons)
    assert any("Invalid transaction_type" in r for r in reasons)
    assert any("Customer does not exist" in r for r in reasons)



def test_reconciliation(spark):
    schema = StructType([
        StructField("transaction_id", StringType(), False),
        StructField("amount", DecimalType(18, 2), False),
        StructField("currency", StringType(), False),
    ])

    raw = spark.createDataFrame([
        ("TXN001", Decimal("100.00"), "EUR"),
        ("TXN002", Decimal("50.00"), "USD"),
        ("TXN003", Decimal("25.00"), "EUR"),
    ], schema)

    valid = spark.createDataFrame([
        ("TXN001", Decimal("100.00"), "EUR"),
    ], schema)

    quarantine = spark.createDataFrame([
        ("TXN002", Decimal("50.00"), "USD"),
        ("TXN003", Decimal("25.00"), "EUR"),
    ], schema)

    report = build_reconciliation(
        raw,
        valid,
        quarantine,
        "TEST_TRANSACTIONS",
        amount_column="amount",
    )

    # Verify record counts.
    assert report["raw_count"] == 3
    assert report["valid_count"] == 1
    assert report["quarantine_count"] == 2
    assert report["count_check"] is True

    # Verify EUR reconciliation.
    eur = report["amounts_by_currency"]["EUR"]

    assert eur["raw_amount"] == "125.00"
    assert eur["valid_amount"] == "100.00"
    assert eur["quarantine_amount"] == "25.00"
    assert eur["amount_difference"] == "0.00"
    assert eur["amount_check"] is True

    # Verify USD reconciliation.
    usd = report["amounts_by_currency"]["USD"]

    assert usd["raw_amount"] == "50.00"
    assert usd["valid_amount"] == "0"
    assert usd["quarantine_amount"] == "50.00"
    assert usd["amount_difference"] == "0.00"
    assert usd["amount_check"] is True

    assert report["amount_check"] is True