
import sys
from pathlib import Path
from decimal import Decimal

import pytest

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DecimalType,
)

# Make the project's src folder available for imports.
sys.path.insert(
    0,
    str(Path(__file__).resolve().parents[1] / "src")
)

from hash_reconciliation import build_hash_reconciliation



@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .appName("NeoLedgerHashReconciliationTests")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture
def transaction_schema():
    return StructType([
        StructField("transaction_id", StringType(), False),
        StructField("amount", DecimalType(18, 2), False),
    ])


def test_hash_reconciliation_passes(spark, transaction_schema):
    raw = spark.createDataFrame(
        [
            ("TXN001", Decimal("100.00")),
            ("TXN002", Decimal("50.00")),
        ],
        transaction_schema,
    )

    valid = spark.createDataFrame(
        [
            ("TXN001", Decimal("100.00")),
        ],
        transaction_schema,
    )

    quarantine = spark.createDataFrame(
        [
            ("TXN002", Decimal("50.00")),
        ],
        transaction_schema,
    )

    report = build_hash_reconciliation(
        raw,
        valid,
        quarantine,
        "transactions",
    )

    assert report["hash_check"] is True


def test_hash_reconciliation_detects_changed_record(
    spark,
    transaction_schema,
):
    raw = spark.createDataFrame(
        [
            ("TXN001", Decimal("100.00")),
            ("TXN002", Decimal("50.00")),
        ],
        transaction_schema,
    )

    valid = spark.createDataFrame(
        [
            ("TXN001", Decimal("100.00")),
        ],
        transaction_schema,
    )

    # Same amount and row count, but the transaction ID has changed.
    quarantine = spark.createDataFrame(
        [
            ("TXN999", Decimal("50.00")),
        ],
        transaction_schema,
    )

    report = build_hash_reconciliation(
        raw,
        valid,
        quarantine,
        "transactions",
    )

    assert report["hash_check"] is False
