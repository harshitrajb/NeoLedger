
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    StringType,
    StructField,
    StructType,
)

sys.path.insert(
    0,
    str(Path(__file__).resolve().parent.parent / "src"),
)

from exchange_rate_quality import validate_exchange_rates


def create_spark():
    return (
        SparkSession.builder
        .master("local[2]")
        .appName("NeoLedgerExchangeRateTests")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


def create_exchange_rate_dataframe(spark, rows):
    schema = StructType([
        StructField("CURRENCY", StringType(), True),
        StructField("CURRENCY_DENOM", StringType(), True),
        StructField("TIME_PERIOD", DateType(), True),
        StructField("OBS_VALUE", DecimalType(18, 6), True),
        StructField("OBS_STATUS", StringType(), True),
    ])

    return spark.createDataFrame(rows, schema)


def test_valid_exchange_rate_passes():
    spark = create_spark()

    try:

        from datetime import date
        from decimal import Decimal

        rows = [
            ("USD", "EUR", date(2026, 12, 1), Decimal("1.160000"), "A"),
        ]

        dataframe = create_exchange_rate_dataframe(spark, rows)

        valid, quarantine = validate_exchange_rates(dataframe)

        assert valid.count() == 1
        assert quarantine.count() == 0

    finally:
        spark.stop()


def test_invalid_exchange_rate_is_quarantined():
    spark = create_spark()

    try:
        from datetime import date
        from decimal import Decimal

        rows = [
            ("USD", "EUR", date(2026, 12, 1), Decimal("0.000000"), "A"),
        ]

        dataframe = create_exchange_rate_dataframe(spark, rows)

        valid, quarantine = validate_exchange_rates(dataframe)

        assert valid.count() == 0
        assert quarantine.count() == 1

    finally:
        spark.stop()


def test_non_eur_denominator_is_quarantined():
    spark = create_spark()

    try:
        from datetime import date
        from decimal import Decimal

        rows = [
            ("USD", "GBP", date(2026, 12, 1), Decimal("1.160000"), "A"),
        ]

        dataframe = create_exchange_rate_dataframe(spark, rows)

        valid, quarantine = validate_exchange_rates(dataframe)

        assert valid.count() == 0
        assert quarantine.count() == 1

    finally:
        spark.stop()


def test_unsupported_currency_is_quarantined():
    spark = create_spark()

    try:
        from datetime import date
        from decimal import Decimal

        rows = [
            ("JPY", "EUR", date(2026, 12, 1), Decimal("180.000000"), "A"),
        ]

        dataframe = create_exchange_rate_dataframe(spark, rows)

        valid, quarantine = validate_exchange_rates(dataframe)

        assert valid.count() == 0
        assert quarantine.count() == 1

    finally:
        spark.stop()


def test_duplicate_currency_date_is_quarantined():
    spark = create_spark()

    try:
        from datetime import date
        from decimal import Decimal

        rows = [
            ("USD", "EUR", date(2026, 12, 1), Decimal("1.160000"), "A"),
            ("USD", "EUR", date(2026, 12, 1), Decimal("1.160000"), "A"),
        ]

        dataframe = create_exchange_rate_dataframe(spark, rows)

        valid, quarantine = validate_exchange_rates(dataframe)

        assert valid.count() == 0
        assert quarantine.count() == 2

    finally:
        spark.stop()