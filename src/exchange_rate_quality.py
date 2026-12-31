
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


VALID_CURRENCIES = ["CHF", "GBP", "INR", "USD"]


def validate_exchange_rates(
    exchange_rates: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    """
    Validate ECB exchange-rate records.

    Returns:
        valid_rates: clean exchange-rate records
        quarantine_rates: records that failed validation
    """

    # Keep only the columns required by NeoLedger.
    selected = exchange_rates.select(
        "CURRENCY",
        "CURRENCY_DENOM",
        "TIME_PERIOD",
        "OBS_VALUE",
        "OBS_STATUS",
    )

    # Standardise text fields.
    selected = (
        selected
        .withColumn("CURRENCY", F.upper(F.trim("CURRENCY")))
        .withColumn(
            "CURRENCY_DENOM",
            F.upper(F.trim("CURRENCY_DENOM")),
        )
        .withColumn(
            "OBS_STATUS",
            F.upper(F.trim("OBS_STATUS")),
        )
    )

    # Identify invalid records.
    invalid_condition = (
        F.col("CURRENCY").isNull()
        | (~F.col("CURRENCY").isin(VALID_CURRENCIES))
        | F.col("CURRENCY_DENOM").isNull()
        | (F.col("CURRENCY_DENOM") != "EUR")
        | F.col("TIME_PERIOD").isNull()
        | F.col("OBS_VALUE").isNull()
        | (F.col("OBS_VALUE") <= 0)
        | F.col("OBS_STATUS").isNull()
        | (F.col("OBS_STATUS") == "")
    )

    # Count records sharing the same currency and date.
    duplicate_window = Window.partitionBy(
        "CURRENCY",
        "TIME_PERIOD",
    )

    selected = selected.withColumn(
        "_duplicate_count",
        F.count("*").over(duplicate_window),
    )

    duplicate_condition = F.col("_duplicate_count") > 1

    # Build a readable reason for each rejected record.
    selected = selected.withColumn(
        "quarantine_reason",
        F.concat_ws(
            "; ",
            F.when(F.col("CURRENCY").isNull(), "Missing currency"),
            F.when(
                ~F.col("CURRENCY").isin(VALID_CURRENCIES),
                "Unsupported currency",
            ),
            F.when(
                F.col("CURRENCY_DENOM").isNull()
                | (F.col("CURRENCY_DENOM") != "EUR"),
                "Invalid currency denominator",
            ),
            F.when(F.col("TIME_PERIOD").isNull(), "Missing date"),
            F.when(
                F.col("OBS_VALUE").isNull(),
                "Missing exchange rate",
            ),
            F.when(
                F.col("OBS_VALUE") <= 0,
                "Exchange rate must be positive",
            ),
            F.when(
                F.col("OBS_STATUS").isNull()
                | (F.col("OBS_STATUS") == ""),
                "Missing observation status",
            ),
            F.when(
                duplicate_condition,
                "Duplicate currency and date",
            ),
        ),
    )

    # Invalid records and duplicates go to quarantine.
    quarantine_rates = (
        selected
        .filter(invalid_condition | duplicate_condition)
        .drop("_duplicate_count")
    )

    # Only valid, unique records enter Silver.
    valid_rates = (
        selected
        .filter(~invalid_condition & ~duplicate_condition)
        .drop("_duplicate_count", "quarantine_reason")
    )

    return valid_rates, quarantine_rates