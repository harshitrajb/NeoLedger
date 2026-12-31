from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType
from pyspark.sql.window import Window

MONEY_TYPE = DecimalType(18, 2)

VALID_CURRENCIES = ["EUR", "USD", "GBP", "CHF", "INR"]
VALID_TRANSACTION_TYPES = ["DEBIT", "CREDIT", "TRANSFER"]
VALID_TRANSACTION_STATUSES = ["SUCCESS", "FAILED", "PENDING"]


def add_rejection_reason(df: DataFrame, conditions: list) -> DataFrame:
    """Add a column explaining why a record failed validation."""

    reason_columns = [
        F.when(condition, F.lit(reason))
        for condition, reason in conditions
    ]

    return df.withColumn(
        "rejection_reason",
        F.concat_ws(" | ", *reason_columns)
    )


def validate_customers(customers: DataFrame):
    """Separate valid customer records from rejected records."""

    customer_window = Window.partitionBy("customer_id")

    checked = customers.withColumn(
        "duplicate_count",
        F.count("*").over(customer_window)
    )

    conditions = [
        (
            F.col("customer_id").isNull()
            | (F.trim(F.col("customer_id")) == ""),
            "Missing customer_id"
        ),
        (
            F.col("country").isNull()
            | (F.trim(F.col("country")) == ""),
            "Missing country"
        ),
        (
            F.col("duplicate_count") > 1,
            "Duplicate customer_id"
        )
    ]

    checked = add_rejection_reason(checked, conditions)

    valid = (
        checked
        .filter(F.col("rejection_reason") == "")
        .drop("duplicate_count", "rejection_reason")
    )

    quarantine = (
        checked
        .filter(F.col("rejection_reason") != "")
        .drop("duplicate_count")
    )

    return valid, quarantine


def validate_transactions(
    transactions: DataFrame,
    valid_customers: DataFrame
):
    """Validate transactions and separate rejected records."""

    checked = transactions.withColumn(
        "amount",
        F.col("amount").cast(MONEY_TYPE)
    )

    transaction_window = Window.partitionBy("transaction_id")

    checked = checked.withColumn(
        "duplicate_count",
        F.count("*").over(transaction_window)
    )

    valid_customer_ids = valid_customers.select("customer_id").distinct()

    checked = checked.join(
        valid_customer_ids.withColumn("customer_exists", F.lit(True)),
        on="customer_id",
        how="left"
    )

    conditions = [
        (
            F.col("transaction_id").isNull()
            | (F.trim(F.col("transaction_id")) == ""),
            "Missing transaction_id"
        ),
        (
            F.col("customer_id").isNull()
            | (F.trim(F.col("customer_id")) == ""),
            "Missing customer_id"
        ),
        (
            F.col("amount").isNull(),
            "Missing or invalid amount"
        ),
        (
            F.col("amount") <= 0,
            "Amount must be greater than zero"
        ),
        (
            F.col("currency").isNull()
            | (~F.col("currency").isin(VALID_CURRENCIES)),
            "Invalid currency"
        ),
        (
            F.col("transaction_type").isNull()
            | (~F.col("transaction_type").isin(
                VALID_TRANSACTION_TYPES
            )),
            "Invalid transaction_type"
        ),
        (
            F.col("transaction_status").isNull()
            | (~F.col("transaction_status").isin(
                VALID_TRANSACTION_STATUSES
            )),
            "Invalid transaction_status"
        ),
        (
            F.col("transaction_timestamp").isNull(),
            "Missing transaction_timestamp"
        ),
        (
            F.col("duplicate_count") > 1,
            "Duplicate transaction_id"
        ),
        (
            F.col("customer_exists").isNull(),
            "Customer does not exist in valid customers"
        )
    ]

    checked = add_rejection_reason(checked, conditions)

    valid = (
        checked
        .filter(F.col("rejection_reason") == "")
        .drop(
            "duplicate_count",
            "customer_exists",
            "rejection_reason"
        )
    )

    quarantine = (
        checked
        .filter(F.col("rejection_reason") != "")
        .drop("duplicate_count", "customer_exists")
    )

    return valid, quarantine



def build_reconciliation(
    raw: DataFrame,
    valid: DataFrame,
    quarantine: DataFrame,
    dataset_name: str,
    amount_column: str | None = None,
    currency_column: str = "currency",
):
    """Compare raw records with valid and quarantined records."""

    raw_count = raw.count()
    valid_count = valid.count()
    quarantine_count = quarantine.count()

    count_difference = raw_count - valid_count - quarantine_count

    report = {
        "dataset": dataset_name,
        "raw_count": raw_count,
        "valid_count": valid_count,
        "quarantine_count": quarantine_count,
        "count_difference": count_difference,
        "count_check": count_difference == 0,
    }

    if amount_column:
        if currency_column not in raw.columns:
            raise ValueError(
                f"Currency column '{currency_column}' "
                f"not found in {dataset_name}."
            )

        def get_amounts_by_currency(dataframe):
            """Calculate amount totals separately for each currency."""

            rows = (
                dataframe
                .groupBy(currency_column)
                .agg(
                    F.sum(F.col(amount_column)).alias("total")
                )
                .collect()
            )

            return {
                str(row[currency_column])
                if row[currency_column] is not None
                else "NULL": row["total"] or 0
                for row in rows
            }

        raw_amounts = get_amounts_by_currency(raw)
        valid_amounts = get_amounts_by_currency(valid)
        quarantine_amounts = get_amounts_by_currency(quarantine)

        # Include every currency found in any of the three datasets.
        currencies = sorted(
            set(raw_amounts)
            | set(valid_amounts)
            | set(quarantine_amounts)
        )

        currency_reports = {}
        all_amount_checks_passed = True

        for currency in currencies:
            raw_amount = raw_amounts.get(currency, 0)
            valid_amount = valid_amounts.get(currency, 0)
            quarantine_amount = quarantine_amounts.get(currency, 0)

            amount_difference = (
                raw_amount - valid_amount - quarantine_amount
            )

            amount_check = amount_difference == 0

            currency_reports[currency] = {
                "raw_amount": str(raw_amount),
                "valid_amount": str(valid_amount),
                "quarantine_amount": str(quarantine_amount),
                "amount_difference": str(amount_difference),
                "amount_check": amount_check,
            }

            all_amount_checks_passed = (
                all_amount_checks_passed and amount_check
            )

        report.update({
            "amounts_by_currency": currency_reports,
            "amount_check": all_amount_checks_passed,
        })

    return report


def print_reconciliation(reports: list):
    """Print a readable reconciliation report."""

    print("\n" + "=" * 55)
    print("NEOLEDGER DATA QUALITY AND RECONCILIATION")
    print("=" * 55)

    for report in reports:
        print(f"\nDataset: {report['dataset']}")
        print(f"Raw records:        {report['raw_count']}")
        print(f"Valid records:      {report['valid_count']}")
        print(f"Quarantined:        {report['quarantine_count']}")
        print(f"Count difference:   {report['count_difference']}")
        print(
            f"Count check:        "
            f"{'PASS' if report['count_check'] else 'FAIL'}"
        )

        if "amounts_by_currency" in report:
            print("\nAmount reconciliation by currency:")

            for currency, amounts in report["amounts_by_currency"].items():
                print(f"\n  Currency: {currency}")
                print(f"  Raw amount:        {amounts['raw_amount']}")
                print(f"  Valid amount:      {amounts['valid_amount']}")
                print(
                    f"  Quarantine amount: "
                    f"{amounts['quarantine_amount']}"
                )
                print(
                    f"  Amount difference: "
                    f"{amounts['amount_difference']}"
                )
                print(
                    f"  Amount check:      "
                    f"{'PASS' if amounts['amount_check'] else 'FAIL'}"
                )

            print(
                "\nOverall amount check: "
                f"{'PASS' if report['amount_check'] else 'FAIL'}"
            )

    print("\n" + "=" * 55)

    all_checks_passed = all(
        report["count_check"]
        and report.get("amount_check", True)
        for report in reports
    )

    if not all_checks_passed:
        raise ValueError(
            "Reconciliation failed. Check the data quality report."
        )

    print("ALL RECONCILIATION CHECKS PASSED")
    print("=" * 55)