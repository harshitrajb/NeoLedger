
import great_expectations as gx
import great_expectations.expectations as gxe


VALID_CURRENCIES = ["EUR", "USD", "GBP", "CHF", "INR"]

VALID_EXCHANGE_RATE_CURRENCIES = ["CHF", "GBP", "INR", "USD"]

VALID_TRANSACTION_TYPES = ["DEBIT", "CREDIT", "TRANSFER"]

VALID_TRANSACTION_STATUSES = ["SUCCESS", "FAILED", "PENDING"]


def validate_with_gx(dataframe, dataset_name):
    """
    Validate a Spark DataFrame using Great Expectations.

    Returns True when every expectation passes.
    Raises ValueError when one or more expectations fail.
    """

    context = gx.get_context(mode="ephemeral")

    datasource = context.data_sources.add_spark(
        name=f"{dataset_name}_spark_datasource"
    )

    asset = datasource.add_dataframe_asset(
        name=f"{dataset_name}_asset"
    )

    batch_definition = asset.add_batch_definition_whole_dataframe(
        name=f"{dataset_name}_batch"
    )

    batch = batch_definition.get_batch(
        batch_parameters={"dataframe": dataframe}
    )

    if dataset_name == "customers":
        expectations = [
            gxe.ExpectColumnValuesToNotBeNull(
                column="customer_id"
            ),
            gxe.ExpectColumnValuesToBeUnique(
                column="customer_id"
            ),
            gxe.ExpectColumnValuesToNotBeNull(
                column="country"
            ),
        ]

    elif dataset_name == "transactions":
        expectations = [
            gxe.ExpectColumnValuesToNotBeNull(
                column="transaction_id"
            ),
            gxe.ExpectColumnValuesToBeUnique(
                column="transaction_id"
            ),
            gxe.ExpectColumnValuesToNotBeNull(
                column="customer_id"
            ),
            gxe.ExpectColumnValuesToBeBetween(
                column="amount",
                min_value=0,
                strict_min=True,
            ),
            gxe.ExpectColumnValuesToBeInSet(
                column="currency",
                value_set=VALID_CURRENCIES,
            ),
            gxe.ExpectColumnValuesToBeInSet(
                column="transaction_type",
                value_set=VALID_TRANSACTION_TYPES,
            ),
            gxe.ExpectColumnValuesToBeInSet(
                column="transaction_status",
                value_set=VALID_TRANSACTION_STATUSES,
            ),
        ]

    elif dataset_name == "exchange_rates":
        expectations = [
            gxe.ExpectColumnValuesToNotBeNull(
                column="CURRENCY"
            ),
            gxe.ExpectColumnValuesToBeInSet(
                column="CURRENCY",
                value_set=VALID_EXCHANGE_RATE_CURRENCIES,
            ),
            gxe.ExpectColumnValuesToBeInSet(
                column="CURRENCY_DENOM",
                value_set=["EUR"],
            ),
            gxe.ExpectColumnValuesToNotBeNull(
                column="TIME_PERIOD"
            ),
            gxe.ExpectColumnValuesToBeBetween(
                column="OBS_VALUE",
                min_value=0,
                strict_min=True,
            ),
            gxe.ExpectColumnValuesToNotBeNull(
                column="OBS_STATUS"
            ),
        ]

    else:
        raise ValueError(
            f"Unsupported dataset: {dataset_name}"
        )

    all_passed = True

    print(f"\nGREAT EXPECTATIONS: {dataset_name.upper()}")
    print("-" * 50)

    for expectation in expectations:
        result = batch.validate(expectation)

        passed = result.success
        all_passed = all_passed and passed

        status = "PASS" if passed else "FAIL"

        print(
            f"{status}: {expectation.expectation_type}"
        )

    print("-" * 50)

    if not all_passed:
        raise ValueError(
            f"Great Expectations quality gate failed for {dataset_name}"
        )

    print(
        f"All Great Expectations checks passed for {dataset_name}."
    )

    return True