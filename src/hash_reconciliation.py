
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType


HASH_TYPE = DecimalType(38, 0)


def calculate_hash_total(
    dataframe: DataFrame,
    hash_columns: list[str],
) -> str:
    """
    Calculate a combined fingerprint total for all rows.

    xxhash64 creates a 64-bit fingerprint from each row.
    Casting to Decimal before summing helps avoid long-integer overflow.
    """

    row_hash = F.xxhash64(
        *[F.col(column) for column in hash_columns]
    ).cast(HASH_TYPE)

    result = (
        dataframe
        .select(row_hash.alias("row_hash"))
        .agg(
            F.coalesce(
                F.sum("row_hash"),
                F.lit(0).cast(HASH_TYPE),
            ).alias("hash_total")
        )
        .first()["hash_total"]
    )

    return str(result)


def build_hash_reconciliation(
    raw: DataFrame,
    valid: DataFrame,
    quarantine: DataFrame,
    dataset_name: str,
) -> dict:
    """
    Check whether raw record fingerprints equal the combined
    fingerprints of valid and quarantined records.
    """

    # Use the original raw dataset's columns as the comparison basis.
    hash_columns = raw.columns

    # Remove helper columns by selecting only original columns.
    raw_for_hash = raw.select(*hash_columns)
    valid_for_hash = valid.select(*hash_columns)
    quarantine_for_hash = quarantine.select(*hash_columns)

    raw_hash = calculate_hash_total(
        raw_for_hash,
        hash_columns,
    )

    valid_hash = calculate_hash_total(
        valid_for_hash,
        hash_columns,
    )

    quarantine_hash = calculate_hash_total(
        quarantine_for_hash,
        hash_columns,
    )

    expected_hash = (
        int(valid_hash) + int(quarantine_hash)
    )

    actual_hash = int(raw_hash)

    report = {
        "dataset": dataset_name,
        "raw_hash_total": raw_hash,
        "valid_hash_total": valid_hash,
        "quarantine_hash_total": quarantine_hash,
        "combined_hash_total": str(expected_hash),
        "hash_check": actual_hash == expected_hash,
    }

    return report


def print_hash_reconciliation(reports: list[dict]) -> None:
    """Print hash reconciliation results and stop on failure."""

    print("\n" + "=" * 55)
    print("HASH RECONCILIATION")
    print("=" * 55)

    all_passed = True

    for report in reports:
        status = "PASS" if report["hash_check"] else "FAIL"
        all_passed = all_passed and report["hash_check"]

        print(f"\nDataset: {report['dataset'].upper()}")
        print(f"Raw hash total:       {report['raw_hash_total']}")
        print(f"Valid hash total:     {report['valid_hash_total']}")
        print(f"Quarantine hash total:{report['quarantine_hash_total']}")
        print(f"Combined hash total:  {report['combined_hash_total']}")
        print(f"Hash check:           {status}")

    if not all_passed:
        raise ValueError("Hash reconciliation failed!")

    print("\nALL HASH RECONCILIATION CHECKS PASSED")
