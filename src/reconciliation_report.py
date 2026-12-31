
import json
from datetime import datetime, timezone
from pathlib import Path


def save_reconciliation_report(
    reconciliation_reports: list[dict],
    hash_reports: list[dict],
) -> Path:
    """
    Save count, amount and hash reconciliation results
    into one JSON report.
    """

    # Check whether all ordinary reconciliation checks passed.
    reconciliation_passed = all(
        report["count_check"]
        and report.get("amount_check", True)
        for report in reconciliation_reports
    )

    # Check whether all hash reconciliation checks passed.
    hash_passed = all(
        report["hash_check"]
        for report in hash_reports
    )

    # Combine the results into one overall status.
    overall_passed = reconciliation_passed and hash_passed

    # Build the final report.
    report_data = {
        "project": "NeoLedger",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "overall_status": "PASS" if overall_passed else "FAIL",
        "reconciliation": reconciliation_reports,
        "hash_reconciliation": hash_reports,
    }

    # Find the project root directory.
    project_root = Path(__file__).resolve().parent.parent

    # Create a reports directory if it does not exist.
    report_directory = project_root / "reports"
    report_directory.mkdir(parents=True, exist_ok=True)

    # Define the output JSON file.
    report_path = report_directory / "reconciliation_report.json"

    # Save the report as readable JSON.
    with report_path.open("w", encoding="utf-8") as file:
        json.dump(report_data, file, indent=4)

    print(f"\nReconciliation report saved: {report_path}")

    return report_path
