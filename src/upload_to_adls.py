from pathlib import Path

from azure_storage import (
    AzureCliCredential,
    DataLakeServiceClient,
    STORAGE_ACCOUNT_NAME,
    FILE_SYSTEM_NAME,
    upload_directory,
)


PROJECT_ROOT = Path(__file__).resolve().parent.parent
PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"


def main():
    credential = AzureCliCredential()

    account_url = (
        f"https://{STORAGE_ACCOUNT_NAME}.dfs.core.windows.net"
    )

    service_client = DataLakeServiceClient(
        account_url=account_url,
        credential=credential,
    )

    try:
        file_system_client = service_client.get_file_system_client(
            FILE_SYSTEM_NAME
        )

        upload_targets = [
            ("bronze", PROCESSED_DIR / "bronze"),
            ("silver", PROCESSED_DIR / "silver"),
            ("gold", PROCESSED_DIR / "gold"),
        ]

        print("Starting NeoLedger Azure upload...")

        total_files = 0

        for azure_path, local_path in upload_targets:
            print(f"\nUploading {azure_path.upper()} layer...")

            total_files += upload_directory(
                file_system_client,
                local_path,
                azure_path,
            )

        print("\n" + "=" * 45)
        print("AZURE UPLOAD SUMMARY")
        print("=" * 45)
        print(f"Total files uploaded: {total_files}")
        print("NeoLedger Azure upload completed successfully!")

    finally:
        service_client.close()
        credential.close()


if __name__ == "__main__":
    main()
