
from pathlib import Path

from azure.identity import AzureCliCredential
from azure.storage.filedatalake import DataLakeServiceClient


STORAGE_ACCOUNT_NAME = "neoledgerdl2026"
FILE_SYSTEM_NAME = "neoledger"
AZURE_DIRECTORY = "bronze/exchange_rates"

# Save the downloaded table inside our NeoLedger project.
LOCAL_DIRECTORY = (
    Path(__file__).resolve().parent.parent
    / "data"
    / "azure_validation"
    / "bronze"
    / "exchange_rates"
)


def main():
    credential = AzureCliCredential()

    account_url = (
        f"https://{STORAGE_ACCOUNT_NAME}.dfs.core.windows.net"
    )

    service_client = DataLakeServiceClient(
        account_url=account_url,
        credential=credential
    )

    try:
        file_system_client = service_client.get_file_system_client(
            FILE_SYSTEM_NAME
        )

        LOCAL_DIRECTORY.mkdir(parents=True, exist_ok=True)

        downloaded = 0

        print("Starting Azure Delta table download...")

        for path in file_system_client.get_paths(
            path=AZURE_DIRECTORY
        ):
            if path.is_directory:
                continue

            relative_path = path.name.removeprefix(
                AZURE_DIRECTORY + "/"
            )

            local_file = LOCAL_DIRECTORY / relative_path
            local_file.parent.mkdir(parents=True, exist_ok=True)

            file_client = file_system_client.get_file_client(
                path.name
            )

            download = file_client.download_file()
            local_file.write_bytes(download.readall())

            downloaded += 1

            if downloaded % 100 == 0:
                print(f"Downloaded {downloaded} files...")

        print("\nDownload completed!")
        print(f"Total files downloaded: {downloaded}")
        print(f"Saved to: {LOCAL_DIRECTORY}")

    finally:
        service_client.close()
        credential.close()


if __name__ == "__main__":
    main()