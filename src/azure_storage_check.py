from azure.identity import AzureCliCredential
from azure.storage.filedatalake import DataLakeServiceClient

STORAGE_ACCOUNT_NAME = "neoledgerdl2026"
FILE_SYSTEM_NAME = "neoledger"


def main():
    # Authenticate using the Azure CLI login on your Mac.
    credential = AzureCliCredential()

    # Build the URL for our ADLS Gen2 storage account.
    account_url = (
        f"https://{STORAGE_ACCOUNT_NAME}.dfs.core.windows.net"
    )

    # Connect to the storage account.
    service_client = DataLakeServiceClient(
        account_url=account_url,
        credential=credential
    )

    try:
        # Select the NeoLedger file system (container).
        file_system_client = service_client.get_file_system_client(
            FILE_SYSTEM_NAME
        )

        print("Connected to Azure Data Lake successfully!")
        print(f"Storage account: {STORAGE_ACCOUNT_NAME}")
        print(f"File system: {FILE_SYSTEM_NAME}")
        print("\nFiles and directories:")

        # Read the directory listing.
        for path in file_system_client.get_paths():
            print(path.name)

    finally:
        service_client.close()
        credential.close()


if __name__ == "__main__":
    main()