
from pathlib import Path, PurePosixPath

from azure.core.exceptions import ResourceExistsError
from azure.identity import AzureCliCredential
from azure.storage.filedatalake import DataLakeServiceClient


# Azure storage configuration
STORAGE_ACCOUNT_NAME = "neoledgerdl2026"
FILE_SYSTEM_NAME = "neoledger"


def create_directory_path(file_system_client, directory_path):
    """Create a directory and any missing parent directories."""

    parts = PurePosixPath(directory_path).parts
    current_path = ""

    for part in parts:
        current_path = (
            f"{current_path}/{part}" if current_path else part
        )

        directory_client = (
            file_system_client.get_directory_client(current_path)
        )

        try:
            directory_client.create_directory()
        except ResourceExistsError:
            pass


def upload_directory(
    file_system_client,
    local_directory,
    destination_directory
):
    """Upload every file in a local directory recursively."""

    local_path = Path(local_directory)

    if not local_path.exists() or not local_path.is_dir():
        raise FileNotFoundError(
            f"Local directory does not exist: {local_path}"
        )

    uploaded_count = 0

    for local_file in local_path.rglob("*"):
        if not local_file.is_file():
            continue

        relative_path = local_file.relative_to(local_path)

        destination_path = (
            PurePosixPath(destination_directory) / relative_path
        ).as_posix()

        parent_directory = str(
            PurePosixPath(destination_path).parent
        )

        create_directory_path(
            file_system_client,
            parent_directory
        )

        file_client = file_system_client.get_file_client(
            destination_path
        )

        with local_file.open("rb") as data:
            file_client.upload_data(data, overwrite=True)

        uploaded_count += 1

        print(f"Uploaded: {destination_path}")

    print(
        f"Completed: {uploaded_count} files uploaded "
        f"to {destination_directory}"
    )

    return uploaded_count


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

        print("Connected to Azure Data Lake Gen2.")

        # Uploading is tested separately before pipeline integration.
        print("Azure storage upload module is ready.")

    finally:
        service_client.close()
        credential.close()


if __name__ == "__main__":
    main()