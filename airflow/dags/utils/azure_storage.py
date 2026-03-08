"""
utils/azure_storage.py
"""
import os
from pathlib import Path
from dotenv import load_dotenv
load_dotenv(override=True)

from azure.storage.filedatalake import DataLakeServiceClient
from utils.logger import logger
from config.settings import settings


def get_datalake_client():
    account_name = os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
    account_key  = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")
    print(f"DEBUG: account_name = {account_name}")
    service_client = DataLakeServiceClient(
        account_url=f"https://{account_name}.dfs.core.windows.net",
        credential=account_key
    )
    return service_client


def upload_bronze_to_azure():
    client     = get_datalake_client()
    container  = os.getenv("AZURE_CONTAINER_BRONZE", "bronze")
    bronze_dir = settings.bronze_dir

    fs_client = client.get_file_system_client(file_system=container)
    files = list(bronze_dir.glob("**/*.parquet"))
    logger.info(f"Uploading {len(files)} files to Azure Data Lake '{container}'...")

    success, failed = 0, 0

    for file_path in files:
        blob_name = str(file_path.relative_to(bronze_dir))
        blob_name = blob_name.replace("ticker=", "")

        try:
            dir_name = str(Path(blob_name).parent)
            dir_client = fs_client.get_directory_client(dir_name)
            dir_client.create_directory()

            file_client = dir_client.get_file_client(Path(blob_name).name)
            with open(file_path, "rb") as f:
                file_client.upload_data(f.read(), overwrite=True)

            logger.debug(f"Uploaded {blob_name}")
            success += 1
        except Exception as e:
            logger.error(f"Failed to upload {blob_name}: {e}")
            failed += 1

    logger.info(f"Upload complete: {success} succeeded, {failed} failed")
    return success, failed


if __name__ == "__main__":
    upload_bronze_to_azure()