"""
airflow/dags/dag_pipeline_health.py

DAG 3 — Runs every day at 7am
Checks the health of the pipeline:
- How many tickers are in the Bronze layer?
- When was the last update?
- Are there any missing tickers?
- Is Azure reachable?
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import sys

sys.path.insert(0, '/opt/airflow')

default_args = {
    'owner': 'sp500_pipeline',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}


def check_bronze_layer():
    """Check how many tickers are in the Bronze layer."""
    from dotenv import load_dotenv
    load_dotenv('/opt/airflow/.env')
    from utils.storage import get_bronze_stats
    stats = get_bronze_stats()
    print(f"Bronze layer status:")
    print(f"  Tickers    : {stats['tickers']}")
    print(f"  Files      : {stats['total_files']}")
    print(f"  Size       : {stats['total_size_mb']} MB")

    if stats['tickers'] < 400:
        raise ValueError(f"Too few tickers in Bronze layer: {stats['tickers']} (expected 500+)")
    print("Bronze layer health check PASSED ✅")


def check_azure_connection():
    """Verify Azure Data Lake is reachable."""
    from dotenv import load_dotenv
    load_dotenv('/opt/airflow/.env')
    import os
    from azure.storage.filedatalake import DataLakeServiceClient

    account_name = os.getenv("AZURE_STORAGE_ACCOUNT_NAME")
    account_key  = os.getenv("AZURE_STORAGE_ACCOUNT_KEY")

    client = DataLakeServiceClient(
        account_url=f"https://{account_name}.dfs.core.windows.net",
        credential=account_key
    )

    # List containers to verify connection
    containers = list(client.list_file_systems())
    names = [c.name for c in containers]
    print(f"Azure containers found: {names}")

    if 'bronze' not in names:
        raise ValueError("Bronze container not found in Azure!")
    print("Azure connection health check PASSED ✅")


def check_missing_tickers():
    """Check if any expected tickers are missing from Bronze layer."""
    from dotenv import load_dotenv
    load_dotenv('/opt/airflow/.env')
    from utils.sp500_tickers import get_sp500_tickers
    from config.settings import settings
    from pathlib import Path

    sp500 = get_sp500_tickers()
    expected = set(sp500['ticker'].tolist())

    bronze_stocks = settings.bronze_dir / 'stocks'
    if not bronze_stocks.exists():
        raise ValueError("Bronze stocks directory not found!")

    downloaded = set(
        d.name.replace('ticker=', '')
        for d in bronze_stocks.glob('ticker=*')
    )

    missing = expected - downloaded
    print(f"Expected tickers : {len(expected)}")
    print(f"Downloaded        : {len(downloaded)}")
    print(f"Missing           : {len(missing)}")

    if missing:
        print(f"Missing tickers: {sorted(missing)}")
    else:
        print("No missing tickers ✅")


with DAG(
    dag_id='pipeline_health_check',
    default_args=default_args,
    description='Daily pipeline health monitoring',
    schedule_interval='0 12 * * *',  # 7am EST = 12pm UTC, every day
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['monitoring', 'daily'],
) as dag:

    bronze_check = PythonOperator(
        task_id='check_bronze_layer',
        python_callable=check_bronze_layer,
    )

    azure_check = PythonOperator(
        task_id='check_azure_connection',
        python_callable=check_azure_connection,
    )

    ticker_check = PythonOperator(
        task_id='check_missing_tickers',
        python_callable=check_missing_tickers,
    )

    # Run all checks in parallel
    bronze_check >> azure_check >> ticker_check