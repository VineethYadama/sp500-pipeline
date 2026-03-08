"""
airflow/dags/dag_daily_stocks.py

DAG 1 — Runs every weekday at 6pm EST
Downloads yesterday's OHLCV data for all S&P 500 tickers
and uploads to Azure Data Lake Bronze layer.
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import sys
import os

sys.path.insert(0, '/opt/airflow')

default_args = {
    'owner': 'sp500_pipeline',
    'depends_on_past': False,
    'email_on_failure': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}

def run_daily_stock_update():
    from dotenv import load_dotenv
    load_dotenv('/opt/airflow/.env')
    from ingestion.yfinance_ingestion import run_backfill
    from utils.sp500_tickers import get_sp500_tickers

    sp500 = get_sp500_tickers()
    tickers = sp500['ticker'].tolist()

    yesterday = (datetime.now() - timedelta(days=1)).strftime('%Y-%m-%d')
    today     = datetime.now().strftime('%Y-%m-%d')

    results = run_backfill(
        tickers=tickers,
        start_date=yesterday,
        end_date=today,
        skip_existing=False,
    )

    successful = sum(1 for r in results if r.success)
    print(f"Daily update complete: {successful}/{len(results)} tickers updated")


def upload_to_azure():
    from dotenv import load_dotenv
    load_dotenv('/opt/airflow/.env')
    from utils.azure_storage import upload_bronze_to_azure
    success, failed = upload_bronze_to_azure()
    print(f"Azure upload: {success} succeeded, {failed} failed")


with DAG(
    dag_id='daily_stock_update',
    default_args=default_args,
    description='Daily S&P 500 OHLCV update',
    schedule_interval='0 23 * * 1-5',  # 6pm EST = 11pm UTC, weekdays only
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['stocks', 'daily'],
) as dag:

    fetch_task = PythonOperator(
        task_id='fetch_daily_prices',
        python_callable=run_daily_stock_update,
    )

    upload_task = PythonOperator(
        task_id='upload_to_azure',
        python_callable=upload_to_azure,
    )

    # fetch first, then upload
    fetch_task >> upload_task