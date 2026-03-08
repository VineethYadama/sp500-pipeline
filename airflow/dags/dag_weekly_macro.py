"""
airflow/dags/dag_weekly_macro.py

DAG 2 — Runs every Monday at 8am EST
Fetches latest macro economic data from FRED
and uploads to Azure Data Lake Bronze layer.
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
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
}


def run_macro_update():
    from dotenv import load_dotenv
    load_dotenv('/opt/airflow/.env')
    from ingestion.fred_ingestion import run_macro_ingestion
    results = run_macro_ingestion()
    print(f"Macro update complete: {results}")


def upload_macro_to_azure():
    from dotenv import load_dotenv
    load_dotenv('/opt/airflow/.env')
    from utils.azure_storage import upload_bronze_to_azure
    success, failed = upload_bronze_to_azure()
    print(f"Azure upload: {success} succeeded, {failed} failed")


with DAG(
    dag_id='weekly_macro_update',
    default_args=default_args,
    description='Weekly macro economic data update from FRED',
    schedule_interval='0 13 * * 1',  # 8am EST = 1pm UTC, Mondays only
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['macro', 'weekly'],
) as dag:

    macro_task = PythonOperator(
        task_id='fetch_macro_data',
        python_callable=run_macro_update,
    )

    upload_task = PythonOperator(
        task_id='upload_to_azure',
        python_callable=upload_macro_to_azure,
    )

    macro_task >> upload_task