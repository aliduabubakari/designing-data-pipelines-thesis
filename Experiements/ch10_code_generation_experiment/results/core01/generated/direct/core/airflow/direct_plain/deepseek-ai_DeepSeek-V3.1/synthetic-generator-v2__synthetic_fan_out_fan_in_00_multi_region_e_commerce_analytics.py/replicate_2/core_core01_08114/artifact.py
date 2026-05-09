from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def ingest_region_data(region):
    # Placeholder function to ingest regional sales data
    print(f"Ingesting sales data for region: {region}")

def convert_currency(region):
    # Placeholder function to convert regional sales data to USD
    print(f"Converting sales data to USD for region: {region}")

def aggregate_global_revenue():
    # Placeholder function to aggregate all regional data
    print("Aggregating global revenue data")

with DAG(
    dag_id='multi_region_ecommerce_analytics',
    default_args=default_args,
    description='Multi-Region E-Commerce Analytics Pipeline',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['ecommerce', 'analytics'],
) as dag:

    start_pipeline = DummyOperator(task_id='start_pipeline')

    ingest_us_east = PythonOperator(
        task_id='ingest_us_east',
        python_callable=ingest_region_data,
        op_kwargs={'region': 'US-East'},
    )

    ingest_us_west = PythonOperator(
        task_id='ingest_us_west',
        python_callable=ingest_region_data,
        op_kwargs={'region': 'US-West'},
    )

    ingest_eu = PythonOperator(
        task_id='ingest_eu',
        python_callable=ingest_region_data,
        op_kwargs={'region': 'EU'},
    )

    ingest_apac = PythonOperator(
        task_id='ingest_apac',
        python_callable=ingest_region_data,
        op_kwargs={'region': 'APAC'},
    )

    convert_currency_us_east = PythonOperator(
        task_id='convert_currency_us_east',
        python_callable=convert_currency,
        op_kwargs={'region': 'US-East'},
    )

    convert_currency_us_west = PythonOperator(
        task_id='convert_currency_us_west',
        python_callable=convert_currency,
        op_kwargs={'region': 'US-West'},
    )

    convert_currency_eu = PythonOperator(
        task_id='convert_currency_eu',
        python_callable=convert_currency,
        op_kwargs={'region': 'EU'},
    )

    convert_currency_apac = PythonOperator(
        task_id='convert_currency_apac',
        python_callable=convert_currency,
        op_kwargs={'region': 'APAC'},
    )

    aggregate_global_revenue = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue,
    )

    end_pipeline = DummyOperator(task_id='end_pipeline')

    start_pipeline >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]

    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac

    [convert_currency_us_east, convert_currency_us_west, convert_currency_eu, convert_currency_apac] >> aggregate_global_revenue

    aggregate_global_revenue >> end_pipeline