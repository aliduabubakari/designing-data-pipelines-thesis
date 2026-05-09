from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)


def start_pipeline(**kwargs):
    logger.info("Pipeline execution started.")


def ingest_us_east(**kwargs):
    logger.info("Ingesting sales data for US-East region.")


def ingest_us_west(**kwargs):
    logger.info("Ingesting sales data for US-West region.")


def ingest_eu(**kwargs):
    logger.info("Ingesting sales data for EU region.")


def ingest_apac(**kwargs):
    logger.info("Ingesting sales data for APAC region.")


def convert_currency_us_east(**kwargs):
    logger.info("Converting US-East sales data to USD.")


def convert_currency_us_west(**kwargs):
    logger.info("Converting US-West sales data to USD.")


def convert_currency_eu(**kwargs):
    logger.info("Converting EU sales data to USD.")


def convert_currency_apac(**kwargs):
    logger.info("Converting APAC sales data to USD.")


def aggregate_global_revenue(**kwargs):
    logger.info("Aggregating all converted regional datasets into a global report.")


def end_pipeline(**kwargs):
    logger.info("Pipeline execution completed successfully.")


default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='multi_region_ecommerce_analytics',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['ecommerce', 'analytics', 'fan-out-fan-in'],
) as dag:
    start_task = PythonOperator(
        task_id='start_pipeline',
        python_callable=start_pipeline,
    )

    ingest_us_east = PythonOperator(
        task_id='ingest_us_east',
        python_callable=ingest_us_east,
    )
    ingest_us_west = PythonOperator(
        task_id='ingest_us_west',
        python_callable=ingest_us_west,
    )
    ingest_eu = PythonOperator(
        task_id='ingest_eu',
        python_callable=ingest_eu,
    )
    ingest_apac = PythonOperator(
        task_id='ingest_apac',
        python_callable=ingest_apac,
    )

    convert_currency_us_east = PythonOperator(
        task_id='convert_currency_us_east',
        python_callable=convert_currency_us_east,
    )
    convert_currency_us_west = PythonOperator(
        task_id='convert_currency_us_west',
        python_callable=convert_currency_us_west,
    )
    convert_currency_eu = PythonOperator(
        task_id='convert_currency_eu',
        python_callable=convert_currency_eu,
    )
    convert_currency_apac = PythonOperator(
        task_id='convert_currency_apac',
        python_callable=convert_currency_apac,
    )

    aggregate_global_revenue = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue,
    )

    end_task = PythonOperator(
        task_id='end_pipeline',
        python_callable=end_pipeline,
    )

    start_task >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]
    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac
    [convert_currency_us_east, convert_currency_us_west, convert_currency_eu, convert_currency_apac] >> aggregate_global_revenue
    aggregate_global_revenue >> end_task