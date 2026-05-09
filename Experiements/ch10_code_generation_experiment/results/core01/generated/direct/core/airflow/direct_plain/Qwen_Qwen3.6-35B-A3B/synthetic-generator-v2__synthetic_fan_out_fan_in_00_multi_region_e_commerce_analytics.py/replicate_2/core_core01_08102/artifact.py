import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

logger = logging.getLogger(__name__)

default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="multi_region_ecommerce_analytics",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["ecommerce", "analytics", "fan-out-fan-in"],
) as dag:

    def start_pipeline(**kwargs):
        logger.info("Pipeline execution started.")

    def end_pipeline(**kwargs):
        logger.info("Pipeline execution completed.")

    def ingest_us_east(**kwargs):
        logger.info("Ingesting sales data for US-East region.")
        return {"region": "US-East", "data": []}

    def ingest_us_west(**kwargs):
        logger.info("Ingesting sales data for US-West region.")
        return {"region": "US-West", "data": []}

    def ingest_eu(**kwargs):
        logger.info("Ingesting sales data for EU region.")
        return {"region": "EU", "data": []}

    def ingest_apac(**kwargs):
        logger.info("Ingesting sales data for APAC region.")
        return {"region": "APAC", "data": []}

    def convert_currency_us_east(**kwargs):
        logger.info("Converting US-East sales data to USD.")
        return {"region": "US-East", "converted": True}

    def convert_currency_us_west(**kwargs):
        logger.info("Converting US-West sales data to USD.")
        return {"region": "US-West", "converted": True}

    def convert_currency_eu(**kwargs):
        logger.info("Converting EU sales data to USD.")
        return {"region": "EU", "converted": True}

    def convert_currency_apac(**kwargs):
        logger.info("Converting APAC sales data to USD.")
        return {"region": "APAC", "converted": True}

    def aggregate_global_revenue(**kwargs):
        logger.info("Aggregating all converted regional datasets into global report.")
        return {"report": "global_revenue_report.csv"}

    start_task = PythonOperator(task_id="start_pipeline", python_callable=start_pipeline)
    end_task = PythonOperator(task_id="end_pipeline", python_callable=end_pipeline)

    ingest_us_east_task = PythonOperator(task_id="ingest_us_east", python_callable=ingest_us_east)
    ingest_us_west_task = PythonOperator(task_id="ingest_us_west", python_callable=ingest_us_west)
    ingest_eu_task = PythonOperator(task_id="ingest_eu", python_callable=ingest_eu)
    ingest_apac_task = PythonOperator(task_id="ingest_apac", python_callable=ingest_apac)

    convert_us_east_task = PythonOperator(task_id="convert_currency_us_east", python_callable=convert_currency_us_east)
    convert_us_west_task = PythonOperator(task_id="convert_currency_us_west", python_callable=convert_currency_us_west)
    convert_eu_task = PythonOperator(task_id="convert_currency_eu", python_callable=convert_currency_eu)
    convert_apac_task = PythonOperator(task_id="convert_currency_apac", python_callable=convert_currency_apac)

    aggregate_task = PythonOperator(task_id="aggregate_global_revenue", python_callable=aggregate_global_revenue)

    start_task >> [ingest_us_east_task, ingest_us_west_task, ingest_eu_task, ingest_apac_task]

    ingest_us_east_task >> convert_us_east_task
    ingest_us_west_task >> convert_us_west_task
    ingest_eu_task >> convert_eu_task
    ingest_apac_task >> convert_apac_task

    [convert_us_east_task, convert_us_west_task, convert_eu_task, convert_apac_task] >> aggregate_task
    aggregate_task >> end_task