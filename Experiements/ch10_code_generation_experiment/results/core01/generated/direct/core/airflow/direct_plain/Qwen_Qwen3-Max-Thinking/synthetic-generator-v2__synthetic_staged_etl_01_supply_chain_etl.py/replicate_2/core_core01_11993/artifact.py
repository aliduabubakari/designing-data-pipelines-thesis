from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.email import send_email


def ingest_vendor_a(**context):
    # Simulate ingestion from vendor_a_shipments_{{ ds_nodash }}.csv
    # In real use, this would read and parse the file
    vendor_a_data = f"vendor_a_data_for_{context['ds_nodash']}"
    return vendor_a_data


def ingest_vendor_b(**context):
    # Simulate ingestion from vendor_b_shipments_{{ ds_nodash }}.csv
    vendor_b_data = f"vendor_b_data_for_{context['ds_nodash']}"
    return vendor_b_data


def ingest_vendor_c(**context):
    # Simulate ingestion from vendor_c_shipments_{{ ds_nodash }}.csv
    vendor_c_data = f"vendor_c_data_for_{context['ds_nodash']}"
    return vendor_c_data


def cleanse_data(**context):
    # Retrieve data from XCom
    vendor_a = context["ti"].xcom_pull(task_ids="ingest_vendor_a")
    vendor_b = context["ti"].xcom_pull(task_ids="ingest_vendor_b")
    vendor_c = context["ti"].xcom_pull(task_ids="ingest_vendor_c")

    # Simulate cleansing, normalization, and enrichment
    cleansed_data = {
        "combined": [vendor_a, vendor_b, vendor_c],
        "normalized_sku_count": 100,
        "enriched_location_count": 50,
    }
    return cleansed_data


def load_to_db(**context):
    cleansed_data = context["ti"].xcom_pull(task_ids="cleansed_data")
    # Simulate loading into PostgreSQL
    hook = PostgresHook(postgres_conn_id="inventory_db")
    # In practice, use hook.insert_rows() or execute a COPY/INSERT statement
    # Here we just simulate success
    return {"rows_loaded": len(cleansed_data["combined"])}


def send_summary_email(**context):
    load_result = context["ti"].xcom_pull(task_ids="load_to_db")
    subject = f"Supply Chain ETL Summary - {context['ds']}"
    html_content = f"""
    <p>ETL completed successfully.</p>
    <p>Rows loaded: {load_result.get('rows_loaded', 0)}</p>
    <p>Date: {context['ds']}</p>
    """
    send_email(
        to=["data-team@example.com"],
        subject=subject,
        html_content=html_content,
    )


default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    dag_id="supply_chain_shipment_etl",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    description="Ingest, cleanse, and load shipment data from three vendors into inventory DB.",
    tags=["supply_chain", "staged_etl"],
) as dag:

    ingest_a = PythonOperator(
        task_id="ingest_vendor_a",
        python_callable=ingest_vendor_a,
    )

    ingest_b = PythonOperator(
        task_id="ingest_vendor_b",
        python_callable=ingest_vendor_b,
    )

    ingest_c = PythonOperator(
        task_id="ingest_vendor_c",
        python_callable=ingest_vendor_c,
    )

    cleanse = PythonOperator(
        task_id="cleansed_data",
        python_callable=cleanse_data,
    )

    load = PythonOperator(
        task_id="load_to_db",
        python_callable=load_to_db,
    )

    notify = PythonOperator(
        task_id="send_summary_email",
        python_callable=send_summary_email,
    )

    # Set dependencies
    [ingest_a, ingest_b, ingest_c] >> cleanse >> load >> notify