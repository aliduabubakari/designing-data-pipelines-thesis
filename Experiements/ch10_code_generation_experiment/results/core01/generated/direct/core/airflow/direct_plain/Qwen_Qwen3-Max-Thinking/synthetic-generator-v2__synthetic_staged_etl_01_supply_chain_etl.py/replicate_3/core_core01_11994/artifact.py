from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.email import send_email


def ingest_vendor_a(**context):
    # Simulate ingestion from vendor_a_shipments_{{ ds_nodash }}.csv
    file_path = f"/data/vendor_a_shipments_{context['ds_nodash']}.csv"
    # In real implementation, read and process the file
    # For this DAG, we simulate success
    print(f"Ingesting vendor A data from {file_path}")
    return "vendor_a_data"


def ingest_vendor_b(**context):
    file_path = f"/data/vendor_b_shipments_{context['ds_nodash']}.csv"
    print(f"Ingesting vendor B data from {file_path}")
    return "vendor_b_data"


def ingest_vendor_c(**context):
    file_path = f"/data/vendor_c_shipments_{context['ds_nodash']}.csv"
    print(f"Ingesting vendor C data from {file_path}")
    return "vendor_c_data"


def cleanse_data(**context):
    # Simulate combining and cleansing
    print("Cleansing and normalizing shipment data from all vendors")
    return "cleansed_shipment_data"


def load_to_db(**context):
    # Use PostgresHook to interact with inventory database
    hook = PostgresHook(postgres_conn_id='inventory_db')
    # In real use, would insert data from XCom or file
    print("Loading cleansed data into inventory database")
    # Example: hook.run("INSERT INTO shipments ...")
    return "db_load_complete"


def send_summary_email(**context):
    subject = "Supply Chain Shipment ETL Completed"
    html_content = "<p>The daily shipment ETL has completed successfully.</p>"
    try:
        send_email(
            to=['data-team@example.com'],
            subject=subject,
            html_content=html_content
        )
    except Exception as e:
        print(f"Failed to send email: {e}")
        raise


default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

with DAG(
    'supply_chain_shipment_etl',
    default_args=default_args,
    description='Ingest, cleanse, and load shipment data from three vendors',
    schedule_interval='@daily',
    catchup=False,
    tags=['supply_chain', 'staged_etl'],
) as dag:

    ingest_a = PythonOperator(
        task_id='ingest_vendor_a',
        python_callable=ingest_vendor_a,
    )

    ingest_b = PythonOperator(
        task_id='ingest_vendor_b',
        python_callable=ingest_vendor_b,
    )

    ingest_c = PythonOperator(
        task_id='ingest_vendor_c',
        python_callable=ingest_vendor_c,
    )

    cleanse = PythonOperator(
        task_id='cleans_data',
        python_callable=cleanse_data,
    )

    load = PythonOperator(
        task_id='load_to_db',
        python_callable=load_to_db,
    )

    notify = PythonOperator(
        task_id='send_summary_email',
        python_callable=send_summary_email,
    )

    [ingest_a, ingest_b, ingest_c] >> cleanse >> load >> notify