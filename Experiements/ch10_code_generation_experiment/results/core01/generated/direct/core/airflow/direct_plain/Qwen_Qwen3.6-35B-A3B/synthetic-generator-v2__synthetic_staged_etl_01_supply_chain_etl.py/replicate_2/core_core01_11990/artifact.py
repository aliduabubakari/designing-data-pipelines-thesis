from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="supply_chain_shipment_etl",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["supply_chain", "etl"],
) as dag:

    def ingest_vendor_a(**kwargs):
        """Ingest raw shipment data from vendor A."""
        # Input: vendor_a_shipments_20240115.csv
        # Output: vendor_a_data
        print("Ingesting vendor A shipment data...")
        return {"vendor_a_data": "processed_vendor_a_data"}

    def ingest_vendor_b(**kwargs):
        """Ingest raw shipment data from vendor B."""
        # Input: vendor_b_shipments_20240115.csv
        # Output: vendor_b_data
        print("Ingesting vendor B shipment data...")
        return {"vendor_b_data": "processed_vendor_b_data"}

    def ingest_vendor_c(**kwargs):
        """Ingest raw shipment data from vendor C."""
        # Input: vendor_c_shipments_20240115.csv
        # Output: vendor_c_data
        print("Ingesting vendor C shipment data...")
        return {"vendor_c_data": "processed_vendor_c_data"}

    def cleanse_data(**kwargs):
        """Cleanse, normalize, validate, and enrich vendor shipment data."""
        # Inputs: vendor_a_data, vendor_b_data, vendor_c_data
        # Outputs: cleansed_shipment_data
        # Note: SKU normalization and location enrichment are conceptually applied.
        # Unknown enrichment source is assumed to be handled internally.
        ti = kwargs["ti"]
        vendor_a = ti.xcom_pull(task_ids="ingest_vendor_a")
        vendor_b = ti.xcom_pull(task_ids="ingest_vendor_b")
        vendor_c = ti.xcom_pull(task_ids="ingest_vendor_c")
        print(f"Cleaning and normalizing data from vendors: {vendor_a}, {vendor_b}, {vendor_c}")
        return {"cleansed_shipment_data": "normalized_combined_data"}

    def load_to_db(**kwargs):
        """Load the processed shipment data into the inventory database."""
        # Input: cleansed_shipment_data
        # Output: db_load_complete
        # Note: Target table name is not specified; assumed to be 'inventory_shipments'.
        # PostgreSQL connection ID is assumed to be configured in Airflow.
        ti = kwargs["ti"]
        data = ti.xcom_pull(task_ids="cleansed_data")
        print(f"Loading data to PostgreSQL inventory database: {data}")
        return {"db_load_complete": True}

    def send_summary_email(**kwargs):
        """Send a summary notification after the database load completes."""
        # Input: db_load_complete
        # Output: summary_email_sent
        # Note: Recipient and email body are unspecified; using safe defaults.
        # Can be replaced with EmailOperator if SMTP connection is configured.
        ti = kwargs["ti"]
        status = ti.xcom_pull(task_ids="load_to_db")
        print(f"Sending summary email. Load status: {status}")
        return {"summary_email_sent": True}

    ingest_a = PythonOperator(task_id="ingest_vendor_a", python_callable=ingest_vendor_a)
    ingest_b = PythonOperator(task_id="ingest_vendor_b", python_callable=ingest_vendor_b)
    ingest_c = PythonOperator(task_id="ingest_vendor_c", python_callable=ingest_vendor_c)
    cleanse = PythonOperator(task_id="cleansed_data", python_callable=cleansed_data)
    load_db = PythonOperator(task_id="load_to_db", python_callable=load_to_db)
    notify = PythonOperator(task_id="send_summary_email", python_callable=send_summary_email)

    ingest_a >> cleanse
    ingest_b >> cleanse
    ingest_c >> cleanse
    cleanse >> load_db
    load_db >> notify