from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pandas as pd
import logging

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=5),
}

with DAG(
    dag_id="supply_chain_shipment_etl",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["supply_chain", "etl", "staged"],
    description="Ingest shipment extracts from three vendors, cleanse and normalize them, load into inventory database, and send summary notification",
) as dag:
    
    def ingest_vendor_a_callable(**context):
        """Ingest raw shipment data from vendor A."""
        logging.info("Ingesting vendor A shipment data")
        # Simulate reading vendor A CSV file
        # In production, this would read from actual file path
        data = {
            "shipment_id": ["A001", "A002"],
            "vendor": ["A", "A"],
            "quantity": [100, 200],
            "date": ["2024-01-15", "2024-01-15"]
        }
        df = pd.DataFrame(data)
        # Store in XCom for downstream tasks
        context["task_instance"].xcom_push(key="vendor_a_data", value=df.to_dict())
        logging.info("Vendor A data ingested successfully")
        return "vendor_a_data"
    
    def ingest_vendor_b_callable(**context):
        """Ingest raw shipment data from vendor B."""
        logging.info("Ingesting vendor B shipment data")
        # Simulate reading vendor B CSV file
        data = {
            "shipment_id": ["B001", "B002"],
            "vendor": ["B", "B"],
            "quantity": [150, 250],
            "date": ["2024-01-15", "2024-01-15"]
        }
        df = pd.DataFrame(data)
        context["task_instance"].xcom_push(key="vendor_b_data", value=df.to_dict())
        logging.info("Vendor B data ingested successfully")
        return "vendor_b_data"
    
    def ingest_vendor_c_callable(**context):
        """Ingest raw shipment data from vendor C."""
        logging.info("Ingesting vendor C shipment data")
        # Simulate reading vendor C CSV file
        data = {
            "shipment_id": ["C001", "C002"],
            "vendor": ["C", "C"],
            "quantity": [120, 180],
            "date": ["2024-01-15", "2024-01-15"]
        }
        df = pd.DataFrame(data)
        context["task_instance"].xcom_push(key="vendor_c_data", value=df.to_dict())
        logging.info("Vendor C data ingested successfully")
        return "vendor_c_data"
    
    def cleanse_data_callable(**context):
        """Cleanse, normalize, validate, and enrich the vendor shipment data."""
        logging.info("Cleansing and normalizing shipment data")
        
        # Pull data from XCom
        ti = context["task_instance"]
        vendor_a_data = ti.xcom_pull(task_ids="ingest_vendor_a", key="vendor_a_data")
        vendor_b_data = ti.xcom_pull(task_ids="ingest_vendor_b", key="vendor_b_data")
        vendor_c_data = ti.xcom_pull(task_ids="ingest_vendor_c", key="vendor_c_data")
        
        # Convert back to DataFrames
        df_a = pd.DataFrame(vendor_a_data)
        df_b = pd.DataFrame(vendor_b_data)
        df_c = pd.DataFrame(vendor_c_data)
        
        # Combine all vendor data
        combined_df = pd.concat([df_a, df_b, df_c], ignore_index=True)
        
        # Data cleansing and normalization
        # Normalize SKU (assuming shipment_id is SKU-like)
        combined_df["normalized_sku"] = combined_df["shipment_id"].str.upper()
        
        # Enrich with location data (simulated)
        location_mapping = {"A": "North America", "B": "Europe", "C": "Asia Pacific"}
        combined_df["region"] = combined_df["vendor"].map(location_mapping)
        
        # Validate data
        combined_df = combined_df[combined_df["quantity"] > 0]
        
        # Store cleansed data
        context["task_instance"].xcom_push(key="cleansed_shipment_data", value=combined_df.to_dict())
        logging.info(f"Cleansed {len(combined_df)} shipment records")
        return "cleansed_shipment_data"
    
    def load_to_db_callable(**context):
        """Load the processed shipment data into the inventory database."""
        logging.info("Loading shipment data to inventory database")
        
        # Pull cleansed data from XCom
        ti = context["task_instance"]
        cleansed_data = ti.xcom_pull(task_ids="cleanse_data", key="cleansed_shipment_data")
        
        # Convert back to DataFrame
        df = pd.DataFrame(cleansed_data)
        
        # Use PostgresHook to connect to database
        postgres_hook = PostgresHook(postgres_conn_id="postgres_default")
        
        # Create table if not exists (simplified schema)
        create_table_sql = """
        CREATE TABLE IF NOT EXISTS inventory_shipments (
            id SERIAL PRIMARY KEY,
            shipment_id VARCHAR(50),
            vendor VARCHAR(10),
            quantity INTEGER,
            date DATE,
            normalized_sku VARCHAR(50),
            region VARCHAR(50),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
        postgres_hook.run(create_table_sql)
        
        # Insert data (simplified - in production would use bulk insert)
        for _, row in df.iterrows():
            insert_sql = """
            INSERT INTO inventory_shipments 
            (shipment_id, vendor, quantity, date, normalized_sku, region)
            VALUES (%s, %s, %s, %s, %s, %s);
            """
            postgres_hook.run(
                insert_sql,
                parameters=(
                    row["shipment_id"],
                    row["vendor"],
                    int(row["quantity"]),
                    row["date"],
                    row["normalized_sku"],
                    row["region"]
                )
            )
        
        logging.info(f"Loaded {len(df)} records to inventory database")
        return "db_load_complete"
    
    # Define tasks
    ingest_vendor_a = PythonOperator(
        task_id="ingest_vendor_a",
        python_callable=ingest_vendor_a_callable,
    )
    
    ingest_vendor_b = PythonOperator(
        task_id="ingest_vendor_b",
        python_callable=ingest_vendor_b_callable,
    )
    
    ingest_vendor_c = PythonOperator(
        task_id="ingest_vendor_c",
        python_callable=ingest_vendor_c_callable,
    )
    
    cleanse_data = PythonOperator(
        task_id="cleanse_data",
        python_callable=cleanse_data_callable,
    )
    
    load_to_db = PythonOperator(
        task_id="load_to_db",
        python_callable=load_to_db_callable,
    )
    
    send_summary_email = EmailOperator(
        task_id="send_summary_email",
        to="admin@example.com",
        subject="Supply Chain Shipment ETL Summary - {{ ds }}",
        html_content="""
        <h3>Supply Chain Shipment ETL Summary</h3>
        <p>Date: {{ ds }}</p>
        <p>Status: Completed successfully</p>
        <p>All vendor shipment data has been processed and loaded to the inventory database.</p>
        """,
    )
    
    # Define dependencies
    [ingest_vendor_a, ingest_vendor_b, ingest_vendor_c] >> cleanse_data
    cleanse_data >> load_to_db
    load_to_db >> send_summary_email