from __future__ import annotations

import pendulum
from datetime import timedelta

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.context import Context

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}


def ingest_vendor_a(**kwargs: Context) -> None:
    """Ingest raw shipment data from vendor A."""
    # Simulate ingestion of vendor A shipment data
    # In production, this would read from vendor_a_shipments_{{ ds_nodash }}.csv
    import pandas as pd
    import os
    
    # Create sample data for demonstration
    data = {
        "shipment_id": ["A001", "A002", "A003"],
        "vendor": "A",
        "quantity": [100, 150, 200],
        "product_code": ["PROD1", "PROD2", "PROD3"],
        "ship_date": ["2024-01-15", "2024-01-15", "2024-01-15"]
    }
    df = pd.DataFrame(data)
    
    # Store in XCom for downstream tasks
    kwargs["ti"].xcom_push(key="vendor_a_data", value=df.to_dict())
    print("Vendor A data ingested successfully")


def ingest_vendor_b(**kwargs: Context) -> None:
    """Ingest raw shipment data from vendor B."""
    # Simulate ingestion of vendor B shipment data
    import pandas as pd
    
    # Create sample data for demonstration
    data = {
        "shipment_id": ["B001", "B002", "B003"],
        "vendor": "B",
        "quantity": [50, 75, 125],
        "product_code": ["PROD4", "PROD5", "PROD6"],
        "ship_date": ["2024-01-15", "2024-01-15", "2024-01-15"]
    }
    df = pd.DataFrame(data)
    
    # Store in XCom for downstream tasks
    kwargs["ti"].xcom_push(key="vendor_b_data", value=df.to_dict())
    print("Vendor B data ingested successfully")


def ingest_vendor_c(**kwargs: Context) -> None:
    """Ingest raw shipment data from vendor C."""
    # Simulate ingestion of vendor C shipment data
    import pandas as pd
    
    # Create sample data for demonstration
    data = {
        "shipment_id": ["C001", "C002", "C003"],
        "vendor": "C",
        "quantity": [80, 120, 180],
        "product_code": ["PROD7", "PROD8", "PROD9"],
        "ship_date": ["2024-01-15", "2024-01-15", "2024-01-15"]
    }
    df = pd.DataFrame(data)
    
    # Store in XCom for downstream tasks
    kwargs["ti"].xcom_push(key="vendor_c_data", value=df.to_dict())
    print("Vendor C data ingested successfully")


def cleanse_data(**kwargs: Context) -> None:
    """Cleanse, normalize, validate, and enrich the vendor shipment data."""
    import pandas as pd
    
    # Pull data from XCom
    ti = kwargs["ti"]
    vendor_a_data = ti.xcom_pull(task_ids="ingest_vendor_a", key="vendor_a_data")
    vendor_b_data = ti.xcom_pull(task_ids="ingest_vendor_b", key="vendor_b_data")
    vendor_c_data = ti.xcom_pull(task_ids="ingest_vendor_c", key="vendor_c_data")
    
    # Convert to DataFrames
    df_a = pd.DataFrame(vendor_a_data)
    df_b = pd.DataFrame(vendor_b_data)
    df_c = pd.DataFrame(vendor_c_data)
    
    # Combine all vendor data
    combined_df = pd.concat([df_a, df_b, df_c], ignore_index=True)
    
    # Normalize SKUs (product codes)
    combined_df["normalized_sku"] = combined_df["product_code"].str.upper()
    
    # Enrich with location data (simulated)
    location_mapping = {"A": "Warehouse_North", "B": "Warehouse_South", "C": "Warehouse_East"}
    combined_df["location"] = combined_df["vendor"].map(location_mapping)
    
    # Validate data
    combined_df = combined_df[combined_df["quantity"] > 0]
    
    # Store cleansed data in XCom
    kwargs["ti"].xcom_push(key="cleansed_shipment_data", value=combined_df.to_dict())
    print(f"Cleansed {len(combined_df)} shipment records")


def load_to_db(**kwargs: Context) -> None:
    """Load the processed shipment data into the inventory database."""
    import pandas as pd
    from sqlalchemy import create_engine
    
    # Pull cleansed data from XCom
    ti = kwargs["ti"]
    cleansed_data = ti.xcom_pull(task_ids="cleanse_data", key="cleansed_shipment_data")
    
    # Convert to DataFrame
    df = pd.DataFrame(cleansed_data)
    
    # Use PostgresHook to get connection
    postgres_hook = PostgresHook(postgres_conn_id="postgres_default")
    
    # Create table if not exists
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS inventory_shipments (
        shipment_id VARCHAR(50) PRIMARY KEY,
        vendor VARCHAR(10),
        quantity INTEGER,
        product_code VARCHAR(50),
        ship_date DATE,
        normalized_sku VARCHAR(50),
        location VARCHAR(100),
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
    );
    """
    postgres_hook.run(create_table_sql)
    
    # Insert data (using upsert to handle duplicates)
    for _, row in df.iterrows():
        upsert_sql = """
        INSERT INTO inventory_shipments 
        (shipment_id, vendor, quantity, product_code, ship_date, normalized_sku, location)
        VALUES (%(shipment_id)s, %(vendor)s, %(quantity)s, %(product_code)s, 
                %(ship_date)s, %(normalized_sku)s, %(location)s)
        ON CONFLICT (shipment_id) DO UPDATE SET
            vendor = EXCLUDED.vendor,
            quantity = EXCLUDED.quantity,
            product_code = EXCLUDED.product_code,
            ship_date = EXCLUDED.ship_date,
            normalized_sku = EXCLUDED.normalized_sku,
            location = EXCLUDED.location;
        """
        postgres_hook.run(upsert_sql, parameters=row.to_dict())
    
    print(f"Loaded {len(df)} records to inventory database")
    kwargs["ti"].xcom_push(key="db_load_complete", value=True)


with DAG(
    dag_id="synthetic_generator_v2__synthetic_staged_etl_01_supply_chain_etl",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule_interval="@daily",
    catchup=False,
    doc_md="""
    ### Supply Chain Shipment ETL
    
    Ingest shipment extracts from three vendors, cleanse and normalize them, 
    load the consolidated results into an inventory database, and send a summary notification.
    """,
    tags=["supply_chain", "etl", "batch"],
    default_args=default_args,
) as dag:
    
    ingest_vendor_a_task = PythonOperator(
        task_id="ingest_vendor_a",
        python_callable=ingest_vendor_a,
    )
    
    ingest_vendor_b_task = PythonOperator(
        task_id="ingest_vendor_b",
        python_callable=ingest_vendor_b,
    )
    
    ingest_vendor_c_task = PythonOperator(
        task_id="ingest_vendor_c",
        python_callable=ingest_vendor_c,
    )
    
    cleanse_data_task = PythonOperator(
        task_id="cleanse_data",
        python_callable=cleanse_data,
    )
    
    load_to_db_task = PythonOperator(
        task_id="load_to_db",
        python_callable=load_to_db,
    )
    
    send_summary_email_task = EmailOperator(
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
    ingest_vendor_a_task >> cleanse_data_task
    ingest_vendor_b_task >> cleanse_data_task
    ingest_vendor_c_task >> cleanse_data_task
    cleanse_data_task >> load_to_db_task
    load_to_db_task >> send_summary_email_task