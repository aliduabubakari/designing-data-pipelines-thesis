from __future__ import annotations

import datetime
import os
from pathlib import Path

from airflow.models.dag import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=5),
    "start_date": datetime.datetime(2024, 1, 1),
}


def ingest_regional_sales(region: str) -> str:
    """Simulate ingesting sales data for a specific region."""
    output_file = f"sales_data_{region}"
    # Simulate database extraction and file creation
    Path(f"/tmp/{output_file}").touch()
    print(f"Ingested sales data for {region} region")
    return output_file


def convert_currency_to_usd(region: str) -> str:
    """Convert regional sales data to USD."""
    input_file = f"sales_data_{region}"
    output_file = f"converted_data_{region}"
    
    # Simulate currency conversion
    if not os.path.exists(f"/tmp/{input_file}"):
        raise FileNotFoundError(f"Input file {input_file} not found")
    
    Path(f"/tmp/{output_file}").touch()
    print(f"Converted {region} sales data to USD")
    return output_file


def aggregate_global_revenue(**context) -> str:
    """Aggregate all converted regional datasets into a global report."""
    regions = ["US-East", "US-West", "EU", "APAC"]
    converted_files = []
    
    for region in regions:
        file_path = f"/tmp/converted_data_{region}"
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"Converted data file for {region} not found")
        converted_files.append(file_path)
    
    # Create global revenue report
    execution_date = context["ds"]
    report_file = f"/tmp/global_revenue_report_{execution_date}.csv"
    Path(report_file).touch()
    
    print(f"Created global revenue report: {report_file}")
    return report_file


with DAG(
    dag_id="synthetic_generator_v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics",
    dag_display_name="multi_region_ecommerce_analytics",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    tags=["ecommerce", "analytics", "multi-region"],
    doc_md="""
    ### Multi-Region E-Commerce Analytics Pipeline
    
    Ingest regional sales data in parallel, convert each region to USD, 
    aggregate all converted datasets, and emit one global revenue report.
    """,
) as dag:
    
    start_pipeline = DummyOperator(
        task_id="start_pipeline",
    )
    
    with TaskGroup("regional_ingestion", tooltip="Ingest sales data from all regions") as ingestion_group:
        ingest_us_east = PythonOperator(
            task_id="ingest_us_east",
            python_callable=ingest_regional_sales,
            op_kwargs={"region": "US-East"},
        )
        
        ingest_us_west = PythonOperator(
            task_id="ingest_us_west",
            python_callable=ingest_regional_sales,
            op_kwargs={"region": "US-West"},
        )
        
        ingest_eu = PythonOperator(
            task_id="ingest_eu",
            python_callable=ingest_regional_sales,
            op_kwargs={"region": "EU"},
        )
        
        ingest_apac = PythonOperator(
            task_id="ingest_apac",
            python_callable=ingest_regional_sales,
            op_kwargs={"region": "APAC"},
        )
    
    with TaskGroup("currency_conversion", tooltip="Convert all regional data to USD") as conversion_group:
        convert_currency_us_east = PythonOperator(
            task_id="convert_currency_us_east",
            python_callable=convert_currency_to_usd,
            op_kwargs={"region": "US-East"},
        )
        
        convert_currency_us_west = PythonOperator(
            task_id="convert_currency_us_west",
            python_callable=convert_currency_to_usd,
            op_kwargs={"region": "US-West"},
        )
        
        convert_currency_eu = PythonOperator(
            task_id="convert_currency_eu",
            python_callable=convert_currency_to_usd,
            op_kwargs={"region": "EU"},
        )
        
        convert_currency_apac = PythonOperator(
            task_id="convert_currency_apac",
            python_callable=convert_currency_to_usd,
            op_kwargs={"region": "APAC"},
        )
    
    aggregate_global_revenue = PythonOperator(
        task_id="aggregate_global_revenue",
        python_callable=aggregate_global_revenue,
    )
    
    end_pipeline = DummyOperator(
        task_id="end_pipeline",
    )
    
    # Set up dependencies
    start_pipeline >> ingestion_group
    
    # Link ingestion to conversion
    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac
    
    # All conversion tasks must complete before aggregation
    conversion_group >> aggregate_global_revenue
    
    # Final step
    aggregate_global_revenue >> end_pipeline