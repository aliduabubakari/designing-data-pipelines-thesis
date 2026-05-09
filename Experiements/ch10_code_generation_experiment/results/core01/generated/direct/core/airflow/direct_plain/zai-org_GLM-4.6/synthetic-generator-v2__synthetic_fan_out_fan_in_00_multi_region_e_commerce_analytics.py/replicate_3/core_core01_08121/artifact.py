from __future__ import annotations

import datetime
import logging
from typing import Any

from airflow.models.dag import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=5),
    "start_date": datetime.datetime(2024, 1, 1),
}

with DAG(
    dag_id="multi_region_ecommerce_analytics",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["ecommerce", "analytics", "multi-region"],
    description="Ingest regional sales data in parallel, convert to USD, and aggregate global revenue",
) as dag:
    
    def ingest_regional_sales(region: str, **context: Any) -> str:
        """Ingest sales data for a specific region."""
        logging.info(f"Ingesting sales data for region: {region}")
        # Simulate data ingestion from regional database
        # In real implementation, this would connect to regional_sales_databases
        data_file = f"sales_data_{region}"
        logging.info(f"Successfully ingested data to {data_file}")
        # Push file path to XCom for downstream tasks
        return data_file
    
    def convert_currency_to_usd(region: str, **context: Any) -> str:
        """Convert regional sales data to USD."""
        # Get input file from previous task
        ti = context["ti"]
        input_file = ti.xcom_pull(task_ids=f"ingest_{region.lower().replace('-', '_')}")
        
        logging.info(f"Converting currency for region: {region} from {input_file}")
        # Simulate currency conversion
        # US regions would typically be in USD already, but we'll process them uniformly
        converted_file = f"converted_data_{region}"
        logging.info(f"Successfully converted data to USD: {converted_file}")
        return converted_file
    
    def aggregate_global_revenue(**context: Any) -> str:
        """Aggregate all converted regional datasets into a global report."""
        ti = context["ti"]
        execution_date = context["ds"]
        
        # Collect all converted data files
        regions = ["US-East", "US-West", "EU", "APAC"]
        converted_files = []
        
        for region in regions:
            task_id = f"convert_currency_{region.lower().replace('-', '_')}"
            converted_file = ti.xcom_pull(task_ids=task_id)
            if converted_file:
                converted_files.append(converted_file)
        
        logging.info(f"Aggregating data from files: {converted_files}")
        
        # Simulate aggregation process
        output_file = f"global_revenue_report_{execution_date}.csv"
        logging.info(f"Successfully created global revenue report: {output_file}")
        return output_file
    
    # Start pipeline marker
    start_pipeline = DummyOperator(
        task_id="start_pipeline",
    )
    
    # End pipeline marker
    end_pipeline = DummyOperator(
        task_id="end_pipeline",
    )
    
    # Ingestion tasks (parallel)
    with TaskGroup(group_id="ingestion_tasks") as ingestion_tasks:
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
    
    # Currency conversion tasks (parallel)
    with TaskGroup(group_id="conversion_tasks") as conversion_tasks:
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
    
    # Aggregation task
    aggregate_global_revenue = PythonOperator(
        task_id="aggregate_global_revenue",
        python_callable=aggregate_global_revenue,
    )
    
    # Define dependencies
    start_pipeline >> ingestion_tasks
    
    # Link ingestion to conversion
    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac
    
    # All conversions must complete before aggregation
    conversion_tasks >> aggregate_global_revenue
    
    # Final step
    aggregate_global_revenue >> end_pipeline