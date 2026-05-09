from __future__ import annotations

import datetime
import os
from typing import Any

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=5),
    "start_date": datetime.datetime(2024, 1, 1),
}


def start_pipeline_function() -> None:
    """Mark the start of pipeline execution."""
    print("Starting multi-region e-commerce analytics pipeline")


def ingest_region_data(region: str) -> str:
    """Ingest sales data for a specific region."""
    print(f"Ingesting sales data for region: {region}")
    # Simulate data ingestion - in real implementation, this would query regional_sales_databases
    output_file = f"sales_data_{region}"
    # Create a dummy file to simulate data extraction
    with open(output_file, "w") as f:
        f.write(f"Sample sales data for {region}\n")
    return output_file


def ingest_us_east_function() -> str:
    """Ingest sales data for the US-East region."""
    return ingest_region_data("US-East")


def ingest_us_west_function() -> str:
    """Ingest sales data for the US-West region."""
    return ingest_region_data("US-West")


def ingest_eu_function() -> str:
    """Ingest sales data for the EU region."""
    return ingest_region_data("EU")


def ingest_apac_function() -> str:
    """Ingest sales data for the APAC region."""
    return ingest_region_data("APAC")


def convert_currency_to_usd(region: str, **kwargs) -> str:
    """Convert regional sales data to USD."""
    print(f"Converting {region} sales data to USD")
    # Get the input file from XCom
    ti = kwargs["ti"]
    input_file = ti.xcom_pull(task_ids=f"ingest_{region.lower().replace('-', '_')}")
    
    # Simulate currency conversion
    output_file = f"converted_data_{region}"
    with open(input_file, "r") as infile, open(output_file, "w") as outfile:
        for line in infile:
            # In real implementation, this would apply currency conversion rates
            outfile.write(f"USD: {line.strip()}\n")
    
    # Clean up input file
    os.remove(input_file)
    return output_file


def convert_currency_us_east_function(**kwargs) -> str:
    """Convert US-East sales data to USD."""
    return convert_currency_to_usd("US-East", **kwargs)


def convert_currency_us_west_function(**kwargs) -> str:
    """Convert US-West sales data to USD."""
    return convert_currency_to_usd("US-West", **kwargs)


def convert_currency_eu_function(**kwargs) -> str:
    """Convert EU sales data to USD."""
    return convert_currency_to_usd("EU", **kwargs)


def convert_currency_apac_function(**kwargs) -> str:
    """Convert APAC sales data to USD."""
    return convert_currency_to_usd("APAC", **kwargs)


def aggregate_global_revenue_function(**kwargs) -> str:
    """Aggregate all converted regional datasets into one global report."""
    print("Aggregating all regional data into global revenue report")
    ti = kwargs["ti"]
    
    # Pull all converted data files
    regions = ["US-East", "US-West", "EU", "APAC"]
    converted_files = []
    
    for region in regions:
        task_id = f"convert_currency_{region.lower().replace('-', '_')}"
        converted_file = ti.xcom_pull(task_ids=task_id)
        converted_files.append(converted_file)
    
    # Create the global report
    execution_date = kwargs["ds"]
    output_file = f"global_revenue_report_{execution_date}.csv"
    
    with open(output_file, "w") as outfile:
        outfile.write("Region,Revenue_USD\n")
        for converted_file in converted_files:
            with open(converted_file, "r") as infile:
                for line in infile:
                    outfile.write(line)
    
    # Clean up converted files
    for converted_file in converted_files:
        os.remove(converted_file)
    
    print(f"Global revenue report created: {output_file}")
    return output_file


def end_pipeline_function(**kwargs) -> None:
    """Mark the end of pipeline execution."""
    ti = kwargs["ti"]
    report_file = ti.xcom_pull(task_ids="aggregate_global_revenue")
    print(f"Pipeline completed successfully. Report available at: {report_file}")


with DAG(
    dag_id="multi_region_ecommerce_analytics",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    description="Ingest regional sales data in parallel, convert to USD, aggregate, and emit global revenue report",
    tags=["ecommerce", "analytics", "multi-region"],
) as dag:
    
    start_pipeline = PythonOperator(
        task_id="start_pipeline",
        python_callable=start_pipeline_function,
    )
    
    ingest_us_east = PythonOperator(
        task_id="ingest_us_east",
        python_callable=ingest_us_east_function,
    )
    
    ingest_us_west = PythonOperator(
        task_id="ingest_us_west",
        python_callable=ingest_us_west_function,
    )
    
    ingest_eu = PythonOperator(
        task_id="ingest_eu",
        python_callable=ingest_eu_function,
    )
    
    ingest_apac = PythonOperator(
        task_id="ingest_apac",
        python_callable=ingest_apac_function,
    )
    
    convert_currency_us_east = PythonOperator(
        task_id="convert_currency_us_east",
        python_callable=convert_currency_us_east_function,
    )
    
    convert_currency_us_west = PythonOperator(
        task_id="convert_currency_us_west",
        python_callable=convert_currency_us_west_function,
    )
    
    convert_currency_eu = PythonOperator(
        task_id="convert_currency_eu",
        python_callable=convert_currency_eu_function,
    )
    
    convert_currency_apac = PythonOperator(
        task_id="convert_currency_apac",
        python_callable=convert_currency_apac_function,
    )
    
    aggregate_global_revenue = PythonOperator(
        task_id="aggregate_global_revenue",
        python_callable=aggregate_global_revenue_function,
    )
    
    end_pipeline = PythonOperator(
        task_id="end_pipeline",
        python_callable=end_pipeline_function,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )
    
    # Define dependencies
    start_pipeline >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]
    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac
    
    [convert_currency_us_east, convert_currency_us_west, convert_currency_eu, convert_currency_apac] >> aggregate_global_revenue
    aggregate_global_revenue >> end_pipeline