"""
Multi-Region E-Commerce Analytics Pipeline

Pipeline ID: synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics.py
Purpose: Ingest regional sales data in parallel, convert each region to USD,
         aggregate all converted datasets, and emit one global revenue report.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

# Default arguments for all tasks
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# Region configuration
REGIONS = ["US-East", "US-West", "EU", "APAC"]


def ingest_regional_sales(region: str, **kwargs) -> str:
    """
    Ingest sales data for a specific region from the regional sales database.

    Args:
        region: The region identifier (US-East, US-West, EU, APAC)

    Returns:
        Path to the extracted sales data file
    """
    execution_date = kwargs.get("execution_date", datetime.now())
    date_str = execution_date.strftime("%Y-%m-%d")

    # Simulate data ingestion - in production, connect to regional_sales_databases
    output_file = f"/data/sales_data_{region}_{date_str}.csv"
    print(f"Ingesting sales data for region: {region}")
    print(f"Output file: {output_file}")

    return output_file


def convert_currency_to_usd(region: str, **kwargs) -> str:
    """
    Convert regional sales data to USD currency.

    Args:
        region: The region identifier

    Returns:
        Path to the converted data file
    """
    execution_date = kwargs.get("execution_date", datetime.now())
    date_str = execution_date.strftime("%Y-%m-%d")

    input_file = f"/data/sales_data_{region}_{date_str}.csv"
    output_file = f"/data/converted_data_{region}_{date_str}.csv"

    print(f"Converting currency for region: {region}")
    print(f"Input file: {input_file}")
    print(f"Output file: {output_file}")

    return output_file


def aggregate_global_revenue(**kwargs) -> str:
    """
    Aggregate all converted regional datasets into one global revenue report.

    Returns:
        Path to the global revenue report
    """
    execution_date = kwargs.get("execution_date", datetime.now())
    date_str = execution_date.strftime("%Y-%m-%d")

    # Collect all converted data files
    converted_files = [
        f"/data/converted_data_{region}_{date_str}.csv" for region in REGIONS
    ]
    output_file = f"/data/global_revenue_report_{date_str}.csv"

    print(f"Aggregating global revenue from regions: {REGIONS}")
    print(f"Input files: {converted_files}")
    print(f"Output file: {output_file}")

    return output_file


with DAG(
    dag_id="multi_region_ecommerce_analytics",
    default_args=default_args,
    description="Ingest regional sales data in parallel, convert to USD, and aggregate global revenue",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["ecommerce", "analytics", "multi-region"],
) as dag:

    # Start marker
    start_pipeline = EmptyOperator(task_id="start_pipeline")

    # Ingest tasks for each region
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

    # Currency conversion tasks for each region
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

    # End marker
    end_pipeline = EmptyOperator(task_id="end_pipeline")

    # Define dependencies - fan out from start
    start_pipeline >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]

    # Each ingest task flows to its corresponding convert task
    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac

    # All convert tasks fan in to aggregation
    [
        convert_currency_us_east,
        convert_currency_us_west,
        convert_currency_eu,
        convert_currency_apac,
    ] >> aggregate_global_revenue

    # Aggregation flows to end
    aggregate_global_revenue >> end_pipeline