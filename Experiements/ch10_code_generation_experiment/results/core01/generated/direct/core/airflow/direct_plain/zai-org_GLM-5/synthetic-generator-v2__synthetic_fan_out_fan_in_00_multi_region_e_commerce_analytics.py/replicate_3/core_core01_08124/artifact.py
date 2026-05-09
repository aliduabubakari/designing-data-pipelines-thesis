"""
Multi-Region E-Commerce Analytics Pipeline

Ingest regional sales data in parallel, convert each region to USD,
aggregate all converted datasets, and emit one global revenue report.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def ingest_regional_sales(region: str, **kwargs) -> str:
    """
    Ingest sales data for a specific region from the regional sales database.

    Args:
        region: The region identifier (US-East, US-West, EU, APAC)

    Returns:
        Path to the output sales data file
    """
    print(f"Ingesting sales data for region: {region}")
    output_file = f"/data/sales_data_{region}.csv"
    print(f"Output written to: {output_file}")
    return output_file


def convert_currency(region: str, **kwargs) -> str:
    """
    Convert regional sales data to USD currency.

    Args:
        region: The region identifier (US-East, US-West, EU, APAC)

    Returns:
        Path to the converted data file
    """
    print(f"Converting currency for region: {region}")
    input_file = f"/data/sales_data_{region}.csv"
    output_file = f"/data/converted_data_{region}.csv"
    print(f"Input: {input_file}, Output: {output_file}")
    return output_file


def aggregate_global_revenue(**kwargs) -> str:
    """
    Aggregate all converted regional datasets into one global revenue report.

    Returns:
        Path to the global revenue report file
    """
    execution_date = kwargs.get('execution_date')
    date_str = execution_date.strftime('%Y-%m-%d') if execution_date else 'latest'

    regions = ['US-East', 'US-West', 'EU', 'APAC']
    input_files = [f"/data/converted_data_{region}.csv" for region in regions]
    output_file = f"/data/global_revenue_report_{date_str}.csv"

    print(f"Aggregating files: {input_files}")
    print(f"Output report: {output_file}")
    return output_file


with DAG(
    dag_id='multi_region_ecommerce_analytics',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='Multi-Region E-Commerce Analytics Pipeline: Ingest regional sales data in parallel, '
                'convert each region to USD, aggregate all converted datasets, and emit one global revenue report.',
    tags=['ecommerce', 'analytics', 'multi-region'],
) as dag:

    # Start marker
    start_pipeline = EmptyOperator(
        task_id='start_pipeline',
    )

    # Regional ingestion tasks (parallel fan-out)
    ingest_us_east = PythonOperator(
        task_id='ingest_us_east',
        python_callable=ingest_regional_sales,
        op_kwargs={'region': 'US-East'},
    )

    ingest_us_west = PythonOperator(
        task_id='ingest_us_west',
        python_callable=ingest_regional_sales,
        op_kwargs={'region': 'US-West'},
    )

    ingest_eu = PythonOperator(
        task_id='ingest_eu',
        python_callable=ingest_regional_sales,
        op_kwargs={'region': 'EU'},
    )

    ingest_apac = PythonOperator(
        task_id='ingest_apac',
        python_callable=ingest_regional_sales,
        op_kwargs={'region': 'APAC'},
    )

    # Currency conversion tasks (parallel after respective ingest)
    convert_currency_us_east = PythonOperator(
        task_id='convert_currency_us_east',
        python_callable=convert_currency,
        op_kwargs={'region': 'US-East'},
    )

    convert_currency_us_west = PythonOperator(
        task_id='convert_currency_us_west',
        python_callable=convert_currency,
        op_kwargs={'region': 'US-West'},
    )

    convert_currency_eu = PythonOperator(
        task_id='convert_currency_eu',
        python_callable=convert_currency,
        op_kwargs={'region': 'EU'},
    )

    convert_currency_apac = PythonOperator(
        task_id='convert_currency_apac',
        python_callable=convert_currency,
        op_kwargs={'region': 'APAC'},
    )

    # Aggregation task (fan-in)
    aggregate_global_revenue_task = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue,
    )

    # End marker
    end_pipeline = EmptyOperator(
        task_id='end_pipeline',
    )

    # Define dependencies
    # Fan-out from start to all ingest tasks
    start_pipeline >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]

    # Each ingest task flows to its corresponding currency conversion
    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac

    # Fan-in: all conversion tasks aggregate to global revenue
    [convert_currency_us_east, convert_currency_us_west, convert_currency_eu, convert_currency_apac] >> aggregate_global_revenue_task

    # End marker
    aggregate_global_revenue_task >> end_pipeline