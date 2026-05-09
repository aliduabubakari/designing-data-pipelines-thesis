from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# Default arguments based on pipeline description
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def ingest_regional_data(region: str):
    """
    Simulates ingesting sales data for a specific region from regional_sales_databases.
    """
    print(f"Ingesting sales data for region: {region}")
    print(f"Outputting file: sales_data_{region}")
    return f"sales_data_{region}"

def convert_currency_to_usd(region: str):
    """
    Simulates converting regional sales data to USD.
    """
    print(f"Converting {region} sales data to USD.")
    print(f"Input: sales_data_{region}")
    print(f"Output: converted_data_{region}")
    return f"converted_data_{region}"

def aggregate_revenue():
    """
    Simulates aggregating all converted regional datasets into one global report.
    """
    print("Aggregating all converted regional datasets...")
    print("Inputs: converted_data_US-East, converted_data_US-West, converted_data_EU, converted_data_APAC")
    execution_date = "{{ ds }}"
    print(f"Outputting file: global_revenue_report_{execution_date}.csv")

with DAG(
    dag_id='multi_region_ecommerce_analytics',
    default_args=default_args,
    description='Ingest regional sales data in parallel, convert to USD, and aggregate into a global report.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['ecommerce', 'analytics'],
) as dag:

    # 1. Start Marker
    start_pipeline = EmptyOperator(
        task_id='start_pipeline'
    )

    # 2-5. Ingestion Tasks (Fan-out)
    regions = ['US-East', 'US-West', 'EU', 'APAC']
    
    ingest_tasks = {}
    for region in regions:
        ingest_tasks[region] = PythonOperator(
            task_id=f'ingest_{region.lower().replace("-", "_")}',
            python_callable=ingest_regional_data,
            op_kwargs={'region': region}
        )

    # 6-9. Conversion Tasks
    convert_tasks = {}
    for region in regions:
        convert_tasks[region] = PythonOperator(
            task_id=f'convert_currency_{region.lower().replace("-", "_")}',
            python_callable=convert_currency_to_usd,
            op_kwargs={'region': region}
        )

    # 10. Aggregation Task (Fan-in)
    aggregate_global_revenue = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_revenue
    )

    # 11. End Marker
    end_pipeline = EmptyOperator(
        task_id='end_pipeline'
    )

    # Define Dependencies
    # Start -> Ingestions
    start_pipeline >> list(ingest_tasks.values())

    # Ingestions -> Conversions (Parallel per region)
    for region in regions:
        ingest_tasks[region] >> convert_tasks[region]

    # Conversions -> Aggregation (Fan-in)
    list(convert_tasks.values()) >> aggregate_global_revenue

    # Aggregation -> End
    aggregate_global_revenue >> end_pipeline