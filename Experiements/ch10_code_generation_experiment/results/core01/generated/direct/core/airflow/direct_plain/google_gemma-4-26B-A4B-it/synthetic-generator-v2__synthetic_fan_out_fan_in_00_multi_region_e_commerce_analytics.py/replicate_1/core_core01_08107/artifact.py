from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

# Default arguments based on pipeline description
default_args = {
    'owner': 'ecommerce_analytics',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def ingest_region_data(region: str):
    """
    Simulates ingesting sales data for a specific region from regional_sales_databases.
    """
    print(f"Ingesting sales data for region: {region}")
    print(f"Outputting file: sales_data_{region}")

def convert_currency_data(region: str):
    """
    Simulates converting regional sales data to USD.
    """
    print(f"Converting {region} sales data to USD.")
    print(f"Outputting file: converted_data_{region}")

def aggregate_revenue():
    """
    Simulates aggregating all converted regional datasets into one global report.
    """
    execution_date = "{{ ds }}"
    print(f"Aggregating all converted datasets.")
    print(f"Generating final report: global_revenue_report_{execution_date}.csv")

with DAG(
    dag_id='multi_region_ecommerce_analytics',
    default_args=default_args,
    description='Ingest regional sales data in parallel, convert to USD, and aggregate global revenue',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['ecommerce', 'analytics', 'fan_out_fan_in'],
) as dag:

    start_pipeline = EmptyOperator(
        task_id='start_pipeline'
    )

    end_pipeline = EmptyOperator(
        task_id='end_pipeline'
    )

    # Define regions to iterate through for fan-out pattern
    regions = ['US-East', 'US-West', 'EU', 'APAC']

    # Lists to keep track of task dependencies for fan-in
    ingest_tasks = []
    convert_tasks = []

    for region in regions:
        # Ingest Tasks
        ingest_task = PythonOperator(
            task_id=f'ingest_{region.lower().replace("-", "_")}',
            python_callable=ingest_region_data,
            op_kwargs={'region': region},
        )
        
        # Convert Tasks
        convert_task = PythonOperator(
            task_id=f'convert_currency_{region.lower().replace("-", "_")}',
            python_callable=convert_currency_data,
            op_kwargs={'region': region},
        )

        # Build local dependencies: ingest -> convert
        ingest_task >> convert_task
        
        # Store for global dependencies
        ingest_tasks.append(ingest_task)
        convert_tasks.append(convert_task)

    # Aggregate Task
    aggregate_global_revenue = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_revenue,
    )

    # Define Global Topology
    # 1. Start -> All Ingests
    start_pipeline >> ingest_tasks

    # 2. All Converts -> Aggregate (Fan-in)
    convert_tasks >> aggregate_global_revenue

    # 3. Aggregate -> End
    aggregate_global_revenue >> end_pipeline