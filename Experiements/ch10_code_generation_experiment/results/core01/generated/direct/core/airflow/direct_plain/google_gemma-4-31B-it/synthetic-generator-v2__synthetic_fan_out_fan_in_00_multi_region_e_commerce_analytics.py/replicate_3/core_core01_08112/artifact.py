import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# Setup logging
logger = logging.getLogger("airflow.task")

def ingest_regional_data(region, **kwargs):
    """
    Simulates ingesting sales data from regional_sales_databases.
    """
    logger.info(f"Ingesting sales data for region: {region}")
    # In a real scenario, this would use a PostgresOperator or a custom hook
    # to query the 'regional_sales_databases' connection.
    output_file = f"sales_data_{region.replace(' ', '_')}"
    logger.info(f"Successfully created {output_file}")
    return output_file

def convert_currency_to_usd(region, **kwargs):
    """
    Simulates converting regional sales data to USD.
    """
    ti = kwargs['ti']
    # Pull the output from the corresponding ingest task
    input_file = ti.xcom_pull(task_ids=f"ingest_{region.lower().replace('-', '_')}")
    logger.info(f"Converting currency for {region} using input {input_file}")
    
    output_file = f"converted_data_{region.replace(' ', '_')}"
    logger.info(f"Successfully created {output_file}")
    return output_file

def aggregate_global_revenue(**kwargs):
    """
    Aggregates all converted regional datasets into one global report.
    """
    ti = kwargs['ti']
    regions = ['us_east', 'us_west', 'eu', 'apac']
    converted_files = []
    
    for region in regions:
        file = ti.xcom_pull(task_ids=f"convert_currency_{region}")
        converted_files.append(file)
    
    execution_date = kwargs['ds']
    output_report = f"global_revenue_report_{execution_date}.csv"
    
    logger.info(f"Aggregating files: {converted_files}")
    logger.info(f"Global revenue report generated: {output_report}")
    return output_report

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics',
    default_args=default_args,
    description='Ingest regional sales data in parallel, convert to USD, and aggregate global revenue',
    schedule_interval='@daily',
    catchup=False,
    tags=['ecommerce', 'analytics', 'fan_out_fan_in'],
) as dag:

    # 1. Start Marker
    start_pipeline = EmptyOperator(
        task_id='start_pipeline'
    )

    # Regional Configuration for Fan-Out
    regions_config = [
        {'id': 'us_east', 'name': 'US-East'},
        {'id': 'us_west', 'name': 'US-West'},
        {'id': 'eu', 'name': 'EU'},
        {'id': 'apac', 'name': 'APAC'},
    ]

    # We will store the conversion tasks to link them to the aggregator later
    conversion_tasks = []

    for region in regions_config:
        r_id = region['id']
        r_name = region['name']

        # 2-5. Ingestion Tasks
        ingest_task = PythonOperator(
            task_id=f"ingest_{r_id}",
            python_callable=ingest_regional_data,
            op_kwargs={'region': r_name},
        )

        # 6-9. Conversion Tasks
        convert_task = PythonOperator(
            task_id=f"convert_currency_{r_id}",
            python_callable=convert_currency_to_usd,
            op_kwargs={'region': r_name},
        )

        # Define regional sequence: Start -> Ingest -> Convert
        start_pipeline >> ingest_task >> convert_task
        conversion_tasks.append(convert_task)

    # 10. Aggregation Task (Fan-In)
    aggregate_global_revenue_task = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue,
    )

    # 11. End Marker
    end_pipeline = EmptyOperator(
        task_id='end_pipeline'
    )

    # Define Fan-In dependencies: All conversion tasks must complete before aggregation
    conversion_tasks >> aggregate_global_revenue_task >> end_pipeline