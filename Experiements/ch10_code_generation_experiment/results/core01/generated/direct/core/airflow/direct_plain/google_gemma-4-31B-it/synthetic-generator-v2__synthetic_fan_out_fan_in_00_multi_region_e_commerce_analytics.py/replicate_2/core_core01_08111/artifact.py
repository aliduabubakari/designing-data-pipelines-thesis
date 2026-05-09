import logging
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

# Default arguments as per pipeline description
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# --- Task Implementations ---

def ingest_sales_data(region, **kwargs):
    """
    Simulates ingesting sales data from regional_sales_databases.
    """
    logging.info(f"Ingesting sales data for region: {region}")
    # In a real scenario, this would use a PostgresOperator or a custom hook
    # to query the 'regional_sales_databases' connection.
    output_file = f"sales_data_{region.replace(' ', '_')}"
    logging.info(f"Successfully created {output_file}")
    return output_file

def convert_currency_to_usd(region, **kwargs):
    """
    Simulates converting regional sales data to USD.
    """
    logging.info(f"Converting currency to USD for region: {region}")
    input_file = f"sales_data_{region.replace(' ', '_')}"
    output_file = f"converted_data_{region.replace(' ', '_')}"
    logging.info(f"Processed {input_file} -> {output_file}")
    return output_file

def aggregate_global_revenue(**kwargs):
    """
    Simulates aggregating all converted regional datasets into a global report.
    """
    regions = ['US-East', 'US-West', 'EU', 'APAC']
    logging.info("Aggregating global revenue from all regions...")
    
    for region in regions:
        file = f"converted_data_{region.replace(' ', '_')}"
        logging.info(f"Reading {file}...")
    
    execution_date = kwargs.get('ds')
    report_name = f"global_revenue_report_{execution_date}.csv"
    logging.info(f"Global report generated: {report_name}")
    return report_name

# --- DAG Definition ---

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics',
    name='multi_region_ecommerce_analytics',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['ecommerce', 'analytics', 'fan_out_fan_in'],
) as dag:

    # Entry point
    start_pipeline = EmptyOperator(
        task_id='start_pipeline'
    )

    # Regional configurations for fan-out
    regions = ['US-East', 'US-West', 'EU', 'APAC']
    
    # We will store the conversion tasks to link them to the aggregator
    conversion_tasks = []

    for region in regions:
        # Ingest Task
        ingest_task_id = f"ingest_{region.lower().replace('-', '_')}"
        ingest_task = PythonOperator(
            task_id=ingest_task_id,
            python_callable=ingest_sales_data,
            op_kwargs={'region': region},
        )

        # Convert Task
        convert_task_id = f"convert_currency_{region.lower().replace('-', '_')}"
        convert_task = PythonOperator(
            task_id=convert_task_id,
            python_callable=convert_currency_to_usd,
            op_kwargs={'region': region},
        )

        # Define regional sequence: start -> ingest -> convert
        start_pipeline >> ingest_task >> convert_task
        
        conversion_tasks.append(convert_task)

    # Fan-in: Aggregate all converted data
    aggregate_global_revenue_task = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue,
    )

    # End marker
    end_pipeline = EmptyOperator(
        task_id='end_pipeline'
    )

    # Set dependencies for fan-in and final step
    conversion_tasks >> aggregate_global_revenue_task >> end_pipeline