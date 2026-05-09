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

# Mock functions to implement the logic described in the pipeline steps
def ingest_sales_data(region, **kwargs):
    logging.info(f"Ingesting sales data for region: {region} from regional_sales_databases")
    # Logic to extract data and save to sales_data_{region}
    return f"sales_data_{region}"

def convert_currency_to_usd(region, **kwargs):
    logging.info(f"Converting currency for region: {region} to USD")
    # Logic to read sales_data_{region} and save to converted_data_{region}
    return f"converted_data_{region}"

def aggregate_global_revenue(**kwargs):
    logging.info("Aggregating all converted regional datasets into global revenue report")
    execution_date = kwargs['ds']
    report_name = f"global_revenue_report_{execution_date}.csv"
    # Logic to aggregate converted_data_US-East, US-West, EU, APAC
    logging.info(f"Generated report: {report_name}")
    return report_name

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_fan_in_00_multi_region_e_commerce_analytics',
    name='multi_region_ecommerce_analytics',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['ecommerce', 'analytics', 'fan_out_fan_in'],
) as dag:

    # 1. Start Pipeline Marker
    start_pipeline = EmptyOperator(
        task_id='start_pipeline'
    )

    # Regional Configuration for Fan-Out
    regions = ['US-East', 'US-West', 'EU', 'APAC']
    
    # We will store the conversion tasks to link them to the aggregator later
    conversion_tasks = []

    for region in regions:
        # 2-5. Ingest Tasks
        ingest_task_id = f'ingest_{region.lower().replace("-", "_")}'
        ingest_task = PythonOperator(
            task_id=ingest_task_id,
            python_callable=ingest_sales_data,
            op_kwargs={'region': region},
        )

        # 6-9. Convert Currency Tasks
        convert_task_id = f'convert_currency_{region.lower().replace("-", "_")}'
        convert_task = PythonOperator(
            task_id=convert_task_id,
            python_callable=convert_currency_to_usd,
            op_kwargs={'region': region},
        )

        # Define regional sequence: start -> ingest -> convert
        start_pipeline >> ingest_task >> convert_task
        conversion_tasks.append(convert_task)

    # 10. Aggregate Global Revenue (Fan-In)
    aggregate_global_revenue = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue,
    )

    # 11. End Pipeline Marker
    end_pipeline = EmptyOperator(
        task_id='end_pipeline'
    )

    # Set dependencies for Fan-In and Final Marker
    conversion_tasks >> aggregate_global_revenue >> end_pipeline