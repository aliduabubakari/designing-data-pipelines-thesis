from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def ingest_region(region):
    """Simulate ingesting sales data for a region."""
    print(f"Ingesting sales data for {region} region")
    # In a real implementation, this would connect to regional_sales_databases
    # and extract data to create the sales_data_{region} file
    return f"sales_data_{region}"

def convert_currency(region):
    """Simulate converting sales data to USD."""
    print(f"Converting {region} sales data to USD")
    # In a real implementation, this would read sales_data_{region}
    # apply currency conversion, and create converted_data_{region}
    return f"converted_data_{region}"

def aggregate_global_revenue(**context):
    """Aggregate all converted regional datasets into global report."""
    ti = context['ti']
    
    # Pull the converted data from upstream tasks
    regions = ['US-East', 'US-West', 'EU', 'APAC']
    converted_files = []
    
    for region in regions:
        try:
            result = ti.xcom_pull(task_ids=f'convert_currency_{region.lower().replace("-", "_")}')
            converted_files.append(result)
        except Exception as e:
            print(f"Failed to get data for {region}: {e}")
    
    print(f"Aggregating converted data from: {converted_files}")
    
    # Generate report with current date
    execution_date = context['execution_date']
    report_name = f"global_revenue_report_{execution_date.strftime('%Y-%m-%d')}.csv"
    print(f"Created global revenue report: {report_name}")
    
    return report_name

def end_pipeline(**context):
    """Mark the end of pipeline execution."""
    ti = context['ti']
    report = ti.xcom_pull(task_ids='aggregate_global_revenue')
    print(f"Pipeline completed successfully. Report generated: {report}")

with DAG(
    dag_id='multi_region_ecommerce_analytics',
    default_args=default_args,
    description='Multi-Region E-Commerce Analytics Pipeline',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['ecommerce', 'analytics', 'multi-region'],
) as dag:
    
    # Start marker
    start_pipeline = DummyOperator(
        task_id='start_pipeline',
    )
    
    # End marker
    end_pipeline_task = PythonOperator(
        task_id='end_pipeline',
        python_callable=end_pipeline,
        provide_context=True,
    )
    
    # Region ingestion tasks
    ingest_us_east = PythonOperator(
        task_id='ingest_us_east',
        python_callable=ingest_region,
        op_args=['US-East'],
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    ingest_us_west = PythonOperator(
        task_id='ingest_us_west',
        python_callable=ingest_region,
        op_args=['US-West'],
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    ingest_eu = PythonOperator(
        task_id='ingest_eu',
        python_callable=ingest_region,
        op_args=['EU'],
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    ingest_apac = PythonOperator(
        task_id='ingest_apac',
        python_callable=ingest_region,
        op_args=['APAC'],
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Currency conversion tasks
    convert_currency_us_east = PythonOperator(
        task_id='convert_currency_us_east',
        python_callable=convert_currency,
        op_args=['US-East'],
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    convert_currency_us_west = PythonOperator(
        task_id='convert_currency_us_west',
        python_callable=convert_currency,
        op_args=['US-West'],
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    convert_currency_eu = PythonOperator(
        task_id='convert_currency_eu',
        python_callable=convert_currency,
        op_args=['EU'],
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    convert_currency_apac = PythonOperator(
        task_id='convert_currency_apac',
        python_callable=convert_currency,
        op_args=['APAC'],
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Aggregation task
    aggregate_global_revenue_task = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue,
        provide_context=True,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Define dependencies
    start_pipeline >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]
    
    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac
    
    [
        convert_currency_us_east,
        convert_currency_us_west,
        convert_currency_eu,
        convert_currency_apac
    ] >> aggregate_global_revenue_task
    
    aggregate_global_revenue_task >> end_pipeline_task