from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.hooks.base import BaseHook
from datetime import datetime, timedelta
import logging
import os

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def ingest_function(region: str, **context):
    """Ingest sales data for a specific region from regional database."""
    logging.info(f"Ingesting sales data for region: {region}")
    
    # Get database connection for regional sales databases
    try:
        conn = BaseHook.get_connection('regional_sales_databases')
        logging.info(f"Using database connection: {conn.conn_id}")
        # In a real implementation, would execute SQL query against conn
        # and write results to file
    except Exception as e:
        logging.error(f"Failed to get database connection: {e}")
        raise
    
    # Simulate file output
    output_file = f"/tmp/sales_data_{region}.csv"
    with open(output_file, 'w') as f:
        f.write(f"region,amount,product\n{region},1000,product1\n")
    
    # Push file path to XCom for downstream tasks
    context['ti'].xcom_push(key='ingested_file', value=output_file)
    logging.info(f"Ingestion complete for {region}, file: {output_file}")

def convert_currency_function(region: str, **context):
    """Convert regional sales data to USD."""
    logging.info(f"Converting currency for region: {region}")
    
    # Get ingested file path from upstream task
    ti = context['ti']
    ingested_file = ti.xcom_pull(task_ids=f'ingest_{region}', key='ingested_file')
    
    if not ingested_file or not os.path.exists(ingested_file):
        raise FileNotFoundError(f"Ingested file not found: {ingested_file}")
    
    # Simulate currency conversion
    output_file = f"/tmp/converted_data_{region}.csv"
    with open(ingested_file, 'r') as f_in, open(output_file, 'w') as f_out:
        lines = f_in.readlines()
        f_out.write("region,amount_usd,product\n")
        for line in lines[1:]:  # Skip header
            parts = line.strip().split(',')
            if len(parts) >= 2:
                amount = float(parts[1])
                # Simulate conversion rate (e.g., 1.2 for EUR->USD)
                conversion_rate = 1.2 if region == 'EU' else 1.0
                usd_amount = amount * conversion_rate
                f_out.write(f"{parts[0]},{usd_amount:.2f},{parts[2]}\n")
    
    # Push converted file path to XCom
    ti.xcom_push(key='converted_file', value=output_file)
    logging.info(f"Conversion complete for {region}, file: {output_file}")

def aggregate_global_revenue_function(**context):
    """Aggregate all converted regional datasets into global report."""
    logging.info("Aggregating global revenue report")
    
    ti = context['ti']
    regions = ['us_east', 'us_west', 'eu', 'apac']
    converted_files = []
    
    # Pull all converted files from XCom
    for region in regions:
        converted_file = ti.xcom_pull(task_ids=f'convert_currency_{region}', key='converted_file')
        if not converted_file or not os.path.exists(converted_file):
            raise FileNotFoundError(f"Converted file not found for {region}: {converted_file}")
        converted_files.append(converted_file)
    
    # Generate report with current date
    report_date = datetime.now().strftime('%Y-%m-%d')
    report_file = f"/tmp/global_revenue_report_{report_date}.csv"
    
    with open(report_file, 'w') as f_out:
        f_out.write("region,total_revenue_usd\n")
        for region, file_path in zip(regions, converted_files):
            total = 0.0
            with open(file_path, 'r') as f_in:
                lines = f_in.readlines()
                for line in lines[1:]:  # Skip header
                    parts = line.strip().split(',')
                    if len(parts) >= 2:
                        total += float(parts[1])
            f_out.write(f"{region.upper()},{total:.2f}\n")
    
    # Push report file path to XCom
    ti.xcom_push(key='global_report', value=report_file)
    logging.info(f"Global revenue report generated: {report_file}")

def end_pipeline_function(**context):
    """Mark the end of pipeline execution."""
    ti = context['ti']
    global_report = ti.xcom_pull(task_ids='aggregate_global_revenue', key='global_report')
    logging.info(f"Pipeline execution completed successfully")
    if global_report:
        logging.info(f"Final report available at: {global_report}")

with DAG(
    'multi_region_ecommerce_analytics',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    tags=['ecommerce', 'analytics', 'fan_out_fan_in'],
    description='Multi-region e-commerce analytics pipeline with parallel ingestion and aggregation'
) as dag:
    
    # Start marker
    start_pipeline = DummyOperator(
        task_id='start_pipeline',
    )
    
    # Parallel ingestion tasks for each region
    ingest_us_east = PythonOperator(
        task_id='ingest_us_east',
        python_callable=ingest_function,
        op_kwargs={'region': 'US-East'},
    )
    
    ingest_us_west = PythonOperator(
        task_id='ingest_us_west',
        python_callable=ingest_function,
        op_kwargs={'region': 'US-West'},
    )
    
    ingest_eu = PythonOperator(
        task_id='ingest_eu',
        python_callable=ingest_function,
        op_kwargs={'region': 'EU'},
    )
    
    ingest_apac = PythonOperator(
        task_id='ingest_apac',
        python_callable=ingest_function,
        op_kwargs={'region': 'APAC'},
    )
    
    # Parallel currency conversion tasks
    convert_currency_us_east = PythonOperator(
        task_id='convert_currency_us_east',
        python_callable=convert_currency_function,
        op_kwargs={'region': 'US-East'},
    )
    
    convert_currency_us_west = PythonOperator(
        task_id='convert_currency_us_west',
        python_callable=convert_currency_function,
        op_kwargs={'region': 'US-West'},
    )
    
    convert_currency_eu = PythonOperator(
        task_id='convert_currency_eu',
        python_callable=convert_currency_function,
        op_kwargs={'region': 'EU'},
    )
    
    convert_currency_apac = PythonOperator(
        task_id='convert_currency_apac',
        python_callable=convert_currency_function,
        op_kwargs={'region': 'APAC'},
    )
    
    # Aggregation task (fan-in)
    aggregate_global_revenue = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue_function,
    )
    
    # End marker
    end_pipeline = PythonOperator(
        task_id='end_pipeline',
        python_callable=end_pipeline_function,
        retries=0,  # No retries for end marker as per requirements
    )
    
    # Define dependencies
    start_pipeline >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]
    
    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac
    
    [convert_currency_us_east, convert_currency_us_west, 
     convert_currency_eu, convert_currency_apac] >> aggregate_global_revenue
    
    aggregate_global_revenue >> end_pipeline