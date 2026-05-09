from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator

# Region to currency mapping for ingestion simulation
REGION_CURRENCY = {
    'us_east': 'USD',
    'us_west': 'USD',
    'eu': 'EUR',
    'apac': 'JPY'
}

def ingest_region_data(region: str, **context):
    """Simulate ingesting regional sales data from database."""
    ds = context['ds']
    # In a real implementation, this would query the regional_sales_databases
    file_path = f'/tmp/sales_data_{region}_{ds}.csv'
    
    # Simulate data extraction
    with open(file_path, 'w') as f:
        f.write('region,amount,currency\n')
        f.write(f'{region},1000,{REGION_CURRENCY[region]}\n')
    
    return file_path

def convert_currency_to_usd(region: str, **context):
    """Convert regional sales data to USD."""
    ti = context['ti']
    ds = context['ds']
    
    # Get ingested file path from XCom
    input_file = ti.xcom_pull(task_ids=f'ingest_{region}')
    output_file = f'/tmp/converted_data_{region}_{ds}.csv'
    
    # Simulate currency conversion (dummy: just change currency to USD)
    with open(input_file, 'r') as infile, open(output_file, 'w') as outfile:
        header = infile.readline()
        outfile.write(header)
        for line in infile:
            parts = line.strip().split(',')
            # In reality, would apply exchange rate conversion
            outfile.write(f'{parts[0]},{parts[1]},USD\n')
    
    return output_file

def aggregate_global_revenue(**context):
    """Aggregate all converted regional datasets into global report."""
    ds = context['ds']
    ti = context['ti']
    regions = ['us_east', 'us_west', 'eu', 'apac']
    
    # Collect all converted file paths
    converted_files = []
    for region in regions:
        file_path = ti.xcom_pull(task_ids=f'convert_currency_{region}')
        converted_files.append(file_path)
    
    # Generate global report
    output_file = f'/tmp/global_revenue_report_{ds}.csv'
    with open(output_file, 'w') as outfile:
        # Write header
        outfile.write('region,amount,currency\n')
        
        # Concatenate all converted data
        for file_path in converted_files:
            with open(file_path, 'r') as infile:
                infile.readline()  # Skip header
                for line in infile:
                    outfile.write(line)
    
    return output_file

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1)
}

with DAG(
    'multi_region_ecommerce_analytics',
    default_args=default_args,
    description='Multi-region e-commerce analytics pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['ecommerce', 'analytics']
) as dag:
    
    # Start/End markers
    start_pipeline = DummyOperator(
        task_id='start_pipeline',
        retries=0
    )
    
    end_pipeline = DummyOperator(
        task_id='end_pipeline',
        retries=0
    )
    
    # Parallel ingestion tasks
    ingest_us_east = PythonOperator(
        task_id='ingest_us_east',
        python_callable=ingest_region_data,
        op_kwargs={'region': 'us_east'}
    )
    
    ingest_us_west = PythonOperator(
        task_id='ingest_us_west',
        python_callable=ingest_region_data,
        op_kwargs={'region': 'us_west'}
    )
    
    ingest_eu = PythonOperator(
        task_id='ingest_eu',
        python_callable=ingest_region_data,
        op_kwargs={'region': 'eu'}
    )
    
    ingest_apac = PythonOperator(
        task_id='ingest_apac',
        python_callable=ingest_region_data,
        op_kwargs={'region': 'apac'}
    )
    
    # Parallel currency conversion tasks
    convert_currency_us_east = PythonOperator(
        task_id='convert_currency_us_east',
        python_callable=convert_currency_to_usd,
        op_kwargs={'region': 'us_east'}
    )
    
    convert_currency_us_west = PythonOperator(
        task_id='convert_currency_us_west',
        python_callable=convert_currency_to_usd,
        op_kwargs={'region': 'us_west'}
    )
    
    convert_currency_eu = PythonOperator(
        task_id='convert_currency_eu',
        python_callable=convert_currency_to_usd,
        op_kwargs={'region': 'eu'}
    )
    
    convert_currency_apac = PythonOperator(
        task_id='convert_currency_apac',
        python_callable=convert_currency_to_usd,
        op_kwargs={'region': 'apac'}
    )
    
    # Aggregation task
    aggregate_global_revenue = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue
    )
    
    # Define dependencies
    start_pipeline >> [
        ingest_us_east,
        ingest_us_west,
        ingest_eu,
        ingest_apac
    ]
    
    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac
    
    [
        convert_currency_us_east,
        convert_currency_us_west,
        convert_currency_eu,
        convert_currency_apac
    ] >> aggregate_global_revenue
    
    aggregate_global_revenue >> end_pipeline