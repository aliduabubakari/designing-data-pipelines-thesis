from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Define default_args with observed retry policy and start_date
default_args = {
    'owner': 'data-team',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

# Define the DAG
with DAG(
    dag_id='multi_region_ecommerce_analytics',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    description='Ingest regional sales data in parallel, convert to USD, and aggregate globally.',
    tags=['ecommerce', 'fan_out_fan_in'],
) as dag:

    def start_pipeline_callable():
        # Placeholder for start marker logic (e.g., logging)
        print("Pipeline started.")

    def end_pipeline_callable():
        # Placeholder for end marker logic (e.g., logging or notification)
        print("Pipeline completed.")

    def ingest_region_callable(region: str):
        # Simulate ingestion from regional_sales_databases
        # In real use, this would connect to a database and extract data
        print(f"Ingesting sales data for region: {region}")
        # Output file would be written to a known location, e.g., /data/sales_data_{region}
        # For this example, we assume side effects are handled internally

    def convert_currency_callable(region: str):
        # Simulate currency conversion to USD
        print(f"Converting sales data to USD for region: {region}")
        # Input: sales_data_{region}, Output: converted_data_{region}

    def aggregate_global_revenue_callable():
        # Simulate aggregation of all converted regional data
        print("Aggregating global revenue report.")
        # Output: global_revenue_report_{ds}.csv

    # Define tasks
    start_task = PythonOperator(
        task_id='start_pipeline',
        python_callable=start_pipeline_callable,
    )

    ingest_us_east = PythonOperator(
        task_id='ingest_us_east',
        python_callable=ingest_region_callable,
        op_kwargs={'region': 'US-East'},
    )

    ingest_us_west = PythonOperator(
        task_id='ingest_us_west',
        python_callable=ingest_region_callable,
        op_kwargs={'region': 'US-West'},
    )

    ingest_eu = PythonOperator(
        task_id='ingest_eu',
        python_callable=ingest_region_callable,
        op_kwargs={'region': 'EU'},
    )

    ingest_apac = PythonOperator(
        task_id='ingest_apac',
        python_callable=ingest_region_callable,
        op_kwargs={'region': 'APAC'},
    )

    convert_us_east = PythonOperator(
        task_id='convert_currency_us_east',
        python_callable=convert_currency_callable,
        op_kwargs={'region': 'US-East'},
    )

    convert_us_west = PythonOperator(
        task_id='convert_currency_us_west',
        python_callable=convert_currency_callable,
        op_kwargs={'region': 'US-West'},
    )

    convert_eu = PythonOperator(
        task_id='convert_currency_eu',
        python_callable=convert_currency_callable,
        op_kwargs={'region': 'EU'},
    )

    convert_apac = PythonOperator(
        task_id='convert_currency_apac',
        python_callable=convert_currency_callable,
        op_kwargs={'region': 'APAC'},
    )

    aggregate_task = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue_callable,
    )

    end_task = PythonOperator(
        task_id='end_pipeline',
        python_callable=end_pipeline_callable,
    )

    # Set dependencies
    start_task >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]

    ingest_us_east >> convert_us_east
    ingest_us_west >> convert_us_west
    ingest_eu >> convert_eu
    ingest_apac >> convert_apac

    [convert_us_east, convert_us_west, convert_eu, convert_apac] >> aggregate_task

    aggregate_task >> end_task