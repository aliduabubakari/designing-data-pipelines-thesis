from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Define default_args with retries and retry_delay as per pipeline description
default_args = {
    'owner': 'data_team',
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
    tags=['ecommerce', 'analytics', 'multi-region'],
) as dag:

    def start_pipeline_callable():
        # Placeholder for start marker logic (e.g., logging)
        print("Pipeline started.")

    def end_pipeline_callable():
        # Placeholder for end marker logic (e.g., logging)
        print("Pipeline completed.")

    def ingest_region_callable(region: str):
        # Simulate ingestion from regional_sales_databases
        print(f"Ingesting sales data for region: {region}")
        # In real implementation, this would connect to the regional DB and write a file
        # e.g., f"sales_data_{region.replace('-', '_')}"
        pass

    def convert_currency_callable(region: str):
        # Simulate currency conversion to USD
        print(f"Converting sales data to USD for region: {region}")
        # In real implementation, this would read the sales file and write a converted file
        pass

    def aggregate_global_revenue_callable():
        # Simulate aggregation of all converted regional data
        print("Aggregating global revenue report.")
        # In real implementation, this would read all converted files and write global_revenue_report_{date}.csv
        pass

    # Start task
    start_pipeline = PythonOperator(
        task_id='start_pipeline',
        python_callable=start_pipeline_callable,
    )

    # Ingest tasks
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

    # Convert currency tasks
    convert_currency_us_east = PythonOperator(
        task_id='convert_currency_us_east',
        python_callable=convert_currency_callable,
        op_kwargs={'region': 'US-East'},
    )

    convert_currency_us_west = PythonOperator(
        task_id='convert_currency_us_west',
        python_callable=convert_currency_callable,
        op_kwargs={'region': 'US-West'},
    )

    convert_currency_eu = PythonOperator(
        task_id='convert_currency_eu',
        python_callable=convert_currency_callable,
        op_kwargs={'region': 'EU'},
    )

    convert_currency_apac = PythonOperator(
        task_id='convert_currency_apac',
        python_callable=convert_currency_callable,
        op_kwargs={'region': 'APAC'},
    )

    # Aggregate task
    aggregate_global_revenue = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue_callable,
    )

    # End task
    end_pipeline = PythonOperator(
        task_id='end_pipeline',
        python_callable=end_pipeline_callable,
    )

    # Set dependencies
    start_pipeline >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]

    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac

    [convert_currency_us_east, convert_currency_us_west, convert_currency_eu, convert_currency_apac] >> aggregate_global_revenue

    aggregate_global_revenue >> end_pipeline