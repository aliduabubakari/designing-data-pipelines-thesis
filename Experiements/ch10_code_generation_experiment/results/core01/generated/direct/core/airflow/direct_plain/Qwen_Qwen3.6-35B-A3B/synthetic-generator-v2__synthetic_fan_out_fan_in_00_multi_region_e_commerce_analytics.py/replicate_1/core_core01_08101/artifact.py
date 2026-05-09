from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='multi_region_ecommerce_analytics',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['ecommerce', 'analytics'],
    description='Multi-Region E-Commerce Analytics Pipeline',
) as dag:

    def start_pipeline_fn(**kwargs):
        """Mark the start of pipeline execution."""
        print("Pipeline execution started.")

    def end_pipeline_fn(**kwargs):
        """Mark the end of pipeline execution."""
        print("Pipeline execution completed.")

    def ingest_data(region, **kwargs):
        """Ingest sales data for a specific region."""
        print(f"Ingesting sales data for region: {region}")
        # In production, query regional_sales_databases and persist to sales_data_{region}
        return f"sales_data_{region}"

    def convert_currency(region, **kwargs):
        """Convert regional sales data to USD."""
        print(f"Converting sales data for region: {region} to USD")
        # In production, read sales_data_{region} and apply FX conversion rates
        return f"converted_data_{region}"

    def aggregate_global_revenue(**kwargs):
        """Aggregate all converted regional datasets into one global report."""
        print("Aggregating all converted regional datasets into a global report")
        # In production, read all converted_data_* and write global_revenue_report_{date}.csv
        return "global_revenue_report.csv"

    start_task = PythonOperator(
        task_id='start_pipeline',
        python_callable=start_pipeline_fn,
    )

    ingest_us_east = PythonOperator(
        task_id='ingest_us_east',
        python_callable=ingest_data,
        op_kwargs={'region': 'US-East'},
    )

    ingest_us_west = PythonOperator(
        task_id='ingest_us_west',
        python_callable=ingest_data,
        op_kwargs={'region': 'US-West'},
    )

    ingest_eu = PythonOperator(
        task_id='ingest_eu',
        python_callable=ingest_data,
        op_kwargs={'region': 'EU'},
    )

    ingest_apac = PythonOperator(
        task_id='ingest_apac',
        python_callable=ingest_data,
        op_kwargs={'region': 'APAC'},
    )

    convert_currency_us_east = PythonOperator(
        task_id='convert_currency_us_east',
        python_callable=convert_currency,
        op_kwargs={'region': 'US-East'},
    )

    convert_currency_us_west = PythonOperator(
        task_id='convert_currency_us_west',
        python_callable=convert_currency,
        op_kwargs={'region': 'US-West'},
    )

    convert_currency_eu = PythonOperator(
        task_id='convert_currency_eu',
        python_callable=convert_currency,
        op_kwargs={'region': 'EU'},
    )

    convert_currency_apac = PythonOperator(
        task_id='convert_currency_apac',
        python_callable=convert_currency,
        op_kwargs={'region': 'APAC'},
    )

    aggregate_global_revenue = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue,
    )

    end_task = PythonOperator(
        task_id='end_pipeline',
        python_callable=end_pipeline_fn,
    )

    # Define explicit dependencies
    start_task >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]
    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac
    [convert_currency_us_east, convert_currency_us_west, convert_currency_eu, convert_currency_apac] >> aggregate_global_revenue
    aggregate_global_revenue >> end_task