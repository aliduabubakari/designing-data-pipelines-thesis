from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def ingest_regional_sales(region: str, **kwargs):
    """
    Ingest sales data for a specific region from regional_sales_databases.
    Outputs: sales_data_{region}
    """
    print(f"Ingesting sales data for region: {region}")
    sales_data = f"sales_data_{region}"
    kwargs['ti'].xcom_push(key='sales_data', value=sales_data)
    return sales_data


def convert_currency(region: str, **kwargs):
    """
    Convert regional sales data to USD.
    Inputs: sales_data_{region}
    Outputs: converted_data_{region}
    """
    ti = kwargs['ti']
    region_task_map = {
        'US-East': 'ingest_us_east',
        'US-West': 'ingest_us_west',
        'EU': 'ingest_eu',
        'APAC': 'ingest_apac',
    }
    upstream_task_id = region_task_map.get(region)
    sales_data = ti.xcom_pull(key='sales_data', task_ids=upstream_task_id)
    print(f"Converting currency for region: {region}")
    print(f"Input data: {sales_data}")
    converted_data = f"converted_data_{region}"
    ti.xcom_push(key='converted_data', value=converted_data)
    return converted_data


def aggregate_global_revenue(**kwargs):
    """
    Aggregate all converted regional datasets into one global report.
    Inputs: converted_data from all regions
    Outputs: global_revenue_report_{date}.csv
    """
    ti = kwargs['ti']
    execution_date = kwargs['execution_date']
    conversion_tasks = [
        'convert_currency_us_east',
        'convert_currency_us_west',
        'convert_currency_eu',
        'convert_currency_apac',
    ]
    all_converted_data = []
    for task_id in conversion_tasks:
        converted_data = ti.xcom_pull(key='converted_data', task_ids=task_id)
        all_converted_data.append(converted_data)
    print(f"Aggregating global revenue from regions: {all_converted_data}")
    report_filename = f"global_revenue_report_{execution_date.strftime('%Y%m%d')}.csv"
    print(f"Generated report: {report_filename}")
    ti.xcom_push(key='global_report', value=report_filename)
    return report_filename


with DAG(
    dag_id='multi_region_ecommerce_analytics',
    default_args=default_args,
    description='Multi-Region E-Commerce Analytics Pipeline - Ingest regional sales data in parallel, convert each region to USD, aggregate all converted datasets, and emit one global revenue report.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['ecommerce', 'analytics', 'multi-region'],
) as dag:

    start_pipeline = EmptyOperator(
        task_id='start_pipeline',
    )

    ingest_us_east = PythonOperator(
        task_id='ingest_us_east',
        python_callable=ingest_regional_sales,
        op_kwargs={'region': 'US-East'},
    )

    ingest_us_west = PythonOperator(
        task_id='ingest_us_west',
        python_callable=ingest_regional_sales,
        op_kwargs={'region': 'US-West'},
    )

    ingest_eu = PythonOperator(
        task_id='ingest_eu',
        python_callable=ingest_regional_sales,
        op_kwargs={'region': 'EU'},
    )

    ingest_apac = PythonOperator(
        task_id='ingest_apac',
        python_callable=ingest_regional_sales,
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

    aggregate_global_revenue_task = PythonOperator(
        task_id='aggregate_global_revenue',
        python_callable=aggregate_global_revenue,
    )

    end_pipeline = EmptyOperator(
        task_id='end_pipeline',
    )

    start_pipeline >> [ingest_us_east, ingest_us_west, ingest_eu, ingest_apac]

    ingest_us_east >> convert_currency_us_east
    ingest_us_west >> convert_currency_us_west
    ingest_eu >> convert_currency_eu
    ingest_apac >> convert_currency_apac

    [convert_currency_us_east, convert_currency_us_west, convert_currency_eu, convert_currency_apac] >> aggregate_global_revenue_task

    aggregate_global_revenue_task >> end_pipeline