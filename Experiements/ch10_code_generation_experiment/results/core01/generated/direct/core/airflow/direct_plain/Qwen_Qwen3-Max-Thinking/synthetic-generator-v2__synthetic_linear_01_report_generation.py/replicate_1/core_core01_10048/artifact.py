from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
import pandas as pd
import matplotlib.pyplot as plt
import io
import os

default_args = {
    'owner': 'data_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def query_sales_data_callable(**context):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    ds = context['ds']
    query = f"""
        SELECT * FROM sales
        WHERE sale_date = '{ds}'
    """
    records = hook.get_records(query)
    # Store as XCom for next task
    return records

def transform_to_csv_callable(**context):
    records = context['ti'].xcom_pull(task_ids='query_sales_data')
    df = pd.DataFrame(records, columns=['id', 'product', 'amount', 'sale_date'])  # adjust columns as needed
    csv_path = '/tmp/sales_report.csv'
    df.to_csv(csv_path, index=False)
    return csv_path

def generate_pdf_chart_callable(**context):
    csv_path = context['ti'].xcom_pull(task_ids='transform_to_csv')
    df = pd.read_csv(csv_path)
    plt.figure(figsize=(10, 6))
    df.groupby('product')['amount'].sum().plot(kind='bar')
    plt.title('Daily Sales by Product')
    plt.tight_layout()
    pdf_path = '/tmp/sales_chart.pdf'
    plt.savefig(pdf_path, format='pdf')
    plt.close()
    return pdf_path

with DAG(
    'daily_sales_report',
    default_args=default_args,
    description='Daily Sales Report Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['sales'],
) as dag:

    query_sales_data = PythonOperator(
        task_id='query_sales_data',
        python_callable=query_sales_data_callable,
    )

    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv_callable,
    )

    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart_callable,
    )

    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content='Please find the daily sales report and chart attached.',
        files=['/tmp/sales_report.csv', '/tmp/sales_chart.pdf'],
    )

    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report