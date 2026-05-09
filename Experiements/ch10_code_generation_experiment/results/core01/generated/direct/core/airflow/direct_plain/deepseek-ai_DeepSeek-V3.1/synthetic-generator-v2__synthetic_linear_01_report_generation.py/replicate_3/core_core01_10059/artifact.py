import datetime
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.common.io.operators.file import FileTransferOperator
from airflow.utils.email import send_email
import pandas as pd
import matplotlib.pyplot as plt

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5),
}

def transform_to_csv_func(**kwargs):
    ti = kwargs['ti']
    query_results = ti.xcom_pull(task_ids='query_sales_data')
    df = pd.DataFrame(query_results, columns=['date', 'sales'])
    csv_path = '/tmp/sales_report.csv'
    df.to_csv(csv_path, index=False)
    return csv_path

def generate_pdf_chart_func(**kwargs):
    ti = kwargs['ti']
    csv_path = ti.xcom_pull(task_ids='transform_to_csv')
    df = pd.read_csv(csv_path)
    plt.figure(figsize=(10, 6))
    plt.plot(df['date'], df['sales'])
    plt.title('Daily Sales Report')
    plt.xlabel('Date')
    plt.ylabel('Sales')
    pdf_path = '/tmp/sales_chart.pdf'
    plt.savefig(pdf_path, format='pdf')
    plt.close()
    return pdf_path

def email_sales_report_func(**kwargs):
    ti = kwargs['ti']
    csv_path = ti.xcom_pull(task_ids='transform_to_csv')
    pdf_path = ti.xcom_pull(task_ids='generate_pdf_chart')
    execution_date = kwargs['ds']
    subject = f'Daily Sales Report - {execution_date}'
    body = f"Please find attached the daily sales report for {execution_date}."
    send_email(
        to='management@company.com',
        subject=subject,
        html_content=body,
        files=[csv_path, pdf_path]
    )
    return 'management_email_sent'

with DAG(
    'daily_sales_report',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
) as dag:

    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="""
            SELECT date, sales
            FROM sales
            WHERE date = '{{ ds }}'
        """,
    )

    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv_func,
    )

    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart_func,
    )

    email_sales_report = PythonOperator(
        task_id='email_sales_report',
        python_callable=email_sales_report_func,
    )

    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report