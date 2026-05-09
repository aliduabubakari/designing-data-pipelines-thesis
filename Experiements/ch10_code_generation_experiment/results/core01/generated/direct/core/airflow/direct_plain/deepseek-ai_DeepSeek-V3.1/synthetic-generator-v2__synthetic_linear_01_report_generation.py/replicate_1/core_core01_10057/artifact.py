import datetime
import os
import pandas as pd
import matplotlib.pyplot as plt
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.email import EmailOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5),
}

def transform_to_csv_func(**kwargs):
    ti = kwargs['ti']
    query_results = ti.xcom_pull(task_ids='query_sales_data')
    df = pd.DataFrame(query_results, columns=['date', 'amount'])
    csv_path = '/tmp/sales_report.csv'
    df.to_csv(csv_path, index=False)
    return csv_path

def generate_pdf_chart_func(**kwargs):
    ti = kwargs['ti']
    csv_path = ti.xcom_pull(task_ids='transform_to_csv')
    df = pd.read_csv(csv_path)
    plt.figure(figsize=(10, 6))
    plt.plot(df['date'], df['amount'])
    plt.title('Daily Sales Report')
    plt.xlabel('Date')
    plt.ylabel('Sales Amount')
    pdf_path = '/tmp/sales_chart.pdf'
    plt.savefig(pdf_path)
    plt.close()
    return pdf_path

with DAG(
    'daily_sales_report',
    default_args=default_args,
    description='Daily Sales Report Pipeline',
    schedule_interval='@daily',
    catchup=False,
) as dag:

    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="SELECT date, amount FROM sales WHERE date = '{{ ds }}';",
    )

    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv_func,
    )

    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart_func,
    )

    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content="""
        <h3>Daily Sales Report</h3>
        <p>Please find attached the daily sales report and chart.</p>
        """,
        files=['/tmp/sales_report.csv', '/tmp/sales_chart.pdf'],
    )

    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report