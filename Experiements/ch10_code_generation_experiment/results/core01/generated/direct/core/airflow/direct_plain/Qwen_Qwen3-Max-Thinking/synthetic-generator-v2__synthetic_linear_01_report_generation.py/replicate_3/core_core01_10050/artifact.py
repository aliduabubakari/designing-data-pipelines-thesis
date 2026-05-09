from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
import pandas as pd
import matplotlib.pyplot as plt
import io
import os

# Default arguments
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}

def query_sales_data(**context):
    hook = PostgresHook(postgres_conn_id='postgres_default')
    ds = context['ds']
    query = f"""
        SELECT * FROM sales
        WHERE sale_date = '{ds}'
    """
    df = hook.get_pandas_df(query)
    context['ti'].xcom_push(key='sales_data', value=df.to_dict())


def transform_to_csv(**context):
    ti = context['ti']
    df_dict = ti.xcom_pull(key='sales_data', task_ids='query_sales_data')
    df = pd.DataFrame(df_dict)
    csv_path = '/tmp/sales_report.csv'
    df.to_csv(csv_path, index=False)
    ti.xcom_push(key='csv_path', value=csv_path)


def generate_pdf_chart(**context):
    ti = context['ti']
    csv_path = ti.xcom_pull(key='csv_path', task_ids='transform_to_csv')
    df = pd.read_csv(csv_path)

    plt.figure(figsize=(10, 6))
    plt.plot(df['sale_date'], df['amount'])
    plt.title('Daily Sales')
    plt.xlabel('Date')
    plt.ylabel('Sales Amount')

    pdf_path = '/tmp/sales_chart.pdf'
    plt.savefig(pdf_path, format='pdf')
    plt.close()

    ti.xcom_push(key='pdf_path', value=pdf_path)


with DAG(
    dag_id='daily_sales_report',
    default_args=default_args,
    description='Daily Sales Report Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['sales'],
) as dag:

    query_sales_data_task = PythonOperator(
        task_id='query_sales_data',
        python_callable=query_sales_data,
    )

    transform_to_csv_task = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv,
    )

    generate_pdf_chart_task = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart,
    )

    email_sales_report_task = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content='Please find the attached daily sales report and chart.',
        files=[
            '/tmp/sales_report.csv',
            '/tmp/sales_chart.pdf'
        ],
    )

    query_sales_data_task >> transform_to_csv_task >> generate_pdf_chart_task >> email_sales_report_task