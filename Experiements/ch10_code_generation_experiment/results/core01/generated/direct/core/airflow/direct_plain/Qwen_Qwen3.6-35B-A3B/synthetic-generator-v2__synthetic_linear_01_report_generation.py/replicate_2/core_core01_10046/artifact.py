import csv
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.hooks.postgres import PostgresHook
from airflow.operators.email import EmailOperator
from airflow.operators.python import PythonOperator

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='daily_sales_report',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['sales', 'reporting'],
) as dag:

    def query_sales_data(**kwargs):
        """Query daily sales data from PostgreSQL."""
        hook = PostgresHook(postgres_conn_id='postgres_default')
        ds = kwargs['ds']
        sql = "SELECT * FROM sales WHERE sale_date = %s"
        rows = hook.get_records(sql, parameters=(ds,))
        return rows

    def transform_to_csv(**kwargs):
        """Transform query results into CSV format."""
        ti = kwargs['ti']
        rows = ti.xcom_pull(task_ids='query_sales_data')
        csv_path = '/tmp/sales_report.csv'
        with open(csv_path, 'w', newline='') as f:
            writer = csv.writer(f)
            if rows:
                writer.writerow(['id', 'sale_date', 'amount'])
                writer.writerows(rows)
        return csv_path

    def generate_pdf_chart(**kwargs):
        """Generate a PDF chart from the sales CSV."""
        import matplotlib.pyplot as plt
        import pandas as pd

        csv_path = '/tmp/sales_report.csv'
        df = pd.read_csv(csv_path)
        plt.figure()
        plt.plot(df['sale_date'], df['amount'], marker='o')
        plt.title('Daily Sales Report')
        plt.xlabel('Date')
        plt.ylabel('Amount')
        plt.grid(True)
        pdf_path = '/tmp/sales_chart.pdf'
        plt.savefig(pdf_path, format='pdf')
        plt.close()
        return pdf_path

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
        html_content='<p>Please find the attached daily sales report and chart.</p>',
        files=['/tmp/sales_report.csv', '/tmp/sales_chart.pdf'],
    )

    query_sales_data_task >> transform_to_csv_task >> generate_pdf_chart_task >> email_sales_report_task