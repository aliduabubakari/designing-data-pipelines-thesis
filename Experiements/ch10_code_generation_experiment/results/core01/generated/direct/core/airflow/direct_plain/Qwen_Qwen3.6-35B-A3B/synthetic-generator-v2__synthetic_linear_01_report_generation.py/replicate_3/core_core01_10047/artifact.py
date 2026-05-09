import csv
import logging
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.email import send_email

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'schedule_interval': '@daily',
    'catchup': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def transform_to_csv_callable(context):
    ti = context['ti']
    data = ti.xcom_pull(task_ids='query_sales_data')
    if not data:
        logging.warning("No data found for transformation.")
        return

    if isinstance(data, list) and len(data) > 0 and isinstance(data[0], dict):
        fieldnames = list(data[0].keys())
    else:
        fieldnames = ['id', 'sale_date', 'amount', 'quantity']
        data = [dict(zip(fieldnames, row)) for row in data]

    with open('/tmp/sales_report.csv', 'w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)
    logging.info("CSV report generated at /tmp/sales_report.csv")


def generate_pdf_chart_callable(context):
    try:
        import pandas as pd
        import matplotlib.pyplot as plt

        df = pd.read_csv('/tmp/sales_report.csv')
        plt.figure()
        plt.plot(df['sale_date'], df['amount'], marker='o')
        plt.title('Daily Sales Report')
        plt.xlabel('Date')
        plt.ylabel('Amount')
        plt.grid(True)
        plt.savefig('/tmp/sales_chart.pdf')
        plt.close()
        logging.info("PDF chart generated at /tmp/sales_chart.pdf")
    except ImportError:
        logging.warning("pandas or matplotlib not installed. Skipping chart generation.")
    except Exception as e:
        logging.error(f"Failed to generate PDF chart: {e}")
        raise


def email_sales_report_callable(context):
    to_addr = "management@company.com"
    subject = f"Daily Sales Report - {context['ds']}"
    body = "<p>Please find the attached daily sales report and chart.</p>"
    files = [f for f in ['/tmp/sales_report.csv', '/tmp/sales_chart.pdf'] if os.path.exists(f)]
    send_email(to_addr, subject, body, files=files)
    logging.info("Email sent to management.")


with DAG(
    dag_id='daily_sales_report',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['sales', 'reporting', 'daily'],
) as dag:

    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="SELECT * FROM sales WHERE sale_date = '{{ ds }}'",
    )

    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv_callable,
    )

    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart_callable,
    )

    email_sales_report = PythonOperator(
        task_id='email_sales_report',
        python_callable=email_sales_report_callable,
    )

    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report