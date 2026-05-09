from datetime import datetime, timedelta
import csv
import matplotlib.pyplot as plt

from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.providers.smtp.operators.email import EmailOperator


def transform_to_csv(**context):
    ti = context['ti']
    data = ti.xcom_pull(task_ids='query_sales_data')
    if not data:
        return
    with open('/tmp/sales_report.csv', 'w', newline='') as f:
        writer = csv.writer(f)
        writer.writerows(data)


def generate_pdf_chart(**context):
    dates = []
    sales = []
    with open('/tmp/sales_report.csv', 'r') as f:
        reader = csv.reader(f)
        for row in reader:
            if len(row) >= 2:
                dates.append(row[0])
                try:
                    sales.append(float(row[1]))
                except ValueError:
                    continue
    if not dates:
        return
    plt.figure()
    plt.plot(dates, sales, marker='o')
    plt.xlabel('Date')
    plt.ylabel('Sales')
    plt.title('Daily Sales Report')
    plt.xticks(rotation=45)
    plt.tight_layout()
    plt.savefig('/tmp/sales_chart.pdf')
    plt.close()


with DAG(
    dag_id='daily_sales_report',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={
        'owner': 'airflow',
        'retries': 2,
        'retry_delay': timedelta(minutes=5),
    },
    doc_md="""\
    # Daily Sales Report Pipeline
    Queries daily sales from PostgreSQL, transforms to CSV, generates a PDF chart,
    and emails both artifacts to management.
    """
) as dag:
    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="SELECT * FROM sales WHERE sale_date = '{{ ds }}'",
        store_results=True,
    )

    transform_to_csv_task = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv,
    )

    generate_pdf_chart_task = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart,
    )

    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content='<p>Please find the attached daily sales report.</p>',
        files=['/tmp/sales_report.csv', '/tmp/sales_chart.pdf'],
    )

    query_sales_data >> transform_to_csv_task >> generate_pdf_chart_task >> email_sales_report