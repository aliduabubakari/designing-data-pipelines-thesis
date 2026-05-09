import datetime
import csv
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.email import send_email
from airflow.models import Variable

def transform_to_csv_func(**kwargs):
    ti = kwargs['ti']
    query_results = ti.xcom_pull(task_ids='query_sales_data')
    csv_file_path = '/tmp/sales_report.csv'
    
    with open(csv_file_path, 'w', newline='') as csvfile:
        csv_writer = csv.writer(csvfile)
        if query_results:
            csv_writer.writerow([desc[0] for desc in query_results[0].cursor_description])
            csv_writer.writerows(query_results)
    
    return csv_file_path

def generate_pdf_chart_func(**kwargs):
    ti = kwargs['ti']
    csv_file_path = ti.xcom_pull(task_ids='transform_to_csv')
    pdf_file_path = '/tmp/sales_chart.pdf'
    
    # Placeholder for chart generation logic
    # In a real implementation, this would use a library like matplotlib or reportlab
    with open(pdf_file_path, 'wb') as f:
        f.write(b"PDF chart content would be generated here")
    
    return pdf_file_path

def email_sales_report_func(**kwargs):
    ti = kwargs['ti']
    csv_file_path = ti.xcom_pull(task_ids='transform_to_csv')
    pdf_file_path = ti.xcom_pull(task_ids='generate_pdf_chart')
    execution_date = kwargs['execution_date']
    
    subject = f"Daily Sales Report - {execution_date.strftime('%Y-%m-%d')}"
    html_content = """
    <h3>Daily Sales Report</h3>
    <p>Please find attached the daily sales report and chart.</p>
    """
    
    send_email(
        to="management@company.com",
        subject=subject,
        html_content=html_content,
        files=[csv_file_path, pdf_file_path]
    )
    
    return "Email sent successfully"

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5),
}

with DAG(
    'daily_sales_report',
    default_args=default_args,
    description='Daily Sales Report Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['sales', 'reporting'],
) as dag:

    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="""
            SELECT *
            FROM sales
            WHERE sale_date = '{{ ds }}'
        """,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    email_sales_report = PythonOperator(
        task_id='email_sales_report',
        python_callable=email_sales_report_func,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )

    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report