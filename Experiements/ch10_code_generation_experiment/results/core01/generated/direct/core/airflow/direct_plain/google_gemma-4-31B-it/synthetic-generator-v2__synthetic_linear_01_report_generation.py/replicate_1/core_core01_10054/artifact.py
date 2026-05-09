from datetime import datetime, timedelta
import csv
import os

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.email import EmailOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def transform_to_csv_func(ti):
    """
    Transforms the query results from XCom into a CSV file.
    """
    # Pull results from the previous PostgresOperator task
    query_results = ti.xcom_pull(task_ids='query_sales_data')
    
    if not query_results:
        raise ValueError("No data found in XCom from query_sales_data")

    file_path = '/tmp/sales_report.csv'
    
    # Assuming query_results is a list of tuples
    if query_results:
        headers = [desc[0] for desc in ti.xcom_pull(task_ids='query_sales_data', key='column_names')] if 'column_names' in ti.xcom_pull(task_ids='query_sales_data') else None
        
        with open(file_path, 'w', newline='') as f:
            writer = csv.writer(f)
            if headers:
                writer.writerow(headers)
            writer.writerows(query_results)
            
    return file_path

def generate_pdf_chart_func():
    """
    Generates a PDF chart from the sales CSV.
    (Mock implementation of PDF generation logic)
    """
    input_file = '/tmp/sales_report.csv'
    output_file = '/tmp/sales_chart.pdf'
    
    if not os.path.exists(input_file):
        raise FileNotFoundError(f"Input CSV not found at {input_file}")
    
    # Mocking PDF generation: creating a dummy file to represent the PDF artifact
    with open(output_file, 'w') as f:
        f.write("PDF Chart Content based on sales_report.csv")
        
    return output_file

with DAG(
    dag_id='synthetic-generator-v2__synthetic_linear_01_report_generation',
    name='daily_sales_report',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['sales', 'reporting'],
) as dag:

    # 1. Query daily sales data from PostgreSQL
    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="SELECT * FROM sales WHERE date = '{{ ds }}';",
        # do_xcom_push=True is default in PostgresOperator
    )

    # 2. Transform the query results into CSV format
    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv_func,
    )

    # 3. Generate a PDF chart from the sales CSV
    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart_func,
    )

    # 4. Email the daily sales report artifacts to management
    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content="""
        <h3>Daily Sales Report</h3>
        <p>Please find the attached CSV report and PDF chart for {{ ds }}.</p>
        """,
        files=['/tmp/sales_report.csv', '/tmp/sales_chart.pdf'],
    )

    # Define the linear topology
    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report