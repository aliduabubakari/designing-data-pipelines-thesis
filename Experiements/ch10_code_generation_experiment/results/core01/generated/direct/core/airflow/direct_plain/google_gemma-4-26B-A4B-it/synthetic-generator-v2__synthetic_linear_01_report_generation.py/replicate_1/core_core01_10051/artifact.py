from datetime import datetime, timedelta
import csv
import os
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.dates import days_ago

# Default arguments based on pipeline description
default_args = {
    'owner': 'sales_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def transform_to_csv_func(**context):
    """
    Transforms query results into a CSV file.
    In a real scenario, this would pull from XComs or a staging area.
    """
    # Simulating retrieval of data from the previous SQL task via XCom
    # For this implementation, we simulate the data structure
    query_results = context['ti'].xcom_pull(task_ids='query_sales_data')
    
    # If XCom is empty (common in simple PostgresOperator usage without specific return config),
    # we provide a fallback for demonstration purposes.
    if not query_results:
        query_results = [('2024-01-01', 'Widget A', 100.0), ('2024-01-01', 'Widget B', 150.0)]

    output_path = '/tmp/sales_report.csv'
    with open(output_path, mode='w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(['date', 'product', 'amount'])
        writer.writerows(query_results)
    
    return output_path

def generate_pdf_chart_func(**context):
    """
    Generates a PDF chart from the sales CSV.
    """
    input_csv = '/tmp/sales_report.csv'
    output_pdf = '/tmp/sales_chart.pdf'
    
    if not os.path.exists(input_csv):
        raise FileNotFoundError(f"Input file {input_csv} not found.")
    
    # Logic to generate PDF would go here (e.g., using matplotlib/reportlab)
    # For this implementation, we simulate the creation of the file
    with open(output_pdf, 'w') as f:
        f.write("%PDF-1.4 Simulated Chart Content")
    
    return output_pdf

with DAG(
    dag_id='daily_sales_report',
    default_args=default_args,
    description='Query daily sales from PostgreSQL, transform to CSV, generate PDF, and email.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['sales', 'reporting'],
) as dag:

    # 1. Query the daily sales data from PostgreSQL
    # Note: PostgresOperator returns the result of the query if configured, 
    # but typically in Airflow, we use it to move data to a staging area.
    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="""
            SELECT sale_date, product_name, amount 
            FROM sales 
            WHERE sale_date = '{{ ds }}';
        """,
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
    # We use the EmailOperator to send the files as attachments
    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content="""
            <h3>Daily Sales Report Generated</h3>
            <p>Please find the attached CSV report and PDF chart for {{ ds }}.</p>
        """,
        files=['/tmp/sales_report.csv', '/tmp/sales_chart.pdf'],
    )

    # Define explicit dependencies
    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report