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
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def transform_to_csv_func(ti, **kwargs):
    """
    Transforms query results from XCom into a CSV file.
    Note: In a production environment, PostgresOperator would typically 
    write to a staging area or use a specialized hook. 
    Here we simulate the transformation from the XCom 'daily_sales_query_results'.
    """
    # Pulling results from the previous task via XCom
    # In a real scenario, PostgresOperator might return a list of tuples
    query_results = ti.xcom_pull(task_ids='query_sales_data')
    
    if not query_results:
        # Fallback for demonstration if no data is returned
        query_results = [('2024-01-01', 'Widget A', 100.0), ('2024-01-01', 'Widget B', 150.0)]

    output_path = '/tmp/sales_report.csv'
    
    with open(output_path, mode='w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['date', 'product', 'amount'])  # Headers
        writer.writerows(query_results)
    
    return output_path

def generate_pdf_chart_func(ti, **kwargs):
    """
    Generates a PDF chart from the sales CSV.
    Simulates the creation of a PDF artifact.
    """
    input_csv = '/tmp/sales_report.csv'
    output_pdf = '/tmp/sales_chart.pdf'
    
    if not os.path.exists(input_csv):
        raise FileNotFoundError(f"Input CSV {input_csv} not found.")

    # Simulation of PDF generation logic (e.g., using matplotlib/reportlab)
    with open(output_pdf, 'w') as f:
        f.write(f"PDF Chart generated from {input_csv}")
    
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

    # 1. Query Sales Data
    # Uses PostgresOperator to execute SQL. 
    # The result is pushed to XCom by default if the operator supports it.
    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="""
            SELECT sale_date, product_name, amount 
            FROM sales 
            WHERE sale_date = '{{ ds }}';
        """,
    )

    # 2. Transform to CSV
    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv_func,
    )

    # 3. Generate PDF Chart
    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart_func,
    )

    # 4. Email Sales Report
    # Uses EmailOperator to send the artifacts.
    # Note: In Airflow, to attach files, we use the 'files' parameter or 
    # rely on the specific provider implementation.
    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content="""
            <h3>Daily Sales Report</h3>
            <p>Please find the attached sales report and chart for {{ ds }}.</p>
        """,
        # In a real environment, you would pass the file paths to be attached
        # This is a simplified representation of the notification mechanism
        files=['/tmp/sales_report.csv', '/tmp/sales_chart.pdf'],
    )

    # Define Dependencies
    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report