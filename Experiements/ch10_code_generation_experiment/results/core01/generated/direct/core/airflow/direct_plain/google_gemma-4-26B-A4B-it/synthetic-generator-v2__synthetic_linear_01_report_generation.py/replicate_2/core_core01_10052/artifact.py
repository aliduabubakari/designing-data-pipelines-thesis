from datetime import datetime, timedelta
import csv
import os
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator

# Default arguments as per pipeline description
default_args = {
    'owner': 'sales_team',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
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
    rows = ti.xcom_pull(task_ids='query_sales_data')
    
    # If rows is None (e.g. empty result), provide empty list to avoid crash
    if rows is None:
        rows = []

    output_path = '/tmp/sales_report.csv'
    
    # Assuming the first row of the result set contains headers or 
    # we define them based on the 'sales' table schema
    headers = ['sale_id', 'amount', 'sale_date', 'product_id']
    
    with open(output_path, mode='w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)
    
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
    # Using PostgresOperator to execute the SQL query
    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="""
            SELECT sale_id, amount, sale_date, product_id 
            FROM sales 
            WHERE sale_date = '{{ ds }}';
        """,
        # Note: To pass data to XCom, the operator must return the result.
        # In Airflow 2.x, PostgresOperator returns the result of the execution.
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
    # We use EmailOperator to send the files as attachments
    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content="""
            <h3>Daily Sales Report Generated</h3>
            <p>Please find the attached CSV report and PDF chart for {{ ds }}.</p>
        """,
        # Attachments are passed as a list of file paths
        # We use a template to ensure files exist or are passed correctly
        files=[
            '/tmp/sales_report.csv',
            '/tmp/sales_chart.pdf'
        ],
    )

    # Define explicit dependencies
    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report