import csv
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.email import EmailOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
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

    output_path = '/tmp/sales_report.csv'
    
    # Assuming query_results is a list of tuples
    if len(query_results) > 0:
        headers = [desc[0] for desc in ti.xcom_pull(task_ids='query_sales_data', key='columns')] if 'columns' in str(query_results) else None
        # If headers aren't explicitly passed, we use generic indices
        if not headers:
            headers = [f"column_{i}" for i in range(len(query_results[0]))]

        with open(output_path, 'w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(headers)
            writer.writerows(query_results)
    
    return output_path

def generate_pdf_chart_func():
    """
    Generates a PDF chart from the sales CSV.
    In a real scenario, this would use libraries like ReportLab or Matplotlib.
    """
    input_path = '/tmp/sales_report.csv'
    output_path = '/tmp/sales_chart.pdf'
    
    if not Path(input_path).exists():
        raise FileNotFoundError(f"Input CSV not found at {input_path}")

    # Mock PDF generation logic
    with open(output_path, 'w') as f:
        f.write(f"PDF Chart Content based on {input_path}")
    
    return output_path

with DAG(
    dag_id='synthetic-generator-v2__synthetic_linear_01_report_generation',
    name='daily_sales_report',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['sales', 'reporting'],
) as dag:

    # 1. Query daily sales data from PostgreSQL
    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="""
            SELECT * FROM sales 
            WHERE CAST(sale_date AS DATE) = '{{ ds }}';
        """,
        # do_xcom_push=True is default for PostgresOperator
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

    # Define linear dependency chain
    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report