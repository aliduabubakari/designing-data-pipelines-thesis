from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.postgres import PostgresOperator
from airflow.operators.email import EmailOperator
from airflow.utils.dates import days_ago
from datetime import datetime, timedelta
import csv
import pandas as pd
import matplotlib.pyplot as plt
import os

default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def transform_to_csv_func(**context):
    """Transform query results to CSV format."""
    ti = context['ti']
    query_results = ti.xcom_pull(task_ids='query_sales_data')
    
    csv_path = '/tmp/sales_report.csv'
    with open(csv_path, 'w', newline='') as csvfile:
        writer = csv.writer(csvfile)
        # Write header based on query column names (if available)
        if query_results and hasattr(query_results, 'description'):
            headers = [desc[0] for desc in query_results.description]
            writer.writerow(headers)
        # Write data rows
        if query_results:
            for row in query_results:
                writer.writerow(row)
    
    # Push CSV path to XCom for downstream tasks
    context['ti'].xcom_push(key='csv_path', value=csv_path)
    return csv_path

def generate_pdf_chart_func(**context):
    """Generate PDF chart from sales CSV."""
    ti = context['ti']
    csv_path = ti.xcom_pull(task_ids='transform_to_csv', key='csv_path')
    
    if not csv_path or not os.path.exists(csv_path):
        raise FileNotFoundError(f"CSV file not found at {csv_path}")
    
    # Read CSV data
    df = pd.read_csv(csv_path)
    
    # Generate simple sales chart (assuming 'date' and 'amount' columns)
    pdf_path = '/tmp/sales_chart.pdf'
    plt.figure(figsize=(10, 6))
    
    # Try to plot by date if available, otherwise use index
    if 'date' in df.columns:
        plt.plot(df['date'], df['amount'] if 'amount' in df.columns else df.iloc[:, 1])
        plt.xlabel('Date')
    else:
        plt.plot(df.iloc[:, 0], df.iloc[:, 1])
        plt.xlabel('Index')
    
    plt.ylabel('Sales Amount')
    plt.title('Daily Sales Chart')
    plt.xticks(rotation=45)
    plt.tight_layout()
    plt.savefig(pdf_path)
    plt.close()
    
    # Push PDF path to XCom
    context['ti'].xcom_push(key='pdf_path', value=pdf_path)
    return pdf_path

def prepare_email_content_func(**context):
    """Prepare email content with attachment paths."""
    ti = context['ti']
    csv_path = ti.xcom_pull(task_ids='transform_to_csv', key='csv_path')
    pdf_path = ti.xcom_pull(task_ids='generate_pdf_chart', key='pdf_path')
    
    # Validate files exist
    for path in [csv_path, pdf_path]:
        if not path or not os.path.exists(path):
            raise FileNotFoundError(f"Required file not found: {path}")
    
    return {
        'csv_path': csv_path,
        'pdf_path': pdf_path,
        'execution_date': context['ds']
    }

with DAG(
    dag_id='daily_sales_report',
    description='Daily sales report pipeline: query PostgreSQL, transform to CSV, generate PDF chart, email to management',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['sales', 'reporting'],
    doc_md="""
    ## Daily Sales Report Pipeline
    
    This DAG generates daily sales reports:
    1. Query sales data from PostgreSQL for execution date
    2. Transform results to CSV format
    3. Generate PDF chart visualization
    4. Email both artifacts to management
    
    **Schedule:** Daily at midnight
    **Start Date:** January 1, 2024
    **Retries:** 2 with 5-minute delay
    """
) as dag:

    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="""
        SELECT * 
        FROM sales 
        WHERE date = '{{ ds }}'
        """,
        do_xcom_push=True,
        doc_md="Query daily sales data from PostgreSQL filtered by execution date"
    )

    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv_func,
        provide_context=True,
        doc_md="Transform query results to CSV file at /tmp/sales_report.csv"
    )

    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart_func,
        provide_context=True,
        doc_md="Generate PDF chart from CSV at /tmp/sales_chart.pdf"
    )

    prepare_email_content = PythonOperator(
        task_id='prepare_email_content',
        python_callable=prepare_email_content_func,
        provide_context=True,
        doc_md="Prepare email content with attachment paths"
    )

    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content="""
        <p>Hello Management,</p>
        <p>Please find attached the daily sales report for {{ ds }}:</p>
        <ul>
            <li>CSV file with raw sales data</li>
            <li>PDF chart visualization</li>
        </ul>
        <p>Best regards,<br/>Sales Reporting System</p>
        """,
        files=[
            '/tmp/sales_report.csv',
            '/tmp/sales_chart.pdf'
        ],
        doc_md="Email sales report artifacts to management"
    )

    # Define dependencies
    query_sales_data >> transform_to_csv >> generate_pdf_chart >> prepare_email_content >> email_sales_report