from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def transform_to_csv(**context):
    """Transform query results to CSV format."""
    import csv
    from airflow.models import Variable
    
    # Get query results from XCom
    task_instance = context['task_instance']
    query_results = task_instance.xcom_pull(task_ids='query_sales_data')
    
    if not query_results:
        raise ValueError("No query results found")
    
    # Write CSV to /tmp
    csv_path = '/tmp/sales_report.csv'
    with open(csv_path, 'w', newline='') as csvfile:
        writer = csv.writer(csvfile)
        # Write header (assuming column names from query)
        writer.writerow(['product_id', 'quantity', 'amount', 'sale_date'])
        # Write data rows
        for row in query_results:
            writer.writerow(row)
    
    # Push CSV path to XCom for next task
    context['task_instance'].xcom_push(key='csv_path', value=csv_path)
    return csv_path

def generate_pdf_chart(**context):
    """Generate PDF chart from sales CSV."""
    import pandas as pd
    import matplotlib.pyplot as plt
    from matplotlib.backends.backend_pdf import PdfPages
    
    # Get CSV path from XCom
    task_instance = context['task_instance']
    csv_path = task_instance.xcom_pull(task_ids='transform_to_csv', key='csv_path')
    
    if not csv_path:
        # Fallback to default path if XCom not available
        csv_path = '/tmp/sales_report.csv'
    
    # Read CSV
    df = pd.read_csv(csv_path)
    
    # Create PDF chart
    pdf_path = '/tmp/sales_chart.pdf'
    with PdfPages(pdf_path) as pdf:
        # Simple bar chart of sales amount by product
        fig, ax = plt.subplots(figsize=(10, 6))
        df.groupby('product_id')['amount'].sum().plot(kind='bar', ax=ax)
        ax.set_title('Daily Sales by Product')
        ax.set_xlabel('Product ID')
        ax.set_ylabel('Total Amount')
        ax.tick_params(axis='x', rotation=45)
        plt.tight_layout()
        pdf.savefig(fig)
        plt.close(fig)
    
    # Push PDF path to XCom for next task
    context['task_instance'].xcom_push(key='pdf_path', value=pdf_path)
    return pdf_path

with DAG(
    dag_id='synthetic-generator-v2__synthetic_linear_01_report_generation',
    description='daily_sales_report',
    schedule_interval='@daily',
    start_date=days_ago(1),  # Using days_ago(1) to avoid issues with past dates
    catchup=False,
    default_args=default_args,
    tags=['sales', 'reporting'],
    doc_md="""
    ### Daily Sales Report Pipeline
    Queries daily sales from PostgreSQL, transforms to CSV, generates PDF chart, and emails to management.
    """
) as dag:

    # Step 1: Query sales data from PostgreSQL
    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="""
        SELECT product_id, quantity, amount, sale_date 
        FROM sales 
        WHERE sale_date = '{{ ds }}'
        """,
        do_xcom_push=True,
    )

    # Step 2: Transform query results to CSV
    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv,
        provide_context=True,
    )

    # Step 3: Generate PDF chart from CSV
    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart,
        provide_context=True,
    )

    # Step 4: Email sales report to management
    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content="""
        <p>Dear Management,</p>
        <p>Please find attached the daily sales report for {{ ds }}.</p>
        <p>The report includes:</p>
        <ul>
            <li>CSV file with detailed sales data</li>
            <li>PDF chart visualizing sales by product</li>
        </ul>
        <p>Best regards,<br/>Sales Reporting System</p>
        """,
        files=[
            '/tmp/sales_report.csv',
            '/tmp/sales_chart.pdf'
        ],
    )

    # Define dependencies
    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report