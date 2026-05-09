import os
import csv
import tempfile
from datetime import datetime, timedelta
from typing import Any, Dict, List

import pandas as pd
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.utils.email import send_email
from airflow.exceptions import AirflowException


default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'start_date': datetime(2024, 1, 1),
}


def transform_to_csv_func(**context) -> str:
    """
    Transform query results into CSV format.
    """
    task_instance = context['ti']
    
    # Get query results from XCom
    query_results = task_instance.xcom_pull(task_ids='query_sales_data')
    
    if not query_results:
        raise AirflowException("No query results found from query_sales_data task")
    
    csv_filepath = '/tmp/sales_report.csv'
    
    # Write results to CSV
    try:
        with open(csv_filepath, 'w', newline='') as csvfile:
            if query_results:
                # Extract column names from first row keys
                fieldnames = list(query_results[0].keys())
                writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(query_results)
        
        print(f"CSV file created at: {csv_filepath}")
        return csv_filepath
    except Exception as e:
        raise AirflowException(f"Failed to create CSV file: {str(e)}")


def generate_pdf_chart_func(**context) -> str:
    """
    Generate a PDF chart from the sales CSV.
    """
    task_instance = context['ti']
    
    # Get CSV filepath from XCom
    csv_filepath = task_instance.xcom_pull(task_ids='transform_to_csv')
    
    if not csv_filepath or not os.path.exists(csv_filepath):
        raise AirflowException(f"CSV file not found: {csv_filepath}")
    
    pdf_filepath = '/tmp/sales_chart.pdf'
    
    try:
        # Read CSV data
        df = pd.read_csv(csv_filepath)
        
        # Create PDF with chart
        with PdfPages(pdf_filepath) as pdf:
            # Create a simple bar chart (example: assuming 'total_sales' column exists)
            # Adjust based on actual data structure
            fig, ax = plt.subplots(figsize=(10, 6))
            
            if 'total_sales' in df.columns and 'date' in df.columns:
                ax.bar(df['date'], df['total_sales'])
                ax.set_xlabel('Date')
                ax.set_ylabel('Total Sales')
                ax.set_title('Daily Sales Report')
                plt.xticks(rotation=45)
                plt.tight_layout()
            elif len(df.columns) >= 2:
                # Use first two columns if standard names not found
                ax.bar(df.iloc[:, 0], df.iloc[:, 1])
                ax.set_xlabel(df.columns[0])
                ax.set_ylabel(df.columns[1])
                ax.set_title('Daily Sales Report')
                plt.xticks(rotation=45)
                plt.tight_layout()
            else:
                # Fallback: create a simple text-based report
                ax.text(0.5, 0.5, 'Sales Data Report\n\n' + df.to_string(index=False),
                       horizontalalignment='center', verticalalignment='center',
                       transform=ax.transAxes, fontsize=8)
                ax.axis('off')
            
            pdf.savefig(fig)
            plt.close(fig)
        
        print(f"PDF chart created at: {pdf_filepath}")
        return pdf_filepath
    except Exception as e:
        raise AirflowException(f"Failed to create PDF chart: {str(e)}")


def email_sales_report_func(**context) -> None:
    """
    Email the daily sales report artifacts to management.
    """
    task_instance = context['ti']
    execution_date = context['ds']
    
    # Get filepaths from XCom
    csv_filepath = task_instance.xcom_pull(task_ids='transform_to_csv')
    pdf_filepath = task_instance.xcom_pull(task_ids='generate_pdf_chart')
    
    if not csv_filepath or not os.path.exists(csv_filepath):
        raise AirflowException(f"CSV file not found: {csv_filepath}")
    
    if not pdf_filepath or not os.path.exists(pdf_filepath):
        raise AirflowException(f"PDF file not found: {pdf_filepath}")
    
    subject = f'Daily Sales Report - {execution_date}'
    to_email = 'management@company.com'
    
    # Create HTML content
    html_content = f"""
    <html>
    <body>
        <h2>Daily Sales Report - {execution_date}</h2>
        <p>Please find attached the daily sales report.</p>
        <ul>
            <li>CSV Sales Data: sales_report.csv</li>
            <li>PDF Sales Chart: sales_chart.pdf</li>
        </ul>
        <p>This report was automatically generated by the Sales Reporting Pipeline.</p>
    </body>
    </html>
    """
    
    # Send email with attachments
    try:
        send_email(
            to=to_email,
            subject=subject,
            html_content=html_content,
            files=[csv_filepath, pdf_filepath]
        )
        print(f"Email sent to {to_email} with subject: {subject}")
    except Exception as e:
        raise AirflowException(f"Failed to send email: {str(e)}")


with DAG(
    dag_id='daily_sales_report',
    default_args=default_args,
    description='Daily Sales Report Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['sales', 'reporting', 'daily'],
) as dag:
    
    # Step 1: Query sales data from PostgreSQL
    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="""
            SELECT *
            FROM sales
            WHERE sale_date = '{{ ds }}'
            ORDER BY sale_date;
        """,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Step 2: Transform query results to CSV
    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Step 3: Generate PDF chart from CSV
    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Step 4: Email the report
    email_sales_report = PythonOperator(
        task_id='email_sales_report',
        python_callable=email_sales_report_func,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Define task dependencies
    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report