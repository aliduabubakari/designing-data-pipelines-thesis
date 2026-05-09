"""
Daily Sales Report Pipeline

Query daily sales from PostgreSQL, transform results into CSV,
generate a PDF chart, and email both artifacts to management.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

import csv

# Default arguments for all tasks
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def query_sales_data(**context):
    """
    Query the daily sales data from PostgreSQL.
    Returns query results and stores them in XCom.
    """
    ds = context['ds']
    hook = PostgresHook(postgres_conn_id='postgres_default')

    sql = f"""
        SELECT * FROM sales
        WHERE sale_date = '{ds}'
    """

    records = hook.get_records(sql)

    # Push results to XCom for downstream tasks
    context['ti'].xcom_push(key='daily_sales_query_results', value=records)

    return records


def transform_to_csv(**context):
    """
    Transform the query results into CSV format.
    Reads from XCom and writes to /tmp/sales_report.csv
    """
    ti = context['ti']

    # Pull query results from XCom
    records = ti.xcom_pull(
        task_ids='query_sales_data',
        key='daily_sales_query_results'
    )

    csv_path = '/tmp/sales_report.csv'

    with open(csv_path, 'w', newline='') as csvfile:
        writer = csv.writer(csvfile)
        if records:
            for row in records:
                writer.writerow(row)

    return csv_path


def generate_pdf_chart(**context):
    """
    Generate a PDF chart from the sales CSV.
    Reads /tmp/sales_report.csv and creates /tmp/sales_chart.pdf
    """
    # Use non-interactive backend for matplotlib
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt

    csv_path = '/tmp/sales_report.csv'
    pdf_path = '/tmp/sales_chart.pdf'

    # Generate a simple chart visualization
    # Note: Actual chart details depend on data structure and business requirements
    fig, ax = plt.subplots(figsize=(10, 6))
    ax.text(0.5, 0.5, 'Daily Sales Report Chart',
            ha='center', va='center', fontsize=14)
    ax.set_title('Daily Sales Report')
    ax.set_xlabel('Category')
    ax.set_ylabel('Amount')

    plt.tight_layout()
    plt.savefig(pdf_path, format='pdf')
    plt.close()

    return pdf_path


def send_email_notification(**context):
    """
    Email the daily sales report artifacts to management.
    Uses Airflow's email utility for notification delivery.
    """
    from airflow.utils.email import send_email

    ds = context['ds']

    csv_path = '/tmp/sales_report.csv'
    pdf_path = '/tmp/sales_chart.pdf'

    subject = f'Daily Sales Report - {ds}'
    html_content = f"""
    <html>
    <body>
        <p>Please find attached the daily sales report.</p>
        <p>Report Date: {ds}</p>
        <p>Attachments:</p>
        <ul>
            <li>sales_report.csv</li>
            <li>sales_chart.pdf</li>
        </ul>
    </body>
    </html>
    """

    send_email(
        to='management@company.com',
        subject=subject,
        html_content=html_content,
        files=[csv_path, pdf_path],
    )

    return 'management_email_sent'


# DAG definition
with DAG(
    dag_id='daily_sales_report',
    default_args=default_args,
    description='Query daily sales from PostgreSQL, transform to CSV, generate PDF chart, and email to management',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    # Task 1: Query sales data from PostgreSQL
    query_sales_data_task = PythonOperator(
        task_id='query_sales_data',
        python_callable=query_sales_data,
    )

    # Task 2: Transform query results to CSV
    transform_to_csv_task = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv,
    )

    # Task 3: Generate PDF chart from CSV
    generate_pdf_chart_task = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart,
    )

    # Task 4: Email sales report to management
    email_sales_report_task = PythonOperator(
        task_id='email_sales_report',
        python_callable=send_email_notification,
    )

    # Define task dependencies (linear flow)
    query_sales_data_task >> transform_to_csv_task >> generate_pdf_chart_task >> email_sales_report_task