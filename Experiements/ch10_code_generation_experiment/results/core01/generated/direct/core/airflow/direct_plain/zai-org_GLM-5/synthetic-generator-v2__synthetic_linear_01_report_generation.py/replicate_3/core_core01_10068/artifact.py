"""
Daily Sales Report Pipeline

Pipeline ID: synthetic-generator-v2__synthetic_linear_01_report_generation.py
Purpose: Query daily sales from PostgreSQL, transform results into CSV,
         generate a PDF chart, and email both artifacts to management.
"""

import csv
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}


def query_sales_data_func(**context):
    """Query daily sales data from PostgreSQL and return results."""
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')

    execution_date = context['ds']
    sql = """
        SELECT * FROM sales
        WHERE sale_date = %s
    """

    connection = postgres_hook.get_conn()
    cursor = connection.cursor()
    cursor.execute(sql, (execution_date,))

    rows = cursor.fetchall()
    column_names = [desc[0] for desc in cursor.description]

    cursor.close()
    connection.close()

    # Return results for downstream tasks via XCom
    return {
        'columns': column_names,
        'rows': [list(row) for row in rows],
        'row_count': len(rows)
    }


def transform_to_csv_func(**context):
    """Transform query results into CSV format."""
    ti = context['ti']
    query_results = ti.xcom_pull(task_ids='query_sales_data')

    columns = query_results['columns']
    rows = query_results['rows']

    csv_path = '/tmp/sales_report.csv'

    with open(csv_path, 'w', newline='') as csvfile:
        writer = csv.writer(csvfile)
        writer.writerow(columns)
        writer.writerows(rows)

    return csv_path


def generate_pdf_chart_func(**context):
    """Generate a PDF chart from the sales CSV."""
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import pandas as pd

    csv_path = '/tmp/sales_report.csv'
    pdf_path = '/tmp/sales_chart.pdf'

    df = pd.read_csv(csv_path)

    plt.figure(figsize=(10, 6))

    numeric_cols = df.select_dtypes(include=['number']).columns.tolist()

    if len(numeric_cols) >= 1:
        non_numeric_cols = [col for col in df.columns if col not in numeric_cols]
        if non_numeric_cols:
            x_col = non_numeric_cols[0]
            y_col = numeric_cols[0]
            plt.bar(df[x_col].astype(str), df[y_col])
            plt.xlabel(x_col)
            plt.ylabel(y_col)
            plt.xticks(rotation=45, ha='right')
        else:
            df[numeric_cols[0]].plot(kind='bar', ax=plt.gca())
    else:
        plt.text(0.5, 0.5, 'No numeric data available for chart',
                 ha='center', va='center', transform=plt.gca().transAxes)

    plt.title(f"Daily Sales Report - {context['ds']}")
    plt.tight_layout()
    plt.savefig(pdf_path)
    plt.close()

    return pdf_path


with DAG(
    dag_id='daily_sales_report',
    default_args=default_args,
    description='Query daily sales from PostgreSQL, transform to CSV, '
                'generate PDF chart, and email to management',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    query_sales_data = PythonOperator(
        task_id='query_sales_data',
        python_callable=query_sales_data_func,
    )

    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv_func,
    )

    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart_func,
    )

    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content="""
            <p>Please find attached the daily sales report.</p>
            <p>Report Date: {{ ds }}</p>
        """,
        files=['/tmp/sales_report.csv', '/tmp/sales_chart.pdf'],
    )

    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report