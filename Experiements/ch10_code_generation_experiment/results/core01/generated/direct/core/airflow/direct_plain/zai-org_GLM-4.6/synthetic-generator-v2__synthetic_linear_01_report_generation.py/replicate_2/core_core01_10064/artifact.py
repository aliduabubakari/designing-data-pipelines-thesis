from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.email import EmailOperator
import pandas as pd
import matplotlib.pyplot as plt
from matplotlib.backends.backend_pdf import PdfPages
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def query_sales_data_callable(**context):
    """Query daily sales data from PostgreSQL"""
    ds = context['ds']
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    sql = f"""
    SELECT * FROM sales 
    WHERE date = '{ds}'
    ORDER BY date, product_id
    """
    
    results = postgres_hook.get_records(sql)
    
    # Store results in XCom for downstream tasks
    return results

def transform_to_csv_callable(**context):
    """Transform query results into CSV format"""
    # Pull results from previous task
    ti = context['ti']
    query_results = ti.xcom_pull(task_ids='query_sales_data')
    
    if not query_results:
        raise ValueError("No query results found")
    
    # Convert to DataFrame
    df = pd.DataFrame(query_results)
    
    # Define column names (adjust based on actual schema)
    df.columns = ['date', 'product_id', 'product_name', 'quantity', 'revenue']
    
    # Save to CSV
    csv_path = '/tmp/sales_report.csv'
    df.to_csv(csv_path, index=False)
    
    return csv_path

def generate_pdf_chart_callable(**context):
    """Generate PDF chart from sales CSV"""
    # Pull CSV path from previous task
    ti = context['ti']
    csv_path = ti.xcom_pull(task_ids='transform_to_csv')
    
    if not csv_path or not os.path.exists(csv_path):
        raise ValueError("CSV file not found")
    
    # Read CSV data
    df = pd.read_csv(csv_path)
    
    # Create PDF chart
    pdf_path = '/tmp/sales_chart.pdf'
    
    with PdfPages(pdf_path) as pdf:
        plt.figure(figsize=(10, 6))
        
        # Create bar chart of revenue by product
        plt.bar(df['product_name'], df['revenue'])
        plt.title('Daily Sales Revenue by Product')
        plt.xlabel('Product')
        plt.ylabel('Revenue')
        plt.xticks(rotation=45)
        plt.tight_layout()
        
        pdf.savefig()
        plt.close()
    
    return pdf_path

with DAG(
    dag_id='synthetic-generator-v2__synthetic_linear_01_report_generation',
    default_args=default_args,
    description='Daily Sales Report Pipeline',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['sales', 'reporting'],
) as dag:
    
    query_sales_data = PythonOperator(
        task_id='query_sales_data',
        python_callable=query_sales_data_callable,
    )
    
    transform_to_csv = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv_callable,
    )
    
    generate_pdf_chart = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart_callable,
    )
    
    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content="""
        <h3>Daily Sales Report</h3>
        <p>Please find attached the daily sales report and chart for {{ ds }}.</p>
        <p>Best regards,<br>Automated Reporting System</p>
        """,
        files=['/tmp/sales_report.csv', '/tmp/sales_chart.pdf'],
    )
    
    # Define linear dependencies
    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report