from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.postgres_operator import PostgresOperator
from airflow.operators.python_operator import PythonOperator
from airflow.operators.email_operator import EmailOperator
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

def transform_to_csv(**context):
    """Transform query results to CSV format."""
    import pandas as pd
    from airflow.hooks.postgres_hook import PostgresHook
    
    # Get the query results from XCom
    postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
    
    # Query the same data (in a real scenario, you might pass the actual results)
    query = f"""
    SELECT * FROM sales 
    WHERE date = '{context['ds']}'
    ORDER BY date, product_id
    """
    
    df = postgres_hook.get_pandas_df(query)
    
    # Save to CSV
    csv_path = '/tmp/sales_report.csv'
    df.to_csv(csv_path, index=False)
    
    return csv_path

def generate_pdf_chart(**context):
    """Generate PDF chart from sales CSV."""
    import pandas as pd
    import matplotlib.pyplot as plt
    from matplotlib.backends.backend_pdf import PdfPages
    
    # Read the CSV file
    csv_path = '/tmp/sales_report.csv'
    df = pd.read_csv(csv_path)
    
    # Create a simple chart
    plt.figure(figsize=(10, 6))
    
    # Group by product and sum sales
    product_sales = df.groupby('product_id')['amount'].sum()
    
    # Create bar chart
    product_sales.plot(kind='bar')
    plt.title(f'Daily Sales Report - {context["ds"]}')
    plt.xlabel('Product ID')
    plt.ylabel('Sales Amount')
    plt.xticks(rotation=45)
    plt.tight_layout()
    
    # Save as PDF
    pdf_path = '/tmp/sales_chart.pdf'
    with PdfPages(pdf_path) as pdf:
        pdf.savefig()
        plt.close()
    
    return pdf_path

with DAG(
    dag_id='daily_sales_report',
    default_args=default_args,
    description='Daily Sales Report Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['sales', 'reporting'],
) as dag:
    
    query_sales_data = PostgresOperator(
        task_id='query_sales_data',
        postgres_conn_id='postgres_default',
        sql="""
            SELECT * 
            FROM sales 
            WHERE date = '{{ ds }}'
            ORDER BY date, product_id
        """,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    transform_to_csv_task = PythonOperator(
        task_id='transform_to_csv',
        python_callable=transform_to_csv,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    generate_pdf_chart_task = PythonOperator(
        task_id='generate_pdf_chart',
        python_callable=generate_pdf_chart,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    email_sales_report = EmailOperator(
        task_id='email_sales_report',
        to='management@company.com',
        subject='Daily Sales Report - {{ ds }}',
        html_content="""
            <h3>Daily Sales Report - {{ ds }}</h3>
            <p>Please find attached the daily sales report in CSV format and the corresponding chart in PDF format.</p>
            <p>Best regards,<br/>Automated Reporting System</p>
        """,
        files=['/tmp/sales_report.csv', '/tmp/sales_chart.pdf'],
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Define task dependencies
    query_sales_data >> transform_to_csv_task >> generate_pdf_chart_task >> email_sales_report