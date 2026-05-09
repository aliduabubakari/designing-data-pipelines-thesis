from __future__ import annotations

import csv
import pandas as pd
from datetime import datetime

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.smtp.operators.smtp import SmtpOperator
from airflow.utils.timezone import timezone

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": datetime(minutes=5),
}

with DAG(
    dag_id="synthetic-generator-v2__synthetic_linear_01_report_generation",
    dag_display_name="daily_sales_report",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1, tzinfo=timezone("UTC")),
    catchup=False,
    tags=["sales", "reporting"],
) as dag:
    
    query_sales_data = PostgresOperator(
        task_id="query_sales_data",
        postgres_conn_id="postgres_default",
        sql="""
            SELECT * 
            FROM sales 
            WHERE DATE(created_at) = DATE('{{ ds }}')
            ORDER BY created_at DESC
        """,
    )
    
    def transform_to_csv_callable(**context):
        """Transform query results to CSV format."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook
        
        postgres_hook = PostgresHook(postgres_conn_id="postgres_default")
        
        sql = """
            SELECT * 
            FROM sales 
            WHERE DATE(created_at) = DATE(%s)
            ORDER BY created_at DESC
        """
        
        results = postgres_hook.get_records(sql, parameters=[context["ds"]])
        
        if not results:
            raise ValueError("No sales data found for the given date")
        
        # Get column names from the first row's keys if available, or use default headers
        column_names = [
            "id", "product_id", "customer_id", "quantity", "price", 
            "total_amount", "created_at", "updated_at"
        ]
        
        # Write to CSV
        csv_file_path = "/tmp/sales_report.csv"
        with open(csv_file_path, "w", newline="") as csvfile:
            writer = csv.writer(csvfile)
            writer.writerow(column_names)
            writer.writerows(results)
        
        return csv_file_path
    
    transform_to_csv = PythonOperator(
        task_id="transform_to_csv",
        python_callable=transform_to_csv_callable,
    )
    
    def generate_pdf_chart_callable(**context):
        """Generate PDF chart from CSV data."""
        import matplotlib.pyplot as plt
        from matplotlib.backends.backend_pdf import PdfPages
        
        csv_file_path = "/tmp/sales_report.csv"
        
        # Read CSV data
        df = pd.read_csv(csv_file_path)
        
        if df.empty:
            raise ValueError("CSV file is empty")
        
        # Create PDF with chart
        pdf_file_path = "/tmp/sales_chart.pdf"
        with PdfPages(pdf_file_path) as pdf:
            fig, ax = plt.subplots(figsize=(10, 6))
            
            # Create a simple bar chart of total sales by product
            if "product_id" in df.columns and "total_amount" in df.columns:
                product_sales = df.groupby("product_id")["total_amount"].sum()
                product_sales.plot(kind="bar", ax=ax)
                ax.set_title(f"Daily Sales by Product - {context['ds']}")
                ax.set_xlabel("Product ID")
                ax.set_ylabel("Total Sales Amount")
                plt.xticks(rotation=45)
            else:
                # Fallback: plot total amount over time if columns don't match
                if "created_at" in df.columns and "total_amount" in df.columns:
                    df["created_at"] = pd.to_datetime(df["created_at"])
                    df.sort_values("created_at", inplace=True)
                    ax.plot(df["created_at"], df["total_amount"], marker="o")
                    ax.set_title(f"Sales Trend - {context['ds']}")
                    ax.set_xlabel("Time")
                    ax.set_ylabel("Sales Amount")
                    plt.xticks(rotation=45)
            
            plt.tight_layout()
            pdf.savefig(fig)
            plt.close()
        
        return pdf_file_path
    
    generate_pdf_chart = PythonOperator(
        task_id="generate_pdf_chart",
        python_callable=generate_pdf_chart_callable,
    )
    
    email_sales_report = SmtpOperator(
        task_id="email_sales_report",
        smtp_conn_id="smtp_default",
        to="management@company.com",
        subject="Daily Sales Report - {{ ds }}",
        html_content="""
            <h2>Daily Sales Report - {{ ds }}</h2>
            <p>Please find attached the daily sales report in CSV format and the sales chart in PDF format.</p>
            <p>Report generated on: {{ execution_date }}</p>
        """,
        files=["/tmp/sales_report.csv", "/tmp/sales_chart.pdf"],
    )
    
    # Define task dependencies
    query_sales_data >> transform_to_csv >> generate_pdf_chart >> email_sales_report