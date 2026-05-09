from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.python import PythonOperator
from airflow.models import Variable
import pandas as pd
import os

# Default arguments for DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

# DAG definition
with DAG(
    dag_id='executive_sales_dashboard',
    description='Wait for upstream sales aggregation then generate executive dashboard',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['sales', 'dashboard', 'sensor-gated'],
) as dag:

    def load_and_validate_sales_csv(**context):
        """
        Load aggregated sales CSV from upstream workflow and perform validation.
        Expects file path in Airflow Variable 'aggregated_sales_csv_path'.
        Returns validated data summary via XCom.
        """
        # Get file path from Airflow Variable (set by upstream workflow)
        file_path = Variable.get("aggregated_sales_csv_path", default_var=None)
        
        if not file_path or not os.path.exists(file_path):
            raise FileNotFoundError(f"Sales CSV not found at path: {file_path}")
        
        # Load CSV
        df = pd.read_csv(file_path)
        
        # Basic validation
        if df.empty:
            raise ValueError("Loaded CSV is empty")
        
        required_columns = ['date', 'product_id', 'quantity', 'revenue']
        missing_cols = [col for col in required_columns if col not in df.columns]
        if missing_cols:
            raise ValueError(f"Missing required columns: {missing_cols}")
        
        # Validate data types
        if not pd.api.types.is_numeric_dtype(df['quantity']):
            raise TypeError("Column 'quantity' must be numeric")
        if not pd.api.types.is_numeric_dtype(df['revenue']):
            raise TypeError("Column 'revenue' must be numeric")
        
        # Create validated data summary for XCom
        validation_summary = {
            'rows_loaded': len(df),
            'date_range': f"{df['date'].min()} to {df['date'].max()}",
            'total_revenue': float(df['revenue'].sum()),
            'file_path': file_path
        }
        
        # Push validated data reference to XCom
        context['ti'].xcom_push(key='validated_sales_data', value=validation_summary)
        
        return validation_summary

    def generate_executive_dashboard(**context):
        """
        Generate executive dashboard from validated sales data.
        Pulls validation summary from XCom and creates dashboard artifact.
        """
        # Pull validated data summary from XCom
        validation_summary = context['ti'].xcom_pull(
            task_ids='load_sales_csv',
            key='validated_sales_data'
        )
        
        if not validation_summary:
            raise ValueError("No validated sales data found in XCom")
        
        # In a real implementation, this would generate actual dashboard files
        # For this template, we'll create a simple text report
        dashboard_content = f"""
        EXECUTIVE SALES DASHBOARD
        Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
        
        SUMMARY:
        - Total Records: {validation_summary['rows_loaded']}
        - Date Range: {validation_summary['date_range']}
        - Total Revenue: ${validation_summary['total_revenue']:,.2f}
        - Source File: {validation_summary['file_path']}
        
        TOP PRODUCTS:
        (Placeholder - would query actual data in real implementation)
        1. Product A: $1,250,000
        2. Product B: $980,000
        3. Product C: $750,000
        
        REGIONAL PERFORMANCE:
        (Placeholder - would calculate in real implementation)
        - North: 35% of total
        - South: 25% of total
        - East: 22% of total
        - West: 18% of total
        """
        
        # In production, would save to database, S3, or dashboard service
        # For this template, we'll log and push summary to XCom
        dashboard_artifact = {
            'generated_at': datetime.now().isoformat(),
            'report_type': 'executive_dashboard',
            'summary': validation_summary,
            'dashboard_file': 'executive_dashboard_%s.txt' % datetime.now().strftime('%Y%m%d')
        }
        
        # Push dashboard artifact reference to XCom
        context['ti'].xcom_push(key='executive_dashboard', value=dashboard_artifact)
        
        # Log dashboard generation
        print(f"Dashboard generated: {dashboard_artifact['dashboard_file']}")
        print(dashboard_content)
        
        return dashboard_artifact

    # Task 1: Wait for upstream sales aggregation workflow
    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',
        external_task_id=None,  # Wait for entire DAG to complete
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        timeout=3600,  # 1 hour timeout
        poke_interval=60,  # Check every 60 seconds
        mode='reschedule',  # Free up worker slot while waiting
        retries=2,
        retry_delay=timedelta(minutes=5),
        doc_md="""
        **Wait for upstream workflow**: 
        - Monitors completion of `daily_sales_aggregation` DAG
        - Times out after 1 hour if upstream doesn't complete
        - Retries 2 times with 5 minute delay on sensor failure
        """
    )

    # Task 2: Load and validate sales CSV from upstream
    load_sales_csv = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_and_validate_sales_csv,
        retries=2,
        retry_delay=timedelta(minutes=5),
        doc_md="""
        **Load and validate sales data**:
        - Reads CSV path from Airflow Variable `aggregated_sales_csv_path`
        - Validates schema, data types, and non-empty dataset
        - Pushes validation summary to XCom for downstream tasks
        - Retries 2 times with 5 minute delay on failure
        """
    )

    # Task 3: Generate executive dashboard
    generate_dashboard = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_executive_dashboard,
        retries=2,
        retry_delay=timedelta(minutes=5),
        doc_md="""
        **Generate executive dashboard**:
        - Pulls validated sales data from XCom
        - Creates dashboard artifact (in production: saves to database/S3)
        - Pushes dashboard reference to XCom
        - Retries 2 times with 5 minute delay on failure
        """
    )

    # Define dependencies
    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard