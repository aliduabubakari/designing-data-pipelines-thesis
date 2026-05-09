import datetime
import logging
from typing import Any

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.exceptions import AirflowException

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime.datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': datetime.timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

dag = DAG(
    dag_id='executive_sales_dashboard',
    default_args=default_args,
    description='Wait for upstream daily sales aggregation workflow, then load its output and generate an executive dashboard.',
    schedule_interval='@daily',
    catchup=False,
    tags=['sales', 'dashboard', 'sensor_gated'],
)

def load_sales_csv_func(**context) -> dict:
    """
    Load aggregated sales CSV data produced by the upstream workflow.
    
    In a real implementation, this would read the CSV file from a known location,
    validate its contents, and return the validated data structure.
    """
    import pandas as pd
    import os
    
    # Placeholder: In practice, the file path would come from configuration or upstream
    csv_path = '/path/to/aggregated_sales.csv'
    
    if not os.path.exists(csv_path):
        raise AirflowException(f"Aggregated sales CSV not found at {csv_path}")
    
    # Load and validate data
    df = pd.read_csv(csv_path)
    
    # Basic validation checks
    if df.empty:
        raise AirflowException("Aggregated sales CSV is empty")
    
    required_columns = ['date', 'sales_amount', 'region']
    missing_columns = [col for col in required_columns if col not in df.columns]
    if missing_columns:
        raise AirflowException(f"Missing required columns: {missing_columns}")
    
    logging.info(f"Successfully loaded sales data with {len(df)} rows")
    
    # Return validated data structure
    validated_data = {
        'dataframe': df.to_dict('records'),
        'summary': {
            'total_rows': len(df),
            'total_sales': df['sales_amount'].sum(),
            'unique_regions': df['region'].nunique(),
        }
    }
    
    # Push to XCom for downstream tasks
    context['ti'].xcom_push(key='validated_sales_data', value=validated_data)
    return validated_data

def generate_dashboard_func(**context) -> str:
    """
    Generate an executive dashboard from the validated sales data.
    
    In a real implementation, this would create visualizations,
    generate reports, and save them to a specified location.
    """
    import json
    import pandas as pd
    import matplotlib.pyplot as plt
    import os
    
    # Pull validated data from XCom
    ti = context['ti']
    validated_data = ti.xcom_pull(task_ids='load_sales_csv', key='validated_sales_data')
    
    if not validated_data:
        raise AirflowException("No validated sales data found")
    
    # Convert back to DataFrame for processing
    df = pd.DataFrame(validated_data['dataframe'])
    
    # Create dashboard visualizations
    dashboard_dir = '/path/to/dashboard_output'
    os.makedirs(dashboard_dir, exist_ok=True)
    
    # 1. Sales over time line chart
    plt.figure(figsize=(12, 6))
    df['date'] = pd.to_datetime(df['date'])
    daily_sales = df.groupby('date')['sales_amount'].sum()
    daily_sales.plot(kind='line', title='Daily Sales Over Time')
    plt.xlabel('Date')
    plt.ylabel('Sales Amount')
    plt.tight_layout()
    sales_chart_path = os.path.join(dashboard_dir, 'daily_sales_trend.png')
    plt.savefig(sales_chart_path)
    plt.close()
    
    # 2. Sales by region bar chart
    plt.figure(figsize=(10, 6))
    regional_sales = df.groupby('region')['sales_amount'].sum().sort_values(ascending=False)
    regional_sales.plot(kind='bar', title='Sales by Region')
    plt.xlabel('Region')
    plt.ylabel('Sales Amount')
    plt.tight_layout()
    region_chart_path = os.path.join(dashboard_dir, 'sales_by_region.png')
    plt.savefig(region_chart_path)
    plt.close()
    
    # 3. Generate summary report
    summary_report = {
        'generated_at': datetime.datetime.now().isoformat(),
        'data_summary': validated_data['summary'],
        'charts_generated': ['daily_sales_trend.png', 'sales_by_region.png'],
        'dashboard_path': dashboard_dir,
    }
    
    report_path = os.path.join(dashboard_dir, 'dashboard_summary.json')
    with open(report_path, 'w') as f:
        json.dump(summary_report, f, indent=2)
    
    logging.info(f"Dashboard generated successfully at {dashboard_dir}")
    
    # Push dashboard location to XCom
    ti.xcom_push(key='executive_dashboard', value=dashboard_dir)
    return dashboard_dir

# Step 1: Wait for upstream daily sales aggregation workflow
wait_for_sales_aggregation = ExternalTaskSensor(
    task_id='wait_for_sales_aggregation',
    external_dag_id='daily_sales_aggregation',
    external_task_id=None,  # Wait for the entire DAG to complete
    allowed_states=['success'],
    failed_states=['failed', 'skipped'],
    execution_delta=datetime.timedelta(hours=0),  # Same execution date
    timeout=3600,
    poke_interval=60,
    mode='poke',
    dag=dag,
)

# Step 2: Load aggregated sales CSV data
load_sales_csv = PythonOperator(
    task_id='load_sales_csv',
    python_callable=load_sales_csv_func,
    retries=2,
    retry_delay=datetime.timedelta(minutes=5),
    dag=dag,
)

# Step 3: Generate executive dashboard
generate_dashboard = PythonOperator(
    task_id='generate_dashboard',
    python_callable=generate_dashboard_func,
    retries=2,
    retry_delay=datetime.timedelta(minutes=5),
    dag=dag,
)

# Define task dependencies
wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard