from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['sales', 'dashboard'],
    description='Wait for upstream daily sales aggregation and generate executive dashboard',
) as dag:
    
    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',
        external_task_id=None,
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        timeout=3600,
        poke_interval=60,
        mode='poke',
    )
    
    def load_sales_csv_function(**context):
        import pandas as pd
        import os
        
        # In a real implementation, this would load the actual CSV file
        # For now, we'll simulate loading and validating the data
        logical_date = context['logical_date']
        
        # Simulate loading aggregated sales CSV
        # This would typically be something like:
        # df = pd.read_csv(f'/path/to/aggregated_sales_{logical_date.strftime("%Y%m%d")}.csv')
        
        # Create mock data for demonstration
        data = {
            'date': [logical_date.strftime('%Y-%m-%d')] * 10,
            'region': ['North', 'South', 'East', 'West'] * 3 + ['North'],
            'sales_amount': [1000, 1500, 1200, 800, 2000, 1800, 1600, 900, 1100, 1300],
            'units_sold': [10, 15, 12, 8, 20, 18, 16, 9, 11, 13]
        }
        df = pd.DataFrame(data)
        
        # Validate data
        if df.empty:
            raise ValueError("No data loaded from CSV")
        
        if df['sales_amount'].sum() <= 0:
            raise ValueError("Invalid sales amounts detected")
        
        # Store validated data in XCom for downstream task
        return df.to_dict('records')
    
    load_sales_csv = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv_function,
    )
    
    def generate_dashboard_function(**context):
        import pandas as pd
        import json
        
        # Retrieve validated sales data from XCom
        ti = context['ti']
        sales_data = ti.xcom_pull(task_ids='load_sales_csv')
        
        if not sales_data:
            raise ValueError("No sales data available for dashboard generation")
        
        # Convert back to DataFrame for processing
        df = pd.DataFrame(sales_data)
        
        # Generate dashboard metrics
        dashboard_data = {
            'summary': {
                'total_sales': float(df['sales_amount'].sum()),
                'total_units': int(df['units_sold'].sum()),
                'avg_sale_amount': float(df['sales_amount'].mean()),
                'regions_count': int(df['region'].nunique())
            },
            'by_region': df.groupby('region').agg({
                'sales_amount': 'sum',
                'units_sold': 'sum'
            }).to_dict('index'),
            'generated_at': context['logical_date'].isoformat(),
            'dashboard_type': 'executive_sales_dashboard'
        }
        
        # In a real implementation, this would save to a file, database, or send to a dashboard service
        # For now, we'll log the dashboard data
        print(f"Generated executive dashboard: {json.dumps(dashboard_data, indent=2)}")
        
        return dashboard_data
    
    generate_dashboard = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard_function,
    )
    
    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard