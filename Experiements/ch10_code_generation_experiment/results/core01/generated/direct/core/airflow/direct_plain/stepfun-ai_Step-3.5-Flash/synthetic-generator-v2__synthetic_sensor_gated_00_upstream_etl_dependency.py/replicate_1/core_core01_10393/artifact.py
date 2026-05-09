from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.decorators import task
import pandas as pd

# Default arguments for all tasks
default_args = {
    'retries': 2,
    'retry_delay': timedelta(minutes=5)
}

# DAG definition
with DAG(
    dag_id='synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency',
    description='executive_sales_dashboard',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['sales', 'sensor_gated', 'batch']
) as dag:

    # Step 1: Wait for upstream sales aggregation workflow to complete
    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',
        external_task_id='aggregation_complete',  # Assumed final task in upstream DAG
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        timeout=3600,
        poke_interval=60,
        mode='reschedule'  # Efficient sensor mode
    )

    # Step 2: Load aggregated sales CSV data from upstream workflow output
    @task
    def load_sales_csv():
        """Load and validate aggregated sales CSV data."""
        # Assumed file path - in production this would come from config/connection
        csv_path = '/data/aggregated_sales.csv'
        
        # Load CSV
        df = pd.read_csv(csv_path)
        
        # Basic validation
        if df.empty:
            raise ValueError("Loaded CSV data is empty")
        if 'sales_amount' not in df.columns:
            raise ValueError("Missing required column: sales_amount")
        
        # Return validated data (automatically pushed to XCom)
        return df.to_dict('records')

    # Step 3: Generate executive dashboard from validated sales data
    @task
    def generate_dashboard(validated_sales_data: list):
        """Generate executive dashboard from validated sales data."""
        # Convert back to DataFrame
        df = pd.DataFrame(validated_sales_data)
        
        # Generate simple dashboard metrics
        total_sales = df['sales_amount'].sum()
        avg_sales = df['sales_amount'].mean()
        top_region = df.groupby('region')['sales_amount'].sum().idxmax()
        
        # Create dashboard artifact (in production this would be HTML/PDF/etc)
        dashboard = {
            'generated_at': datetime.now().isoformat(),
            'total_sales': float(total_sales),
            'average_sales': float(avg_sales),
            'top_region': top_region,
            'record_count': len(df)
        }
        
        # In production, would save to file/database/BI tool
        print(f"Dashboard generated: {dashboard}")
        return dashboard

    # Define task dependencies
    wait_for_sales_aggregation >> load_sales_csv() >> generate_dashboard(load_sales_csv())