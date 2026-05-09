from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

# Default arguments for the DAG
default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=5),
}

# Python callable for loading sales CSV
def load_sales_csv_callable(**kwargs):
    """
    Load aggregated sales CSV data produced by the upstream workflow.
    This function simulates loading and validating sales data.
    """
    # In a real implementation, this would:
    # 1. Locate the aggregated_sales_csv file
    # 2. Load it into a dataframe or database
    # 3. Perform validation checks
    # 4. Return or store the validated data
    
    # Simulated implementation
    print("Loading aggregated sales CSV data...")
    print("Validating sales data structure and content...")
    
    # Simulate successful loading
    validated_data = {
        "status": "validated",
        "record_count": 10000,
        "date_range": "2024-01-01 to 2024-01-31",
        "total_sales": 1500000.00
    }
    
    # Store in XCom for downstream task
    kwargs["ti"].xcom_push(key="validated_sales_data", value=validated_data)
    print("Sales data loaded and validated successfully")
    return validated_data

# Python callable for generating dashboard
def generate_dashboard_callable(**kwargs):
    """
    Generate an executive dashboard from the validated sales data.
    This function simulates dashboard generation.
    """
    # Retrieve validated data from XCom
    ti = kwargs["ti"]
    validated_data = ti.xcom_pull(task_ids="load_sales_csv", key="validated_sales_data")
    
    if not validated_data:
        raise ValueError("No validated sales data found")
    
    # In a real implementation, this would:
    # 1. Create visualizations (charts, graphs, tables)
    # 2. Generate HTML/PDF dashboard
    # 3. Save to specified location or send to stakeholders
    
    # Simulated implementation
    print("Generating executive dashboard...")
    print(f"Processing {validated_data['record_count']} sales records")
    print(f"Date range: {validated_data['date_range']}")
    print(f"Total sales: ${validated_data['total_sales']:,.2f}")
    
    # Simulate dashboard generation
    dashboard_info = {
        "dashboard_id": "exec_sales_20240101",
        "generated_at": pendulum.now().isoformat(),
        "charts_generated": 5,
        "status": "completed"
    }
    
    print("Executive dashboard generated successfully")
    return dashboard_info

# Create the DAG
with DAG(
    dag_id="synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency",
    dag_display_name="executive_sales_dashboard",
    description="Wait for an upstream daily sales aggregation workflow, then load its output and generate an executive dashboard.",
    schedule_interval="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    default_args=default_args,
    tags=["sales", "dashboard", "sensor-gated"],
) as dag:
    
    # Task 1: Wait for upstream sales aggregation workflow
    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id="wait_for_sales_aggregation",
        external_dag_id="daily_sales_aggregation",
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        mode="reschedule",
        timeout=3600,
        poke_interval=60,
        soft_fail=False,
    )
    
    # Task 2: Load sales CSV data
    load_sales_csv = PythonOperator(
        task_id="load_sales_csv",
        python_callable=load_sales_csv_callable,
    )
    
    # Task 3: Generate executive dashboard
    generate_dashboard = PythonOperator(
        task_id="generate_dashboard",
        python_callable=generate_dashboard_callable,
    )
    
    # Define task dependencies
    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard