from __future__ import annotations

import pendulum
from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": pendulum.duration(minutes=5),
}

with DAG(
    dag_id="synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency",
    dag_display_name="executive_sales_dashboard",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["sales", "dashboard", "etl"],
    description="Wait for upstream daily sales aggregation workflow, then load output and generate executive dashboard",
) as dag:
    
    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id="wait_for_sales_aggregation",
        external_dag_id="daily_sales_aggregation",
        external_task_id=None,  # Wait for entire DAG to complete
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        mode="poke",
        timeout=3600,
        poke_interval=60,
        soft_fail=False,
    )

    def load_sales_csv_function(**context):
        """Load aggregated sales CSV data produced by the upstream workflow."""
        import pandas as pd
        import os
        
        # Simulate loading the aggregated sales CSV
        # In a real implementation, this would read from the actual file path
        csv_path = "/tmp/aggregated_sales.csv"
        
        # Create dummy data if file doesn't exist (for demonstration)
        if not os.path.exists(csv_path):
            dummy_data = {
                "date": pd.date_range(start="2024-01-01", periods=100, freq="D"),
                "sales_amount": [1000 + i * 10 for i in range(100)],
                "region": ["North", "South", "East", "West"] * 25,
                "product_category": ["Electronics", "Clothing", "Food", "Books"] * 25,
            }
            df = pd.DataFrame(dummy_data)
            df.to_csv(csv_path, index=False)
        
        # Load and validate the data
        df = pd.read_csv(csv_path)
        
        # Basic validation
        if df.empty:
            raise ValueError("Loaded sales data is empty")
        
        if "sales_amount" not in df.columns:
            raise ValueError("Required column 'sales_amount' not found in data")
        
        # Store validated data in XCom for downstream task
        return df.to_dict("records")

    load_sales_csv = PythonOperator(
        task_id="load_sales_csv",
        python_callable=load_sales_csv_function,
    )

    def generate_dashboard_function(**context):
        """Generate an executive dashboard from the validated sales data."""
        import pandas as pd
        import json
        
        # Retrieve validated sales data from XCom
        ti = context["ti"]
        sales_data = ti.xcom_pull(task_ids="load_sales_csv")
        
        if not sales_data:
            raise ValueError("No sales data available for dashboard generation")
        
        # Convert back to DataFrame for processing
        df = pd.DataFrame(sales_data)
        
        # Generate dashboard metrics
        dashboard_metrics = {
            "total_sales": float(df["sales_amount"].sum()),
            "average_daily_sales": float(df["sales_amount"].mean()),
            "sales_by_region": df.groupby("region")["sales_amount"].sum().to_dict(),
            "sales_by_category": df.groupby("product_category")["sales_amount"].sum().to_dict(),
            "date_range": {
                "start": df["date"].min(),
                "end": df["date"].max(),
            },
            "record_count": len(df),
        }
        
        # Save dashboard artifact (in real implementation, this might save to a file, database, or dashboard service)
        dashboard_path = "/tmp/executive_dashboard.json"
        with open(dashboard_path, "w") as f:
            json.dump(dashboard_metrics, f, indent=2, default=str)
        
        print(f"Executive dashboard generated with {dashboard_metrics['record_count']} records")
        print(f"Total sales: ${dashboard_metrics['total_sales']:,.2f}")
        
        return dashboard_metrics

    generate_dashboard = PythonOperator(
        task_id="generate_dashboard",
        python_callable=generate_dashboard_function,
    )

    # Define task dependencies
    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard