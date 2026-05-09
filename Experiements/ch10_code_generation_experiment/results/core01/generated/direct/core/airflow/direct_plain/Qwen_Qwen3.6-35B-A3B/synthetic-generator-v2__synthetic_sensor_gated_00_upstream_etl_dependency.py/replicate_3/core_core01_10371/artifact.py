from datetime import datetime, timedelta
from airflow import DAG
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="executive_sales_dashboard",
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["sales", "dashboard"],
) as dag:

    def load_sales_csv(**context):
        """Load aggregated sales CSV data and return validated dataset."""
        print("Loading aggregated_sales_csv...")
        # Simulate data loading and validation
        validated_sales_data = {"source": "aggregated_sales_csv", "status": "validated", "records": 0}
        context["ti"].xcom_push(key="validated_sales_data", value=validated_sales_data)
        return validated_sales_data

    def generate_dashboard(**context):
        """Generate executive dashboard from validated sales data."""
        ti = context["ti"]
        validated_sales_data = ti.xcom_pull(task_ids="load_sales_csv", key="validated_sales_data")
        print("Generating executive_dashboard...")
        # Simulate dashboard generation
        executive_dashboard = {"artifact": "executive_dashboard", "data": validated_sales_data}
        ti.xcom_push(key="executive_dashboard", value=executive_dashboard)
        return executive_dashboard

    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id="wait_for_sales_aggregation",
        external_dag_id="daily_sales_aggregation",
        external_task_id=None,
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        timeout=3600,
        poke_interval=60,
    )

    load_sales_csv_task = PythonOperator(
        task_id="load_sales_csv",
        python_callable=load_sales_csv,
    )

    generate_dashboard_task = PythonOperator(
        task_id="generate_dashboard",
        python_callable=generate_dashboard,
    )

    wait_for_sales_aggregation >> load_sales_csv_task >> generate_dashboard_task