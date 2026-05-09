from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor


def load_sales_csv_callable():
    # Simulate loading and validating sales CSV
    # In real use, this would read from a known path (e.g., /data/aggregated_sales.csv)
    # and return or store validated_sales_data (e.g., in XCom or a database)
    pass


def generate_dashboard_callable():
    # Simulate dashboard generation from validated sales data
    # In real use, this might render a report and save it to a file or BI tool
    pass


default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    dag_id="executive_sales_dashboard",
    schedule_interval="@daily",
    catchup=False,
    default_args=default_args,
    description="Wait for upstream sales aggregation and generate executive dashboard",
) as dag:

    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id="wait_for_sales_aggregation",
        external_dag_id="daily_sales_aggregation",
        external_task_id=None,  # Wait for entire DAG to complete
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        timeout=3600,
        poke_interval=60,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    load_sales_csv = PythonOperator(
        task_id="load_sales_csv",
        python_callable=load_sales_csv_callable,
    )

    generate_dashboard = PythonOperator(
        task_id="generate_dashboard",
        python_callable=generate_dashboard_callable,
    )

    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard