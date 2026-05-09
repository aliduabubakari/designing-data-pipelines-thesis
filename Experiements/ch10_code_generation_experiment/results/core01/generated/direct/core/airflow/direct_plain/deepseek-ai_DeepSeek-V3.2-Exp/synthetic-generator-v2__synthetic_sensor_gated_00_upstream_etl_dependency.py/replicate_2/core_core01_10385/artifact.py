import datetime
import logging
from typing import Any, Dict

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime.datetime(2024, 1, 1),
    "retries": 2,
    "retry_delay": datetime.timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_retry": False,
}

def load_sales_csv(**context) -> Dict[str, Any]:
    """
    Load aggregated sales CSV data produced by the upstream workflow.
    
    In a real implementation, this would read the CSV file, validate data,
    and return a structured dataset.
    """
    logger.info("Loading aggregated sales CSV data")
    
    dag_run = context["dag_run"]
    execution_date = dag_run.execution_date
    
    csv_path = f"/path/to/aggregated_sales_{execution_date.strftime('%Y-%m-%d')}.csv"
    logger.info(f"Reading from {csv_path}")
    
    validated_data = {
        "timestamp": execution_date.isoformat(),
        "data_path": csv_path,
        "row_count": 100,
        "validation_status": "success"
    }
    
    logger.info(f"Successfully loaded and validated sales data: {validated_data}")
    return validated_data

def generate_dashboard(**context) -> Dict[str, Any]:
    """
    Generate an executive dashboard from the validated sales data.
    
    In a real implementation, this would create visualizations,
    generate reports, and potentially publish to a dashboard system.
    """
    logger.info("Generating executive dashboard")
    
    ti = context["ti"]
    sales_data = ti.xcom_pull(task_ids="load_sales_csv")
    
    dashboard_data = {
        "dashboard_id": f"executive_sales_{context['ds']}",
        "generated_at": datetime.datetime.now().isoformat(),
        "data_source": sales_data,
        "metrics": {
            "total_sales": 150000.0,
            "average_order_value": 250.0,
            "top_product": "Product X"
        }
    }
    
    logger.info(f"Dashboard generated: {dashboard_data}")
    return dashboard_data

with DAG(
    dag_id="synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency",
    default_args=default_args,
    description="Wait for upstream daily sales aggregation workflow, then load its output and generate an executive dashboard.",
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["sales", "dashboard", "sensor_gated"],
) as dag:
    
    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id="wait_for_sales_aggregation",
        external_dag_id="daily_sales_aggregation",
        external_task_id=None,
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        execution_delta=datetime.timedelta(hours=0),
        timeout=3600,
        poke_interval=60,
        mode="poke",
    )
    
    load_sales_csv = PythonOperator(
        task_id="load_sales_csv",
        python_callable=load_sales_csv,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    generate_dashboard = PythonOperator(
        task_id="generate_dashboard",
        python_callable=generate_dashboard,
        retries=2,
        retry_delay=datetime.timedelta(minutes=5),
    )
    
    wait_for_sales_aggregation >> load_sales_csv >> generate_dashboard