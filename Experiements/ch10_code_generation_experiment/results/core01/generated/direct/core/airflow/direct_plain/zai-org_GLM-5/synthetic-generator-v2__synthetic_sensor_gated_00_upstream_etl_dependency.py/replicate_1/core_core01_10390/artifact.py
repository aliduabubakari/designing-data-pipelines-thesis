"""
Executive Sales Dashboard Pipeline

Waits for upstream daily sales aggregation workflow, then loads its output
and generates an executive dashboard.

Pipeline ID: synthetic-generator-v2__synthetic_sensor_gated_00_upstream_etl_dependency.py
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='executive_sales_dashboard',
    description='Wait for upstream daily sales aggregation workflow, then load its output and generate an executive dashboard.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=['sales', 'dashboard', 'sensor_gated'],
) as dag:

    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',
        external_task_id=None,
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        timeout=3600,
        poke_interval=60,
    )

    def load_sales_csv(**context):
        """Load aggregated sales CSV data produced by the upstream workflow."""
        import logging
        logger = logging.getLogger(__name__)
        logger.info("Loading aggregated sales CSV data from upstream workflow")
        
        validated_sales_data = {
            'status': 'loaded',
            'records': 0,
            'source': 'aggregated_sales_csv',
            'execution_date': context['execution_date'].isoformat(),
        }
        
        context['ti'].xcom_push(key='validated_sales_data', value=validated_sales_data)
        logger.info(f"Validated sales data loaded: {validated_sales_data}")
        return validated_sales_data

    load_sales_csv_task = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv,
    )

    def generate_dashboard(**context):
        """Generate an executive dashboard from the validated sales data."""
        import logging
        logger = logging.getLogger(__name__)
        
        validated_sales_data = context['ti'].xcom_pull(
            task_ids='load_sales_csv',
            key='validated_sales_data'
        )
        
        logger.info(f"Generating executive dashboard from validated data")
        
        executive_dashboard = {
            'status': 'generated',
            'source_data': validated_sales_data,
            'generated_at': datetime.now().isoformat(),
        }
        
        context['ti'].xcom_push(key='executive_dashboard', value=executive_dashboard)
        logger.info(f"Executive dashboard generated: {executive_dashboard}")
        return executive_dashboard

    generate_dashboard_task = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard,
    )

    wait_for_sales_aggregation >> load_sales_csv_task >> generate_dashboard_task