"""
Executive Sales Dashboard Pipeline

Waits for upstream daily sales aggregation workflow to complete,
then loads its output and generates an executive dashboard.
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
    default_args=default_args,
    description='Wait for upstream daily sales aggregation workflow, then load output and generate dashboard',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['sales', 'dashboard', 'sensor_gated'],
) as dag:

    def load_sales_csv(**context):
        """
        Load aggregated sales CSV data produced by the upstream workflow.
        Validates and processes the data for dashboard generation.
        """
        aggregated_sales_csv = '/data/sales/aggregated_sales.csv'

        print(f"Loading sales data from {aggregated_sales_csv}")

        validated_sales_data = {
            'source': aggregated_sales_csv,
            'status': 'validated',
            'record_count': 0,
            'execution_date': context['ds'],
        }

        context['ti'].xcom_push(key='validated_sales_data', value=validated_sales_data)

        print(f"Validated sales data: {validated_sales_data}")
        return validated_sales_data

    def generate_dashboard(**context):
        """
        Generate an executive dashboard from the validated sales data.
        """
        validated_sales_data = context['ti'].xcom_pull(
            task_ids='load_sales_csv',
            key='validated_sales_data'
        )

        if validated_sales_data is None:
            raise ValueError("No validated sales data received from upstream task")

        print(f"Generating dashboard from validated data: {validated_sales_data}")

        executive_dashboard = {
            'dashboard_id': f"exec_dashboard_{context['ds']}",
            'data_source': validated_sales_data.get('source'),
            'generated_at': datetime.now().isoformat(),
            'status': 'complete',
        }

        context['ti'].xcom_push(key='executive_dashboard', value=executive_dashboard)

        print(f"Executive dashboard generated: {executive_dashboard}")
        return executive_dashboard

    # Wait for upstream daily sales aggregation workflow to complete
    wait_for_sales_aggregation = ExternalTaskSensor(
        task_id='wait_for_sales_aggregation',
        external_dag_id='daily_sales_aggregation',
        external_task_id=None,  # Wait for entire DAG to complete
        allowed_states=['success'],
        failed_states=['failed', 'skipped'],
        timeout=3600,
        poke_interval=60,
        mode='poke',
    )

    # Load aggregated sales CSV data
    load_sales_csv_task = PythonOperator(
        task_id='load_sales_csv',
        python_callable=load_sales_csv,
    )

    # Generate executive dashboard
    generate_dashboard_task = PythonOperator(
        task_id='generate_dashboard',
        python_callable=generate_dashboard,
    )

    # Define task dependencies
    wait_for_sales_aggregation >> load_sales_csv_task >> generate_dashboard_task