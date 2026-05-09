from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator

default_args = {
    'owner': 'data_engineering',
    'start_date': datetime(2024, 1, 1),
    'catchup': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='data_quality_gate',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['data_quality', 'batch'],
) as dag:

    def ingest_csv_func(**kwargs):
        print("Ingesting CSV from /data/raw/customers_20240101.csv")
        return {'ingest_data': 'loaded_records'}

    def quality_check_func(**kwargs):
        print("Running quality check...")
        # Mock quality score logic based on ingested data
        quality_score = 0.95  # Simulated score
        if quality_score >= 0.9:
            return 'production_load'
        return 'quarantine_and_alert'

    def production_load_func(**kwargs):
        print("Loading high-quality records to production...")
        return {'production_load_status': 'success'}

    def quarantine_and_alert_func(**kwargs):
        print("Moving low-quality records to quarantine...")
        return {'quarantine_status': 'quarantined'}

    def send_alert_email_func(**kwargs):
        print("Sending alert email to data-stewards@company.com")
        return {'quality_alert_confirmation': 'sent'}

    def cleanup_func(**kwargs):
        print("Cleaning up temporary resources...")
        return {'cleanup_status': 'completed'}

    ingest_csv = PythonOperator(
        task_id='ingest_csv',
        python_callable=ingest_csv_func,
    )

    quality_check = BranchPythonOperator(
        task_id='quality_check',
        python_callable=quality_check_func,
    )

    production_load = PythonOperator(
        task_id='production_load',
        python_callable=production_load_func,
    )

    quarantine_and_alert = PythonOperator(
        task_id='quarantine_and_alert',
        python_callable=quarantine_and_alert_func,
    )

    send_alert_email = PythonOperator(
        task_id='send_alert_email',
        python_callable=send_alert_email_func,
    )

    cleanup = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup_func,
        trigger_rule='none_failed_min_one_success',
    )

    ingest_csv >> quality_check
    quality_check >> [production_load, quarantine_and_alert]
    quarantine_and_alert >> send_alert_email
    production_load >> cleanup
    send_alert_email >> cleanup