import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.email import EmailOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': pendulum.datetime(2024, 1, 1, tz="UTC"),
    'retries': 1,
    'retry_delay': pendulum.duration(minutes=5),
}

def ingest_csv():
    import pandas as pd
    file_path = '/data/raw/customers_20240101.csv'
    df = pd.read_csv(file_path)
    return df.to_dict('records')

def quality_check(ti):
    import random
    data = ti.xcom_pull(task_ids='ingest_csv')
    quality_score = random.uniform(0, 1)
    threshold = 0.8
    if quality_score >= threshold:
        return 'production_load'
    else:
        return 'quarantine_and_alert'

def production_load(ti):
    data = ti.xcom_pull(task_ids='ingest_csv')
    print(f"Loading {len(data)} records to production.")
    return 'production_load_completed'

def quarantine_and_alert(ti):
    data = ti.xcom_pull(task_ids='ingest_csv')
    print(f"Quarantining {len(data)} records.")
    return 'quarantine_completed'

def cleanup(ti):
    prod_status = ti.xcom_pull(task_ids='production_load')
    alert_status = ti.xcom_pull(task_ids='send_alert_email')
    print("Cleaning up temporary resources.")
    return 'cleanup_completed'

with DAG(
    dag_id='synthetic-generator-v2__synthetic_branch_merge_00_data_quality_gate',
    default_args=default_args,
    description='Data Quality Gate Pipeline',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_quality', 'branch_merge'],
) as dag:

    ingest_csv_task = PythonOperator(
        task_id='ingest_csv',
        python_callable=ingest_csv,
    )

    quality_check_task = BranchPythonOperator(
        task_id='quality_check',
        python_callable=quality_check,
    )

    production_load_task = PythonOperator(
        task_id='production_load',
        python_callable=production_load,
    )

    quarantine_and_alert_task = PythonOperator(
        task_id='quarantine_and_alert',
        python_callable=quarantine_and_alert,
    )

    send_alert_email_task = EmailOperator(
        task_id='send_alert_email',
        to='data-stewards@company.com',
        subject='Data Quality Alert - Customer Data',
        html_content='Customer data batch has been quarantined due to low quality score.',
    )

    cleanup_task = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup,
    )

    ingest_csv_task >> quality_check_task
    quality_check_task >> production_load_task
    quality_check_task >> quarantine_and_alert_task
    quarantine_and_alert_task >> send_alert_email_task
    production_load_task >> cleanup_task
    send_alert_email_task >> cleanup_task