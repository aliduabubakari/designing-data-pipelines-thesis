from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
import os
import tempfile

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': 60,
}

def create_lock_file():
    lock_file_path = os.path.join(tempfile.gettempdir(), 'LOG_CLEANUP_PROCESS_LOCK_FILE')
    with open(lock_file_path, 'w') as f:
        f.write('locked')
    return lock_file_path

def cleanup_logs(directory, max_log_age_in_days, sleep_time, lock_file_path):
    import subprocess
    import time
    import os
    
    if os.path.exists(lock_file_path):
        raise Exception("Cleanup process already running")
    
    try:
        with open(lock_file_path, 'w') as f:
            f.write('locked')
        
        cmd = f"find {directory} -type f -name '*.log' -mtime +{max_log_age_in_days} -delete"
        subprocess.run(cmd, shell=True, check=True)
        time.sleep(sleep_time)
        
    finally:
        if os.path.exists(lock_file_path):
            os.remove(lock_file_path)

with DAG(
    'airflow-log-cleanup',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['infrastructure_maintenance'],
) as dag:

    start = PythonOperator(
        task_id='start',
        python_callable=lambda: print("Starting log cleanup workflow"),
    )

    max_log_age_in_days = 30  # Default configuration value
    base_log_folder = os.getenv('AIRFLOW__LOGGING__BASE_LOG_FOLDER', '/opt/airflow/logs')
    sleep_time = 3

    lock_file_creator = PythonOperator(
        task_id='create_lock_file',
        python_callable=create_lock_file,
    )

    log_cleanup_worker_num_1_dir_0 = PythonOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        python_callable=cleanup_logs,
        op_kwargs={
            'directory': base_log_folder,
            'max_log_age_in_days': max_log_age_in_days,
            'sleep_time': sleep_time,
            'lock_file_path': "{{ task_instance.xcom_pull(task_ids='create_lock_file') }}"
        },
        retries=1,
        retry_delay=60,
    )

    start >> lock_file_creator >> log_cleanup_worker_num_1_dir_0