import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.dates import days_ago

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
}

with DAG(
    dag_id='airflow-log-cleanup',
    default_args=default_args,
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    start_date=days_ago(1),
    catchup=False,
    tags=['infrastructure_maintenance'],
) as dag:

    start = PythonOperator(
        task_id='start',
        python_callable=lambda: print("Initializing log cleanup workflow"),
    )

    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command="""
            lock_file="{{ params.lock_file }}"
            directory="{{ params.directory }}"
            max_log_age_days="{{ params.max_log_age_days }}"
            sleep_time="{{ params.sleep_time }}"
            if [ -f "$lock_file" ]; then
                echo "Cleanup process lock file exists. Exiting."
                exit 0
            fi
            touch "$lock_file"
            find "$directory" -type f -name "*.log" -mtime +"$max_log_age_days" -delete
            sleep "$sleep_time"
            rm -f "$lock_file"
        """,
        params={
            'lock_file': 'LOG_CLEANUP_PROCESS_LOCK_FILE',
            'directory': '{{ var.value.get("BASE_LOG_FOLDER", "/opt/airflow/logs") }}',
            'max_log_age_days': '{{ var.value.get("maxLogAgeInDays", 30) }}',
            'sleep_time': 3,
        },
        retries=1,
        retry_delay=pendulum.duration(minutes=1),
    )

    start >> log_cleanup_worker_num_1_dir_0