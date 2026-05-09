import pendulum
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.filesystem import FileSensor
from datetime import timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='airflow-log-cleanup',
    description='Periodically clean out task logs to prevent them from growing too large',
    schedule_interval='@daily',
    start_date=pendulum.datetime(2023, 1, 1, tz="UTC"),
    catchup=False,
    default_args=default_args,
    tags=['infrastructure_maintenance'],
) as dag:

    start = DummyOperator(
        task_id='start',
    )

    log_cleanup_worker_num_1_dir_0 = BashOperator(
        task_id='log_cleanup_worker_num_1_dir_0',
        bash_command="""
            lock_file="{{ dag_run.conf.get('LOG_CLEANUP_PROCESS_LOCK_FILE', '/tmp/airflow_log_cleanup.lock') }}"
            if [ -f "$lock_file" ]; then
                echo "Cleanup process lock file exists. Exiting."
                exit 0
            fi
            touch "$lock_file"
            max_age_days="{{ dag_run.conf.get('maxLogAgeInDays', 30) }}"
            directory="{{ dag_run.conf.get('directory', '{{ ti.dag_run.conf.get('BASE_LOG_FOLDER', '/opt/airflow/logs') }}') }}"
            sleep_time="{{ dag_run.conf.get('sleep_time', 3) }}"
            find "$directory" -type f -name "*.log" -mtime +"$max_age_days" -delete
            sleep "$sleep_time"
            rm -f "$lock_file"
        """,
        retries=1,
        retry_delay=timedelta(minutes=1),
    )

    start >> log_cleanup_worker_num_1_dir_0