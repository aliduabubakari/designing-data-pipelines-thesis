from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

with DAG(
    'database_replication_fanout',
    default_args=default_args,
    description='Dump production database snapshot and replicate to dev, staging, and QA environments',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_replication'],
) as dag:

    start = DummyOperator(task_id='start')

    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command='echo "Dumping production database to CSV" && '
                     'current_date=$(date +%Y%m%d) && '
                     'touch /tmp/prod_snapshot_${current_date}.csv',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command='echo "Copying snapshot to development database" && '
                     'current_date=$(date +%Y%m%d) && '
                     'test -f /tmp/prod_snapshot_${current_date}.csv',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command='echo "Copying snapshot to staging database" && '
                     'current_date=$(date +%Y%m%d) && '
                     'test -f /tmp/prod_snapshot_${current_date}.csv',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command='echo "Copying snapshot to QA database" && '
                     'current_date=$(date +%Y%m%d) && '
                     'test -f /tmp/prod_snapshot_${current_date}.csv',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    end = DummyOperator(task_id='end')

    start >> dump_prod_csv
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]
    [copy_dev, copy_staging, copy_qa] >> end