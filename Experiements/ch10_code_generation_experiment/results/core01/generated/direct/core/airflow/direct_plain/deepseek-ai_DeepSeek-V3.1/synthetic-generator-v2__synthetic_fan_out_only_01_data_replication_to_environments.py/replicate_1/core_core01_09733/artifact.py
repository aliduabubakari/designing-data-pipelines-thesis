from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def get_snapshot_filename():
    return f"/tmp/prod_snapshot_{datetime.now().strftime('%Y%m%d')}.csv"

with DAG(
    'database_replication_fanout',
    default_args=default_args,
    description='Dump production database snapshot and replicate to dev, staging, and QA environments',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_replication'],
) as dag:

    def generate_snapshot_filename(**context):
        snapshot_filename = get_snapshot_filename()
        context['ti'].xcom_push(key='snapshot_filename', value=snapshot_filename)
        return snapshot_filename

    generate_filename = PythonOperator(
        task_id='generate_filename',
        python_callable=generate_snapshot_filename,
        provide_context=True,
    )

    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command='echo "Dumping production database to {{ ti.xcom_pull(task_ids=\'generate_filename\', key=\'snapshot_filename\') }}"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command='echo "Copying {{ ti.xcom_pull(task_ids=\'generate_filename\', key=\'snapshot_filename\') }} to development database"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command='echo "Copying {{ ti.xcom_pull(task_ids=\'generate_filename\', key=\'snapshot_filename\') }} to staging database"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command='echo "Copying {{ ti.xcom_pull(task_ids=\'generate_filename\', key=\'snapshot_filename\') }} to QA database"',
        retries=2,
        retry_delay=timedelta(minutes=5),
    )

    generate_filename >> dump_prod_csv
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]