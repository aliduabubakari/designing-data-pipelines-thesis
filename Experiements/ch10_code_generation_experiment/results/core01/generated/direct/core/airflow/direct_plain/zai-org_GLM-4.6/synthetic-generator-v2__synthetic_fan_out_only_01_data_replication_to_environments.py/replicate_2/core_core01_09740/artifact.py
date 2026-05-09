from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments',
    dag_display_name='database_replication_fanout',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    tags=['data_replication'],
    description='Dump a production database snapshot and replicate it independently to development, staging, and QA environments',
) as dag:
    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command='echo "Dumping production database to /tmp/prod_snapshot_$(date +%Y%m%d).csv" && '
                    'mkdir -p /tmp && '
                    'echo "id,name,value" > /tmp/prod_snapshot_$(date +%Y%m%d).csv && '
                    'echo "1,prod_data,100" >> /tmp/prod_snapshot_$(date +%Y%m%d).csv',
    )

    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command='echo "Copying /tmp/prod_snapshot_$(date +%Y%m%d).csv to Dev_DB" && '
                    'cat /tmp/prod_snapshot_$(date +%Y%m%d).csv',
    )

    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command='echo "Copying /tmp/prod_snapshot_$(date +%Y%m%d).csv to Staging_DB" && '
                    'cat /tmp/prod_snapshot_$(date +%Y%m%d).csv',
    )

    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command='echo "Copying /tmp/prod_snapshot_$(date +%Y%m%d).csv to QA_DB" && '
                    'cat /tmp/prod_snapshot_$(date +%Y%m%d).csv',
    )

    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]