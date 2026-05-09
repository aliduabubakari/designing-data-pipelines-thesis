from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Default arguments for the DAG
# Retries and retry_delay are set as per the pipeline description
default_args = {
    'owner': 'data_replication',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='database_replication_fanout',
    default_args=default_args,
    description='Dump a production database snapshot and replicate it independently to development, staging, and QA environments.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['data_replication', 'fan_out'],
) as dag:

    # The snapshot filename uses the date pattern observed in the description
    # We use Airflow macros to ensure the filename matches the execution date
    snapshot_file = "/tmp/prod_snapshot_{{ ds_nodash }}.csv"

    # 1. dump_prod_csv — dump_prod_csv
    # Mechanism: shell_command
    # Objective: Dump the production database into a CSV snapshot.
    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command=f"echo 'Dumping production database to {snapshot_file}' && touch {snapshot_file}",
        # In a real scenario, this would be a command like:
        # bash_command=f"pg_dump -t my_table production_db | sed 's/$/,{{ ds_nodash }}/' > {snapshot_file}"
    )

    # 2. copy_dev — copy_dev
    # Mechanism: shell_command
    # Objective: Copy the snapshot into the development database.
    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command=f"echo 'Copying {snapshot_file} to Dev_DB' && sleep 5",
        env={'TARGET_ENV': 'dev'}
    )

    # 3. copy_staging — copy_staging
    # Mechanism: shell_command
    # Objective: Copy the snapshot into the staging database.
    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command=f"echo 'Copying {snapshot_file} to Staging_DB' && sleep 5",
        env={'TARGET_ENV': 'staging'}
    )

    # 4. copy_qa — copy_qa
    # Mechanism: shell_command
    # Objective: Copy the snapshot into the QA database.
    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command=f"echo 'Copying {snapshot_file} to QA_DB' && sleep 5",
        env={'TARGET_ENV': 'qa'}
    )

    # Define Dependencies (Fan-out pattern)
    # dump_prod_csv -> copy_dev
    # dump_prod_csv -> copy_staging
    # dump_prod_csv -> copy_qa
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]