from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Default arguments for the DAG
default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

# Define the DAG
with DAG(
    'database_replication_fanout',
    default_args=default_args,
    description='Dump production database and replicate to dev, staging, and QA environments',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_replication', 'fanout'],
) as dag:

    # Task 1: Dump production database to CSV snapshot
    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command='''
        # Replace with actual production dump command
        # Example for PostgreSQL: pg_dump -h $PROD_HOST -U $PROD_USER $PROD_DB > /tmp/prod_snapshot_{{ ds_nodash }}.csv
        echo "Dumping production database to /tmp/prod_snapshot_{{ ds_nodash }}.csv"
        # Create dummy file for demonstration
        touch /tmp/prod_snapshot_{{ ds_nodash }}.csv
        ''',
    )

    # Task 2: Copy snapshot to development database
    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command='''
        # Replace with actual copy command to Dev_DB
        # Example: psql -h $DEV_HOST -U $DEV_USER $DEV_DB -c "\\copy table FROM '/tmp/prod_snapshot_{{ ds_nodash }}.csv' CSV"
        echo "Copying snapshot to Development Database (Dev_DB)"
        ''',
    )

    # Task 3: Copy snapshot to staging database
    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command='''
        # Replace with actual copy command to Staging_DB
        echo "Copying snapshot to Staging Database (Staging_DB)"
        ''',
    )

    # Task 4: Copy snapshot to QA database
    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command='''
        # Replace with actual copy command to QA_DB
        echo "Copying snapshot to QA Database (QA_DB)"
        ''',
    )

    # Define dependencies: dump_prod_csv triggers all three copy tasks in parallel
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]