"""
Data Replication to Environments Pipeline

Pipeline ID: synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments.py
Name: database_replication_fanout
Purpose: Dump a production database snapshot and replicate it independently to development, staging, and QA environments.
Pattern: fan_out_only
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='database_replication_fanout',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    description='Dump a production database snapshot and replicate it independently to development, staging, and QA environments.',
    tags=['data_replication', 'fan_out', 'database'],
) as dag:

    # Task 1: Dump production database to CSV snapshot
    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command="""
        set -e
        echo "Dumping production database to CSV snapshot"
        SNAPSHOT_FILE="/tmp/prod_snapshot_{{ ds_nodash }}.csv"
        echo "Creating snapshot file: $SNAPSHOT_FILE"
        # Replace with actual database dump command, e.g.:
        # pg_dump -h $PROD_DB_HOST -U $PROD_DB_USER -d $PROD_DB_NAME -F c -f "$SNAPSHOT_FILE"
        # mysqldump -h $PROD_DB_HOST -u $PROD_DB_USER $PROD_DB_NAME > "$SNAPSHOT_FILE"
        touch "$SNAPSHOT_FILE"
        echo "Production database snapshot created successfully"
        """,
    )

    # Task 2: Copy snapshot to development database
    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command="""
        set -e
        echo "Copying snapshot to development database (Dev_DB)"
        SNAPSHOT_FILE="/tmp/prod_snapshot_{{ ds_nodash }}.csv"
        if [ ! -f "$SNAPSHOT_FILE" ]; then
            echo "Error: Snapshot file not found: $SNAPSHOT_FILE"
            exit 1
        fi
        echo "Loading $SNAPSHOT_FILE into Dev_DB (target environment=dev)"
        # Replace with actual copy command for development database, e.g.:
        # psql -h $DEV_DB_HOST -U $DEV_DB_USER -d $DEV_DB_NAME -f "$SNAPSHOT_FILE"
        # mysql -h $DEV_DB_HOST -u $DEV_DB_USER $DEV_DB_NAME < "$SNAPSHOT_FILE"
        echo "Copy to development database complete"
        """,
    )

    # Task 3: Copy snapshot to staging database
    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command="""
        set -e
        echo "Copying snapshot to staging database (Staging_DB)"
        SNAPSHOT_FILE="/tmp/prod_snapshot_{{ ds_nodash }}.csv"
        if [ ! -f "$SNAPSHOT_FILE" ]; then
            echo "Error: Snapshot file not found: $SNAPSHOT_FILE"
            exit 1
        fi
        echo "Loading $SNAPSHOT_FILE into Staging_DB (target environment=staging)"
        # Replace with actual copy command for staging database, e.g.:
        # psql -h $STAGING_DB_HOST -U $STAGING_DB_USER -d $STAGING_DB_NAME -f "$SNAPSHOT_FILE"
        # mysql -h $STAGING_DB_HOST -u $STAGING_DB_USER $STAGING_DB_NAME < "$SNAPSHOT_FILE"
        echo "Copy to staging database complete"
        """,
    )

    # Task 4: Copy snapshot to QA database
    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command="""
        set -e
        echo "Copying snapshot to QA database (QA_DB)"
        SNAPSHOT_FILE="/tmp/prod_snapshot_{{ ds_nodash }}.csv"
        if [ ! -f "$SNAPSHOT_FILE" ]; then
            echo "Error: Snapshot file not found: $SNAPSHOT_FILE"
            exit 1
        fi
        echo "Loading $SNAPSHOT_FILE into QA_DB (target environment=qa)"
        # Replace with actual copy command for QA database, e.g.:
        # psql -h $QA_DB_HOST -U $QA_DB_USER -d $QA_DB_NAME -f "$SNAPSHOT_FILE"
        # mysql -h $QA_DB_HOST -u $QA_DB_USER $QA_DB_NAME < "$SNAPSHOT_FILE"
        echo "Copy to QA database complete"
        """,
    )

    # Define dependencies - fan-out pattern: dump_prod_csv fans out to all three copy tasks
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]