"""
Data Replication to Environments Pipeline

DAG that dumps a production database snapshot and replicates it
independently to development, staging, and QA environments.
Fan-out pattern with no merge step.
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
    description='Dump a production database snapshot and replicate it independently to development, staging, and QA environments.',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
) as dag:

    # Task 1: Dump production database to CSV snapshot
    # Output: /tmp/prod_snapshot_YYYYMMDD.csv
    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command=(
            'SNAPSHOT_FILE="/tmp/prod_snapshot_$(date +%Y%m%d).csv" && '
            'echo "Dumping production database to $SNAPSHOT_FILE" && '
            '# Actual dump command would use database-specific tool, e.g.: '
            '# mysqldump -h $PROD_DB_HOST -u $PROD_DB_USER -p$PROD_DB_PASS $PROD_DB_NAME > $SNAPSHOT_FILE '
            '# or pg_dump for PostgreSQL'
            'echo "Snapshot created: $SNAPSHOT_FILE"'
        ),
    )

    # Task 2: Copy snapshot to development database (Dev_DB)
    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command=(
            'SNAPSHOT_FILE="/tmp/prod_snapshot_$(date +%Y%m%d).csv" && '
            'echo "Loading $SNAPSHOT_FILE into development database (Dev_DB)" && '
            '# Actual load command would use database-specific tool, e.g.: '
            '# mysql -h $DEV_DB_HOST -u $DEV_DB_USER -p$DEV_DB_PASS $DEV_DB_NAME < $SNAPSHOT_FILE '
            '# or psql for PostgreSQL'
            'echo "Development database (Dev_DB) updated successfully"'
        ),
    )

    # Task 3: Copy snapshot to staging database (Staging_DB)
    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command=(
            'SNAPSHOT_FILE="/tmp/prod_snapshot_$(date +%Y%m%d).csv" && '
            'echo "Loading $SNAPSHOT_FILE into staging database (Staging_DB)" && '
            '# Actual load command would use database-specific tool'
            'echo "Staging database (Staging_DB) updated successfully"'
        ),
    )

    # Task 4: Copy snapshot to QA database (QA_DB)
    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command=(
            'SNAPSHOT_FILE="/tmp/prod_snapshot_$(date +%Y%m%d).csv" && '
            'echo "Loading $SNAPSHOT_FILE into QA database (QA_DB)" && '
            '# Actual load command would use database-specific tool'
            'echo "QA database (QA_DB) updated successfully"'
        ),
    )

    # Fan-out dependencies: dump first, then parallel copies to all environments
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]