from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

# Default arguments for all tasks
default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'start_date': days_ago(1, hour=0, minute=0, second=0),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='database_replication_fanout',
    default_args=default_args,
    description='Dump production database and replicate to dev, staging, and QA environments',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_replication', 'fanout'],
    doc_md="""
    ## Data Replication Pipeline
    Fan-out pattern: dump production DB → copy to dev, staging, QA in parallel.
    """
) as dag:

    # Task 1: Dump production database to CSV snapshot
    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command="""
        # Generate snapshot filename with execution date (YYYYMMDD)
        SNAPSHOT_FILE="/tmp/prod_snapshot_{{ ds_nodash }}.csv"
        
        # TODO: Replace with actual production database dump command
        # Example for PostgreSQL: pg_dump -Fc -f $SNAPSHOT_FILE production_db
        # Example for MySQL: mysqldump -u user -p password production_db > $SNAPSHOT_FILE
        echo "Dumping production database to $SNAPSHOT_FILE"
        touch $SNAPSHOT_FILE  # Placeholder - replace with real dump command
        
        # Verify file was created
        if [ ! -f "$SNAPSHOT_FILE" ]; then
            echo "ERROR: Snapshot file not created: $SNAPSHOT_FILE"
            exit 1
        fi
        echo "Snapshot created successfully: $SNAPSHOT_FILE"
        """,
    )

    # Task 2: Copy snapshot to development database
    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command="""
        SNAPSHOT_FILE="/tmp/prod_snapshot_{{ ds_nodash }}.csv"
        TARGET_DB="Dev_DB"
        
        # TODO: Replace with actual copy command for target database
        # Example: psql $TARGET_DB -c "COPY table FROM '$SNAPSHOT_FILE' CSV"
        # Example: mysql -u user -p password $TARGET_DB < $SNAPSHOT_FILE
        echo "Copying $SNAPSHOT_FILE to development database: $TARGET_DB"
        
        # Verify snapshot exists
        if [ ! -f "$SNAPSHOT_FILE" ]; then
            echo "ERROR: Snapshot file missing: $SNAPSHOT_FILE"
            exit 1
        fi
        
        # Placeholder - replace with real import command
        echo "Import to $TARGET_DB completed (placeholder)"
        """,
    )

    # Task 3: Copy snapshot to staging database
    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command="""
        SNAPSHOT_FILE="/tmp/prod_snapshot_{{ ds_nodash }}.csv"
        TARGET_DB="Staging_DB"
        
        # TODO: Replace with actual copy command for staging database
        echo "Copying $SNAPSHOT_FILE to staging database: $TARGET_DB"
        
        if [ ! -f "$SNAPSHOT_FILE" ]; then
            echo "ERROR: Snapshot file missing: $SNAPSHOT_FILE"
            exit 1
        fi
        
        echo "Import to $TARGET_DB completed (placeholder)"
        """,
    )

    # Task 4: Copy snapshot to QA database
    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command="""
        SNAPSHOT_FILE="/tmp/prod_snapshot_{{ ds_nodash }}.csv"
        TARGET_DB="QA_DB"
        
        # TODO: Replace with actual copy command for QA database
        echo "Copying $SNAPSHOT_FILE to QA database: $TARGET_DB"
        
        if [ ! -f "$SNAPSHOT_FILE" ]; then
            echo "ERROR: Snapshot file missing: $SNAPSHOT_FILE"
            exit 1
        fi
        
        echo "Import to $TARGET_DB completed (placeholder)"
        """,
    )

    # Define dependencies: dump first, then all copies in parallel
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]