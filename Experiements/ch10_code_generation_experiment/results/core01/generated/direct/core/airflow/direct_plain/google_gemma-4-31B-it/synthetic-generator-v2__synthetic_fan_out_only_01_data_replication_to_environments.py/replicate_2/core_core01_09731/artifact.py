from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Default arguments as per pipeline description
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
with DAG(
    dag_id='synthetic-generator-v2__synthetic_fan_out_only_01_data_replication_to_environments',
    name='database_replication_fanout',
    default_args=default_args,
    description='Dump a production database snapshot and replicate it independently to development, staging, and QA environments',
    schedule_interval='@daily',
    catchup=False,
    tags=['data_replication', 'fan_out'],
) as dag:

    # The snapshot filename uses a date pattern. 
    # In Airflow, we use Jinja templates to ensure the date matches the execution date.
    # {{ ds_nodash }} provides YYYYMMDD format.
    SNAPSHOT_PATH = "/tmp/prod_snapshot_{{ ds_nodash }}.csv"

    # Step 1: Dump production database to CSV
    dump_prod_csv = BashOperator(
        task_id='dump_prod_csv',
        bash_command=f"echo 'Dumping production database to {SNAPSHOT_PATH}' && touch {SNAPSHOT_PATH}",
        # In a real scenario, this would be: "pg_dump -t table_name --csv > /tmp/prod_snapshot_$(date +%Y%m%d).csv"
    )

    # Step 2: Copy snapshot to Development Database
    copy_dev = BashOperator(
        task_id='copy_dev',
        bash_command=f"echo 'Copying {SNAPSHOT_PATH} to Dev_DB' && sleep 1",
        # In a real scenario, this would be: "psql -d Dev_DB -c \"\\copy table FROM '{SNAPSHOT_PATH}' CSV\""
    )

    # Step 3: Copy snapshot to Staging Database
    copy_staging = BashOperator(
        task_id='copy_staging',
        bash_command=f"echo 'Copying {SNAPSHOT_PATH} to Staging_DB' && sleep 1",
        # In a real scenario, this would be: "psql -d Staging_DB -c \"\\copy table FROM '{SNAPSHOT_PATH}' CSV\""
    )

    # Step 4: Copy snapshot to QA Database
    copy_qa = BashOperator(
        task_id='copy_qa',
        bash_command=f"echo 'Copying {SNAPSHOT_PATH} to QA_DB' && sleep 1",
        # In a real scenario, this would be: "psql -d QA_DB -c \"\\copy table FROM '{SNAPSHOT_PATH}' CSV\""
    )

    # Topology: Fan-out pattern
    # dump_prod_csv -> [copy_dev, copy_staging, copy_qa]
    dump_prod_csv >> [copy_dev, copy_staging, copy_qa]