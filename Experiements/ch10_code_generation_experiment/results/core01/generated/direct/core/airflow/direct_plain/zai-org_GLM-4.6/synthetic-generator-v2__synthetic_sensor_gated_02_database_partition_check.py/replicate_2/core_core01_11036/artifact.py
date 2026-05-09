from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql_sensor import SqlSensor
from airflow.models.connection import Connection
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

def extract_incremental_orders(**context):
    """Extract new orders from the ready partition."""
    hook = PostgresHook(postgres_conn_id='database_conn')
    
    # Get the execution date to determine the partition
    execution_date = context['ds']
    
    sql = f"""
    SELECT * FROM orders 
    WHERE DATE(order_date) = '{execution_date}'
    """
    
    records = hook.get_records(sql)
    logging.info(f"Extracted {len(records)} orders from partition for date {execution_date}")
    
    # Store extracted data in XCom for downstream tasks
    return records

def transform_orders(**context):
    """Transform the extracted orders dataset."""
    # Pull extracted data from XCom
    extracted_orders = context['task_instance'].xcom_pull(task_ids='extract_incremental')
    
    if not extracted_orders:
        logging.warning("No orders to transform")
        return []
    
    # Example transformation - add processing timestamp
    transformed = []
    for order in extracted_orders:
        # Convert tuple/list to dict for easier manipulation
        if isinstance(order, (list, tuple)):
            order_dict = {
                'order_id': order[0],
                'customer_id': order[1],
                'order_date': order[2],
                'amount': order[3],
                'status': order[4]
            }
        else:
            order_dict = order
        
        # Add transformation logic
        order_dict['processed_at'] = datetime.now().isoformat()
        order_dict['amount_category'] = 'high' if order_dict.get('amount', 0) > 1000 else 'low'
        
        transformed.append(order_dict)
    
    logging.info(f"Transformed {len(transformed)} orders")
    return transformed

def load_transformed_orders(**context):
    """Load transformed orders into the target fact table."""
    # Pull transformed data from XCom
    transformed_orders = context['task_instance'].xcom_pull(task_ids='transform')
    
    if not transformed_orders:
        logging.warning("No transformed orders to load")
        return
    
    hook = PostgresHook(postgres_conn_id='database_conn')
    
    # Create target table if it doesn't exist
    create_table_sql = """
    CREATE TABLE IF NOT EXISTS fact_orders (
        order_id INTEGER PRIMARY KEY,
        customer_id INTEGER,
        order_date DATE,
        amount DECIMAL(10,2),
        status VARCHAR(50),
        processed_at TIMESTAMP,
        amount_category VARCHAR(10)
    );
    """
    hook.run(create_table_sql)
    
    # Insert transformed data
    for order in transformed_orders:
        insert_sql = """
        INSERT INTO fact_orders (order_id, customer_id, order_date, amount, status, processed_at, amount_category)
        VALUES (%(order_id)s, %(customer_id)s, %(order_date)s, %(amount)s, %(status)s, %(processed_at)s, %(amount_category)s)
        ON CONFLICT (order_id) DO NOTHING;
        """
        hook.run(insert_sql, parameters=order)
    
    logging.info(f"Loaded {len(transformed_orders)} orders into fact_orders table")

with DAG(
    dag_id='synthetic_generator_v2__synthetic_sensor_gated_02_database_partition_check',
    dag_display_name='database_partition_check_etl',
    description='Wait for a daily orders-table partition, then extract, transform, and load incremental orders data',
    schedule_interval='@daily',
    catchup=False,
    default_args=default_args,
    tags=['orders_etl', 'sensor_gated'],
) as dag:
    
    wait_partition = SqlSensor(
        task_id='wait_partition',
        conn_id='database_conn',
        sql="""
        SELECT EXISTS (
            SELECT 1 FROM information_schema.partitions 
            WHERE table_name = 'orders' 
            AND partition_name IS NOT NULL
            AND DATE('{{ ds }}') BETWEEN COALESCE(
                CASE 
                    WHEN partition_name LIKE 'p_%' THEN DATE(SUBSTRING(partition_name FROM 2))
                    ELSE NULL
                END, 
                '1900-01-01'
            ) AND DATE('{{ ds }}')
        );
        """,
        poke_interval=300,
        timeout=3600,
        mode='poke',
        soft_fail=False,
    )
    
    extract_incremental = PythonOperator(
        task_id='extract_incremental',
        python_callable=extract_incremental_orders,
    )
    
    transform = PythonOperator(
        task_id='transform',
        python_callable=transform_orders,
    )
    
    load = PythonOperator(
        task_id='load',
        python_callable=load_transformed_orders,
    )
    
    # Define task dependencies
    wait_partition >> extract_incremental >> transform >> load