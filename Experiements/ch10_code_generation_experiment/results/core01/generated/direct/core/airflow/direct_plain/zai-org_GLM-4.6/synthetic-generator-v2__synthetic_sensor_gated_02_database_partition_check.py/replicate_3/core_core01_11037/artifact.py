from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.hooks.base import BaseHook
from airflow.models import Variable
import logging

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': False,
    'email_on_retry': False,
}

dag = DAG(
    'database_partition_check_etl',
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='Wait for a daily orders-table partition, then extract, transform, and load incremental orders data.',
    tags=['orders_etl', 'sensor_gated'],
)

def extract_incremental_orders(**context):
    """Extract new orders from the ready partition."""
    import pandas as pd
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    
    # Get database connection
    pg_hook = PostgresHook(postgres_conn_id='database_conn')
    
    # Extract today's partition data
    execution_date = context['ds']
    sql = f"""
    SELECT * FROM orders 
    WHERE DATE(created_at) = '{execution_date}'
    ORDER BY order_id
    """
    
    # Execute query and fetch data
    records = pg_hook.get_records(sql)
    
    # Convert to DataFrame for processing
    df = pd.DataFrame(records, columns=[
        'order_id', 'customer_id', 'product_id', 'quantity', 
        'price', 'created_at', 'updated_at'
    ])
    
    # Store in XCom for downstream tasks
    context['task_instance'].xcom_push(key='extracted_orders', value=df.to_json())
    
    logging.info(f"Extracted {len(df)} orders for date {execution_date}")
    return len(df)

def transform_orders(**context):
    """Transform the extracted orders dataset."""
    import pandas as pd
    import json
    
    # Get extracted data from XCom
    extracted_data_json = context['task_instance'].xcom_pull(
        task_ids='extract_incremental', 
        key='extracted_orders'
    )
    
    # Convert back to DataFrame
    df = pd.read_json(extracted_data_json)
    
    # Apply transformations
    # 1. Calculate total amount
    df['total_amount'] = df['quantity'] * df['price']
    
    # 2. Add processing timestamp
    df['processed_at'] = datetime.now()
    
    # 3. Clean and standardize data
    df['customer_id'] = df['customer_id'].astype(str)
    df['product_id'] = df['product_id'].astype(str)
    
    # Store transformed data in XCom
    context['task_instance'].xcom_push(key='transformed_orders', value=df.to_json())
    
    logging.info(f"Transformed {len(df)} orders")
    return len(df)

def load_transformed_orders(**context):
    """Load transformed orders into the target fact table."""
    import pandas as pd
    import json
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    
    # Get transformed data from XCom
    transformed_data_json = context['task_instance'].xcom_pull(
        task_ids='transform', 
        key='transformed_orders'
    )
    
    # Convert back to DataFrame
    df = pd.read_json(transformed_data_json)
    
    # Get database connection
    pg_hook = PostgresHook(postgres_conn_id='database_conn')
    
    # Load data into fact table
    # Using INSERT ON CONFLICT for idempotency
    for _, row in df.iterrows():
        sql = """
        INSERT INTO fact_orders (
            order_id, customer_id, product_id, quantity, 
            price, total_amount, created_at, updated_at, processed_at
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s, %s, %s
        ) ON CONFLICT (order_id) DO UPDATE SET
            customer_id = EXCLUDED.customer_id,
            product_id = EXCLUDED.product_id,
            quantity = EXCLUDED.quantity,
            price = EXCLUDED.price,
            total_amount = EXCLUDED.total_amount,
            updated_at = EXCLUDED.updated_at,
            processed_at = EXCLUDED.processed_at
        """
        
        pg_hook.run(sql, parameters=(
            row['order_id'], row['customer_id'], row['product_id'],
            row['quantity'], row['price'], row['total_amount'],
            row['created_at'], row['updated_at'], row['processed_at']
        ))
    
    logging.info(f"Loaded {len(df)} orders into fact_orders table")
    return len(df)

# Task 1: Wait for partition to be available
wait_partition = SqlSensor(
    task_id='wait_partition',
    conn_id='database_conn',
    sql="""
    SELECT 1 
    FROM information_schema.tables 
    WHERE table_name = 'orders' 
    AND EXISTS (
        SELECT 1 FROM orders 
        WHERE DATE(created_at) = '{{ ds }}'
        LIMIT 1
    )
    """,
    poke_interval=300,
    timeout=3600,
    mode='poke',
    dag=dag,
)

# Task 2: Extract incremental data
extract_incremental = PythonOperator(
    task_id='extract_incremental',
    python_callable=extract_incremental_orders,
    dag=dag,
)

# Task 3: Transform data
transform = PythonOperator(
    task_id='transform',
    python_callable=transform_orders,
    dag=dag,
)

# Task 4: Load data
load = PythonOperator(
    task_id='load',
    python_callable=load_transformed_orders,
    dag=dag,
)

# Define dependencies
wait_partition >> extract_incremental >> transform >> load