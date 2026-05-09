from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.sql import SqlSensor
from airflow.utils.task_group import TaskGroup
import logging

# Default arguments for the DAG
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
    dag_id='database_partition_check_etl',
    default_args=default_args,
    description='Wait for daily orders partition, then extract, transform, and load incremental orders data',
    schedule_interval='@daily',
    catchup=False,
    tags=['orders_etl', 'sensor_gated'],
) as dag:
    
    # Step 1: Wait for partition
    wait_partition = SqlSensor(
        task_id='wait_partition',
        conn_id='database_conn',
        sql="""
            SELECT 1
            FROM information_schema.tables
            WHERE table_name = 'orders'
            AND partition_name = '{{ ds_nodash }}'
        """,
        mode='poke',
        timeout=3600,
        poke_interval=300,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Step 2: Extract incremental orders
    def extract_incremental(**context):
        """
        Extract new orders from the ready partition.
        """
        import pandas as pd
        from airflow.providers.common.sql.hooks.sql import DbApiHook
        
        hook = DbApiHook.get_hook('database_conn')
        execution_date = context['ds']
        
        # Query to extract orders for the partition date
        sql = f"""
            SELECT *
            FROM orders
            WHERE partition_date = '{execution_date}'
        """
        
        df = hook.get_pandas_df(sql)
        logging.info(f"Extracted {len(df)} orders for date {execution_date}")
        
        # Store the extracted data in XCom for downstream tasks
        context['ti'].xcom_push(key='extracted_orders', value=df.to_json())
        return df.shape[0]
    
    extract_task = PythonOperator(
        task_id='extract_incremental',
        python_callable=extract_incremental,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Step 3: Transform the extracted orders
    def transform_orders(**context):
        """
        Transform the extracted orders dataset.
        """
        import pandas as pd
        import json
        
        # Retrieve extracted data from XCom
        ti = context['ti']
        extracted_json = ti.xcom_pull(task_ids='extract_incremental', key='extracted_orders')
        df = pd.read_json(extracted_json)
        
        # Example transformation: add derived columns
        if not df.empty:
            df['total_amount'] = df['quantity'] * df['unit_price']
            df['order_date'] = pd.to_datetime(df['order_timestamp']).dt.date
            df['order_month'] = pd.to_datetime(df['order_timestamp']).dt.to_period('M')
        
        logging.info(f"Transformed {len(df)} orders")
        
        # Store transformed data in XCom
        context['ti'].xcom_push(key='transformed_orders', value=df.to_json())
        return df.shape[0]
    
    transform_task = PythonOperator(
        task_id='transform',
        python_callable=transform_orders,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Step 4: Load transformed orders into fact table
    def load_to_fact(**context):
        """
        Load transformed orders into the target fact table.
        """
        import pandas as pd
        import json
        from airflow.providers.common.sql.hooks.sql import DbApiHook
        
        # Retrieve transformed data from XCom
        ti = context['ti']
        transformed_json = ti.xcom_pull(task_ids='transform', key='transformed_orders')
        df = pd.read_json(transformed_json)
        
        if df.empty:
            logging.info("No data to load")
            return 0
        
        hook = DbApiHook.get_hook('database_conn')
        conn = hook.get_conn()
        cursor = conn.cursor()
        
        # Example insert statement (adjust based on actual table schema)
        insert_sql = """
            INSERT INTO fact_orders 
            (order_id, customer_id, product_id, quantity, unit_price, total_amount, order_date, order_month)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """
        
        records = df[['order_id', 'customer_id', 'product_id', 'quantity', 
                     'unit_price', 'total_amount', 'order_date', 'order_month']].to_records(index=False)
        
        # Convert records to list of tuples
        records_list = [tuple(record) for record in records]
        
        try:
            cursor.executemany(insert_sql, records_list)
            conn.commit()
            logging.info(f"Loaded {len(records_list)} records into fact_orders")
            return len(records_list)
        except Exception as e:
            conn.rollback()
            logging.error(f"Error loading data: {e}")
            raise
        finally:
            cursor.close()
            conn.close()
    
    load_task = PythonOperator(
        task_id='load',
        python_callable=load_to_fact,
        retries=2,
        retry_delay=timedelta(minutes=5),
    )
    
    # Define task dependencies
    wait_partition >> extract_task >> transform_task >> load_task